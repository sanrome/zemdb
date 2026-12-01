//! The unit tests of the `CryptoEngine` over WebCrypto, in a dedicated Worker of a browser with
//! `wasm-bindgen-test`: what the steps of the browser harness do not reach. The format of a
//! ciphertext, also against a ciphertext made outside the engine and decrypted by hand; a nonce of
//! its own for each encryption; what does not decrypt (too short, of another version, of another
//! cell or key, tampered), without a panic; a room without a key, which does not call WebCrypto;
//! the keys that are refused, which change nothing; and a key changed or removed while an
//! encryption or a decryption is in flight, which goes on whole with the key it took.

use super::*;
use js_sys::{Array, Object, Promise};
use std::cell::Cell;
use std::rc::Rc;
use tokio::sync::oneshot;
use wasm_bindgen::closure::Closure;
use wasm_bindgen_futures::future_to_promise;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};

wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The fixed ciphertext of the tests, made outside the engine with the WebCrypto of Node and
/// checked with Python `cryptography`: [`FIXED_PLAINTEXT`] with the key [`fixed_key`], the nonce
/// `a0..ab` and [`FIXED_AAD`] as its additional data.
const FIXED_CIPHERTEXT: &str =
    "01a0a1a2a3a4a5a6a7a8a9aaabe21d2648288f400d3a0e57476872746248513f84006b8e";
/// The additional data of the fixed ciphertext: those of the cell of the room `crypto-fixed`, the
/// table 1, the key `[Int 7]` and the column 3.
const FIXED_AAD: &str = "010c63727970746f2d66697865640101010e03";
/// The plaintext of the fixed ciphertext: `Value::String("ZemDB")` in the encoding of the
/// protocol.
const FIXED_PLAINTEXT: &str = "04055a656d4442";

fn hex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}

fn room(name: &str) -> RoomId {
    RoomId::new(name).unwrap()
}

fn object(fields: &[(&str, JsValue)]) -> Object {
    let object = Object::new();
    for (name, value) in fields {
        Reflect::set(&object, &JsValue::from_str(name), value).unwrap();
    }
    object
}

fn usages(usages: &[&str]) -> Array {
    usages
        .iter()
        .map(|usage| JsValue::from_str(usage))
        .collect()
}

/// The `crypto.subtle` of the browser.
fn real_subtle() -> SubtleCrypto {
    subtle().unwrap()
}

async fn promised(promise: Result<Promise, JsValue>) -> JsValue {
    JsFuture::from(promise.unwrap()).await.unwrap()
}

/// A new key of `algorithm`, generated in the Worker.
async fn generated(algorithm: &Object, extractable: bool, allowed: &[&str]) -> CryptoKey {
    let usages = usages(allowed);
    let generated = real_subtle().generate_key_with_object(algorithm, extractable, &usages);
    promised(generated).await.unchecked_into()
}

/// A new non-extractable key of AES-GCM of `bits`, with both usages.
async fn aes_gcm(bits: u32) -> CryptoKey {
    let algorithm = object(&[("name", "AES-GCM".into()), ("length", bits.into())]);
    generated(&algorithm, false, &["encrypt", "decrypt"]).await
}

/// The key `00..1f` of the fixed ciphertext, imported as a non-extractable key of AES-GCM.
async fn fixed_key() -> CryptoKey {
    let raw = Uint8Array::from((0..32).collect::<Vec<u8>>().as_slice());
    let algorithm = object(&[("name", "AES-GCM".into())]);
    let usages = usages(&["encrypt", "decrypt"]);
    let imported = real_subtle().import_key_with_object("raw", &raw, &algorithm, false, &usages);
    promised(imported).await.unchecked_into()
}

/// An engine with `key` for `room_id`.
fn engine(room_id: &RoomId, key: &CryptoKey) -> WebCryptoEngine {
    let engine = WebCryptoEngine::new();
    engine.set_key(room_id.clone(), key.clone()).unwrap();
    engine
}

fn is_decryption(result: Result<Vec<u8>, CryptoError>) -> String {
    match result {
        Err(CryptoError::Decryption(message)) => message,
        other => panic!("Not Decryption: {other:?}"),
    }
}

fn is_encryption(result: Result<Vec<u8>, CryptoError>) -> String {
    match result {
        Err(CryptoError::Encryption(message)) => message,
        other => panic!("Not Encryption: {other:?}"),
    }
}

/// `sealed`, of `plaintext` with `aad`, decrypted by hand with `key` as the format says: the
/// version, then the nonce, then the value with its tag.
async fn by_hand(key: &CryptoKey, aad: &[u8], sealed: &[u8]) -> Vec<u8> {
    assert_eq!(sealed[0], 1);
    let (nonce, rest) = sealed[1..].split_at(12);
    let algorithm = object(&[
        ("name", "AES-GCM".into()),
        ("iv", Uint8Array::from(nonce).into()),
        ("additionalData", Uint8Array::from(aad).into()),
        ("tagLength", 128.into()),
    ]);
    let decrypted = real_subtle().decrypt_with_object_and_u8_array(&algorithm, key, rest);
    Uint8Array::new(&promised(decrypted).await).to_vec()
}

#[wasm_bindgen_test]
async fn a_ciphertext_is_its_version_its_nonce_and_the_value_with_its_tag() {
    let (room_id, key) = (room("room-a"), aes_gcm(256).await);
    let engine = engine(&room_id, &key);
    for plaintext in [&b"a value of the room"[..], &b""[..]] {
        let sealed = engine.encrypt(&room_id, b"cell", plaintext).await.unwrap();
        assert_eq!(sealed.len(), 1 + 12 + plaintext.len() + 16);
        assert_eq!(sealed[0], 1);
        assert_eq!(by_hand(&key, b"cell", &sealed).await, plaintext);
        let opened = engine.decrypt(&room_id, b"cell", &sealed).await.unwrap();
        assert_eq!(opened, plaintext);
    }
}

#[wasm_bindgen_test]
async fn the_fixed_ciphertext_decrypts_with_its_key_and_its_additional_data() {
    let room_id = room("crypto-fixed");
    let engine = engine(&room_id, &fixed_key().await);
    let (aad, ciphertext) = (hex(FIXED_AAD), hex(FIXED_CIPHERTEXT));
    let plaintext = engine.decrypt(&room_id, &aad, &ciphertext).await.unwrap();
    assert_eq!(plaintext, hex(FIXED_PLAINTEXT));
    // Any other byte of it, or of its additional data, does not decrypt.
    for at in 0..ciphertext.len() {
        let mut tampered = ciphertext.clone();
        tampered[at] ^= 1;
        is_decryption(engine.decrypt(&room_id, &aad, &tampered).await);
    }
    for at in 0..aad.len() {
        let mut other = aad.clone();
        other[at] ^= 1;
        is_decryption(engine.decrypt(&room_id, &other, &ciphertext).await);
    }
}

#[wasm_bindgen_test]
async fn each_encryption_of_a_value_has_a_nonce_of_its_own() {
    let room_id = room("room-a");
    let engine = engine(&room_id, &aes_gcm(256).await);
    let mut nonces = std::collections::HashSet::new();
    let mut sealed = std::collections::HashSet::new();
    for _ in 0..64 {
        let once = engine.encrypt(&room_id, b"cell", b"same").await.unwrap();
        assert!(nonces.insert(once[1..13].to_vec()), "a nonce came twice");
        assert!(sealed.insert(once.clone()));
        assert_eq!(
            engine.decrypt(&room_id, b"cell", &once).await.unwrap(),
            b"same"
        );
    }
}

#[wasm_bindgen_test]
async fn what_does_not_decrypt_is_decryption_and_never_a_panic() {
    let (room_id, key) = (room("room-a"), aes_gcm(256).await);
    let engine = engine(&room_id, &key);
    let sealed = engine.encrypt(&room_id, b"cell", b"value").await.unwrap();
    // Too short: nothing, the version alone, and one byte less than the version, its nonce and its
    // tag.
    let shorts: [&[u8]; 3] = [&[], &[1], &sealed[..28]];
    for short in shorts {
        is_decryption(engine.decrypt(&room_id, b"cell", short).await);
    }
    let empty = engine.encrypt(&room_id, b"cell", b"").await.unwrap();
    assert_eq!(empty.len(), 29);
    assert!(engine
        .decrypt(&room_id, b"cell", &empty)
        .await
        .unwrap()
        .is_empty());
    // Of another version.
    for version in [0, 2, 255] {
        let mut other = sealed.clone();
        other[0] = version;
        let message = is_decryption(engine.decrypt(&room_id, b"cell", &other).await);
        assert!(message.contains("unknown version"), "{message}");
    }
    // Of another cell, of another key, with another nonce or tampered.
    is_decryption(engine.decrypt(&room_id, b"other cell", &sealed).await);
    let other_key = engine_with(&room_id, aes_gcm(256).await);
    is_decryption(other_key.decrypt(&room_id, b"cell", &sealed).await);
    for at in [1, 12, 13, sealed.len() - 1] {
        let mut tampered = sealed.clone();
        tampered[at] ^= 0x80;
        is_decryption(engine.decrypt(&room_id, b"cell", &tampered).await);
    }
    // Bytes of any length, none of them a ciphertext.
    for len in 0..64 {
        let bytes: Vec<u8> = (0..len).map(|at| (at as u8).wrapping_mul(31)).collect();
        let mut versioned = bytes.clone();
        if let Some(first) = versioned.first_mut() {
            *first = 1;
        }
        is_decryption(engine.decrypt(&room_id, b"cell", &bytes).await);
        is_decryption(engine.decrypt(&room_id, b"cell", &versioned).await);
    }
}

fn engine_with(room_id: &RoomId, key: CryptoKey) -> WebCryptoEngine {
    engine(room_id, &key)
}

#[wasm_bindgen_test]
async fn a_ciphertext_made_by_hand_in_the_format_decrypts() {
    let (room_id, key) = (room("room-a"), aes_gcm(256).await);
    let nonce = [7; 12];
    let algorithm = object(&[
        ("name", "AES-GCM".into()),
        ("iv", Uint8Array::from(&nonce[..]).into()),
        ("additionalData", Uint8Array::from(&b"cell"[..]).into()),
    ]);
    let encrypted = real_subtle().encrypt_with_object_and_u8_array(&algorithm, &key, b"by hand");
    let encrypted = Uint8Array::new(&promised(encrypted).await).to_vec();
    let sealed = [&[1_u8][..], &nonce[..], &encrypted[..]].concat();
    let engine = engine(&room_id, &key);
    let opened = engine.decrypt(&room_id, b"cell", &sealed).await.unwrap();
    assert_eq!(opened, b"by hand");
}

/// The next call that a [`Shim`] holds: what tells that it was reached, and what lets it go.
type Hold = Rc<RefCell<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>>;

/// A `crypto.subtle` in place of the browser's while it lives, which counts its calls, records the
/// key of each, and may hold the next one until it is let go; dropping it gives the browser's
/// back.
struct Shim {
    calls: Rc<Cell<u32>>,
    keys: Rc<RefCell<Vec<JsValue>>>,
    hold: Hold,
    _encrypt: Closure<dyn FnMut(JsValue, JsValue, JsValue) -> Promise>,
    _decrypt: Closure<dyn FnMut(JsValue, JsValue, JsValue) -> Promise>,
}

/// The `crypto` of the global scope.
fn crypto() -> JsValue {
    Reflect::get(&js_sys::global(), &JsValue::from_str("crypto")).unwrap()
}

impl Shim {
    fn install() -> Self {
        let real = real_subtle();
        let calls = Rc::new(Cell::new(0));
        let keys = Rc::new(RefCell::new(Vec::new()));
        let hold: Hold = Rc::new(RefCell::new(None));
        let method = |encrypt: bool| {
            let (real, calls, keys) = (real.clone(), Rc::clone(&calls), Rc::clone(&keys));
            let hold = Rc::clone(&hold);
            Closure::<dyn FnMut(JsValue, JsValue, JsValue) -> Promise>::new(
                move |algorithm: JsValue, key: JsValue, data: JsValue| {
                    calls.set(calls.get() + 1);
                    keys.borrow_mut().push(key.clone());
                    // A copy: the data are a view of the memory of the module.
                    let data = Uint8Array::new(&data);
                    let held = hold.borrow_mut().take();
                    let real = real.clone();
                    future_to_promise(async move {
                        if let Some((reached, release)) = held {
                            let _ = reached.send(());
                            drop(release.await);
                        }
                        let algorithm: &Object = algorithm.unchecked_ref();
                        let key: &CryptoKey = key.unchecked_ref();
                        let called =
                            match encrypt {
                                true => real
                                    .encrypt_with_object_and_buffer_source(algorithm, key, &data),
                                false => real
                                    .decrypt_with_object_and_buffer_source(algorithm, key, &data),
                            };
                        JsFuture::from(called?).await
                    })
                },
            )
        };
        let (encrypt, decrypt) = (method(true), method(false));
        let shim = object(&[
            ("encrypt", encrypt.as_ref().clone()),
            ("decrypt", decrypt.as_ref().clone()),
        ]);
        let descriptor = object(&[("value", shim.into()), ("configurable", true.into())]);
        let crypto: Object = crypto().unchecked_into();
        let defined = Reflect::define_property(&crypto, &"subtle".into(), &descriptor);
        assert!(defined.unwrap(), "crypto.subtle could not be replaced");
        Self {
            calls,
            keys,
            hold,
            _encrypt: encrypt,
            _decrypt: decrypt,
        }
    }

    fn calls(&self) -> u32 {
        self.calls.get()
    }

    /// Holds the next call: the receiver comes once it is reached, and it goes on once the sender
    /// is sent or dropped.
    fn hold_next(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached, at) = oneshot::channel();
        let (release, released) = oneshot::channel();
        *self.hold.borrow_mut() = Some((reached, released));
        (at, release)
    }

    /// Whether the last call took `key`.
    fn last_took(&self, key: &CryptoKey) -> bool {
        let keys = self.keys.borrow();
        keys.last()
            .is_some_and(|took| took == AsRef::<JsValue>::as_ref(key))
    }
}

impl Drop for Shim {
    fn drop(&mut self) {
        let crypto: Object = crypto().unchecked_into();
        drop(Reflect::delete_property(&crypto, &"subtle".into()));
    }
}

#[wasm_bindgen_test]
async fn a_room_without_a_key_encrypts_and_decrypts_nothing_without_calling_webcrypto() {
    let (room_a, room_b, key) = (room("room-a"), room("room-b"), aes_gcm(256).await);
    let engine = engine(&room_a, &key);
    let sealed = engine.encrypt(&room_a, b"cell", b"value").await.unwrap();
    let shim = Shim::install();
    let message = is_encryption(engine.encrypt(&room_b, b"cell", b"value").await);
    assert!(
        message.contains("room-b") && message.contains("no key"),
        "{message}"
    );
    let message = is_decryption(engine.decrypt(&room_b, b"cell", &sealed).await);
    assert!(message.contains("no key"), "{message}");
    // Nor what is too short or of another version.
    is_decryption(engine.decrypt(&room_a, b"cell", &sealed[..20]).await);
    let mut other = sealed.clone();
    other[0] = 2;
    is_decryption(engine.decrypt(&room_a, b"cell", &other).await);
    assert_eq!(shim.calls(), 0);
    // A removed key is a room without a key.
    assert!(engine.remove_key(&room_a));
    assert!(!engine.remove_key(&room_a));
    is_encryption(engine.encrypt(&room_a, b"cell", b"value").await);
    is_decryption(engine.decrypt(&room_a, b"cell", &sealed).await);
    assert_eq!(shim.calls(), 0);
    // The shim calls WebCrypto, once the room has a key again.
    engine.set_key(room_a.clone(), key.clone()).unwrap();
    let opened = engine.decrypt(&room_a, b"cell", &sealed).await.unwrap();
    assert_eq!(opened, b"value");
    assert_eq!(shim.calls(), 1);
    assert!(shim.last_took(&key));
}

#[wasm_bindgen_test]
async fn a_key_that_is_not_of_aes_gcm_of_256_bits_to_encrypt_and_decrypt_is_config_and_changes_nothing(
) {
    let (room_a, room_b, key) = (room("room-a"), room("room-b"), aes_gcm(256).await);
    let engine = engine(&room_a, &key);
    let sealed = engine.encrypt(&room_a, b"cell", b"value").await.unwrap();
    let aes = |name: &str, bits: u32| object(&[("name", name.into()), ("length", bits.into())]);
    let hmac = object(&[("name", "HMAC".into()), ("hash", "SHA-256".into())]);
    let refused = [
        (aes_gcm(128).await, "of 128 bits"),
        (
            generated(&aes("AES-CBC", 256), false, &["encrypt", "decrypt"]).await,
            "a key of AES-CBC",
        ),
        (
            generated(&aes("AES-CTR", 256), false, &["encrypt", "decrypt"]).await,
            "a key of AES-CTR",
        ),
        (
            generated(&aes("AES-KW", 256), false, &["wrapKey", "unwrapKey"]).await,
            "a key of AES-KW",
        ),
        (
            generated(&hmac, false, &["sign", "verify"]).await,
            "a key of HMAC",
        ),
        (
            generated(&aes("AES-GCM", 256), false, &["encrypt"]).await,
            "does not allow",
        ),
        (
            generated(&aes("AES-GCM", 256), false, &["decrypt"]).await,
            "does not allow",
        ),
        (
            generated(&aes("AES-GCM", 256), true, &["wrapKey", "unwrapKey"]).await,
            "does not allow",
        ),
    ];
    for (key, why) in refused {
        for room_id in [&room_a, &room_b] {
            match engine.set_key(room_id.clone(), key.clone()) {
                Err(ClientError::Config(message)) => {
                    assert!(message.contains(why), "{message}");
                    assert!(message.contains(room_id.as_str()), "{message}");
                }
                other => panic!("Not Config: {other:?}"),
            }
        }
        // The room keeps its key, and the other still has none.
        let opened = engine.decrypt(&room_a, b"cell", &sealed).await.unwrap();
        assert_eq!(opened, b"value");
        is_encryption(engine.encrypt(&room_b, b"cell", b"value").await);
    }
    // Something that is not a key at all.
    let not_a_key: CryptoKey = Object::new().unchecked_into();
    let refused = engine.set_key(room_b.clone(), not_a_key);
    assert!(
        matches!(refused, Err(ClientError::Config(_))),
        "{refused:?}"
    );
    // An extractable key, and one with more usages, are keys of the engine.
    let extractable = generated(&aes("AES-GCM", 256), true, &["encrypt", "decrypt"]).await;
    engine.set_key(room_b.clone(), extractable).unwrap();
    let more = ["encrypt", "decrypt", "wrapKey", "unwrapKey"];
    let more = generated(&aes("AES-GCM", 256), false, &more).await;
    engine.set_key(room_b.clone(), more).unwrap();
    let sealed = engine.encrypt(&room_b, b"cell", b"value").await.unwrap();
    assert_eq!(
        engine.decrypt(&room_b, b"cell", &sealed).await.unwrap(),
        b"value"
    );
}

#[wasm_bindgen_test]
async fn a_key_changed_or_removed_during_an_encryption_leaves_it_whole_with_the_key_it_took() {
    let room_id = room("room-a");
    let (before, after) = (aes_gcm(256).await, aes_gcm(256).await);
    let engine = Rc::new(engine(&room_id, &before));
    let (with_before, with_after) = (
        engine_with(&room_id, before.clone()),
        engine_with(&room_id, after.clone()),
    );
    let shim = Shim::install();
    for remove in [false, true] {
        let (reached, release) = shim.hold_next();
        let encrypting = {
            let (engine, room_id) = (Rc::clone(&engine), room_id.clone());
            crate::rt::spawn(async move { engine.encrypt(&room_id, b"cell", b"value").await })
        };
        reached.await.unwrap();
        // With the encryption in flight, the key of the room changes: no borrow is held.
        match remove {
            false => engine.set_key(room_id.clone(), after.clone()).unwrap(),
            true => assert!(engine.remove_key(&room_id)),
        }
        drop(release);
        let sealed = encrypting.await.unwrap().unwrap();
        assert!(shim.last_took(&before));
        assert_eq!(
            with_before
                .decrypt(&room_id, b"cell", &sealed)
                .await
                .unwrap(),
            b"value"
        );
        is_decryption(with_after.decrypt(&room_id, b"cell", &sealed).await);
        engine.set_key(room_id.clone(), before.clone()).unwrap();
    }
    // And a decryption in flight.
    let sealed = with_before
        .encrypt(&room_id, b"cell", b"value")
        .await
        .unwrap();
    let (reached, release) = shim.hold_next();
    let decrypting = {
        let (engine, room_id, sealed) = (Rc::clone(&engine), room_id.clone(), sealed.clone());
        crate::rt::spawn(async move { engine.decrypt(&room_id, b"cell", &sealed).await })
    };
    reached.await.unwrap();
    engine.set_key(room_id.clone(), after.clone()).unwrap();
    drop(release);
    assert_eq!(decrypting.await.unwrap().unwrap(), b"value");
    assert!(shim.last_took(&before));
    // Once it ended, the room has the key it was given since.
    is_decryption(engine.decrypt(&room_id, b"cell", &sealed).await);
}

#[wasm_bindgen_test]
async fn no_error_holds_the_plaintext_or_the_additional_data() {
    let (room_id, key) = (room("room-a"), aes_gcm(256).await);
    let engine = engine(&room_id, &key);
    let (aad, plaintext) = (b"AAD-MARK", b"PLAINTEXT-MARK");
    let sealed = engine.encrypt(&room_id, aad, plaintext).await.unwrap();
    // What WebCrypto refuses, with other additional data that hold the mark too, and with a
    // byte of the value changed.
    let mut changed = sealed.clone();
    changed[20] ^= 1;
    let mut errors = vec![
        engine
            .decrypt(&room_id, b"OTHER-AAD-MARK", &sealed)
            .await
            .unwrap_err(),
        engine.decrypt(&room_id, aad, &changed).await.unwrap_err(),
        engine
            .decrypt(&room_id, aad, &sealed[..20])
            .await
            .unwrap_err(),
        engine
            .encrypt(&room("room-b"), aad, plaintext)
            .await
            .unwrap_err(),
    ];
    let mut tampered = sealed.clone();
    tampered[0] = 9;
    errors.push(engine.decrypt(&room_id, aad, &tampered).await.unwrap_err());
    for error in errors {
        let message = format!("{error} {error:?}");
        assert!(!message.contains("MARK"), "{message}");
    }
    let debug = format!("{engine:?}");
    assert!(debug.contains("room-a"), "{debug}");
}

/// Runs `code`, the body of a JavaScript function, and gives what it returns.
fn js(code: &str) -> JsValue {
    js_sys::Function::new_no_args(code)
        .call0(&JsValue::NULL)
        .unwrap()
}

#[wasm_bindgen_test]
async fn a_value_that_is_not_a_crypto_key_is_config_and_nothing_throws() {
    let room_id = room("room-a");
    let key = aes_gcm(256).await;
    let engine = engine(&room_id, &key);
    let sealed = engine.encrypt(&room_id, b"cell", b"value").await.unwrap();
    let shape = "algorithm: {name: 'AES-GCM', length: 256}, usages: ['encrypt', 'decrypt']";
    let values = [
        // The shape of a key of the engine, without being one.
        format!("return {{{shape}, type: 'secret', extractable: false}}"),
        // Its usages, a revoked Proxy, or one whose traps throw.
        "const r = Proxy.revocable([], {}); r.revoke(); \
         return {algorithm: {name: 'AES-GCM', length: 256}, usages: r.proxy}"
            .to_string(),
        "return {algorithm: {name: 'AES-GCM', length: 256}, \
         usages: new Proxy(['encrypt', 'decrypt'], {get() { throw new Error('trap'); }})}"
            .to_string(),
        // The key itself, a revoked Proxy.
        "const r = Proxy.revocable({}, {}); r.revoke(); return r.proxy".to_string(),
        // The prototype of a CryptoKey, with the shape of a key of the engine, and with usages
        // that throw.
        format!("return Object.setPrototypeOf({{{shape}}}, CryptoKey.prototype)"),
        "const r = Proxy.revocable([], {}); r.revoke(); return Object.setPrototypeOf(\
         {algorithm: {name: 'AES-GCM', length: 256}, usages: r.proxy}, CryptoKey.prototype)"
            .to_string(),
        "return null".to_string(),
        "return 'a key'".to_string(),
    ];
    for code in values {
        let value: CryptoKey = js(&code).unchecked_into();
        match engine.set_key(room_id.clone(), value) {
            Err(ClientError::Config(message)) => {
                assert!(message.contains("is not a CryptoKey"), "{code}: {message}");
            }
            other => panic!("{code}: not Config: {other:?}"),
        }
        // The room keeps its key.
        let opened = engine.decrypt(&room_id, b"cell", &sealed).await.unwrap();
        assert_eq!(opened, b"value");
    }
}

#[wasm_bindgen_test]
async fn a_global_scope_without_webcrypto_is_an_error_of_the_engine() {
    let (room_id, key) = (room("room-a"), aes_gcm(256).await);
    let engine = engine(&room_id, &key);
    let sealed = engine.encrypt(&room_id, b"cell", b"value").await.unwrap();
    // As in a context that is not secure, where the browser gives no `crypto.subtle`.
    let crypto: Object = crypto().unchecked_into();
    let descriptor = object(&[("value", JsValue::UNDEFINED), ("configurable", true.into())]);
    let hidden = Reflect::define_property(&crypto, &"subtle".into(), &descriptor);
    assert!(hidden.unwrap(), "crypto.subtle could not be hidden");
    let encrypted = engine.encrypt(&room_id, b"cell", b"value").await;
    let decrypted = engine.decrypt(&room_id, b"cell", &sealed).await;
    drop(Reflect::delete_property(&crypto, &"subtle".into()));
    let message = is_encryption(encrypted);
    assert!(message.contains("no WebCrypto"), "{message}");
    let message = is_decryption(decrypted);
    assert!(message.contains("no WebCrypto"), "{message}");
    // And with it back, the engine goes on.
    let opened = engine.decrypt(&room_id, b"cell", &sealed).await.unwrap();
    assert_eq!(opened, b"value");
}

#[wasm_bindgen_test]
async fn engines_with_one_key_have_nonces_of_their_own() {
    // As two tabs, or a page before and after a reload, with the key of a room.
    let (room_id, key) = (room("room-a"), aes_gcm(256).await);
    let (one, two) = (engine(&room_id, &key), engine(&room_id, &key));
    let mut nonces = std::collections::HashSet::new();
    for _ in 0..16 {
        for engine in [&one, &two] {
            let sealed = engine.encrypt(&room_id, b"cell", b"same").await.unwrap();
            assert!(nonces.insert(sealed[1..13].to_vec()), "a nonce came twice");
        }
    }
}
