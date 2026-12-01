//! The `CryptoEngine` of the client in the browser: AES-GCM over WebCrypto (`crypto.subtle` of the
//! global scope, that of the Worker or of the page), with the `CryptoKey` of each room that the
//! application gives. The engine holds only the reference to each key, so a key never enters the
//! memory of the module, and it may be non-extractable.
//!
//! A ciphertext is `version (1 byte, 1) || nonce (12 bytes) || the value encrypted, with its tag
//! (16 bytes)`: each value is encrypted with a nonce of 96 random bits from
//! `crypto.getRandomValues`, and the additional data that the facade gives are authenticated with
//! it (`additionalData`).

use async_trait::async_trait;
use js_sys::{Function, Object, Reflect, Uint8Array};
use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::JsFuture;
use web_sys::{AesGcmParams, CryptoKey, SubtleCrypto};
use zemdb_core::{CryptoEngine, CryptoError, RoomId};

use crate::fetch_transport::describe;
use crate::ClientError;

/// The version of the format of a ciphertext: its first byte. A ciphertext of another version
/// does not decrypt.
const VERSION: u8 = 1;
/// The bytes of a nonce: 96 bits.
const NONCE: usize = 12;
/// The bytes of the tag that the encrypted value carries.
const TAG: usize = 16;
/// The bits of the tag, as WebCrypto takes them.
const TAG_BITS: u8 = 128;
/// The algorithm of the keys, as WebCrypto names it.
const ALGORITHM: &str = "AES-GCM";
/// The bits of a key.
const KEY_BITS: f64 = 256.0;

/// The `CryptoEngine` of the client in the browser: AES-GCM over WebCrypto, with a `CryptoKey`
/// of 256 bits for each room, which the application gives ([`set_key`](Self::set_key)) and may
/// change or remove at any time, also with the client open: the application keeps its `Arc` of
/// the engine, and gives the client another of the same engine.
///
/// A value encrypted with another key, or for another cell (its additional data), does not
/// decrypt. A room without a key encrypts nothing and decrypts nothing, without calling WebCrypto:
/// through the facade, a write of an encrypted column is `ClientError::Crypto`, and a read of one
/// is `ClientError::Decryption`.
///
/// Each encryption and decryption takes the key of its room when it starts, and keeps it until it
/// ends: a key changed or removed meanwhile does not change it.
#[derive(Default)]
pub struct WebCryptoEngine {
    /// The key of each room. Nothing holds a borrow of it across an `.await`.
    keys: RefCell<HashMap<RoomId, CryptoKey>>,
}

impl WebCryptoEngine {
    /// An engine without keys.
    pub fn new() -> Self {
        Self::default()
    }

    /// Gives `room_id` the key `key`, in place of the one it had: a `CryptoKey` of AES-GCM, of
    /// 256 bits, whose usages include encrypting and decrypting. It may be non-extractable.
    ///
    /// Another key is `ClientError::Config`, and changes nothing. Its message names the room, and
    /// the algorithm and the length of the key, never anything of the key itself.
    pub fn set_key(&self, room_id: RoomId, key: CryptoKey) -> Result<(), ClientError> {
        if let Err(why) = checked(&key) {
            return Err(ClientError::Config(format!(
                "The key of the room '{room_id}' {why}"
            )));
        }
        self.keys.borrow_mut().insert(room_id, key);
        Ok(())
    }

    /// Removes the key of `room_id`: whether it had one. An encryption or a decryption in flight
    /// goes on with it.
    pub fn remove_key(&self, room_id: &RoomId) -> bool {
        self.keys.borrow_mut().remove(room_id).is_some()
    }

    /// The key of `room_id`, if it has one.
    fn key(&self, room_id: &RoomId) -> Option<CryptoKey> {
        self.keys.borrow().get(room_id).cloned()
    }
}

impl fmt::Debug for WebCryptoEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let keys = self.keys.borrow();
        f.debug_struct("WebCryptoEngine")
            .field("rooms", &keys.keys().collect::<Vec<_>>())
            .finish()
    }
}

#[async_trait(?Send)]
impl CryptoEngine for WebCryptoEngine {
    /// `plaintext` encrypted with the key of `room_id`, with `aad` as its additional data, in the
    /// format of a ciphertext of version 1.
    async fn encrypt(
        &self,
        room_id: &RoomId,
        aad: &[u8],
        plaintext: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        let failed = |why: &str| CryptoError::Encryption(format!("The room '{room_id}' {why}"));
        let key = self.key(room_id).ok_or_else(|| failed("has no key"))?;
        let mut nonce = [0; NONCE];
        let random = getrandom::fill(&mut nonce);
        random.map_err(|_| failed("got no nonce from crypto.getRandomValues"))?;
        let subtle = subtle().map_err(failed)?;
        let algorithm = algorithm(&nonce, aad);
        let encrypted = subtle.encrypt_with_object_and_u8_array(&algorithm, &key, plaintext);
        let encrypted = settled(encrypted).await;
        let sealed = encrypted.map_err(|err| failed(&format!("failed to encrypt: {err}")))?;
        let mut ciphertext = Vec::with_capacity(1 + NONCE + sealed.len());
        ciphertext.push(VERSION);
        ciphertext.extend_from_slice(&nonce);
        ciphertext.extend(sealed);
        Ok(ciphertext)
    }

    /// The plaintext of `ciphertext`, of version 1, encrypted with the key of `room_id` and `aad`
    /// as its additional data.
    async fn decrypt(
        &self,
        room_id: &RoomId,
        aad: &[u8],
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        let failed = |why: &str| {
            CryptoError::Decryption(format!("A ciphertext of the room '{room_id}' {why}"))
        };
        let (&version, rest) = ciphertext.split_first().ok_or_else(|| failed("is empty"))?;
        if version != VERSION {
            return Err(failed(&format!("is of an unknown version, {version}")));
        }
        if rest.len() < NONCE + TAG {
            return Err(failed("is shorter than its nonce and its tag"));
        }
        let (nonce, sealed) = rest.split_at(NONCE);
        let key = self.key(room_id);
        let key = key.ok_or_else(|| failed("does not decrypt: the room has no key"))?;
        let subtle = subtle().map_err(failed)?;
        let algorithm = algorithm(nonce, aad);
        let decrypted = subtle.decrypt_with_object_and_u8_array(&algorithm, &key, sealed);
        let decrypted = settled(decrypted).await;
        decrypted.map_err(|err| failed(&format!("does not decrypt: {err}")))
    }
}

/// The most usages that a key is looked at for: WebCrypto has eight.
const MAX_USAGES: u32 = 16;

/// Why `key` is not a key of the engine: not a `CryptoKey`, not of AES-GCM, not of 256 bits, or
/// without encrypting and decrypting among its usages. Nothing that it calls throws, whatever the
/// value: `instanceof`, the getters of `CryptoKey.prototype`, which refuse what is not a
/// `CryptoKey` also if its prototype says it is one, and reads with `Reflect`, which all give
/// their error.
fn checked(key: &CryptoKey) -> Result<(), String> {
    let field = |of: &JsValue, name: &str| Reflect::get(of, &JsValue::from_str(name)).ok();
    let class = field(&js_sys::global(), "CryptoKey");
    let prototype = class.and_then(|class| field(&class, "prototype"));
    // The attribute `name` of the key, as the getter of `CryptoKey.prototype` reads it.
    let attribute = |name: &str| {
        let prototype = prototype.as_ref()?.dyn_ref::<Object>()?;
        let descriptor = Reflect::get_own_property_descriptor(prototype, &name.into()).ok()?;
        let getter = field(&descriptor, "get")?.dyn_into::<Function>().ok()?;
        getter.call0(key).ok()
    };
    let algorithm = match attribute("algorithm") {
        Some(algorithm) if key.is_instance_of::<CryptoKey>() => algorithm,
        _ => return Err("is not a CryptoKey".to_string()),
    };
    match field(&algorithm, "name").and_then(|name| name.as_string()) {
        Some(name) if name == ALGORITHM => {}
        Some(name) => return Err(format!("is a key of {name}, not of {ALGORITHM}")),
        None => return Err("is not a key of WebCrypto".to_string()),
    }
    match field(&algorithm, "length").and_then(|bits| bits.as_f64()) {
        Some(bits) if bits == KEY_BITS => {}
        Some(bits) => return Err(format!("is a key of {ALGORITHM} of {bits} bits, not 256")),
        None => return Err(format!("is a key of {ALGORITHM} without a length")),
    }
    let usages = attribute("usages").unwrap_or(JsValue::UNDEFINED);
    let count = field(&usages, "length").and_then(|count| count.as_f64());
    // Up to the most usages looked at; a count that is not a number counts as none.
    let count = count.map_or(0, |count| count.clamp(0.0, f64::from(MAX_USAGES)) as u32);
    let allows = |usage: &str| {
        (0..count).any(|at| {
            let named = Reflect::get_u32(&usages, at).ok();
            named.and_then(|named| named.as_string()).as_deref() == Some(usage)
        })
    };
    if !(allows("encrypt") && allows("decrypt")) {
        return Err("does not allow both encrypting and decrypting".to_string());
    }
    Ok(())
}

/// `crypto.subtle` of the global scope, which a browser has only in a secure context.
fn subtle() -> Result<SubtleCrypto, &'static str> {
    let crypto = Reflect::get(&js_sys::global(), &JsValue::from_str("crypto"));
    let subtle = crypto.and_then(|crypto| Reflect::get(&crypto, &JsValue::from_str("subtle")));
    match subtle {
        Ok(subtle) if subtle.is_object() => Ok(subtle.unchecked_into()),
        _ => Err("has no WebCrypto: the global scope has no crypto.subtle"),
    }
}

/// The algorithm of an encryption or a decryption: AES-GCM with `nonce`, `aad` as its additional
/// data, and a tag of 128 bits. Both are copied into JavaScript.
fn algorithm(nonce: &[u8], aad: &[u8]) -> AesGcmParams {
    let algorithm = AesGcmParams::new_with_u8_array(ALGORITHM, &Uint8Array::from(nonce));
    algorithm.set_additional_data_u8_array(&Uint8Array::from(aad));
    algorithm.set_tag_length(TAG_BITS);
    algorithm
}

/// The bytes that the promise of a call to WebCrypto gives, once it settles, or the error of the
/// call, or of the promise, without anything of what it was given.
async fn settled(called: Result<js_sys::Promise, JsValue>) -> Result<Vec<u8>, String> {
    let promise = called.map_err(|err| describe(&err))?;
    let buffer = JsFuture::from(promise)
        .await
        .map_err(|err| describe(&err))?;
    Ok(Uint8Array::new(&buffer).to_vec())
}

#[cfg(test)]
#[path = "tests/webcrypto.rs"]
mod tests;
