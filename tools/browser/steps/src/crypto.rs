//! The suite `crypto`: the `CryptoEngine` of the client in the browser
//! (`zemdb_client::WebCryptoEngine`), AES-GCM over WebCrypto with the `CryptoKey` of each room,
//! under the facade of the client over the engine and the metadata of the OPFS, under
//! `harness/crypto-{run}/`, each scenario in a directory of its own, with the transport of the
//! browser to the real router of the test server. The keys are generated or imported in the
//! Worker, never extractable. Another client of the rooms, through the core and without a
//! `CryptoEngine` ([`Raw`]), reads the ciphertexts that the server holds, and writes others as a
//! member writes an encrypted column with the low-level API.
//!
//! The plaintext of the encrypted values holds a mark ([`SEALED`]), and a column in the clear
//! another ([`CLEAR`]), the control: the via of a step records which marks the body of each
//! request holds, and those of a snapshot that the client uploads once decoded
//! (`server/src/via.rs`). Each step fails if it does not end within [`LIMIT_MS`].
// The client takes an `Arc` of its `CryptoEngine`, which in WebAssembly holds objects of
// JavaScript.
#![allow(clippy::arc_with_non_send_sync)]

use crate::client::{client, engine, note, room_id};
use crate::fetch::{config, fail, of, seen, transport, until, Tokens};
use crate::files::check;
use crate::js::{failed, scope, within};
use crate::server::{fetch, harness, text};
use futures::StreamExt;
use js_sys::{Array, Object, Reflect, Uint8Array};
use serde_json::{json, Value as Json};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use wasm_bindgen_futures::JsFuture;
use web_sys::{CryptoKey, SubtleCrypto};
use zemdb_client::{
    ChangeStream, Client, ClientConfig, ClientError, Freshness, Key, MemoryMetadata, RoomHandle,
    Row, Scan, TableHandle, TokenProvider, WebCryptoEngine, ZemdbClient,
};
use zemdb_core::{
    ColumnUpdate, CompactRow, CryptoEngine, DataType, Operation, PrimaryKey, RoomId, Schema,
    TableSchema, Value,
};
use zemdb_storage::{MemoryStorageEngine, StorageEngine};

/// The longest a step of the suite may take.
const LIMIT_MS: i32 = 20_000;

/// The longest a step waits for a value of a `watch`, in milliseconds.
const WATCH_MS: i32 = 5000;

/// The mark that the plaintext of the encrypted values of the steps holds.
pub(crate) const SEALED: &str = "SEALED-IN-THE-CLEAR";

/// The mark of a column in the clear: the control, which a body that holds it shows.
pub(crate) const CLEAR: &str = "PLAIN-CONTROL-MARK";

/// The table of the encrypted columns, its id, and the positions of some of its columns.
pub(crate) const TABLE: &str = "secrets";
const SECRETS: u16 = 1;
const TEXT: u16 = 3;
const NOTE: u16 = 9;

/// The encrypted columns of [`TABLE`], in their order after `id` and `label`: one of each type, and
/// then another string, `note`, so that a ciphertext moves to another column of its type.
const SEALED_COLUMNS: [(&str, DataType); 8] = [
    ("int", DataType::Int),
    ("text", DataType::String),
    ("float", DataType::Float),
    ("flag", DataType::Bool),
    ("blob", DataType::Bytes),
    ("at", DataType::Timestamp),
    ("uuid", DataType::Uuid),
    ("note", DataType::String),
];

/// The room of the fixed ciphertext, whose id is in its additional data.
const FIXED_ROOM: &str = "crypto-fixed";

/// The fixed ciphertext, made outside the engine with the WebCrypto of Node and checked with
/// Python `cryptography` (the `README.md` says how): [`FIXED_PLAINTEXT`] with the key `00..1f`, the
/// nonce `a0..ab` and [`FIXED_AAD`] as its additional data.
const FIXED_CIPHERTEXT: &str =
    "01a0a1a2a3a4a5a6a7a8a9aaabe21d2648288f400d3a0e57476872746248513f84006b8e";

/// The additional data of the cell of the row 7 (`[Int 7]`) and the column `text` (3) of the table
/// 1 of the room `crypto-fixed`, as the facade makes them.
const FIXED_AAD: &str = "010c63727970746f2d66697865640101010e03";

/// `Value::String("ZemDB")`, in the encoding of the protocol.
const FIXED_PLAINTEXT: &str = "04055a656d4442";

/// The value of the fixed ciphertext.
const FIXED_VALUE: &str = "ZemDB";

/// The schema of the rooms of the suite: the table `users` (id 0) of the snapshots of the test
/// server, with an integer key `id` and a string `name`, which `/harness/needs` writes; and
/// `secrets` (id 1), with an integer key `id`, the nullable string `label`, in the clear, and a
/// nullable encrypted column of each type.
fn schema() -> Schema {
    let users = TableSchema::builder("users")
        .table_id(0)
        .primary_key("id", DataType::Int)
        .column("name", DataType::String);
    let mut secrets = TableSchema::builder(TABLE)
        .table_id(SECRETS)
        .primary_key("id", DataType::Int)
        .nullable_column("label", DataType::String);
    for (name, data_type) in SEALED_COLUMNS {
        secrets = secrets
            .nullable_column(name, data_type)
            .encrypted_column(name, data_type);
    }
    Schema::builder().table(users).table(secrets).build()
}

fn hex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .filter_map(|at| u8::from_str_radix(text.get(at..at + 2)?, 16).ok())
        .collect()
}

pub(crate) fn sealed(tail: &str) -> String {
    format!("{SEALED} {tail}")
}

pub(crate) fn key(id: i64) -> Key {
    Key::new().with("id", Value::Int(id))
}

/// The row `id`, with `label` and the encrypted columns that `values` names; the others `NULL`.
pub(crate) fn row(id: i64, label: &str, values: &[(&str, Value)]) -> Row {
    let mut row = Row::new()
        .with("id", Value::Int(id))
        .with("label", Value::from(label));
    for (name, _) in SEALED_COLUMNS {
        let value = values.iter().find(|(named, _)| *named == name);
        row = row.with(name, value.map_or(Value::Null, |(_, value)| value.clone()));
    }
    row
}

/// The rows of the round trip: one with a value of each type, both marked (`text` and `blob`);
/// one with every encrypted column `NULL`; one with the edges of each type; and the control, with
/// the mark in the clear, in `label`.
fn rows() -> Vec<Row> {
    let blob = [SEALED.as_bytes(), &[0, 255]].concat();
    vec![
        row(
            1,
            "a value of each type",
            &[
                ("int", Value::Int(42)),
                ("text", Value::from(sealed("one").as_str())),
                ("float", Value::Float(2.5)),
                ("flag", Value::Bool(true)),
                ("blob", Value::from(blob)),
                ("at", Value::Timestamp(1_764_547_200_000)),
                ("uuid", Value::Uuid([0x5a; 16])),
            ],
        ),
        row(2, "every encrypted column NULL", &[]),
        row(
            3,
            "the edges of each type",
            &[
                ("int", Value::Int(i64::MIN)),
                ("text", Value::from("")),
                ("float", Value::Float(f64::MAX)),
                ("flag", Value::Bool(false)),
                ("blob", Value::from(Vec::<u8>::new())),
                ("at", Value::Timestamp(-1)),
                ("uuid", Value::Uuid([0xff; 16])),
            ],
        ),
        row(4, CLEAR, &[]),
    ]
}

/// Whether `got` is `expected`, column by column: a column that it lacks is `NULL`.
pub(crate) fn same(got: &Row, expected: &Row) -> bool {
    expected
        .iter()
        .all(|(name, value)| got.get(name).unwrap_or(&Value::Null) == value)
}

/// The directory of the scenario `name` of the run, relative to the root of the OPFS.
fn scenario(run: &str, name: &str) -> PathBuf {
    PathBuf::from(format!("harness/crypto-{run}/{name}"))
}

/// Declares the schema and the room `id` of the suite through the Control Plane, each with one of
/// the statuses `expected`.
pub(crate) async fn declare(
    id: &str,
    lifecycle: Json,
    expected: &[u16],
) -> Result<RoomId, JsError> {
    let schema = serde_json::to_value(schema()).map_err(|err| fail(err.to_string()))?;
    let schema = json!({ "schema_id": id, "schema": schema });
    let room = json!({ "room_id": id, "schema_id": id, "lifecycle": lifecycle });
    for (path, body) in [
        ("/harness/admin/schemas", schema),
        ("/harness/admin/rooms", room),
    ] {
        let body = body.to_string();
        let headers = [("content-type", "application/json")];
        let response = fetch("POST", path, &headers, Some(body.as_bytes())).await;
        let response = response.map_err(failed(path))?;
        let status = response.status();
        if !expected.contains(&status) {
            let text = text(&response).await?;
            return Err(fail(format!("{path}: HTTP {status}: {text}")));
        }
    }
    room_id(id)
}

/// The room `name` of the run, with `lifecycle`.
async fn create_room(run: &str, name: &str, lifecycle: Json) -> Result<RoomId, JsError> {
    declare(&format!("c-{run}-{name}"), lifecycle, &[201]).await
}

/// A via of the test server without faults, which records which of the marks the body of each
/// request holds: the path under which the router is.
pub(crate) async fn marked_via(id: &str) -> Result<String, JsError> {
    let config = json!({ "id": id, "faults": [], "marks": [SEALED, CLEAR] });
    harness("/harness/fault", config, 204).await?;
    Ok(format!("/harness/via/{id}"))
}

/// The marks of the body of `request`, as the via recorded them.
pub(crate) fn marks(request: &Json) -> Vec<&str> {
    let marks = request["marks"].as_array().into_iter().flatten();
    marks.filter_map(Json::as_str).collect()
}

/// The requests that the via `id` saw whose body holds [`SEALED`]: none, or the step fails.
pub(crate) fn none_sealed(saw: &Json) -> Result<usize, JsError> {
    let requests = saw["requests"].as_array().into_iter().flatten();
    let requests: Vec<&Json> = requests.collect();
    let sealed: Vec<&&Json> = (requests.iter())
        .filter(|request| marks(request).contains(&SEALED))
        .collect();
    check(sealed.is_empty(), || {
        format!("requests carry the plaintext of an encrypted value: {sealed:?}")
    })?;
    Ok(requests.len())
}

fn object(fields: &[(&str, JsValue)]) -> Object {
    let object = Object::new();
    for (name, value) in fields {
        // Setting a property of a new object does not fail.
        let _ = Reflect::set(&object, &JsValue::from_str(name), value);
    }
    object
}

fn subtle() -> Result<SubtleCrypto, JsError> {
    Ok(scope()?.crypto().map_err(failed("crypto"))?.subtle())
}

async fn settled(
    promise: Result<js_sys::Promise, JsValue>,
    what: &str,
) -> Result<JsValue, JsError> {
    let promise = promise.map_err(failed(what))?;
    JsFuture::from(promise).await.map_err(failed(what))
}

/// A new key, generated in the Worker, never extractable: of the algorithm `algorithm`, with
/// `usages`.
pub(crate) async fn generated(
    algorithm: &[(&str, JsValue)],
    usages: &[&str],
) -> Result<CryptoKey, JsError> {
    let usages: Array = usages
        .iter()
        .map(|usage| JsValue::from_str(usage))
        .collect();
    let generated = subtle()?.generate_key_with_object(&object(algorithm), false, &usages);
    let key: CryptoKey = settled(generated, "generateKey").await?.unchecked_into();
    check(!key.extractable(), || "a key is extractable".to_string())?;
    Ok(key)
}

/// A new key of the engine: of AES-GCM, of 256 bits, to encrypt and decrypt, generated in the
/// Worker and not extractable.
pub(crate) async fn new_key() -> Result<CryptoKey, JsError> {
    let algorithm = [("name", "AES-GCM".into()), ("length", 256.into())];
    generated(&algorithm, &["encrypt", "decrypt"]).await
}

/// `raw` imported in the Worker as a key of the engine, not extractable.
async fn imported(raw: &[u8]) -> Result<CryptoKey, JsError> {
    let usages: Array = ["encrypt", "decrypt"]
        .iter()
        .map(|u| JsValue::from_str(u))
        .collect();
    let algorithm = object(&[("name", "AES-GCM".into())]);
    let raw = Uint8Array::from(raw);
    let imported = subtle()?.import_key_with_object("raw", &raw, &algorithm, false, &usages);
    let key: CryptoKey = settled(imported, "importKey").await?.unchecked_into();
    check(!key.extractable(), || "a key is extractable".to_string())?;
    Ok(key)
}

/// 32 random bytes, from `crypto.getRandomValues`: a key that the step imports.
fn random_key() -> Result<[u8; 32], JsError> {
    let mut bytes = [0; 32];
    let crypto = scope()?.crypto().map_err(failed("crypto"))?;
    let random = crypto.get_random_values_with_u8_array(&mut bytes);
    random.map_err(failed("getRandomValues"))?;
    Ok(bytes)
}

/// The keys that are not keys of the engine, generated in the Worker, with what the error of each
/// says: AES-GCM of 128 bits, AES-CBC and HMAC, and AES-GCM without one of its usages.
async fn refused_keys() -> Result<Vec<(CryptoKey, &'static str)>, JsError> {
    let aes = |name: &str, bits: u32| [("name", JsValue::from(name)), ("length", bits.into())];
    let hmac = [("name", "HMAC".into()), ("hash", "SHA-256".into())];
    Ok(vec![
        (
            generated(&aes("AES-GCM", 128), &["encrypt", "decrypt"]).await?,
            "of 128 bits",
        ),
        (
            generated(&aes("AES-CBC", 256), &["encrypt", "decrypt"]).await?,
            "a key of AES-CBC",
        ),
        (
            generated(&hmac, &["sign", "verify"]).await?,
            "a key of HMAC",
        ),
        (
            generated(&aes("AES-GCM", 256), &["encrypt"]).await?,
            "does not allow",
        ),
        (
            generated(&aes("AES-GCM", 256), &["decrypt"]).await?,
            "does not allow",
        ),
    ])
}

/// An engine with `key` for each of `rooms`.
fn engine_with(rooms: &[&RoomId], key: &CryptoKey) -> Result<Arc<WebCryptoEngine>, JsError> {
    let crypto = Arc::new(WebCryptoEngine::new());
    for room_id in rooms {
        let given = crypto.set_key((*room_id).clone(), key.clone());
        given.map_err(client("set_key"))?;
    }
    Ok(crypto)
}

/// The facade over the engine and the metadata of the OPFS of the scenario `name` of the run, over
/// the transport of the browser to `url`, in `freshness`, with `crypto`.
async fn facade(
    run: &str,
    name: &str,
    url: &str,
    config: ClientConfig,
    crypto: &Arc<WebCryptoEngine>,
) -> Result<ZemdbClient, JsError> {
    let dir = scenario(run, name);
    let metadata = zemdb_client::FileMetadata::new(&dir).wait(true);
    let transport = transport(url, 60_000.0, 2)?;
    let crypto = Some(Arc::clone(crypto) as Arc<dyn CryptoEngine>);
    let tokens = Tokens::default();
    let opened = ZemdbClient::open(config, engine(&dir)?, metadata, transport, tokens, crypto);
    opened.await.map_err(client("ZemdbClient::open"))
}

/// The room `room_id` of `zemdb`, and its table of encrypted columns.
async fn table(
    zemdb: &ZemdbClient,
    room_id: &RoomId,
) -> Result<(RoomHandle, TableHandle), JsError> {
    let room = zemdb.room(room_id.clone()).await.map_err(client("room"))?;
    let table = room.table(TABLE).map_err(client("table"))?;
    Ok((room, table))
}

/// Writes `rows` through `table`; each write ends once the server took it.
async fn insert(table: &TableHandle, rows: &[Row]) -> Result<(), JsError> {
    for row in rows {
        table.insert(row).await.map_err(client("insert"))?;
    }
    Ok(())
}

/// Reads the row `id` through `table`, which has to be `expected`.
async fn reads(table: &TableHandle, id: i64, expected: &Row) -> Result<(), JsError> {
    let got = table.get(&key(id)).await;
    check(matches!(&got, Ok(Some(got)) if same(got, expected)), || {
        format!("the row {id} reads {got:?}, not {expected:?}")
    })
}

/// Reads the row `id` through `table`, which has to be `Decryption`.
async fn undecrypted(table: &TableHandle, id: i64, why: &str) -> Result<(), JsError> {
    let got = table.get(&key(id)).await;
    check(matches!(got, Err(ClientError::Decryption(_))), || {
        format!("the row {id}, {why}, reads {got:?}, not Decryption")
    })
}

fn is_crypto<T: std::fmt::Debug>(got: Result<T, ClientError>, what: &str) -> Result<(), JsError> {
    check(matches!(got, Err(ClientError::Crypto(_))), || {
        format!("{what} gave {got:?}, not Crypto")
    })
}

/// Another client of the rooms, through the core and without a `CryptoEngine`, with its replica
/// in memory: it reads the ciphertexts that the server holds, and writes an encrypted column as
/// a member writes it with the low-level API, which sends it as it is.
struct Raw {
    client: Client,
    storage: MemoryStorageEngine,
    tokens: Tokens,
}

impl Raw {
    async fn new() -> Result<Self, JsError> {
        let (storage, tokens) = (MemoryStorageEngine::new(), Tokens::default());
        let transport = transport("/", 60_000.0, 2)?;
        let config = ClientConfig::new("raw");
        let metadata = MemoryMetadata::default();
        let opened = Client::open(config, storage.clone(), metadata, transport, tokens.clone());
        let client = opened
            .await
            .map_err(client("Client::open of the raw client"))?;
        Ok(Self {
            client,
            storage,
            tokens,
        })
    }

    async fn open(&self, room_id: &RoomId) -> Result<(), JsError> {
        let token = self.tokens.token(&self.client.client_id(), room_id).await;
        let token = token.map_err(|err| fail(err.to_string()))?;
        let opened = self.client.open_room(room_id.clone(), token).await;
        opened.map_err(client("open_room of the raw client"))
    }

    /// The ciphertext that the server holds in the column `column` of the row `id` of `room_id`,
    /// once its replica caught up with it.
    async fn ciphertext(&self, room_id: &RoomId, id: i64, column: u16) -> Result<Vec<u8>, JsError> {
        let synced = self.client.sync(room_id.clone()).await;
        synced.map_err(client("sync of the raw client"))?;
        let pk = PrimaryKey::single(id);
        let row = self.storage.get(room_id, TABLE, &pk).await;
        let row = row.map_err(|err| fail(err.to_string()))?;
        match row.as_ref().and_then(|row| row.get(usize::from(column))) {
            Some(Value::Bytes(ciphertext)) => Ok(ciphertext.to_vec()),
            other => Err(fail(format!(
                "the row {id} holds {other:?}, not a ciphertext"
            ))),
        }
    }

    /// Writes `value` in the column `column` of the row `id` of `room_id`, as it is.
    async fn put(
        &self,
        room_id: &RoomId,
        id: i64,
        column: u16,
        value: Value,
    ) -> Result<(), JsError> {
        let updates = vec![ColumnUpdate::new(column, value)];
        let op = Operation::update(SECRETS, PrimaryKey::single(id), updates, 100);
        let written = self.client.write(room_id.clone(), op).await;
        written.map_err(client("write of the raw client"))
    }

    /// Inserts the row `id` of `room_id` with `values` after its key, as they are.
    async fn insert(&self, room_id: &RoomId, id: i64, values: &[Value]) -> Result<(), JsError> {
        let values = [&[Value::Int(id)], values].concat();
        let op = Operation::insert(
            SECRETS,
            PrimaryKey::single(id),
            CompactRow::new(values),
            100,
        );
        let written = self.client.write(room_id.clone(), op).await;
        written.map_err(client("insert of the raw client"))
    }

    async fn shutdown(self) -> Result<(), JsError> {
        self.client.shutdown().await.map_err(client("shutdown"))
    }
}

/// The next value of `watch`, within [`WATCH_MS`].
async fn next(
    watch: &mut ChangeStream<Option<Row>>,
) -> Result<Result<Option<Row>, ClientError>, JsError> {
    let next = within(WATCH_MS, "the next value of a watch", async {
        Ok(watch.next().await)
    })
    .await?;
    next.ok_or_else(|| fail("the watch ended"))
}

/// What the via `id` saw: no request carries the mark of a plaintext, and of its `commits`
/// commits, all taken, the control, the commit of the mark in the clear, does. How many requests
/// and commits it saw.
pub(crate) async fn sent(id: &str, commits: usize) -> Result<(usize, usize), JsError> {
    let saw = seen(id).await?;
    let requests = none_sealed(&saw)?;
    let committed = of(&saw, "commit");
    let control: Vec<&&Json> = (committed.iter())
        .filter(|commit| marks(commit).contains(&CLEAR))
        .collect();
    let taken = committed.iter().all(|commit| commit["status"] == 200);
    check(
        committed.len() == commits && taken && control.len() == 1,
        || format!("the via saw the commits {committed:?}, not {commits}"),
    )?;
    Ok((requests, committed.len()))
}

/// Each type of value of an encrypted column, `NULL` too, goes through the facade with a key that
/// is not extractable, imported in the Worker: written, taken by the server, and read back, by the
/// client that wrote it and by another one with its own import of the key, which gets it from the
/// server; also through a `watch`, which reads each value it gives with the key that the room has
/// then. No request carries the plaintext: the via sees the mark of the plaintext in no body, and
/// sees the control, a mark in the clear, in the body of its commit.
#[wasm_bindgen]
pub async fn crypto_round_trip(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "crypto_round_trip", round_trip(&run)).await
}

async fn round_trip(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "trip", json!({})).await?;
    let id = format!("crypto-trip-{run}");
    let path = marked_via(&id).await?;
    let raw = random_key()?;
    let writer = engine_with(&[&room_id], &imported(&raw).await?)?;
    let reader = engine_with(&[&room_id], &imported(&raw).await?)?;
    let zemdb = facade(run, "writer", &path, config(Freshness::Periodic), &writer).await?;
    let (room, secrets) = table(&zemdb, &room_id).await?;
    let mut expected = rows();
    insert(&secrets, &expected).await?;
    let changes = Row::new()
        .with("text", Value::from(sealed("two").as_str()))
        .with("int", Value::Null);
    let updated = secrets.update(&key(1), &changes).await;
    updated.map_err(client("update"))?;
    expected[0] = (expected[0].clone())
        .with("text", Value::from(sealed("two").as_str()))
        .with("int", Value::Null);
    let head = room
        .status()
        .await
        .map_err(client("status"))?
        .head_seq
        .get();
    check(head == 5, || {
        format!("the replica is at {head} once its writes were taken, not at 5")
    })?;
    for (id, row) in (1..).zip(&expected) {
        reads(&secrets, id, row).await?;
    }
    let scanned = secrets.scan(&Scan::new()).await.map_err(client("scan"))?;
    let all = scanned.len() == expected.len()
        && scanned
            .iter()
            .zip(&expected)
            .all(|(got, row)| same(got, row));
    check(all, || format!("the scan reads {scanned:?}"))?;
    sent(&id, 5).await?;

    // Another client, with its own import of the key, reads what the server holds.
    let other = facade(run, "reader", &path, config(Freshness::Periodic), &reader).await?;
    let (other_room, other_secrets) = table(&other, &room_id).await?;
    other_room.sync().await.map_err(client("sync"))?;
    for (id, row) in (1..).zip(&expected) {
        reads(&other_secrets, id, row).await?;
    }

    // A watch of the other client reads each value with the key that its room has when it comes.
    let mut watch = other_secrets.watch(&key(1));
    let first = next(&mut watch).await?;
    check(
        matches!(&first, Ok(Some(got)) if same(got, &expected[0])),
        || format!("the first value of the watch is {first:?}"),
    )?;
    let write = |tail: &'static str| {
        let changes = Row::new().with("text", Value::from(sealed(tail).as_str()));
        let secrets = secrets.clone();
        async move {
            let updated = secrets.update(&key(1), &changes).await;
            updated.map_err(client("update"))
        }
    };
    let text_of = |got: &Result<Option<Row>, ClientError>| match got {
        Ok(Some(row)) => row.get("text").cloned(),
        _ => None,
    };
    write("three").await?;
    let got = next(&mut watch).await?;
    check(
        text_of(&got) == Some(Value::from(sealed("three").as_str())),
        || format!("the watch gave {got:?}"),
    )?;
    let given = reader.set_key(room_id.clone(), new_key().await?);
    given.map_err(client("set_key"))?;
    write("four").await?;
    let got = next(&mut watch).await?;
    check(matches!(got, Err(ClientError::Decryption(_))), || {
        format!("with another key, the watch gave {got:?}, not Decryption")
    })?;
    let given = reader.set_key(room_id.clone(), imported(&raw).await?);
    given.map_err(client("set_key"))?;
    write("five").await?;
    let got = next(&mut watch).await?;
    check(
        text_of(&got) == Some(Value::from(sealed("five").as_str())),
        || format!("with the key again, the watch gave {got:?}"),
    )?;
    drop(watch);

    let (requests, commits) = sent(&id, 8).await?;
    other.shutdown().await.map_err(client("shutdown"))?;
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    note(&format!(
        "of {requests} requests through the via ({commits} commits), none carried the mark of a \
         plaintext, and the commit of the mark in the clear did"
    ));
    Ok(())
}

/// A ciphertext of another cell is `Decryption` through the facade: of another row, of another
/// column, and of another room with the same key, which the client without a `CryptoEngine` puts
/// in the cell, as a member may; and one of an unknown version, or shorter than a ciphertext. A
/// scan that does not give the column reads the rest. With another key for the room, what was
/// written with the key before is `Decryption`, and with that key again, what was written with
/// the other.
#[wasm_bindgen]
pub async fn crypto_foreign(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "crypto_foreign", foreign(&run)).await
}

async fn foreign(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "foreign", json!({})).await?;
    let elsewhere = create_room(run, "elsewhere", json!({})).await?;
    let first_key = new_key().await?;
    let crypto = engine_with(&[&room_id, &elsewhere], &first_key)?;
    let zemdb = facade(run, "foreign", "/", config(Freshness::Periodic), &crypto).await?;
    let (room, secrets) = table(&zemdb, &room_id).await?;
    let (other_room, other_secrets) = table(&zemdb, &elsewhere).await?;
    let text = |id: i64, text: &str| row(id, "", &[("text", Value::from(text))]);
    let written: Vec<Row> = (1..=5).map(|id| text(id, &format!("row {id}"))).collect();
    insert(&secrets, &written).await?;
    insert(&other_secrets, &[text(1, "row 1")]).await?;

    let raw = Raw::new().await?;
    raw.open(&room_id).await?;
    raw.open(&elsewhere).await?;
    let ciphertext = raw.ciphertext(&room_id, 1, TEXT).await?;
    let copied = || Value::from(ciphertext.clone());
    raw.put(&room_id, 2, TEXT, copied()).await?;
    // The ciphertext of a cell, in another column of its row, of its type: only the column keeps
    // it from decrypting.
    let column = raw.ciphertext(&room_id, 3, TEXT).await?;
    raw.put(&room_id, 3, NOTE, Value::from(column)).await?;
    raw.put(&elsewhere, 1, TEXT, copied()).await?;
    // The ciphertext of the cell itself, with another version: only the version keeps it from
    // decrypting.
    let mut versioned = raw.ciphertext(&room_id, 4, TEXT).await?;
    versioned[0] = 2;
    raw.put(&room_id, 4, TEXT, Value::from(versioned)).await?;
    raw.put(&room_id, 5, TEXT, Value::from(vec![1_u8, 2, 3]))
        .await?;
    room.sync().await.map_err(client("sync"))?;
    other_room.sync().await.map_err(client("sync"))?;
    reads(&secrets, 1, &written[0]).await?;
    undecrypted(&secrets, 2, "with the ciphertext of another row").await?;
    undecrypted(&secrets, 3, "with that of another column of its row").await?;
    undecrypted(
        &other_secrets,
        1,
        "with that of the same cell of another room",
    )
    .await?;
    undecrypted(&secrets, 4, "with a ciphertext of another version").await?;
    undecrypted(&secrets, 5, "with a ciphertext too short").await?;
    let some = Scan::new().columns(["id", "label", "int"]);
    let rest = secrets.scan(&some).await;
    check(matches!(&rest, Ok(rows) if rows.len() == 5), || {
        format!("a scan without the columns that do not decrypt gave {rest:?}")
    })?;
    let all = secrets.scan(&Scan::new()).await;
    check(matches!(all, Err(ClientError::Decryption(_))), || {
        format!("a scan of every column gave {all:?}")
    })?;

    // Another key for the room, with the client open.
    let given = crypto.set_key(room_id.clone(), new_key().await?);
    given.map_err(client("set_key"))?;
    undecrypted(&secrets, 1, "with another key").await?;
    insert(&secrets, &[text(6, "row 6")]).await?;
    reads(&secrets, 6, &text(6, "row 6")).await?;
    let given = crypto.set_key(room_id.clone(), first_key);
    given.map_err(client("set_key"))?;
    reads(&secrets, 1, &written[0]).await?;
    undecrypted(&secrets, 6, "written with the other key").await?;
    raw.shutdown().await?;
    zemdb.shutdown().await.map_err(client("shutdown"))
}

/// Two encryptions of a value give two ciphertexts, with two nonces: the same value written twice
/// in the same cell, whose additional data are the same, as the server holds them, and through
/// the engine itself.
#[wasm_bindgen]
pub async fn crypto_nonce(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "crypto_nonce", nonce(&run)).await
}

async fn nonce(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "nonce", json!({})).await?;
    let crypto = engine_with(&[&room_id], &new_key().await?)?;
    let zemdb = facade(run, "nonce", "/", config(Freshness::Periodic), &crypto).await?;
    let (_, secrets) = table(&zemdb, &room_id).await?;
    let raw = Raw::new().await?;
    raw.open(&room_id).await?;
    let same = row(1, "", &[("text", Value::from("same"))]);
    insert(&secrets, std::slice::from_ref(&same)).await?;
    let first = raw.ciphertext(&room_id, 1, TEXT).await?;
    let changes = Row::new().with("text", Value::from("same"));
    secrets
        .update(&key(1), &changes)
        .await
        .map_err(client("update"))?;
    let second = raw.ciphertext(&room_id, 1, TEXT).await?;
    reads(&secrets, 1, &same).await?;
    // `Value::String("same")`, in the encoding of the protocol, is 6 bytes.
    let shaped = |sealed: &[u8]| sealed.len() == 1 + 12 + 6 + 16 && sealed[0] == 1;
    check(shaped(&first) && shaped(&second), || {
        format!("the ciphertexts are {first:?} and {second:?}")
    })?;
    check(first != second && first[1..13] != second[1..13], || {
        format!("the value written twice in its cell gave {first:?} and {second:?}")
    })?;
    let aad = b"the additional data of a cell";
    let once = crypto.encrypt(&room_id, aad, b"same").await;
    let twice = crypto.encrypt(&room_id, aad, b"same").await;
    let (once, twice) = match (once, twice) {
        (Ok(once), Ok(twice)) => (once, twice),
        other => return Err(fail(format!("the engine gave {other:?}"))),
    };
    check(once != twice && once[1..13] != twice[1..13], || {
        format!("the engine gave {once:?} and {twice:?}")
    })?;
    for sealed in [&once, &twice] {
        let opened = crypto.decrypt(&room_id, aad, sealed).await;
        check(matches!(&opened, Ok(plain) if plain == b"same"), || {
            format!("a ciphertext of the engine decrypts to {opened:?}")
        })?;
    }
    raw.shutdown().await?;
    zemdb.shutdown().await.map_err(client("shutdown"))
}

/// A room without a key: a write of an encrypted column is `Crypto` and a read of one is
/// `Decryption`, with nothing sent (the via sees no request of the room but the heartbeats of its
/// worker and their acknowledgements, if any, while they are tried, and it saw the client before);
/// a key that is not of AES-GCM of 256 bits, or that does not allow encrypting and decrypting, is
/// `Config` and changes nothing; and a room that gets its key with the client open reads and
/// writes, and one whose key is removed does not.
#[wasm_bindgen]
pub async fn crypto_no_key(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "crypto_no_key", no_key(&run)).await
}

async fn no_key(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "nokey", json!({})).await?;
    let raw = random_key()?;
    let writer = engine_with(&[&room_id], &imported(&raw).await?)?;
    let zemdb = facade(run, "keyed", "/", config(Freshness::Periodic), &writer).await?;
    let (_, secrets) = table(&zemdb, &room_id).await?;
    let first = row(1, "", &[("text", Value::from(sealed("one").as_str()))]);
    insert(&secrets, std::slice::from_ref(&first)).await?;

    // Another client, without a key for the room but with one for another room, in `Manual` and
    // with a heartbeat a minute apart: its worker sends nothing but the heartbeats and their
    // acknowledgements, and one falls in the moment of the step at a chance of a thousandth or so.
    let id = format!("crypto-nokey-{run}");
    let path = marked_via(&id).await?;
    let elsewhere = crate::client::room_id(&format!("c-{run}-elsewhere"))?;
    let keyless = engine_with(&[&elsewhere], &new_key().await?)?;
    let mut manual = config(Freshness::Manual);
    manual.heartbeat_interval = Duration::from_secs(59);
    let other = facade(run, "keyless", &path, manual, &keyless).await?;
    let (other_room, other_secrets) = table(&other, &room_id).await?;
    other_room.sync().await.map_err(client("sync"))?;
    let head = other_room
        .status()
        .await
        .map_err(client("status"))?
        .head_seq
        .get();
    check(head == 1, || {
        format!("the other client is at {head}, not at 1")
    })?;
    // The via saw the client (its registration and its sync): it goes through it.
    let before = seen(&id).await?["requests"].as_array().map_or(0, Vec::len);
    check(before > 0, || {
        "the via saw nothing of the client".to_string()
    })?;
    let second = row(2, "", &[("text", Value::from(sealed("two").as_str()))]);
    is_crypto(
        other_secrets.insert(&second).await,
        "an insert without a key",
    )?;
    let changes = Row::new().with("text", Value::from(sealed("again").as_str()));
    let updated = other_secrets.update(&key(1), &changes).await;
    is_crypto(updated, "an update without a key")?;
    undecrypted(&other_secrets, 1, "without a key").await?;
    let all = other_secrets.scan(&Scan::new()).await;
    check(matches!(all, Err(ClientError::Decryption(_))), || {
        format!("a scan without a key gave {all:?}")
    })?;
    let plain = other_secrets
        .scan(&Scan::new().columns(["id", "label"]))
        .await;
    check(matches!(&plain, Ok(rows) if rows.len() == 1), || {
        format!("a scan of the columns in the clear gave {plain:?}")
    })?;
    let saw = seen(&id).await?;
    let requests = saw["requests"].as_array().map_or(&[][..], Vec::as_slice);
    let after: Vec<&Json> = (requests.iter().skip(before))
        .filter(|request| request["room"] == room_id.as_str())
        .collect();
    let workers = after.iter().all(|request| {
        let endpoint = request["endpoint"].as_str().unwrap_or_default();
        endpoint == "heartbeat" || endpoint == "ack"
    });
    check(workers && of(&saw, "commit").is_empty(), || {
        format!("without a key, the client sent {after:?}")
    })?;

    // The keys that are not keys of the engine change nothing.
    for (refused, why) in refused_keys().await? {
        for crypto in [&keyless, &writer] {
            let given = crypto.set_key(room_id.clone(), refused.clone());
            check(
                matches!(&given, Err(ClientError::Config(message)) if message.contains(why)),
                || format!("a key that is not of the engine gave {given:?}, not Config ({why})"),
            )?;
        }
        is_crypto(
            other_secrets.insert(&second).await,
            "an insert without a key",
        )?;
        reads(&secrets, 1, &first).await?;
    }

    // The key, given with the client open.
    let given = keyless.set_key(room_id.clone(), imported(&raw).await?);
    given.map_err(client("set_key"))?;
    reads(&other_secrets, 1, &first).await?;
    insert(&other_secrets, std::slice::from_ref(&second)).await?;
    let saw = seen(&id).await?;
    let commits = of(&saw, "commit");
    let taken =
        commits.len() == 1 && commits[0]["status"] == 200 && commits[0]["room"] == room_id.as_str();
    check(taken, || {
        format!("with its key, the client sent the commits {commits:?}")
    })?;
    // And removed.
    check(writer.remove_key(&room_id), || {
        "the key was not there".to_string()
    })?;
    let third = row(3, "", &[("text", Value::from("three"))]);
    is_crypto(
        secrets.insert(&third).await,
        "an insert once the key is removed",
    )?;
    undecrypted(&secrets, 1, "once the key is removed").await?;
    let saw = seen(&id).await?;
    none_sealed(&saw)?;
    other.shutdown().await.map_err(client("shutdown"))?;
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    note(&format!(
        "without a key, the client sent {} requests of the room, heartbeats of its worker or their \
         acknowledgements, while it wrote and read",
        after.len()
    ));
    Ok(())
}

/// The snapshot that the client uploads, when the server asks for one, holds the ciphertexts: the
/// via decodes it once its chunks are all there (its envelope, and its body, compressed with
/// Zstd), and finds in it the mark in the clear, the control, and not the mark of the plaintext.
#[wasm_bindgen]
pub async fn crypto_upload(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "crypto_upload", upload(&run)).await
}

async fn upload(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, "upload", json!({ "ram_max_ops": 5 })).await?;
    let id = format!("crypto-upload-{run}");
    let path = marked_via(&id).await?;
    let crypto = engine_with(&[&room_id], &new_key().await?)?;
    let zemdb = facade(run, "upload", &path, config(Freshness::Periodic), &crypto).await?;
    let (room, secrets) = table(&zemdb, &room_id).await?;
    insert(&secrets, &rows()).await?;
    let head = room
        .status()
        .await
        .map_err(client("status"))?
        .head_seq
        .get();
    // Another client writes the room and leaves; once this one acknowledged the head, which prunes
    // the log, a third registers without a cursor and needs a snapshot, which the server asks of
    // this one.
    let needs = json!({ "room_id": room_id.as_str(), "rows": 20, "head": head });
    let needed = harness("/harness/needs", needs, 200).await?;
    let needed: Json = serde_json::from_str(&needed).map_err(|err| fail(err.to_string()))?;
    check(needed["snapshot"].is_null(), || {
        format!("the client that needs a snapshot found one: {needed}")
    })?;
    let uploaded = |saw: &Json| {
        let chunks = of(saw, "snapshot/upload-chunk");
        chunks.into_iter().find_map(|chunk| {
            let snapshot = &chunk["snapshot"];
            (!snapshot.is_null()).then(|| snapshot.clone())
        })
    };
    // The via decodes the snapshot as the last chunk comes, before the server answers it.
    until("the snapshot is uploaded and taken", || async {
        let saw = seen(&id).await?;
        let answered =
            (of(&saw, "snapshot/upload-chunk").iter()).all(|chunk| !chunk["done"].is_null());
        Ok(uploaded(&saw).is_some() && answered)
    })
    .await?;
    let saw = seen(&id).await?;
    let snapshot = uploaded(&saw);
    check(snapshot == Some(json!({ "Ok": [CLEAR] })), || {
        format!("the uploaded snapshot, decoded, holds {snapshot:?}")
    })?;
    let requests = none_sealed(&saw)?;
    let chunks = of(&saw, "snapshot/upload-chunk");
    let staged = chunks.iter().all(|chunk| chunk["status"] == 200);
    check(staged, || format!("the via saw the chunks {chunks:?}"))?;
    zemdb.shutdown().await.map_err(client("shutdown"))?;
    note(&format!(
        "the snapshot uploaded in {} chunks, decoded, holds the mark in the clear and not the \
         one of the plaintext, nor does any of the {requests} requests",
        chunks.len()
    ));
    Ok(())
}

/// The format of a ciphertext, which a native application may write and read with its own
/// `CryptoEngine`: a ciphertext made outside the engine decrypts with its key, imported in the
/// Worker as not extractable, and its additional data, through the engine; written in its cell by
/// the client without a `CryptoEngine`, the facade reads its value; and the ciphertext that the
/// facade writes in that cell decrypts by hand, with the version, the nonce and the additional
/// data that the format says.
#[wasm_bindgen]
pub async fn crypto_fixed(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "crypto_fixed", fixed(&run)).await
}

async fn fixed(run: &str) -> Result<(), JsError> {
    // A room whose id is in the additional data, so the same in each run: the test server is new
    // for each run, and one already there is the same room.
    let room_id = declare(FIXED_ROOM, json!({}), &[201, 409]).await?;
    let fixed_key = imported(&(0..32).collect::<Vec<u8>>()).await?;
    let crypto = engine_with(&[&room_id], &fixed_key)?;
    let (aad, ciphertext) = (hex(FIXED_AAD), hex(FIXED_CIPHERTEXT));
    let opened = crypto.decrypt(&room_id, &aad, &ciphertext).await;
    check(
        matches!(&opened, Ok(plain) if *plain == hex(FIXED_PLAINTEXT)),
        || format!("the fixed ciphertext decrypts to {opened:?}"),
    )?;

    let raw = Raw::new().await?;
    raw.open(&room_id).await?;
    let mut values = vec![Value::Null; SEALED_COLUMNS.len() + 1];
    values[usize::from(TEXT) - 1] = Value::from(ciphertext.clone());
    raw.insert(&room_id, 7, &values).await?;
    let zemdb = facade(run, "fixed", "/", config(Freshness::Periodic), &crypto).await?;
    let (room, secrets) = table(&zemdb, &room_id).await?;
    room.sync().await.map_err(client("sync"))?;
    let expected = row(7, "", &[("text", Value::from(FIXED_VALUE))]).with("label", Value::Null);
    reads(&secrets, 7, &expected).await?;

    let changes = Row::new().with("text", Value::from(FIXED_VALUE));
    secrets
        .update(&key(7), &changes)
        .await
        .map_err(client("update"))?;
    let written = raw.ciphertext(&room_id, 7, TEXT).await?;
    check(
        written.len() == ciphertext.len() && written != ciphertext && written[0] == 1,
        || format!("the facade wrote {written:?} in the cell of the fixed ciphertext"),
    )?;
    let (nonce, sealed) = written[1..].split_at(12);
    let algorithm = object(&[
        ("name", "AES-GCM".into()),
        ("iv", Uint8Array::from(nonce).into()),
        ("additionalData", Uint8Array::from(aad.as_slice()).into()),
        ("tagLength", 128.into()),
    ]);
    let by_hand = subtle()?.decrypt_with_object_and_u8_array(&algorithm, &fixed_key, sealed);
    let by_hand = Uint8Array::new(&settled(by_hand, "decrypt").await?).to_vec();
    check(by_hand == hex(FIXED_PLAINTEXT), || {
        format!("the ciphertext of the facade decrypts by hand to {by_hand:?}")
    })?;
    raw.shutdown().await?;
    zemdb.shutdown().await.map_err(client("shutdown"))
}
