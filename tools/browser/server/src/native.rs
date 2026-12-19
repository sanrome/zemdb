//! The native clients of the harness, `POST /harness/native/...`: each a `ZemdbClient` of
//! `zemdb-client` over a `MemoryStorageEngine`, with tokens of the server, in `Manual`, whose
//! requests go to the router in this process, without the cut of the network: they belong to the
//! test, as those of [`behind`](crate::behind). By its name, in the table `users` of its room:
//! - `open` `{"name", "room_id", "person"}`: opens the client, of `person` (`harness` by default),
//!   and its room, once, and answers `{"client_id"}`: the open of a name that is open is that
//!   client, and 409 with another person or room;
//! - `write` `{"name", "rows": [[id, "name"], ...], "background"}`: inserts each row, one after
//!   another, once the write before is confirmed; in the background (`"background": true`), it
//!   answers at once, and `rows` waits for them;
//! - `rows` `{"name", "head"}`: once its writes in the background ended, syncs until its replica
//!   reaches `head`, within [`ROWS_WAIT`], and answers `{"head", "rows": [[id, "name"], ...]}`;
//! - `close` `{"name"}`: shuts it down.
//!
//! And in any table of its room, as the reference app of the package does (`packages/zemdb/example`),
//! with the values in JSON: `null`, a boolean, an integer, a string, and a `Uuid` as `{"uuid": "..."}`
//! (32 hexadecimal digits, with hyphens or without) when written and as a string with hyphens, in
//! lowercase, when read:
//! - `insert` `{"name", "table", "row"}` and `delete` `{"name", "table", "key"}`: the write, which
//!   answers 409 with `{"error"}`, the error of the client as Rust debugs it, if it fails; it does
//!   not wait for the writes in the background;
//! - `scan` `{"name", "table", "head"}`: once its writes in the background ended, syncs until its
//!   replica reaches `head` (0 by default: a sync), within [`ROWS_WAIT`], and answers
//!   `{"head", "rows": [{...}, ...]}`, every row of the table.
//!
//! A route given a field that it does not take answers 400. The client has no key: a row of a
//! table with an encrypted column is `Crypto` when it writes one, also with the column `NULL`, and
//! when it reads one (500).
//!
//! Each opens its room with an anchor beside it, another client that registers in the room at 0
//! and never syncs, and closes it with it. The server prunes the log, on each `Ack`, down to the
//! lowest cursor of the clients connected (its sealed segments: by default, each of 1000
//! operations, as in `accept_cut`); the first heartbeat of a client goes at a random
//! instant of its interval, and an `Ack` of its head follows it. Without the anchor, a native
//! client alone in its room whose first heartbeat came while it wrote, before a tab registered,
//! would prune the log down to its head: the tab would register behind the log, and wait for a
//! snapshot that the native client, in `Manual`, hears it should upload only at its next
//! heartbeat, a minute later. A tab that registers once the native client wrote has to get its
//! rows from the log, by syncing, as the steps check.

use crate::{text, Harness, AUTH_SECRET};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{Request, Response, StatusCode};
use axum::Router;
use serde::Deserialize;
use serde_json::{json, Map};
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tower::ServiceExt;
use zemdb_client::{
    endpoint, ClientConfig, Freshness, Key, MemoryMetadata, RoomHandle, Row, Scan, TokenError,
    TokenProvider, TransportClient, TransportError, ZemdbClient,
};
use zemdb_core::id::{ClientId, RoomId};
use zemdb_core::{encode_message, ClientMessage, Value};
use zemdb_server::generate_client_token;
use zemdb_storage::MemoryStorageEngine;

/// How long `rows` may sync until the replica reaches the head it asks for.
const ROWS_WAIT: Duration = Duration::from_secs(20);

/// The native clients of the harness, by name.
#[derive(Default)]
pub(crate) struct Natives(Mutex<HashMap<String, Arc<Native>>>);

struct Native {
    client: ZemdbClient,
    room: RoomHandle,
    /// The anchor of its room ([`Natives`]), with the handle of its room, which keeps it open.
    anchor: (ZemdbClient, RoomHandle),
    background: Mutex<Option<JoinHandle<Result<(), String>>>>,
}

/// The transport of a native client: the router of the server, in this process.
#[derive(Clone)]
struct InProcess(Router);

impl fmt::Debug for InProcess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InProcess")
    }
}

#[async_trait]
impl TransportClient for InProcess {
    async fn send(&self, message: &ClientMessage, token: &str) -> Result<Vec<u8>, TransportError> {
        let failed = |err: &dyn fmt::Display| TransportError(err.to_string());
        let body = encode_message(message).map_err(|err| failed(&err))?;
        let request = Request::post(endpoint(message))
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/octet-stream")
            .body(Body::from(body))
            .map_err(|err| failed(&err))?;
        let response = match self.0.clone().oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await;
        Ok(body.map_err(|err| failed(&err))?.to_vec())
    }
}

/// The tokens of a native client, as `/harness/token` gives them.
#[derive(Debug)]
struct Tokens;

#[async_trait]
impl TokenProvider for Tokens {
    async fn token(&self, client_id: &ClientId, room_id: &RoomId) -> Result<String, TokenError> {
        let ttl = Duration::from_secs(300);
        Ok(generate_client_token(client_id, room_id, ttl, AUTH_SECRET))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Asked {
    name: String,
    room_id: Option<String>,
    #[serde(default)]
    rows: Vec<(i64, String)>,
    #[serde(default)]
    background: bool,
    head: Option<u64>,
    person: Option<String>,
    table: Option<String>,
    row: Option<Map<String, serde_json::Value>>,
    key: Option<Map<String, serde_json::Value>>,
}

fn failed(err: impl fmt::Display) -> Response<Body> {
    text(StatusCode::INTERNAL_SERVER_ERROR, err.to_string())
}

impl Natives {
    pub(crate) async fn route(
        &self,
        harness: &Harness,
        route: &str,
        body: &[u8],
    ) -> Response<Body> {
        let asked = match serde_json::from_slice::<Asked>(body) {
            Ok(asked) => asked,
            Err(err) => return text(StatusCode::BAD_REQUEST, err.to_string()),
        };
        if let Some(unused) = unused(route, &asked) {
            let said = format!("native/{route} takes no field {unused}");
            return text(StatusCode::BAD_REQUEST, said);
        }
        if route == "open" {
            return self.open(harness, asked).await;
        }
        let native = self.0.lock().await.get(&asked.name).cloned();
        let Some(native) = native else {
            return text(
                StatusCode::NOT_FOUND,
                format!("no native client {}", asked.name),
            );
        };
        match route {
            "write" if asked.background => {
                let writing = tokio::spawn(write(native.room.clone(), asked.rows));
                *native.background.lock().await = Some(writing);
                text(StatusCode::ACCEPTED, String::new())
            }
            "write" => match write(native.room.clone(), asked.rows).await {
                Ok(()) => text(StatusCode::OK, String::new()),
                Err(err) => failed(err),
            },
            "rows" => native.rows(asked.head.unwrap_or(0)).await,
            "insert" | "delete" | "scan" => native.table(route, asked).await,
            "close" => {
                self.0.lock().await.remove(&asked.name);
                let shut = native.client.shutdown().await;
                match shut.and(native.anchor.0.shutdown().await) {
                    Ok(()) => text(StatusCode::OK, String::new()),
                    Err(err) => failed(err),
                }
            }
            _ => text(StatusCode::NOT_FOUND, format!("no route native/{route}")),
        }
    }

    async fn open(&self, harness: &Harness, asked: Asked) -> Response<Body> {
        let mut natives = self.0.lock().await;
        let room_id = asked.room_id.as_deref().map(RoomId::new);
        let Some(Ok(room_id)) = room_id else {
            return text(StatusCode::BAD_REQUEST, "no valid room_id".to_string());
        };
        let person = asked.person.as_deref().unwrap_or("harness");
        if let Some(open) = natives.get(&asked.name) {
            let id = open.client.client_id();
            if id.owner() != person || open.room.room_id() != &room_id {
                let said = format!("{} is open, of {id} in {}", asked.name, open.room.room_id());
                return text(StatusCode::CONFLICT, said);
            }
            return text(
                StatusCode::OK,
                json!({ "client_id": id.to_string() }).to_string(),
            );
        }
        let mut config = ClientConfig::new(person);
        config.freshness = Freshness::Manual;
        config.heartbeat_interval = Duration::from_secs(59);
        // The anchor registers first, at 0, before the native client can write.
        let anchor = match enter(harness, config.clone(), &room_id).await {
            Ok(anchor) => anchor,
            Err(err) => return failed(err),
        };
        let (client, room) = match enter(harness, config, &room_id).await {
            Ok(entered) => entered,
            Err(err) => {
                drop(anchor.0.shutdown().await);
                return failed(err);
            }
        };
        let background = Mutex::default();
        let said = json!({ "client_id": client.client_id().to_string() }).to_string();
        let native = Native {
            client,
            room,
            anchor,
            background,
        };
        natives.insert(asked.name, Arc::new(native));
        text(StatusCode::OK, said)
    }
}

/// A client of `config` over the router of the harness, and its room `room_id`, open, which
/// registers it, at the head of its replica: 0.
async fn enter(
    harness: &Harness,
    config: ClientConfig,
    room_id: &RoomId,
) -> Result<(ZemdbClient, RoomHandle), zemdb_client::ClientError> {
    let transport = InProcess(harness.router.clone());
    let (storage, metadata) = (MemoryStorageEngine::new(), MemoryMetadata::default());
    let client = ZemdbClient::open(config, storage, metadata, transport, Tokens, None).await?;
    match client.room(room_id.clone()).await {
        Ok(room) => Ok((client, room)),
        Err(err) => {
            drop(client.shutdown().await);
            Err(err)
        }
    }
}

impl Native {
    /// Once its writes in the background ended, syncs until its replica reaches `head`; or the
    /// status and the text of the response that says why not.
    async fn reach(&self, head: u64) -> Result<(), (StatusCode, String)> {
        let internal =
            |err: &dyn fmt::Display| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
        if let Some(writing) = self.background.lock().await.take() {
            match writing.await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => return Err(internal(&format!("a write in the background: {err}"))),
                Err(err) => return Err(internal(&err)),
            }
        }
        let started = Instant::now();
        loop {
            self.room.sync().await.map_err(|err| internal(&err))?;
            let status = self.room.status().await.map_err(|err| internal(&err))?;
            let reached = status.head_seq.get();
            if reached >= head {
                return Ok(());
            }
            if started.elapsed() > ROWS_WAIT {
                let waited = format!("the native client reached the head {reached}, not {head}");
                return Err((StatusCode::GATEWAY_TIMEOUT, waited));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn rows(&self, head: u64) -> Response<Body> {
        if let Err((code, said)) = self.reach(head).await {
            return text(code, said);
        }
        let read = async {
            let head = self.room.status().await?.head_seq.get();
            let rows = self.room.table("users")?.scan(&Scan::new()).await?;
            Ok::<_, zemdb_client::ClientError>((head, rows))
        };
        let (head, rows) = match read.await {
            Ok(read) => read,
            Err(err) => return failed(err),
        };
        let rows: Result<Vec<_>, String> = rows.iter().map(pair).collect();
        match rows {
            Ok(rows) => text(
                StatusCode::OK,
                json!({ "head": head, "rows": rows }).to_string(),
            ),
            Err(err) => failed(err),
        }
    }

    /// `insert`, `delete` or `scan` in the table of `asked`.
    async fn table(&self, route: &str, asked: Asked) -> Response<Body> {
        let Some(name) = asked.table else {
            return text(StatusCode::BAD_REQUEST, "no table".to_string());
        };
        let table = match self.room.table(&name) {
            Ok(table) => table,
            Err(err) => return failed(err),
        };
        let written = match (route, asked.row, asked.key) {
            ("insert", Some(row), None) => match values(row) {
                Ok(values) => table
                    .insert(&values.into_iter().collect::<Row>())
                    .await
                    .map(drop),
                Err(err) => return text(StatusCode::BAD_REQUEST, err),
            },
            ("delete", None, Some(key)) => match values(key) {
                Ok(values) => table.delete(&values.into_iter().collect::<Key>()).await,
                Err(err) => return text(StatusCode::BAD_REQUEST, err),
            },
            ("scan", None, None) => {
                if let Err((code, said)) = self.reach(asked.head.unwrap_or(0)).await {
                    return text(code, said);
                }
                let read = async {
                    let head = self.room.status().await?.head_seq.get();
                    Ok::<_, zemdb_client::ClientError>((head, table.scan(&Scan::new()).await?))
                };
                return match read.await {
                    Ok((head, rows)) => {
                        match rows.iter().map(json_row).collect::<Result<Vec<_>, _>>() {
                            Ok(rows) => text(
                                StatusCode::OK,
                                json!({ "head": head, "rows": rows }).to_string(),
                            ),
                            Err(err) => failed(err),
                        }
                    }
                    Err(err) => failed(err),
                };
            }
            _ => {
                return text(
                    StatusCode::BAD_REQUEST,
                    format!("{route} takes no such fields"),
                )
            }
        };
        match written {
            Ok(()) => text(StatusCode::OK, String::new()),
            Err(err) => text(
                StatusCode::CONFLICT,
                json!({ "error": format!("{err:?}") }).to_string(),
            ),
        }
    }
}

/// A field of `asked` that `route` does not take, if one is there.
fn unused(route: &str, asked: &Asked) -> Option<&'static str> {
    let given = [
        ("room_id", asked.room_id.is_some()),
        ("person", asked.person.is_some()),
        ("rows", !asked.rows.is_empty()),
        ("background", asked.background),
        ("head", asked.head.is_some()),
        ("table", asked.table.is_some()),
        ("row", asked.row.is_some()),
        ("key", asked.key.is_some()),
    ];
    let takes: &[&str] = match route {
        "open" => &["room_id", "person"],
        "write" => &["rows", "background"],
        "rows" => &["head"],
        "insert" => &["table", "row"],
        "delete" => &["table", "key"],
        "scan" => &["table", "head"],
        _ => &[],
    };
    let unused = given
        .into_iter()
        .find(|(field, set)| *set && !takes.contains(field));
    unused.map(|(field, _)| field)
}

/// The values of a row or a key in JSON (the module's doc).
fn values(json: Map<String, serde_json::Value>) -> Result<Vec<(String, Value)>, String> {
    use serde_json::Value as Json;
    json.into_iter()
        .map(|(column, value)| {
            let value = match &value {
                Json::Null => Value::Null,
                Json::Bool(bool) => Value::Bool(*bool),
                Json::Number(number) => match number.as_i64() {
                    Some(int) => Value::Int(int),
                    None => return Err(format!("{column}: {number} is not an integer")),
                },
                Json::String(string) => Value::from(string.as_str()),
                Json::Object(object) => match object.get("uuid").and_then(Json::as_str) {
                    Some(uuid) if object.len() == 1 => Value::Uuid(uuid_bytes(uuid)?),
                    _ => return Err(format!("{column}: {value} is not a Uuid")),
                },
                Json::Array(_) => return Err(format!("{column}: {value} is not a value")),
            };
            Ok((column, value))
        })
        .collect()
}

/// The bytes of a `Uuid` of 32 hexadecimal digits, with hyphens or without.
fn uuid_bytes(uuid: &str) -> Result<[u8; 16], String> {
    // Hyphens only as 8-4-4-4-12, or none.
    let hyphens: Vec<usize> = (uuid.bytes().enumerate())
        .filter(|(_, byte)| *byte == b'-')
        .map(|(at, _)| at)
        .collect();
    if !hyphens.is_empty() && hyphens != [8, 13, 18, 23] {
        return Err(format!("{uuid} is not a Uuid"));
    }
    let digits: Vec<u8> = uuid.bytes().filter(|byte| *byte != b'-').collect();
    let mut bytes = [0; 16];
    let digit = |byte: u8| (byte as char).to_digit(16);
    if digits.len() != 32 {
        return Err(format!("{uuid} is not a Uuid"));
    }
    for (at, pair) in digits.chunks(2).enumerate() {
        match (digit(pair[0]), digit(pair[1])) {
            (Some(high), Some(low)) => bytes[at] = (high * 16 + low) as u8,
            _ => return Err(format!("{uuid} is not a Uuid")),
        }
    }
    Ok(bytes)
}

/// A row in JSON (the module's doc), or what it holds that has no JSON here.
fn json_row(row: &Row) -> Result<Map<String, serde_json::Value>, String> {
    row.iter()
        .map(|(column, value)| {
            let json = match value {
                Value::Null => serde_json::Value::Null,
                Value::Bool(bool) => json!(bool),
                Value::Int(int) => json!(int),
                Value::String(string) => json!(string),
                Value::Uuid(bytes) => {
                    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
                    let parts = [
                        &hex[..8],
                        &hex[8..12],
                        &hex[12..16],
                        &hex[16..20],
                        &hex[20..],
                    ];
                    json!(parts.join("-"))
                }
                other => return Err(format!("{column}: {other:?} has no JSON here")),
            };
            Ok((column.to_string(), json))
        })
        .collect()
}

/// Inserts `rows` in the table `users` of `room`, one after another.
async fn write(room: RoomHandle, rows: Vec<(i64, String)>) -> Result<(), String> {
    let users = room.table("users").map_err(|err| err.to_string())?;
    for (id, name) in rows {
        let row = Row::new()
            .with("id", Value::Int(id))
            .with("name", Value::from(name.as_str()));
        let written = users.insert(&row).await;
        written.map_err(|err| format!("the row {id}: {err}"))?;
    }
    Ok(())
}

/// The id and the name of a row of `users`.
fn pair(row: &Row) -> Result<(i64, String), String> {
    match (row.get("id"), row.get("name")) {
        (Some(Value::Int(id)), Some(Value::String(name))) => Ok((*id, name.to_string())),
        _ => Err(format!("a row of users is {row:?}")),
    }
}

#[cfg(test)]
#[path = "tests/native.rs"]
mod tests;
