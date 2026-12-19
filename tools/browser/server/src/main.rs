//! The test server of the browser harness (`tools/browser/README.md`).
//!
//! One origin on `127.0.0.1`, over HTTP/1.1, that serves:
//! - the router of `zemdb-server` over a temporary data directory, built as the simulation
//!   builds it, on its own paths (`/rooms/...` and `/admin/...`);
//! - the files of the page, from the directory given with `--www`;
//! - the routes of the harness, under `/harness/`, all `POST`:
//!   - `/harness/admin/...`: the Control Plane request `/admin/...`, with the admin secret;
//!   - `/harness/token`: a client token for `{"client_id", "room_id"}`, valid for `ttl_secs`
//!     (300 by default);
//!   - `/harness/network`: `{"up": false}` cuts the network between the page and the router,
//!     and `{"up": true}` restores it;
//!   - `/harness/snapshot`: the snapshot of a room of a native `DiskStorageEngine` (compressed
//!     with `zstd`) whose rows are `{"rows": n}` rows of the schema of the snapshots
//!     ([`snapshot_schema`]);
//!   - `/harness/snapshot/check?head=<n>`: applies the snapshot of the body, made in the browser,
//!     to a native `MemoryStorageEngine` at the head `n`, and answers `{same} of {rows}`: how many
//!     of its rows are the rows `1..=n` of the schema of the snapshots as the browser wrote them,
//!     and how many rows it holds;
//!   - `/harness/behind`: a room behind the log, with a snapshot in the relay, and
//!     `/harness/stage`, which stages one later; `/harness/needs`, a room in which the server asks
//!     a client of the page to upload a snapshot ([`behind`]);
//!   - `/harness/fault` and `/harness/fault/check`: the faults of a via, and what it saw ([`via`]);
//!   - `/harness/cookie`: sets a cookie of the origin (`zemdb-harness=1`), which a request without
//!     credentials does not carry;
//!   - `/harness/native/...`: native clients of the server itself, `ZemdbClient`s of
//!     `zemdb-client` ([`native`]);
//!   - `/harness/barrier`, where steps in several pages wait for each other, and `/harness/disk`,
//!     which marks the files of the data directory hold ([`meeting`]);
//!   - `/harness/log`: for `{"room_id"}`, the oldest sequence that the log of the room retains,
//!     its head, and the sequence of the snapshot that the relay serves for it (`null` without
//!     one), as `{"tail", "head", "snapshot"}`.
//! - the vias, `/harness/via/{id}/...`, of any method: the router under that path, with the faults
//!   of the via, and nothing with the network cut ([`via`]).
//!
//! It prints `listening on http://127.0.0.1:<port>/` once it accepts connections. It stops when
//! its standard input closes (the runner that started it ends) or on Ctrl+C: it closes the
//! connections, shuts every room down and deletes its data directory. It exits with an error if
//! a connection panicked: a panic of the router, which would otherwise reach the page only as a
//! closed connection.

use axum::body::Body;
use axum::http::header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE, SET_COOKIE};
use axum::http::{HeaderValue, Method, Request, Response, StatusCode, Uri};
use axum::Router;
use bytes::Bytes;
use futures::StreamExt;
use http_body::{Frame, SizeHint};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinError, JoinSet};
use tower::ServiceExt;
use tracing_subscriber::EnvFilter;
use zemdb_core::id::{ClientId, RoomId};
use zemdb_core::{
    CompactRow, DataType, Operation, PrimaryKey, Schema, SequenceNumber, SequencedOperation,
    TableSchema, Value,
};
use zemdb_server::{
    build_router, generate_client_token, AppState, IoThreads, RoomManager, SchemaRegistry,
    ServerConfig, SnapshotRelay,
};
use zemdb_storage::{
    DiskStorageEngine, DiskStorageOptions, MemoryStorageEngine, ScanOptions, StorageEngine,
};

mod behind;
mod meeting;
mod native;
mod via;

/// The secret of the client tokens. The server only listens on `127.0.0.1`, for the tests.
const AUTH_SECRET: &str = "zemdb browser harness: client tokens";
/// The admin secret, which only this server sends, to its own router.
const ADMIN_SECRET: &str = "zemdb browser harness: control plane";
/// Time the connections get, once the server stops, to finish their request in progress.
const GRACE: Duration = Duration::from_secs(5);
/// The largest body of a request to `/harness/token` or `/harness/network`.
const MAX_HARNESS_BODY: usize = 64 * 1024;
/// Validity of a client token when the request does not give one.
const DEFAULT_TOKEN_TTL_SECS: u64 = 300;
/// The largest body of a request to `/harness/snapshot/check`, a snapshot of the browser.
const MAX_SNAPSHOT_BODY: usize = 4 * 1024 * 1024;
/// The most rows of a snapshot of `/harness/snapshot`.
const MAX_SNAPSHOT_ROWS: u64 = 100_000;

fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse()?;
    let dir = tempfile::tempdir()?;
    let config = ServerConfig {
        data_dir: dir.path().join("data"),
        auth_secret: AUTH_SECRET.to_string(),
        admin_secret: ADMIN_SECRET.to_string(),
        ..ServerConfig::default()
    };
    config.validate_secrets()?;
    let runtime = IoThreads::runtime_builder(config.io_threads).build()?;
    let served = runtime.block_on(serve(config, args));
    // Dropping the runtime waits for the blocking work still in flight, every file operation
    // included, so the directory is deleted once nothing writes to it.
    drop(runtime);
    dir.close()?;
    served
}

/// The command line: `--www <dir> [--port <port>]`. Port 0, the default, is a free port.
struct Args {
    www: PathBuf,
    port: u16,
}

impl Args {
    fn parse() -> Result<Self, String> {
        let usage = "usage: zemdb-browser-server --www <dir> [--port <port>]";
        let mut www = None;
        let mut port = 0;
        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--www" => www = Some(PathBuf::from(args.next().ok_or(usage)?)),
                "--port" => {
                    port = args
                        .next()
                        .and_then(|port| port.parse().ok())
                        .ok_or(usage)?;
                }
                _ => return Err(format!("unknown argument {arg}; {usage}")),
            }
        }
        Ok(Self {
            www: www.ok_or(usage)?,
            port,
        })
    }
}

async fn serve(config: ServerConfig, args: Args) -> Result<(), Box<dyn Error>> {
    let data_dir = config.data_dir.clone();
    let state = state(config)?;
    let listener = TcpListener::bind(("127.0.0.1", args.port)).await?;
    let (network, _) = watch::channel(true);
    let harness = Arc::new(Harness {
        router: build_router(state.clone()),
        www: args.www,
        network,
        vias: via::Vias::new(state.shutdown.clone()),
        data_dir,
        natives: native::Natives::default(),
        barriers: meeting::Barriers::default(),
        state: state.clone(),
    });
    println!("listening on http://{}/", listener.local_addr()?);

    let stop = stop_signal();
    tokio::pin!(stop);
    let mut connections = JoinSet::new();
    let mut panics = 0;
    loop {
        tokio::select! {
            () = &mut stop => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    connections.spawn(serve_connection(stream, Arc::clone(&harness), state.clone()));
                }
                Err(err) => {
                    // Out of file descriptors, say: let some connections end first.
                    eprintln!("accepting a connection failed: {err}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
            Some(joined) = connections.join_next(), if !connections.is_empty() => {
                panics += panicked(&joined);
            }
        }
    }
    drop(listener);
    // Ends the event streams, and every connection once its request in progress ends.
    state.shutdown.trigger();
    let drained = tokio::time::timeout(GRACE, async {
        while let Some(joined) = connections.join_next().await {
            panics += panicked(&joined);
        }
    })
    .await;
    if drained.is_err() {
        connections.shutdown().await;
    }
    state.room_manager.shutdown_all().await;
    if panics > 0 {
        return Err(format!("{panics} connections panicked").into());
    }
    Ok(())
}

/// 1 if the task of a connection panicked, 0 if not.
fn panicked(joined: &Result<(), JoinError>) -> usize {
    usize::from(joined.as_ref().is_err_and(JoinError::is_panic))
}

/// The pieces of a server with `config`, as the simulation builds them
/// (`crates/client/tests/common/mod.rs`).
fn state(config: ServerConfig) -> Result<AppState, Box<dyn Error>> {
    let config = Arc::new(config);
    let registry = Arc::new(SchemaRegistry::new(config.data_dir.join("schemas"))?);
    let relay = Arc::new(SnapshotRelay::new(
        config.data_dir.join("snapshots"),
        Duration::from_secs(config.snapshot_ttl_secs),
        config.max_snapshot_bytes,
        Duration::from_secs(config.snapshot_upload_max_secs),
    )?);
    let manager = Arc::new(RoomManager::new(
        Arc::clone(&config),
        Arc::clone(&registry),
        Arc::clone(&relay),
        IoThreads::new(config.io_threads),
    ));
    Ok(AppState::new(config, registry, manager, relay))
}

/// Resolves when the standard input closes, or on Ctrl+C.
async fn stop_signal() {
    let (closed, stdin_closed) = oneshot::channel::<()>();
    // A thread of its own, not Tokio's `stdin`: a blocking read that never ends would keep the
    // runtime from shutting down.
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink());
        let _ = closed.send(());
    });
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        _ = stdin_closed => {}
        () = ctrl_c => {}
    }
}

/// Serves one connection until it closes; once the server stops, until its request in
/// progress ends.
async fn serve_connection(stream: TcpStream, harness: Arc<Harness>, state: AppState) {
    let service = service_fn(move |request: Request<Incoming>| {
        let harness = Arc::clone(&harness);
        async move { harness.handle(request.map(Body::new)).await }
    });
    let connection = http1::Builder::new().serve_connection(TokioIo::new(stream), service);
    tokio::pin!(connection);
    tokio::select! {
        _ = connection.as_mut() => return,
        () = state.shutdown.wait() => {}
    }
    connection.as_mut().graceful_shutdown();
    // A connection that ends with an error (the page went away, or the network was cut) is
    // not the server's failure.
    let _ = connection.as_mut().await;
}

/// The error with which the harness closes a connection without an answer, or cuts a
/// response in progress: the page sees a network error.
#[derive(Debug)]
struct Cut;

impl fmt::Display for Cut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the harness cut the network")
    }
}

impl Error for Cut {}

struct Harness {
    router: Router,
    www: PathBuf,
    /// Whether the network between the page and the router is up.
    network: watch::Sender<bool>,
    vias: via::Vias,
    /// The data directory of the server.
    data_dir: PathBuf,
    natives: native::Natives,
    barriers: meeting::Barriers,
    /// The state of the router, for what the operator of the server sees (`/harness/log`).
    state: AppState,
}

impl Harness {
    async fn handle(&self, request: Request<Body>) -> Result<Response<Body>, Cut> {
        let path = request.uri().path().to_owned();
        if let Some(route) = path.strip_prefix("/harness/via/") {
            return self.vias.request(self, route, request).await;
        }
        if let Some(route) = path.strip_prefix("/harness/") {
            return Ok(self.harness_route(route, request).await);
        }
        if path.starts_with("/rooms/") || path == "/admin" || path.starts_with("/admin/") {
            return self.router_request(request).await;
        }
        Ok(self.file(request.method(), &path).await)
    }

    async fn harness_route(&self, route: &str, request: Request<Body>) -> Response<Body> {
        if request.method() != Method::POST {
            return status(StatusCode::METHOD_NOT_ALLOWED);
        }
        if let Some(admin) = route.strip_prefix("admin/") {
            return self.control_plane(admin, request).await;
        }
        let limit = match route {
            "snapshot/check" => MAX_SNAPSHOT_BODY,
            _ => MAX_HARNESS_BODY,
        };
        let query = request.uri().query().unwrap_or_default().to_owned();
        let Ok(body) = axum::body::to_bytes(request.into_body(), limit).await else {
            return text(StatusCode::BAD_REQUEST, "the body could not be read".into());
        };
        match route {
            "token" => token(&body),
            "network" => self.set_network(&body),
            "snapshot" => native_snapshot(&body).await,
            "snapshot/check" => check_snapshot(&query, body).await,
            "behind" => behind::behind(self, &body).await,
            "stage" => behind::stage_later(self, &body).await,
            "needs" => behind::needs(self, &body).await,
            "fault" => self.vias.configure(&body),
            "fault/check" => self.vias.check(&body),
            "cookie" => cookie(),
            "barrier" => self.barriers.arrive(&body).await,
            "disk" => meeting::disk(self, &body).await,
            "log" => self.log(&body).await,
            native if native.starts_with("native/") => {
                let route = native.trim_start_matches("native/");
                self.natives.route(self, route, &body).await
            }
            _ => status(StatusCode::NOT_FOUND),
        }
    }

    /// The bounds of the log of a room, and the snapshot of the relay, as the operator sees them.
    async fn log(&self, body: &[u8]) -> Response<Body> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Log {
            room_id: String,
        }
        let room_id = serde_json::from_slice::<Log>(body)
            .map_err(|err| err.to_string())
            .and_then(|log| RoomId::new(&log.room_id).map_err(|err| err.to_string()));
        let room_id = match room_id {
            Ok(room_id) => room_id,
            Err(err) => return text(StatusCode::BAD_REQUEST, err),
        };
        let bounds = match self.state.room_manager.log_bounds(&room_id).await {
            Ok(bounds) => bounds,
            Err(err) => return text(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
        };
        let relay = &self.state.snapshot_relay;
        let snapshot = relay.active_snapshot_seq(&room_id).map(|seq| seq.get());
        let said = serde_json::json!({
            "tail": bounds.tail_seq.get(),
            "head": bounds.head_seq.get(),
            "snapshot": snapshot,
        });
        text(StatusCode::OK, said.to_string())
    }

    /// The Control Plane request `/admin/{path}`, with the admin secret. The network switch
    /// does not apply: the Control Plane belongs to the test, not to the client.
    async fn control_plane(&self, path: &str, request: Request<Body>) -> Response<Body> {
        let (mut parts, body) = request.into_parts();
        let query = parts
            .uri
            .query()
            .map(|q| format!("?{q}"))
            .unwrap_or_default();
        let Ok(uri) = Uri::try_from(format!("/admin/{path}{query}")) else {
            return status(StatusCode::BAD_REQUEST);
        };
        parts.uri = uri;
        let Ok(bearer) = HeaderValue::from_str(&format!("Bearer {ADMIN_SECRET}")) else {
            return status(StatusCode::INTERNAL_SERVER_ERROR);
        };
        parts.headers.insert(AUTHORIZATION, bearer);
        let request = Request::from_parts(parts, body);
        match self.router.clone().oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        }
    }

    fn set_network(&self, body: &[u8]) -> Response<Body> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Network {
            up: bool,
        }
        match serde_json::from_slice::<Network>(body) {
            Ok(network) => {
                self.network.send_replace(network.up);
                status(StatusCode::NO_CONTENT)
            }
            Err(err) => text(StatusCode::BAD_REQUEST, err.to_string()),
        }
    }

    /// A request to the router. With the network down, its connection closes without an
    /// answer; if the network goes down before its response ends, the response is cut.
    async fn router_request(&self, request: Request<Body>) -> Result<Response<Body>, Cut> {
        let mut network = self.network.subscribe();
        if !*network.borrow_and_update() {
            return Err(Cut);
        }
        let response = tokio::select! {
            response = self.router.clone().oneshot(request) => match response {
                Ok(response) => response,
                Err(never) => match never {},
            },
            () = went_down(network.clone()) => return Err(Cut),
        };
        Ok(response.map(|body| {
            Body::new(CutWhenDown {
                body,
                down: Box::pin(went_down(network)),
            })
        }))
    }

    /// The file `path` of the page directory ([`page_file`]).
    async fn file(&self, method: &Method, path: &str) -> Response<Body> {
        if method != Method::GET && method != Method::HEAD {
            return status(StatusCode::METHOD_NOT_ALLOWED);
        }
        let Some(relative) = page_file(path) else {
            return status(StatusCode::NOT_FOUND);
        };
        let Ok(contents) = tokio::fs::read(self.www.join(relative)).await else {
            return status(StatusCode::NOT_FOUND);
        };
        let content_type = match Path::new(relative).extension().and_then(|e| e.to_str()) {
            Some("html") => "text/html; charset=utf-8",
            Some("js" | "mjs") => "text/javascript; charset=utf-8",
            Some("wasm") => "application/wasm",
            Some("json") => "application/json",
            _ => "application/octet-stream",
        };
        let mut response = Response::new(Body::from(contents));
        let headers = response.headers_mut();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
        // Each load of the page gets the files of the last build: without a validator, `no-cache`
        // fetches the page again each time, and unlike `no-store` it leaves it a place in the
        // bfcache (a page with `no-store` whose scripts received a response with `no-store`, as
        // those of the router, has none in Chromium).
        let cache = match content_type {
            "text/html; charset=utf-8" => "no-cache",
            _ => "no-store",
        };
        headers.insert(CACHE_CONTROL, HeaderValue::from_static(cache));
        response
    }
}

/// The file of the page directory that the path of a request names, relative to the directory:
/// `index.html` for `/`. A path with an empty, `.` or `..` segment, a backslash or a colon (a
/// drive, on Windows) names none, so no path leaves the directory.
fn page_file(path: &str) -> Option<&str> {
    let relative = match path.strip_prefix('/')? {
        "" => "index.html",
        relative => relative,
    };
    let unsafe_segment = |segment: &str| {
        segment.is_empty()
            || segment == "."
            || segment == ".."
            || segment.contains('\\')
            || segment.contains(':')
    };
    if relative.split('/').any(unsafe_segment) {
        return None;
    }
    Some(relative)
}

/// A client token for the `client_id` and `room_id` of the request.
fn token(body: &[u8]) -> Response<Body> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct TokenRequest {
        client_id: String,
        room_id: String,
        ttl_secs: Option<u64>,
    }
    let request = match serde_json::from_slice::<TokenRequest>(body) {
        Ok(request) => request,
        Err(err) => return text(StatusCode::BAD_REQUEST, err.to_string()),
    };
    let ids = ClientId::new(request.client_id)
        .and_then(|client_id| RoomId::new(request.room_id).map(|room_id| (client_id, room_id)));
    let (client_id, room_id) = match ids {
        Ok(ids) => ids,
        Err(err) => return text(StatusCode::BAD_REQUEST, err.to_string()),
    };
    let ttl = Duration::from_secs(request.ttl_secs.unwrap_or(DEFAULT_TOKEN_TTL_SECS));
    text(
        StatusCode::OK,
        generate_client_token(&client_id, &room_id, ttl, AUTH_SECRET),
    )
}

/// The schema of the snapshots of the harness, the one of the steps of the suite `engine`
/// (`steps/src/engine.rs`): a table `users` (id 0) with an integer key `id` and a string `name`.
fn snapshot_schema() -> Schema {
    let users = TableSchema::builder("users")
        .table_id(0)
        .primary_key("id", DataType::Int)
        .column("name", DataType::String);
    Schema::builder().table(users).build()
}

/// The row of the key `key` in the snapshots of the harness: "user {key}".
fn snapshot_values(key: u64) -> CompactRow {
    CompactRow::new(vec![
        Value::Int(key as i64),
        Value::String(format!("user {key}").into()),
    ])
}

/// The insert of the row of the key `key`.
fn snapshot_op(key: u64) -> Operation {
    Operation::insert(0, PrimaryKey::single(key as i64), snapshot_values(key), 100)
}

/// The insert of the row of the key `key`, at the sequence `key`.
fn snapshot_row(key: u64) -> SequencedOperation {
    SequencedOperation::new(key, snapshot_op(key))
}

/// The snapshot of a room of a native disk engine with the rows `1..=rows`, compressed with `zstd`
/// at the default level of the engine.
async fn snapshot_of(rows: u64) -> Result<Vec<u8>, Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let engine = DiskStorageEngine::new(DiskStorageOptions::new(dir.path()))?;
    let room = RoomId::new("harness-snapshot")?;
    engine.open_room(&room, snapshot_schema()).await?;
    for key in 1..=rows {
        engine.apply_batch(&room, vec![snapshot_row(key)]).await?;
    }
    let snapshot = engine.create_snapshot(&room).await?;
    engine.close_room(&room).await?;
    Ok(snapshot)
}

/// Sets a cookie of the origin, which the requests that carry credentials carry from then on.
fn cookie() -> Response<Body> {
    let mut response = status(StatusCode::NO_CONTENT);
    response.headers_mut().insert(
        SET_COOKIE,
        HeaderValue::from_static("zemdb-harness=1; Path=/; SameSite=Strict"),
    );
    response
}

/// The snapshot of a room of a native disk engine with the rows of `{"rows": n}`, compressed
/// with `zstd` at the default level of the engine.
async fn native_snapshot(body: &[u8]) -> Response<Body> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SnapshotRequest {
        rows: u64,
    }
    let rows = match serde_json::from_slice::<SnapshotRequest>(body) {
        Ok(request) if request.rows <= MAX_SNAPSHOT_ROWS => request.rows,
        Ok(_) => return text(StatusCode::BAD_REQUEST, "too many rows".into()),
        Err(err) => return text(StatusCode::BAD_REQUEST, err.to_string()),
    };
    match snapshot_of(rows).await {
        Ok(snapshot) => {
            let mut response = Response::new(Body::from(snapshot));
            response.headers_mut().insert(
                CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            );
            response
        }
        Err(err) => text(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

/// Applies `snapshot`, made in the browser, to a native memory engine at the head of `query`
/// (`head=<n>`), and answers `{same} of {rows}`: how many of the rows it holds are those of the
/// keys `1..=n`, each as [`snapshot_values`] makes it, and how many it holds. Its only table is
/// `users`: the engine refuses a snapshot with a table that the schema does not have.
async fn check_snapshot(query: &str, snapshot: Bytes) -> Response<Body> {
    let Some(head) = query
        .strip_prefix("head=")
        .and_then(|head| head.parse::<u64>().ok())
    else {
        return text(StatusCode::BAD_REQUEST, "the query is head=<n>".into());
    };
    let checked = async {
        let engine = MemoryStorageEngine::new();
        let room = RoomId::new("harness-check")?;
        let schema = snapshot_schema();
        engine.open_room(&room, schema.clone()).await?;
        engine
            .apply_snapshot(&room, schema, snapshot, SequenceNumber::from(head))
            .await?;
        // The rows come in key order: the n-th has to be the row of the key n.
        let (mut same, mut rows) = (0u64, 0u64);
        let mut scan = engine.scan(&room, "users", ScanOptions::new()).await?;
        while let Some(found) = scan.next().await {
            let (pk, row) = found?;
            rows += 1;
            let expected = (1..=head)
                .contains(&rows)
                .then(|| (PrimaryKey::single(rows as i64), snapshot_values(rows)));
            if expected == Some((pk, row)) {
                same += 1;
            }
        }
        Ok::<_, Box<dyn Error>>(format!("{same} of {rows}"))
    };
    match checked.await {
        Ok(counted) => text(StatusCode::OK, counted),
        Err(err) => text(StatusCode::UNPROCESSABLE_ENTITY, err.to_string()),
    }
}

/// Resolves once the network is down.
async fn went_down(mut network: watch::Receiver<bool>) {
    // The sender lives in the harness, which outlives every request.
    if network.wait_for(|up| !*up).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// A response body that fails, closing its connection, once the network goes down.
struct CutWhenDown {
    body: Body,
    down: Pin<Box<dyn Future<Output = ()> + Send>>,
}

impl http_body::Body for CutWhenDown {
    type Data = Bytes;
    type Error = Box<dyn Error + Send + Sync>;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        if this.down.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Some(Err(Box::new(Cut))));
        }
        Pin::new(&mut this.body).poll_frame(cx).map_err(Into::into)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

fn status(code: StatusCode) -> Response<Body> {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = code;
    response
}

fn text(code: StatusCode, body: String) -> Response<Body> {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = code;
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

#[cfg(test)]
#[path = "tests/main.rs"]
mod tests;
