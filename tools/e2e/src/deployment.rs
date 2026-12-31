//! The deployment of a test: a server and its proxy, on ports and in a directory of their own.

use crate::process::{command, Process, DEADLINE};
use crate::{board, Archivist, Browser, Device, Link, Result, Setup};
use reqwest::{Certificate, Client, ClientBuilder};
use std::ffi::OsString;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::OnceLock;
use zemdb_client::ClientConfig;
use zemdb_core::Schema;

/// The secret of the client tokens. The server only listens on `127.0.0.1`, for the tests.
pub const AUTH_SECRET: &str = "end-to-end tests of zemdb: client tokens";
/// The secret of the Control Plane.
pub const ADMIN_SECRET: &str = "end-to-end tests of zemdb: control plane";

/// The room of a scenario.
pub const ROOM: &str = "room";
/// The name of its schema in the server.
const SCHEMA: &str = "scenario";

/// The directory of the harness.
pub(crate) const HERE: &str = env!("CARGO_MANIFEST_DIR");

/// The ports of the tests: below those that the systems give to outgoing connections, so that no
/// connection takes the port of a server while it is down.
const PORTS: std::ops::Range<u32> = 20_000..32_000;

/// The binary of `zemdb-server` behind Caddy, with TLS from a CA of its own.
///
/// [`finish`](Self::finish) ends a test that passes. Dropped before, as a test that fails does,
/// it kills both processes, and leaves its directory, with their logs and the data of the server.
#[derive(Debug)]
pub struct Deployment {
    pub server: Process,
    pub caddy: Process,
    /// The settings of the server that the test chose, also when it starts again.
    settings: Vec<(OsString, OsString)>,
    /// That with which the room was created.
    schema: OnceLock<Schema>,
    site: Site,
}

/// The directory and the ports of a deployment, which its processes keep when they start again.
#[derive(Debug)]
struct Site {
    dir: PathBuf,
    server_port: u16,
    /// Where the proxy finds the server: its port, or that of the network between them.
    upstream: u16,
    port: u16,
    /// How many processes started, which number their logs.
    started: AtomicU32,
}

impl Deployment {
    /// Starts a server, with `settings` in its environment, and its proxy, and waits until the
    /// proxy answers. `name` names its directory, `target/e2e/<name>-<pid>-<n>`.
    pub async fn start(name: &str, settings: &[(&str, &str)]) -> Result<Self> {
        let server_port = free_port()?;
        Self::on(name, settings, server_port, server_port).await
    }

    /// As [`start`](Self::start), with a network between the proxy and the server.
    pub async fn start_apart(name: &str, settings: &[(&str, &str)]) -> Result<(Self, Link)> {
        let server_port = free_port()?;
        let link = Link::to(server_port).await?;
        let deployment = Self::on(name, settings, server_port, link.port()).await?;
        Ok((deployment, link))
    }

    async fn on(
        name: &str,
        settings: &[(&str, &str)],
        server_port: u16,
        upstream: u16,
    ) -> Result<Self> {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = format!("target/e2e/{name}-{}-{n}", std::process::id());
        let site = Site {
            dir: Path::new(HERE).join(dir),
            server_port,
            upstream,
            port: free_port()?,
            started: AtomicU32::new(0),
        };
        std::fs::create_dir_all(&site.dir)?;
        let settings: Vec<_> = (settings.iter())
            .map(|(name, value)| (name.into(), value.into()))
            .collect();
        Ok(Self {
            server: site.start_server(&settings).await?,
            caddy: site.start_caddy().await?,
            settings,
            schema: OnceLock::new(),
            site,
        })
    }

    /// The directory with the logs and the data of the server.
    pub fn dir(&self) -> &Path {
        &self.site.dir
    }

    /// The URL of the server for the clients, that of the proxy.
    pub fn url(&self) -> String {
        self.site.url()
    }

    /// The URL of the server itself, without the proxy.
    pub fn server_url(&self) -> String {
        self.site.server_url()
    }

    /// The certificate of the CA of the proxy.
    pub fn ca(&self) -> PathBuf {
        self.site.ca()
    }

    /// A network of its own for a client, to the proxy.
    pub async fn link(&self) -> Result<Link> {
        Link::to(self.site.port).await
    }

    /// The URL of the server for a client behind `link`. It has the same name, so TLS and the
    /// proxy take it as they take [`url`](Self::url).
    pub fn url_through(&self, link: &Link) -> String {
        format!("https://localhost:{}", link.port())
    }

    /// An HTTP client that trusts the CA of the proxy.
    pub fn client(&self) -> Result<Client> {
        self.site.client()
    }

    /// As [`client`](Self::client), for a test to choose the rest, as its version of HTTP.
    pub fn client_builder(&self) -> Result<ClientBuilder> {
        self.site.client_builder()
    }

    /// Starts the server again, once it was killed or stopped, on the same data and port.
    pub async fn start_server(&mut self) -> Result<()> {
        if self.server.running().is_ok() {
            return Err("The server still runs".into());
        }
        self.server = self.site.start_server(&self.settings).await?;
        Ok(())
    }

    /// Starts the proxy again, once it was killed or stopped, with the same CA and port.
    pub async fn start_caddy(&mut self) -> Result<()> {
        if self.caddy.running().is_ok() {
            return Err("The proxy still runs".into());
        }
        self.caddy = self.site.start_caddy().await?;
        Ok(())
    }

    /// Starts `program`, a client, with the URL of the server as its argument, and the secrets of
    /// the server and the CA of the proxy in its environment.
    pub fn client_process(&self, program: &str) -> Result<Process> {
        let mut command = command(program);
        command.arg(self.url()).env("SSL_CERT_FILE", self.site.ca());
        with_secrets(&mut command);
        self.site.process("client", command)
    }

    /// Creates the room [`ROOM`] of the scenarios, with the schema [`board`], and `lifecycle`,
    /// the settings in which it differs from those of the server.
    pub async fn create_room(&self, lifecycle: serde_json::Value) -> Result<()> {
        self.create_room_of(board(), lifecycle).await
    }

    /// As [`create_room`](Self::create_room), with `schema`, each of whose tables has the column
    /// [`MARK`](crate::MARK).
    pub async fn create_room_of(&self, schema: Schema, lifecycle: serde_json::Value) -> Result<()> {
        let register = serde_json::json!({ "schema_id": SCHEMA, "schema": schema });
        self.admin("schemas", Some(register)).await?;
        self.create_another_room(ROOM, lifecycle).await?;
        let created = self.schema.set(schema);
        created.map_err(|_| "The deployment has a room already".into())
    }

    /// Creates the room `id`, with the schema of [`ROOM`], which was created before.
    pub async fn create_another_room(&self, id: &str, lifecycle: serde_json::Value) -> Result<()> {
        let room = serde_json::json!({
            "room_id": id,
            "schema_id": SCHEMA,
            "lifecycle": lifecycle,
        });
        self.admin("rooms", Some(room)).await?;
        Ok(())
    }

    /// The schema of the room: [`board`], unless it was created with another one.
    pub(crate) fn schema(&self) -> Schema {
        self.schema.get().cloned().unwrap_or_else(board)
    }

    /// The last sequence that the server gave in the room.
    pub async fn head(&self) -> Result<u64> {
        self.bound("head_seq").await
    }

    /// The first sequence that the server keeps in the log of the room: past 1, it pruned it.
    pub async fn tail(&self) -> Result<u64> {
        self.bound("tail_seq").await
    }

    async fn bound(&self, name: &str) -> Result<u64> {
        let room = self.admin(&format!("rooms/{ROOM}"), None).await?;
        Ok((room[name].as_u64()).ok_or_else(|| format!("A room without {name}: {room}"))?)
    }

    /// A request to the Control Plane, straight to the server, whatever happens to the proxy: a
    /// post, if it has a `body`. Its response, in JSON.
    async fn admin(
        &self,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> Result<serde_json::Value> {
        let url = format!("{}/admin/{path}", self.site.server_url());
        let client = self.client()?;
        let request = match body {
            Some(body) => client.post(url).body(body.to_string()),
            None => client.get(url),
        };
        let request = request.header("content-type", "application/json");
        let response = request.bearer_auth(ADMIN_SECRET).send().await?;
        let (status, text) = (response.status(), response.text().await?);
        match status.is_success() {
            true => Ok(serde_json::from_str(&text)?),
            false => Err(format!("/admin/{path}: {status}: {text}").into()),
        }
    }

    /// Starts a client of the room, `program`, that reaches the server at `url`: [`url`](
    /// Self::url), or that of a network of its own ([`url_through`](Self::url_through)). `name` is
    /// its own in the deployment, that of its directory and of its writes.
    pub async fn device(
        &self,
        program: &str,
        name: &str,
        url: &str,
        config: ClientConfig,
    ) -> Result<Device> {
        self.open(program, name, url, config, None).await
    }

    /// Starts `browser`, `chromium` or `firefox`.
    pub async fn browser(&self, browser: &str) -> Result<Browser> {
        let n = self.site.started.fetch_add(1, Ordering::Relaxed) + 1;
        Browser::start(browser, &self.site.dir, &format!("{n}-{browser}")).await
    }

    /// As [`device`](Self::device), a client in a tab of `browser`, which shares its replica with
    /// the other tabs of its person there. `program` is `src/bin/tab.rs`. The page is the reference
    /// app, so the room has its schema, with the marks.
    pub async fn tab(
        &self,
        program: &str,
        browser: &Browser,
        name: &str,
        url: &str,
        config: ClientConfig,
    ) -> Result<Device> {
        let socket = Some(browser.socket());
        self.open(program, name, url, config, socket).await
    }

    async fn open(
        &self,
        program: &str,
        name: &str,
        url: &str,
        config: ClientConfig,
        browser: Option<PathBuf>,
    ) -> Result<Device> {
        let setup = Setup {
            url: url.to_string(),
            dir: self.site.dir.join("devices").join(name),
            writes: PathBuf::new(),
            config,
            schema: self.schema(),
            browser,
        };
        let mut device = Device::new(name, program, self.site.ca(), setup);
        device.open().await?;
        Ok(device)
    }

    /// The archivist of the room, straight to the server.
    pub async fn archivist(&self) -> Result<Archivist> {
        Archivist::open(self.site.server_url(), &self.site.dir.join("archivist")).await
    }

    /// Ends a test that passes: stops the proxy and the server, which have to run and to end with
    /// success and without a panic, and deletes the directory.
    pub async fn finish(mut self) -> Result<()> {
        self.caddy.stop().await?;
        self.server.stop().await?;
        std::fs::remove_dir_all(&self.site.dir)?;
        Ok(())
    }
}

impl Site {
    fn url(&self) -> String {
        format!("https://localhost:{}", self.port)
    }

    /// The URL of the server itself, without the proxy.
    fn server_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.server_port)
    }

    /// The certificate of the CA of the proxy, in its directory.
    fn ca(&self) -> PathBuf {
        self.dir.join("caddy/pki/authorities/local/root.crt")
    }

    fn client(&self) -> Result<Client> {
        Ok(self.client_builder()?.build()?)
    }

    fn client_builder(&self) -> Result<ClientBuilder> {
        let ca = Certificate::from_pem(&std::fs::read(self.ca())?)?;
        let client = Client::builder().no_proxy().tls_certs_only([ca]);
        Ok(client.timeout(DEADLINE))
    }

    fn process(&self, name: &str, command: std::process::Command) -> Result<Process> {
        let n = self.started.fetch_add(1, Ordering::Relaxed) + 1;
        Process::start(name, command, self.dir.join(format!("{n}-{name}.log")))
    }

    async fn start_server(&self, settings: &[(OsString, OsString)]) -> Result<Process> {
        let built = Path::new(HERE).join("../../target/debug/zemdb-server");
        let mut command = command(binary("ZEMDB_SERVER_BIN", built));
        with_secrets(&mut command);
        command
            .env("ZEMDB_HOST", "127.0.0.1")
            .env("ZEMDB_PORT", self.server_port.to_string())
            .env("ZEMDB_DATA_DIR", self.dir.join("data"))
            .env("RUST_LOG", "info")
            .envs(settings.iter().map(|(name, value)| (name, value)));
        let mut server = self.process("server", command)?;
        // Its own line, and not that the port answers: another process could have it.
        let line = format!("listening on http://127.0.0.1:{}", self.server_port);
        let log = server.log_path();
        let listens = || {
            let log = std::fs::read_to_string(&log);
            let listens = log.is_ok_and(|log| log.contains(&line));
            async move { listens }
        };
        server.until("it listens", listens).await?;
        Ok(server)
    }

    async fn start_caddy(&self) -> Result<Process> {
        let mut command = command(binary("CADDY_BIN", "caddy".into()));
        command
            .args(["run", "--adapter", "caddyfile", "--config"])
            .arg(Path::new(HERE).join("Caddyfile"))
            // Where it keeps what does not go in its `storage`.
            .env("HOME", &self.dir)
            .env("E2E_CADDY_DIR", self.dir.join("caddy"))
            .env("E2E_PAGE", Path::new(HERE).join("page/dist"))
            .env("E2E_PORT", self.port.to_string())
            .env("E2E_SERVER_PORT", self.upstream.to_string());
        let mut caddy = self.process("caddy", command)?;
        // It listens before it has its certificate, so only an answer over TLS says it is ready.
        let answers = || async {
            match self.client() {
                Ok(client) => client.get(self.url()).send().await.is_ok(),
                Err(_) => false,
            }
        };
        caddy.until("it answers", answers).await?;
        Ok(caddy)
    }
}

/// The binary that the variable `name` gives, or `default`.
fn binary(name: &str, default: PathBuf) -> PathBuf {
    std::env::var_os(name).map_or(default, PathBuf::from)
}

pub(crate) fn with_secrets(command: &mut std::process::Command) {
    command
        .env("ZEMDB_AUTH_SECRET", AUTH_SECRET)
        .env("ZEMDB_ADMIN_SECRET", ADMIN_SECRET);
}

/// A port that nothing listens on, which this process gives once. Two runs of the tests at once
/// start at different ones.
fn free_port() -> Result<u16> {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let ports = PORTS.end - PORTS.start;
    for _ in 0..ports {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = PORTS.start + (std::process::id().wrapping_mul(97).wrapping_add(n)) % ports;
        let port = u16::try_from(port)?;
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return Ok(port);
        }
    }
    Err("No free port for the tests".into())
}
