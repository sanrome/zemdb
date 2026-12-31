//! The ways to the server, and who sends it bytes through them: requests of the HTTP client, and
//! raw HTTP/1.1, which may lie about its lengths.

use reqwest::{Client, Method, RequestBuilder, Response, Url};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::rustls::pki_types::{pem::PemObject, CertificateDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;
use zemdb_client::endpoint;
use zemdb_core::{
    decode_message, encode_message, ClientId, ClientMessage, CompactRow, CorrelationId, ErrorCode,
    MutationId, Operation, PrimaryKey, RoomId, SequenceNumber, ServerMessage, Value,
};
use zemdb_e2e::{Deployment, AUTH_SECRET};
use zemdb_server::generate_client_token;

/// A connection for raw bytes.
pub trait Socket: AsyncRead + AsyncWrite + Send + Unpin {}

impl<S: AsyncRead + AsyncWrite + Send + Unpin> Socket for S {}

/// A way to the server: a version of HTTP, straight to it or through the proxy.
pub struct Wire {
    pub name: &'static str,
    pub http2: bool,
    pub proxied: bool,
    url: String,
    /// The server itself, past the proxy.
    server: Url,
    http: Client,
    tls: TlsConnector,
}

impl Wire {
    pub fn all(deployment: &Deployment) -> [Self; 4] {
        let mut roots = RootCertStore::empty();
        let ca = CertificateDer::from_pem_file(deployment.ca()).unwrap();
        roots.add(ca).unwrap();
        let tls = ClientConfig::builder().with_root_certificates(roots);
        let tls = TlsConnector::from(Arc::new(tls.with_no_client_auth()));
        let wire = |name, http2, proxied| {
            let http = deployment.client_builder().unwrap();
            let http = match http2 {
                true => http.http2_prior_knowledge(),
                false => http.http1_only(),
            };
            let url = match proxied {
                true => deployment.url(),
                false => deployment.server_url(),
            };
            Self {
                name,
                http2,
                proxied,
                url,
                server: deployment.server_url().parse().unwrap(),
                http: http.build().unwrap(),
                tls: tls.clone(),
            }
        };
        [
            wire("HTTP/1.1, straight", false, false),
            wire("HTTP/2, straight", true, false),
            wire("HTTP/1.1, through the proxy", false, true),
            wire("HTTP/2, through the proxy", true, true),
        ]
    }

    pub fn request(&self, method: Method, path: &str, token: Option<&str>) -> RequestBuilder {
        let request = self.http.request(method, format!("{}{path}", self.url));
        match token {
            Some(token) => request.bearer_auth(token),
            None => request,
        }
    }

    pub fn post(&self, path: &str, token: &str) -> RequestBuilder {
        self.request(Method::POST, path, Some(token))
    }

    /// The answer to `message` of `member`, on its route.
    pub async fn ask(&self, member: &Member, message: &ClientMessage) -> Reply {
        let request = self.post(&endpoint(message), &member.token);
        let request = request.body(encode_message(message).unwrap());
        let response = self.send(|| request.try_clone().unwrap()).await;
        Reply::of(response.unwrap()).await.unwrap()
    }

    /// The response of the server to `request`, which gives the same one each time.
    ///
    /// The server answers a request that it refuses by its headers without waiting for its body,
    /// and closes the connection without saying so. The proxy then answers 502 to it, or to the
    /// next one that it sends there, of whoever it is. So a 502 of the proxy says nothing of the
    /// server, and the same request goes straight to it: its response is the one to judge, and a
    /// server that breaks with it has none.
    pub async fn send(&self, request: impl Fn() -> RequestBuilder) -> reqwest::Result<Response> {
        let response = request().send().await?;
        let of_proxy = response.status() == 502 && response.content_length() == Some(0);
        if !(self.proxied && of_proxy) {
            return Ok(response);
        }
        let mut straight = request().build()?;
        let url = straight.url_mut();
        let (path, query) = (url.path().to_string(), url.query().map(str::to_string));
        *url = self.server.clone();
        url.set_path(&path);
        url.set_query(query.as_deref());
        self.http.execute(straight).await
    }

    /// Whether `response`, of [`send`](Self::send), came this way, and not straight after a 502.
    pub fn brought(&self, response: &Response) -> bool {
        !self.proxied || response.url().port() != self.server.port()
    }

    /// A connection of its own, for raw bytes.
    pub async fn connect(&self) -> Box<dyn Socket> {
        let port: u16 = self.url.rsplit_once(':').unwrap().1.parse().unwrap();
        let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream.set_nodelay(true).unwrap();
        if !self.proxied {
            return Box::new(stream);
        }
        let name = ServerName::try_from("localhost").unwrap();
        Box::new(self.tls.connect(name, stream).await.unwrap())
    }
}

/// An answer.
#[derive(Debug)]
pub struct Reply {
    pub status: u16,
    pub body: Vec<u8>,
}

impl Reply {
    pub async fn to(request: RequestBuilder) -> reqwest::Result<Self> {
        Self::of(request.send().await?).await
    }

    pub async fn of(response: Response) -> reqwest::Result<Self> {
        let status = response.status().as_u16();
        let body = response.bytes().await?.to_vec();
        Ok(Self { status, body })
    }

    /// The answer that comes from `socket`, or none, if it closes without a whole one.
    pub async fn from(socket: &mut (dyn AsyncRead + Send + Unpin)) -> Option<Self> {
        let (status, len, mut body) = Self::begins(socket).await?;
        while body.len() < len {
            if !matches!(socket.read_buf(&mut body).await, Ok(1..)) {
                return None;
            }
        }
        body.truncate(len);
        Some(Self { status, body })
    }

    /// The status of the answer that comes from `socket`, in HTTP/1.1, the length of its body, and
    /// what came of it with them: the rest is not read.
    pub async fn begins(
        socket: &mut (dyn AsyncRead + Send + Unpin),
    ) -> Option<(u16, usize, Vec<u8>)> {
        let mut received = Vec::new();
        let end = loop {
            let end = received.windows(4).position(|end| end == b"\r\n\r\n");
            if let Some(end) = end {
                break end;
            }
            if !matches!(socket.read_buf(&mut received).await, Ok(1..)) {
                return None;
            }
        };
        let body = received.split_off(end + 4);
        let head = String::from_utf8(received).unwrap().to_lowercase();
        let status = head.split(' ').nth(1).unwrap().parse().unwrap();
        let len = head
            .lines()
            .find_map(|l| l.strip_prefix("content-length: "));
        let len = len.map_or(0, |len| len.parse().unwrap());
        Some((status, len, body))
    }

    /// Its frame. Every answer of the routes of a room is one.
    pub fn message(&self) -> Option<ServerMessage> {
        decode_message(&self.body).ok()
    }

    /// Whether it is an error frame of `status` and `code`.
    pub fn is_error(&self, status: u16, code: ErrorCode) -> bool {
        let message = self.message();
        self.status == status
            && matches!(message, Some(ServerMessage::Error { code: its, .. }) if its == code)
    }
}

/// A client of a room, by its frames alone.
pub struct Member {
    pub room: RoomId,
    pub client: ClientId,
    pub token: String,
}

impl Member {
    pub fn new(room: &str, client: &str) -> Self {
        let (room, client) = (RoomId::new(room).unwrap(), ClientId::new(client).unwrap());
        let token = generate_client_token(&client, &room, Duration::from_secs(600), AUTH_SECRET);
        Self {
            room,
            client,
            token,
        }
    }

    pub fn path(&self, route: &str) -> String {
        format!("/rooms/{}/{route}", self.room)
    }

    pub fn register(&self) -> ClientMessage {
        ClientMessage::RegisterClient {
            correlation_id: CorrelationId::new(1),
            room_id: self.room.clone(),
            client_id: self.client.clone(),
            auth_token: self.token.clone(),
            current_seq: None,
            known_incarnation: None,
        }
    }

    pub fn heartbeat(&self) -> ClientMessage {
        ClientMessage::Heartbeat {
            correlation_id: CorrelationId::new(2),
            room_id: self.room.clone(),
            client_id: self.client.clone(),
        }
    }

    pub fn sync(&self, from_seq: SequenceNumber) -> ClientMessage {
        ClientMessage::Sync {
            correlation_id: CorrelationId::new(3),
            room_id: self.room.clone(),
            client_id: self.client.clone(),
            from_seq,
            max_batch_size: 1000,
        }
    }

    /// The commit of `op`, as its mutation `n`.
    pub fn commit(&self, n: u128, op: Operation) -> ClientMessage {
        ClientMessage::Commit {
            correlation_id: CorrelationId::new(4),
            room_id: self.room.clone(),
            client_id: self.client.clone(),
            mutation_id: MutationId::from_u128(n),
            last_ack_seq: SequenceNumber::new(0),
            op,
        }
    }

    /// Joins the room, and gives its incarnation.
    pub async fn join(&self, wire: &Wire) -> u128 {
        let reply = wire.ask(self, &self.register()).await;
        match reply.message() {
            Some(ServerMessage::Registered {
                room_incarnation, ..
            }) => room_incarnation,
            other => panic!("{}: {other:?}", reply.status),
        }
    }

    /// The head of the room.
    pub async fn head(&self, wire: &Wire) -> SequenceNumber {
        let reply = wire.ask(self, &self.heartbeat()).await;
        match reply.message() {
            Some(ServerMessage::HeartbeatAck {
                current_head_seq, ..
            }) => current_head_seq,
            other => panic!("{}: {other:?}", reply.status),
        }
    }
}

/// The insert of a team with a name of `len` bytes, in the schema of the scenarios.
pub fn team_of(id: i64, len: usize) -> Operation {
    let row = [
        Value::from(id),
        Value::from("n".repeat(len).as_str()),
        Value::from("mark"),
    ];
    Operation::insert(0, PrimaryKey::single(id), CompactRow::new(row.to_vec()), 1)
}
