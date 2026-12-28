//! Paso S1 of Fase 4.7 (DC55): not to be merged.
//!
//! `gen <dir>` writes a local CA (`ca.pem`, `ca.der`) and, for each scenario, a server certificate
//! signed by it whose OCSP responder and CRL distribution point do not answer. The workflow
//! installs the CA in the store of the system, and `run <dir>` opens, for each scenario, requests
//! of the `HttpTransport` of the client against a local TLS server with that certificate,
//! measuring how long each takes, whether its handshake ended, and how late a timer of another
//! task of the same runtime fired meanwhile.

use std::io::Write as _;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rcgen::{
    BasicConstraints, CertificateParams, CrlDistributionPoint, CustomExtension, DnType,
    ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, KeyUsagePurpose, SanType,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use zemdb_client::{HttpTransport, HttpTransportConfig, TransportClient};
use zemdb_core::*;

/// The listener that takes connections and never answers.
const SILENT: &str = "127.0.0.1:47123";
/// TEST-NET-1: nothing answers, and a SYN to it is usually dropped.
const BLACKHOLE: &str = "192.0.2.1";

#[derive(Clone, Copy, PartialEq, Debug)]
enum Revocation {
    /// Neither an OCSP responder nor a CRL.
    None,
    /// Both, on the silent local listener.
    SilentBoth,
    /// Both, on the black hole.
    BlackholeBoth,
    /// Only the OCSP responder, on the black hole.
    BlackholeOcsp,
    /// Only the CRL, on the black hole.
    BlackholeCrl,
}

#[derive(Clone, Copy, Debug)]
struct Scenario {
    revocation: Revocation,
    tls12: bool,
    connect_timeout_secs: u64,
    multi_thread: bool,
}

impl Scenario {
    fn name(&self) -> String {
        format!(
            "{:?}-{}-ct{}-{}",
            self.revocation,
            if self.tls12 { "tls12" } else { "tls13" },
            self.connect_timeout_secs,
            if self.multi_thread { "mt" } else { "st" }
        )
        .to_lowercase()
    }
}

fn scenarios() -> Vec<Scenario> {
    let base = |revocation| Scenario {
        revocation,
        tls12: false,
        connect_timeout_secs: 10,
        multi_thread: false,
    };
    let mut all = vec![
        base(Revocation::None),
        base(Revocation::SilentBoth),
        base(Revocation::BlackholeBoth),
        base(Revocation::BlackholeOcsp),
        base(Revocation::BlackholeCrl),
    ];
    for revocation in [Revocation::SilentBoth, Revocation::BlackholeBoth] {
        all.push(Scenario {
            tls12: true,
            ..base(revocation)
        });
        all.push(Scenario {
            connect_timeout_secs: 2,
            ..base(revocation)
        });
        all.push(Scenario {
            multi_thread: true,
            ..base(revocation)
        });
    }
    all
}

fn der_len(len: usize) -> Vec<u8> {
    if len < 128 {
        vec![len as u8]
    } else if len < 256 {
        vec![0x81, len as u8]
    } else {
        vec![0x82, (len >> 8) as u8, len as u8]
    }
}

fn der(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend(der_len(content.len()));
    out.extend_from_slice(content);
    out
}

/// The authority information access extension with one OCSP responder.
fn ocsp_extension(url: &str) -> CustomExtension {
    let method = [0x06, 0x08, 0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x30, 0x01];
    let mut description = method.to_vec();
    description.extend(der(0x86, url.as_bytes()));
    let content = der(0x30, &der(0x30, &description));
    CustomExtension::from_oid_content(&[1, 3, 6, 1, 5, 5, 7, 1, 1], content)
}

fn generate(dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();
    let ca_key = KeyPair::generate().unwrap();
    let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca.distinguished_name
        .push(DnType::CommonName, "zemdb spike 4.7 S1 CA");
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca.not_before = rcgen::date_time_ymd(2026, 12, 1);
    ca.not_after = rcgen::date_time_ymd(2027, 12, 1);
    let ca_cert = ca.self_signed(&ca_key).unwrap();
    std::fs::write(dir.join("ca.pem"), ca_cert.pem()).unwrap();
    std::fs::write(dir.join("ca.der"), ca_cert.der()).unwrap();
    let issuer = Issuer::new(ca, ca_key);
    for scenario in scenarios() {
        let name = scenario.name();
        let key = KeyPair::generate().unwrap();
        let mut leaf = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        leaf.subject_alt_names
            .push(SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        leaf.distinguished_name.push(DnType::CommonName, "localhost");
        leaf.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        leaf.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        leaf.not_before = rcgen::date_time_ymd(2026, 12, 1);
        leaf.not_after = rcgen::date_time_ymd(2027, 2, 15);
        let (ocsp, crl) = match scenario.revocation {
            Revocation::None => (None, None),
            Revocation::SilentBoth => (Some(SILENT), Some(SILENT)),
            Revocation::BlackholeBoth => (Some(BLACKHOLE), Some(BLACKHOLE)),
            Revocation::BlackholeOcsp => (Some(BLACKHOLE), None),
            Revocation::BlackholeCrl => (None, Some(BLACKHOLE)),
        };
        if let Some(host) = ocsp {
            leaf.custom_extensions
                .push(ocsp_extension(&format!("http://{host}/ocsp/{name}")));
        }
        if let Some(host) = crl {
            leaf.crl_distribution_points = vec![CrlDistributionPoint {
                uris: vec![format!("http://{host}/crl/{name}.crl")],
            }];
        }
        let cert = leaf.signed_by(&key, &issuer).unwrap();
        std::fs::write(dir.join(format!("{name}.der")), cert.der()).unwrap();
        std::fs::write(dir.join(format!("{name}.key")), key.serialize_der()).unwrap();
    }
    println!("generated {} scenarios in {}", scenarios().len(), dir.display());
}

/// Takes connections and never answers them.
async fn silent() {
    let listener = tokio::net::TcpListener::bind(SILENT).await.unwrap();
    let mut held = Vec::new();
    loop {
        let (socket, _) = listener.accept().await.unwrap();
        held.push(socket);
    }
}

/// A TLS server for one scenario, on a port of its own, that answers every request with an empty
/// `200`. Counts the handshakes that ended.
async fn serve(dir: PathBuf, scenario: Scenario, handshakes: Arc<AtomicUsize>) -> SocketAddr {
    let name = scenario.name();
    let cert = std::fs::read(dir.join(format!("{name}.der"))).unwrap();
    let key = std::fs::read(dir.join(format!("{name}.key"))).unwrap();
    let versions: &[&rustls::SupportedProtocolVersion] = if scenario.tls12 {
        &[&rustls::version::TLS12]
    } else {
        &[&rustls::version::TLS13]
    };
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.into()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(key).into(),
        )
        .unwrap();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let acceptor = acceptor.clone();
            let handshakes = Arc::clone(&handshakes);
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(socket).await else {
                    return;
                };
                handshakes.fetch_add(1, Ordering::SeqCst);
                let mut buf = Vec::new();
                let mut chunk = [0; 4096];
                loop {
                    let Ok(n) = tls.read(&mut chunk).await else { return };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    // Answers once the head of a request arrived, with its body or not.
                    while let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&buf[..end]).to_lowercase();
                        let length = head
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:"))
                            .and_then(|v| v.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        if buf.len() < end + 4 + length {
                            break;
                        }
                        buf.drain(..end + 4 + length);
                        let reply = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
                        if tls.write_all(reply.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    addr
}

fn message() -> ClientMessage {
    ClientMessage::Heartbeat {
        correlation_id: CorrelationId::new(1),
        room_id: RoomId::new("room-a").unwrap(),
        client_id: ClientId::new("ana#phone").unwrap(),
    }
}

/// One request: how long it took, its result, how many handshakes ended meanwhile, and the
/// largest lateness of a 50 ms timer of another task.
async fn request(
    transport: &HttpTransport,
    handshakes: &AtomicUsize,
    late: &AtomicU64,
) -> String {
    let before = handshakes.load(Ordering::SeqCst);
    late.store(0, Ordering::SeqCst);
    let started = Instant::now();
    let sent = tokio::time::timeout(Duration::from_secs(90), transport.send(&message(), "t")).await;
    let elapsed = started.elapsed();
    let result = match sent {
        Err(_) => "outer-timeout-90s".to_string(),
        Ok(Ok(_)) => "ok".to_string(),
        Ok(Err(e)) => format!("{e}").replace('\n', " "),
    };
    let result: String = result.chars().take(400).collect();
    format!(
        "ms={} hs={} late_ms={} res={}",
        elapsed.as_millis(),
        handshakes.load(Ordering::SeqCst) - before,
        late.load(Ordering::SeqCst),
        result
    )
}

async fn measure(scenario: Scenario, addr: SocketAddr, handshakes: Arc<AtomicUsize>) -> Vec<String> {
    let late = Arc::new(AtomicU64::new(0));
    let ticker = {
        let late = Arc::clone(&late);
        tokio::spawn(async move {
            loop {
                let started = Instant::now();
                tokio::time::sleep(Duration::from_millis(50)).await;
                let over = started.elapsed().saturating_sub(Duration::from_millis(50));
                late.fetch_max(over.as_millis() as u64, Ordering::SeqCst);
            }
        })
    };
    let config = || {
        let mut config = HttpTransportConfig::new(format!("https://127.0.0.1:{}", addr.port()));
        config.connect_timeout = Duration::from_secs(scenario.connect_timeout_secs);
        config.idle_timeout = Duration::from_secs(30);
        config
    };
    let mut lines = Vec::new();
    for i in 0..3 {
        let transport = HttpTransport::new(config()).unwrap();
        // Lets the timer of the ticker that spanned the building of the transport fire first.
        tokio::time::sleep(Duration::from_millis(150)).await;
        let line = request(&transport, &handshakes, &late).await;
        lines.push(format!("new#{i} {line}"));
    }
    let transport = HttpTransport::new(config()).unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    for i in 0..3 {
        let line = request(&transport, &handshakes, &late).await;
        lines.push(format!("same#{i} {line}"));
    }
    ticker.abort();
    lines
}

fn run(dir: &Path, only: Option<&str>) {
    // The servers, on a runtime and a thread of their own, so a blocked client does not block them.
    let servers = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    servers.spawn(silent());
    for scenario in scenarios() {
        let name = scenario.name();
        if only.is_some_and(|o| !name.contains(o)) {
            continue;
        }
        let handshakes = Arc::new(AtomicUsize::new(0));
        let addr = servers.block_on(serve(dir.to_path_buf(), scenario, Arc::clone(&handshakes)));
        let client = if scenario.multi_thread {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
        } else {
            tokio::runtime::Builder::new_current_thread().enable_all().build()
        }
        .unwrap();
        let started = Instant::now();
        let lines = client.block_on(measure(scenario, addr, handshakes));
        for line in lines {
            println!("S1 {name} {line}");
        }
        println!("S1 {name} total_s={}", started.elapsed().as_secs());
        std::io::stdout().flush().unwrap();
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("gen") => generate(Path::new(&args[2])),
        Some("run") => run(Path::new(&args[2]), args.get(3).map(String::as_str)),
        _ => panic!("usage: gen <dir> | run <dir> [filter]"),
    }
}
