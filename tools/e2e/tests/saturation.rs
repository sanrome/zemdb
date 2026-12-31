//! The deployment at its limits: a client far behind the log, a log that a small quota prunes under
//! writers that do not stop, and more event streams and connections than the server takes. What the
//! limits refuse or hold back ends well once the load goes, and the ending agrees with the log.
//!
//! The long versions (`#[ignore]`) run the same scenarios with random sizes, from seeds that they
//! print (`common::seeds`).

mod common;

use common::{config, device, seeds, team, until, CLIENT};
use futures::stream::{self, StreamExt};
use std::ops::{AsyncFn, RangeInclusive};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use zemdb_client::{endpoint, ClientConfig, ClientError, Freshness, Row, WorkerStatus};
use zemdb_core::{
    decode_message, encode_message, ClientId, ClientMessage, CorrelationId, ErrorCode, RoomId,
    SequenceNumber, ServerMessage,
};
use zemdb_e2e::{ending, Archivist, Deployment, Device, Link, Rng, AUTH_SECRET, ROOM};
use zemdb_server::generate_client_token;

/// The most operations of a page of the log.
const PAGE: usize = 1000;

/// It only cuts a test that hangs.
const LONG: Duration = Duration::from_secs(60);

/// A member of the room that speaks the protocol by hand, through the proxy, on a connection of
/// its own: what the server answers it is seen as it is.
struct Member {
    http: reqwest::Client,
    url: String,
    id: ClientId,
    token: String,
}

impl Member {
    fn new(deployment: &Deployment, name: &str) -> Self {
        let id = ClientId::new(format!("{name}#raw")).unwrap();
        let room = RoomId::new(ROOM).unwrap();
        let hour = Duration::from_secs(3600);
        Self {
            http: deployment.client().unwrap(),
            url: deployment.url(),
            token: generate_client_token(&id, &room, hour, AUTH_SECRET),
            id,
        }
    }

    async fn ask(&self, message: ClientMessage) -> ServerMessage {
        let request = self
            .http
            .post(format!("{}{}", self.url, endpoint(&message)));
        let request = request.bearer_auth(&self.token);
        let reply = request.body(encode_message(&message).unwrap()).send().await;
        decode_message(&reply.unwrap().bytes().await.unwrap()).unwrap()
    }

    /// Registers as a new client: the first sequence of the log, and the snapshot there is.
    async fn register(&self) -> (u64, Option<u64>) {
        let reply = self.ask(ClientMessage::RegisterClient {
            correlation_id: CorrelationId::new(1),
            room_id: RoomId::new(ROOM).unwrap(),
            client_id: self.id.clone(),
            auth_token: self.token.clone(),
            current_seq: None,
            known_incarnation: None,
        });
        match reply.await {
            ServerMessage::Registered {
                tail_seq,
                active_snapshot_seq,
                ..
            } => (tail_seq.get(), active_snapshot_seq.map(|seq| seq.get())),
            other => panic!("Not registered: {other:?}"),
        }
    }

    /// What follows `from` in the log.
    async fn page(&self, from: u64) -> ServerMessage {
        self.ask(ClientMessage::Sync {
            correlation_id: CorrelationId::new(2),
            room_id: RoomId::new(ROOM).unwrap(),
            client_id: self.id.clone(),
            from_seq: SequenceNumber::new(from),
            max_batch_size: u32::MAX,
        })
        .await
    }

    /// Reads the log from its beginning, page by page, until one is the last: each goes on where
    /// the one before ended, without a hole or a repetition, and all but the last are full. Gives
    /// how many there were, and the last sequence.
    async fn reads_the_log(&self) -> (usize, u64) {
        let (mut pages, mut at) = (0, 0);
        loop {
            let reply = self.page(at).await;
            let ServerMessage::SyncBatch {
                ops,
                has_more,
                head_seq,
                ..
            } = reply
            else {
                panic!("Not a page after {at}: {reply:?}");
            };
            pages += 1;
            for (seq, op) in (at + 1..).zip(&ops) {
                assert_eq!(op.seq.get(), seq, "in the page {pages}");
            }
            at += ops.len() as u64;
            assert_eq!(has_more, at < head_seq.get(), "the page {pages}");
            if !has_more {
                return (pages, at);
            }
            assert_eq!(ops.len(), PAGE, "the page {pages}");
        }
    }

    /// Asks for the event stream of the room.
    async fn events(&self) -> reqwest::Response {
        let request = self.http.get(format!("{}/rooms/{ROOM}/events", self.url));
        request.bearer_auth(&self.token).send().await.unwrap()
    }

    /// The event stream, unless there is no place for it, which the server says.
    async fn opens(&self) -> Option<reqwest::Response> {
        let response = self.events().await;
        if response.status() == 200 {
            return Some(response);
        }
        assert_eq!(response.status(), 429);
        let refused = decode_message(&response.bytes().await.unwrap()).unwrap();
        let limited = matches!(
            refused,
            ServerMessage::Error {
                code: ErrorCode::RateLimited,
                ..
            }
        );
        assert!(limited, "{refused:?}");
        None
    }
}

/// A player of the client number `n`: many writes over few rows, but for one in 50, whose row no
/// other write touches, so that a replica that lost it shows it at the end.
fn player(n: i64, write: i64) -> Row {
    let id = match write % 50 {
        0 => n * 1_000_000 + write,
        _ => n * 1000 + write % 100,
    };
    Row::new().with("id", id)
}

/// Writes from `device` each `row` of `table`, by its number, `at_once` in flight, while `goes`
/// says so of the next. Each has to be confirmed. Gives how many they were.
async fn writes(
    device: &Device,
    table: &str,
    at_once: usize,
    row: impl Fn(i64) -> Row,
    goes: impl Fn(i64) -> bool,
) -> i64 {
    let numbers = (0..).take_while(|write| goes(*write));
    let ends = numbers.map(|write| device.insert(table, row(write)));
    let mut ends = stream::iter(ends).buffer_unordered(at_once);
    let mut confirmed = 0;
    while let Some(end) = ends.next().await {
        end.unwrap().unwrap();
        confirmed += 1;
    }
    confirmed
}

/// A client that follows the room by its event stream.
async fn live(deployment: &Deployment, name: &str) -> Device {
    let config = ClientConfig {
        freshness: Freshness::Live,
        ..config(name)
    };
    let url = deployment.url();
    let device = deployment.device(CLIENT, name, &url, config);
    device.await.unwrap()
}

async fn worker(device: &Device) -> WorkerStatus {
    device.status().await.unwrap().worker.unwrap()
}

/// The replica of `device` is at the end of the log as it was, by itself, and the log still
/// goes on.
async fn catches_up(deployment: &Deployment, device: &Device) {
    let head = deployment.head().await.unwrap();
    device.reaches(head).await.unwrap();
    until("the log goes on", async || {
        deployment.head().await.unwrap() > head
    })
    .await;
}

/// A client with a network of its own.
async fn apart(deployment: &Deployment, name: &str, config: ClientConfig) -> (Device, Link) {
    let link = deployment.link().await.unwrap();
    let url = deployment.url_through(&link);
    let device = deployment.device(CLIENT, name, &url, config).await;
    (device.unwrap(), link)
}

/// Verifies the ending, and stops it all.
async fn ends_well(deployment: Deployment, archivist: Archivist, devices: Vec<Device>) {
    let ending = ending(&deployment, &archivist, &devices).await.unwrap();
    ending.verify().unwrap();
    for device in devices {
        device.stop().await.unwrap();
    }
    archivist.stop().await.unwrap();
    deployment.finish().await.unwrap();
}

/// A client comes back `behind` operations behind, and a single sync brings them all, by pages,
/// while the others write.
async fn a_client_far_behind(behind: i64, at_once: usize) {
    let deployment = Deployment::start("far-behind", &[]).await.unwrap();
    deployment.create_room(serde_json::json!({})).await.unwrap();
    let archivist = deployment.archivist().await.unwrap();
    let ana = device(&deployment, "ana", "ana").await;
    let beto = device(&deployment, "beto", "beto").await;
    // With hardly a heartbeat: the sync that follows one would hide one that stops before the end.
    let seldom = ClientConfig {
        heartbeat_interval: Duration::from_secs(55),
        ..config("caro")
    };
    let (caro, link) = apart(&deployment, "caro", seldom).await;
    let first = caro.insert("players", player(3, 0));
    first.await.unwrap().unwrap();
    link.cut();
    let half = |write| write < behind / 2;
    let (by_ana, by_beto) = tokio::join!(
        writes(&ana, "players", at_once, |write| player(1, write), half),
        writes(&beto, "players", at_once, |write| player(2, write), half),
    );
    assert_eq!(by_ana + by_beto, behind / 2 * 2);
    // Nothing that she needs is pruned, although the others have it, and nobody made a snapshot.
    let raw = Member::new(&deployment, "raw");
    assert_eq!(raw.register().await, (1, None));
    assert_eq!(caro.status().await.unwrap().head_seq.get(), 1);
    let stop = AtomicBool::new(false);
    let goes = |_| !stop.load(Ordering::Relaxed);
    let comes_back = async {
        link.heal();
        let head = deployment.head().await.unwrap();
        let (read, synced) = tokio::join!(raw.reads_the_log(), caro.sync());
        synced.unwrap().unwrap();
        assert!(caro.status().await.unwrap().head_seq.get() >= head);
        until("the log goes on", async || {
            deployment.head().await.unwrap() > head
        })
        .await;
        stop.store(true, Ordering::Relaxed);
        read
    };
    let ((pages, last), ..) = tokio::join!(
        comes_back,
        writes(&ana, "players", 4, |write| player(1, behind + write), goes),
        writes(&beto, "players", 4, |write| player(2, behind + write), goes),
    );
    assert!(last > behind as u64 && pages > behind as usize / PAGE);
    // Once she has it, nobody holds it, and it goes.
    caro.sync().await.unwrap().unwrap();
    until("the log is pruned", async || {
        deployment.tail().await.unwrap() > 1
    })
    .await;
    ends_well(deployment, archivist, vec![ana, beto, caro]).await;
}

/// `rounds` times, the quota prunes what a client without a network needs, under writers that do
/// not stop, and it goes on from the snapshot of another member.
async fn a_client_behind_the_quota(rounds: usize, value: usize, at_once: usize) {
    let deployment = Deployment::start("quota", &[]).await.unwrap();
    let lifecycle = serde_json::json!({ "max_room_disk_bytes": 6 << 20, "ram_max_ops": 200 });
    deployment.create_room(lifecycle).await.unwrap();
    let archivist = deployment.archivist().await.unwrap();
    let ana = device(&deployment, "ana", "ana").await;
    let beto = device(&deployment, "beto", "beto").await;
    let (caro, link) = apart(&deployment, "caro", config("caro")).await;
    let raw = Member::new(&deployment, "raw");
    let stop = AtomicBool::new(false);
    let goes = |_| !stop.load(Ordering::Relaxed);
    let named = |n: i64, write: i64| {
        let name = format!("{n} {write} {}", "x".repeat(value));
        team(n * 1000 + write % 100, &name)
    };
    let falls_behind = async {
        for _ in 0..rounds {
            catches_up(&deployment, &caro).await;
            link.cut();
            // The server looks at the quota every half a minute, and the first times the log may
            // still fit in it.
            let pruned = async {
                while deployment.tail().await.unwrap()
                    <= caro.status().await.unwrap().head_seq.get() + 1
                {
                    sleep(Duration::from_millis(50)).await;
                }
            };
            let pruned = timeout(3 * LONG, pruned).await;
            pruned.expect("the log is not pruned past her after a long time");
            let had = caro.status().await.unwrap().head_seq.get();
            link.heal();
            catches_up(&deployment, &caro).await;
            // Nobody gets what she missed from the log, and there is a snapshot past it.
            let (_, snapshot) = raw.register().await;
            assert!(snapshot > Some(had), "{snapshot:?} after {had}");
            let refused = raw.page(had).await;
            let behind = matches!(
                refused,
                ServerMessage::Error {
                    code: ErrorCode::BehindCompaction,
                    ..
                }
            );
            assert!(behind, "{refused:?}");
        }
        stop.store(true, Ordering::Relaxed);
    };
    tokio::join!(
        falls_behind,
        writes(&ana, "teams", at_once, |write| named(1, write), goes),
        writes(&beto, "teams", at_once, |write| named(2, write), goes),
    );
    ends_well(deployment, archivist, vec![ana, beto, caro]).await;
}

/// `rounds` times, others have every one of the `places` for event streams: those of `clients`
/// clients, no more than the places, are refused, and they keep up without them; once the others
/// go, they open.
async fn more_streams_than_places(rounds: usize, places: usize, clients: usize) {
    let max = places.to_string();
    let settings = [("ZEMDB_MAX_SSE_STREAMS", max.as_str())];
    let deployment = Deployment::start("streams", &settings).await.unwrap();
    deployment.create_room(serde_json::json!({})).await.unwrap();
    let archivist = deployment.archivist().await.unwrap();
    let raw: Vec<_> = (0..=places)
        .map(|n| Member::new(&deployment, &format!("raw-{n}")))
        .collect();
    let mut devices: Vec<Device> = Vec::new();
    for round in 0..rounds {
        // A client killed gives its place back too.
        for device in &mut devices {
            device.kill().unwrap();
        }
        let mut streams = Vec::new();
        until("every place is taken", async || {
            streams.extend(raw[streams.len()].opens().await);
            streams.len() == places
        })
        .await;
        assert!(raw[places].opens().await.is_none());
        for n in 0..clients {
            match devices.get_mut(n) {
                Some(device) => device.open().await.unwrap(),
                None => devices.push(live(&deployment, &format!("live-{n}")).await),
            }
        }
        for (n, device) in (0..).zip(&devices) {
            until("it is refused", async || {
                let error = worker(device).await.last_error;
                error.is_some_and(|error| error.to_string().contains("RateLimited"))
            })
            .await;
            let write = device.insert("players", player(n, round as i64));
            write.await.unwrap().unwrap();
        }
        let head = deployment.head().await.unwrap();
        for device in &devices {
            device.reaches(head).await.unwrap();
            assert!(!worker(device).await.stream_open);
        }
        drop(streams);
        for device in &devices {
            until("it has its stream", async || {
                worker(device).await.stream_open
            })
            .await;
        }
        // The others may have the places that are left, and no more.
        let mut streams = Vec::new();
        until("the places left are free", async || {
            if streams.len() < places - clients {
                streams.extend(raw[streams.len()].opens().await);
            }
            streams.len() == places - clients
        })
        .await;
        assert!(raw[places].opens().await.is_none());
    }
    ends_well(deployment, archivist, devices).await;
}

/// `rounds` times, others have every connection that the server takes, and `more` of them wait for
/// one: what the clients ask waits too. Once the others go, a write whose client still waits is
/// confirmed; one whose client gave up ended as unknown, and that client writes again.
async fn more_connections_than_the_server_takes(rounds: usize, max: usize, more: usize) {
    let limit = max.to_string();
    // Streams alone may take every connection.
    let settings = [
        ("ZEMDB_MAX_CONNECTIONS", limit.as_str()),
        ("ZEMDB_MAX_SSE_STREAMS", limit.as_str()),
    ];
    let deployment = Deployment::start("connections", &settings).await.unwrap();
    deployment.create_room(serde_json::json!({})).await.unwrap();
    let ana = device(&deployment, "ana", "ana").await;
    let hasty = ClientConfig {
        write_timeout: Duration::from_secs(1),
        ..config("beto")
    };
    let url = deployment.url();
    let beto = deployment.device(CLIENT, "beto", &url, hasty);
    let beto = beto.await.unwrap();
    let raw: Vec<_> = (0..max + more)
        .map(|n| Arc::new(Member::new(&deployment, &format!("raw-{n}"))))
        .collect();
    for round in 0..rounds as i64 {
        let mut asking = JoinSet::new();
        for member in &raw {
            let member = Arc::clone(member);
            asking.spawn(async move {
                // The heartbeats of the clients keep a connection of the proxy in use: one that
                // asks again finds it free at times, and one that already waits for another does not.
                let again = Duration::from_millis(500);
                loop {
                    if let Ok(stream) = timeout(again, member.events()).await {
                        return stream;
                    }
                }
            });
        }
        let mut streams = Vec::new();
        while streams.len() < max {
            let stream = timeout(LONG, asking.join_next()).await;
            let stream = stream.expect("not every connection is taken after a long time");
            let stream = stream.unwrap().unwrap();
            assert_eq!(stream.status(), 200);
            streams.push(stream);
        }
        let mut patient = ana.insert("players", player(1, round));
        let lost = beto.insert("players", player(2, 2 * round)).await;
        assert_eq!(lost.unwrap(), Err(ClientError::OutcomeUnknown));
        assert!(futures::poll!(&mut patient).is_pending());
        assert!(asking.try_join_next().is_none());
        asking.shutdown().await;
        drop(streams);
        patient.await.unwrap().unwrap();
        until("the client writes again", async || {
            let row = player(2, 2 * round + 1);
            beto.insert("players", row).await.unwrap().is_ok()
        })
        .await;
    }
    // It has connections of its own, straight to the server: it comes once there are.
    let archivist = deployment.archivist().await.unwrap();
    ends_well(deployment, archivist, vec![ana, beto]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_far_behind_catches_up_by_pages_while_the_others_write() {
    a_client_far_behind(20_000, 64).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_behind_what_the_quota_prunes_goes_on_from_a_snapshot() {
    a_client_behind_the_quota(1, 1000, 32).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_without_a_place_for_its_stream_keeps_up_and_opens_it_later() {
    more_streams_than_places(2, 3, 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_waits_for_a_connection_and_ends_well_once_there_is_one() {
    more_connections_than_the_server_takes(2, 6, 3).await;
}

/// Runs `scenario` with each seed of a long test.
async fn with_seeds(scenario: impl AsyncFn(Rng)) {
    for seed in seeds(3) {
        scenario(Rng::new(seed)).await;
    }
}

/// A number of `range`, by `rng`.
fn any(rng: &mut Rng, range: RangeInclusive<u64>) -> usize {
    let size = range.end() - range.start() + 1;
    usize::try_from(range.start() + rng.below(size)).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "long: clients tens of thousands of operations behind, from random seeds"]
async fn long_clients_far_behind() {
    with_seeds(async |mut rng| {
        let behind = any(&mut rng, 20_000..=80_000);
        a_client_far_behind(behind as i64, any(&mut rng, 16..=128)).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "long: several rounds of the quota, half a minute each, from random seeds"]
async fn long_clients_behind_the_quota() {
    with_seeds(async |mut rng| {
        let (rounds, value) = (any(&mut rng, 2..=3), any(&mut rng, 200..=800));
        a_client_behind_the_quota(rounds, value, any(&mut rng, 4..=16)).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "long: many rounds of refused streams, from random seeds"]
async fn long_more_streams_than_places() {
    with_seeds(async |mut rng| {
        let (rounds, places) = (any(&mut rng, 5..=15), any(&mut rng, 1..=8));
        let clients = any(&mut rng, 1..=places as u64);
        more_streams_than_places(rounds, places, clients).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "long: many rounds without a free connection, from random seeds"]
async fn long_more_connections_than_the_server_takes() {
    with_seeds(async |mut rng| {
        let (rounds, max) = (any(&mut rng, 5..=15), any(&mut rng, 3..=12));
        more_connections_than_the_server_takes(rounds, max, any(&mut rng, 1..=12)).await;
    })
    .await;
}
