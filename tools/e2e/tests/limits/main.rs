//! The limits of the server, against a hostile member of a room and whoever has no token: the
//! largest body, bodies that lie about their length, and bytes at random, in HTTP/1.1 and HTTP/2,
//! straight to the server and through the proxy. Meanwhile the clients of another room write, and
//! every write is confirmed; at the end they converge, and the server answers, did not panic and
//! gave back the memory that the attacks took.

mod attacks;
#[path = "../common/mod.rs"]
mod common;
// The mutator of the fuzzing of the decoders, and its values at random.
#[path = "../../../../crates/core/tests/common/mod.rs"]
mod fuzz;
mod wire;

use attacks::{
    edge, hold_answers, hold_bodies, hold_streams, lies, send_at_random, send_refused, Taken,
};
use common::device;
use futures::future::join_all;
use reqwest::Method;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::time::timeout;
use wire::{team_of, Member, Wire};
use zemdb_client::Row;
use zemdb_core::{SequenceNumber, MAX_FRAME_SIZE, MAX_MESSAGE_VALUES};
use zemdb_e2e::{ending, Archivist, Deployment, Device, Memory, ROOM};

/// The room of the hostile clients.
const HOSTILE: &str = "hostile";

/// The longest a condition may take: it only cuts a test that hangs.
const DEADLINE: Duration = Duration::from_secs(60);

/// The clients of [`ROOM`], who know nothing of the attack.
struct Others {
    archivist: Archivist,
    devices: Vec<Device>,
}

impl Others {
    /// Two of them, and the room of the attack, with an operation.
    async fn beside_an_attack(deployment: &Deployment) -> Self {
        let lifecycle = serde_json::json!({});
        deployment.create_room(lifecycle.clone()).await.unwrap();
        let hostile = deployment.create_another_room(HOSTILE, lifecycle);
        hostile.await.unwrap();
        let ana = device(deployment, "ana", "ana").await;
        let beto = device(deployment, "beto", "beto").await;
        Self {
            archivist: deployment.archivist().await.unwrap(),
            devices: vec![ana, beto],
        }
    }

    /// They write one row after the other until `attack` ends, and each write is confirmed.
    async fn write_during<T>(&self, attack: impl Future<Output = T>) -> T {
        let ended = AtomicBool::new(false);
        let writers = (0..).zip(&self.devices).map(|(n, device)| {
            let ended = &ended;
            async move {
                for id in n * 1_000_000.. {
                    let end = device.insert("players", Row::new().with("id", id)).await;
                    assert_eq!(end.unwrap(), Ok(()), "the write {id}");
                    if ended.load(Ordering::Relaxed) {
                        break;
                    }
                }
            }
        });
        let attack = async {
            let done = attack.await;
            ended.store(true, Ordering::Relaxed);
            done
        };
        tokio::join!(join_all(writers), attack).1
    }

    /// Every replica has what the log says, and the log what each of them wrote.
    async fn converge(self, deployment: Deployment) {
        let ending = ending(&deployment, &self.archivist, &self.devices).await;
        ending.unwrap().verify().unwrap();
        for device in self.devices {
            device.stop().await.unwrap();
        }
        self.archivist.stop().await.unwrap();
        deployment.finish().await.unwrap();
    }
}

/// A hostile member of its room, which has an operation.
async fn hostile(wire: &Wire) -> Member {
    let member = Member::new(HOSTILE, "mallory");
    member.join(wire).await;
    let reply = wire.ask(&member, &member.commit(0, team_of(0, 1))).await;
    assert_eq!(reply.status, 200, "{:?}", reply.message());
    member
}

/// How many requests of a member go through the proxy beside those that the server refuses.
const REQUESTS: usize = 1000;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_request_costs_no_other_its_answer() {
    let deployment = Deployment::start("refused", &[]).await.unwrap();
    let room = deployment.create_room(serde_json::json!({}));
    room.await.unwrap();
    let [.., http1, http2] = Wire::all(&deployment);
    let ana = Member::new(ROOM, "ana");
    ana.join(&http2).await;
    // The proxy sends them all through the connections that it keeps with the server.
    let ended = AtomicBool::new(false);
    let small = (0..4).map(|_| send_refused(&http1, &ana, 50, &ended));
    let attack =
        async { tokio::join!(join_all(small), send_refused(&http1, &ana, 2 << 20, &ended)) };
    let asks = async {
        for n in 0..REQUESTS {
            let reply = http2.ask(&ana, &ana.heartbeat()).await;
            assert_eq!(reply.status, 200, "the request {n}: {reply:?}");
        }
        ended.store(true, Ordering::Relaxed);
    };
    let ((small, large), ()) = tokio::join!(attack, asks);
    assert!(
        small.iter().all(|sent| *sent > 0) && large > 0,
        "{small:?} {large}"
    );
    // The proxy waits 5 s to stop for each connection of a client that brought no request.
    drop([http1, http2]);
    deployment.finish().await.unwrap();
}

const MIB: u64 = 1 << 20;

const FRAME: u64 = MAX_FRAME_SIZE as u64;

/// The most that the server may reserve for bodies that lie, one at once for each way, whether it
/// touches it or not, which the resident memory does not show: for each, its frame, twice as it
/// grows while it arrives, and the values that a message may have, of 24 bytes each; and 32 MiB for
/// the threads and the rest. What a frame says that it has, and does not bring, is far more.
const RESERVED: u64 = 4 * (2 * FRAME + 24 * MAX_MESSAGE_VALUES) + 32 * MIB;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_passes_up_to_the_limit_and_if_it_is_as_long_as_it_says() {
    // A body has 2 s, and one more for each KiB that arrives.
    let settings = [
        ("ZEMDB_BODY_READ_TIMEOUT_SECS", "2"),
        ("ZEMDB_BODY_MIN_RATE_BYTES_PER_SEC", "1024"),
        // The allocator reserves 64 MiB for each thread, and more: here, one heap for all.
        ("MALLOC_ARENA_MAX", "1"),
    ];
    let deployment = Deployment::start("bodies", &settings).await.unwrap();
    let started = deployment.server.memory().unwrap().reserved;
    let others = Others::beside_an_attack(&deployment).await;
    let wires = Wire::all(&deployment);
    let mallory = hostile(&wires[0]).await;
    let attack = async {
        join_all(wires.iter().map(|wire| lies(wire, &mallory))).await;
        let reserved = deployment.server.memory().unwrap().reserved - started;
        assert!(reserved <= RESERVED, "{reserved} of {RESERVED}");
        // One after the other: a room takes two whole snapshots at once.
        for wire in &wires {
            edge(wire, &mallory).await;
        }
    };
    others.write_during(attack).await;
    others.converge(deployment).await;
}

/// The most that the responses on their way hold, of which each client may take a frame.
const RESPONSES: u64 = 2 * FRAME;
/// The most that the events of all the rooms hold.
const EVENTS: u64 = MIB;
/// The most that a room keeps of its log in memory, as the server counts it, and in operations.
const LOG: u64 = 4 * MIB;
const LOG_OPS: u64 = 1000;

/// The most memory that the server may have once nobody asks for anything, from what its settings
/// let it hold, whatever its clients did:
///
/// - the events: their budget;
/// - the log of the two rooms: the budget of each, which counts the texts and the values, and a KiB
///   for the rest of each operation, where a small one was measured to take 350 bytes in all;
/// - 32 MiB for the rest: the process itself, 17 MiB when it starts, the clients, the connections,
///   and the small blocks that the allocator keeps to use again.
///
/// The bodies of the requests have no budget of their own: each has the limit of its size, and as
/// long as it arrives. So none counts here, and two of the largest that were lost go over it.
const AT_REST: u64 = EVENTS + 2 * (LOG + LOG_OPS * 1024) + 32 * MIB;

/// The most while they ask, with bodies that are small: also the responses on their way.
const AT_WORK: u64 = AT_REST + RESPONSES;

/// Bodies that by themselves are more than that.
const BODIES: usize = 12;
const _: () = assert!(BODIES as u64 * FRAME > AT_WORK + 64 * MIB);

/// The event streams that the server gives at once: what the others and the probe need, and those
/// that a single client may have.
const STREAMS: usize = 8;

/// The seed of the requests at random, of which each way takes its own.
const SEED: u64 = 0x5EED_0006;

/// How many requests at random go each way.
const CASES: u64 = 300;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hostile_bytes_harm_neither_another_room_nor_the_server() {
    let settings = [
        ("ZEMDB_MAX_INFLIGHT_RESPONSE_BYTES", RESPONSES.to_string()),
        (
            "ZEMDB_MAX_INFLIGHT_RESPONSE_BYTES_PER_CLIENT",
            FRAME.to_string(),
        ),
        ("ZEMDB_MAX_SSE_OPS_BYTES", EVENTS.to_string()),
        ("ZEMDB_RAM_MAX_BYTES", LOG.to_string()),
        ("ZEMDB_RAM_MAX_OPS", LOG_OPS.to_string()),
        ("ZEMDB_MAX_SSE_STREAMS", STREAMS.to_string()),
        // The allocator gives each large block back to the system when it is freed. By itself it
        // would keep some to use them again, and the memory would not tell what the server holds.
        ("MALLOC_MMAP_THRESHOLD_", "131072".to_string()),
    ];
    let settings = settings
        .each_ref()
        .map(|(name, value)| (*name, value.as_str()));
    let mut deployment = Deployment::start("hostile", &settings).await.unwrap();
    let mut others = Others::beside_an_attack(&deployment).await;
    let wires = Wire::all(&deployment);
    let mallory = hostile(&wires[0]).await;

    let members = ["m1", "m2", "m3", "m4"].map(|name| Member::new(HOSTILE, name));
    let attacks = (SEED..).zip(wires.iter().zip(&members));
    let attacks = attacks.map(|(seed, (wire, member))| send_at_random(wire, member, seed, CASES));
    let taken = others.write_during(join_all(attacks)).await;
    // They got to every route.
    let mut all = Taken::new();
    for (route, times) in taken.into_iter().flatten() {
        *all.entry(route).or_default() += times;
    }
    assert_eq!(all.len(), attacks::ROUTES.len(), "{all:?}");
    // At no time did it touch more than what its budgets give.
    let Memory { peak, .. } = deployment.server.memory().unwrap();
    assert!(peak <= AT_WORK, "{peak} of {AT_WORK}");

    // Three quarters of a frame, which no socket takes whole if nobody reads it.
    let before = mallory.head(&wires[0]).await;
    for n in 1..=4_u32 {
        let commit = mallory.commit(n.into(), team_of(n.into(), 3 << 20));
        assert_eq!(wires[0].ask(&mallory, &commit).await.status, 200);
    }
    let siege = siege(&mut deployment, &wires, &mallory, before);
    let carla = others.write_during(siege).await;
    others.devices.push(carla);
    let gone = |memory: Memory| memory.now <= AT_REST;
    let gives_back = deployment.server.until_memory("it gave it back", gone);
    others.write_during(gives_back).await.unwrap();
    // Her part is hers again, once the server knows that she left.
    let again = async { while hold_answers(&wires[0], &mallory, before).await.is_empty() {} };
    let again = others.write_during(timeout(DEADLINE, again)).await;
    again.expect("her part is given back");
    for wire in &wires {
        mallory.head(wire).await;
    }
    others.converge(deployment).await;
}

/// `mallory` holds all that the server lets her, with answers of the log after `before`, and
/// meanwhile the others go on, and a new one, which it gives, comes. At the end she lets it all go.
async fn siege(
    deployment: &mut Deployment,
    wires: &[Wire],
    mallory: &Member,
    before: SequenceNumber,
) -> Device {
    let straight = &wires[0];
    let _bodies = hold_bodies(&[straight, &wires[2]], mallory, BODIES).await;
    let holds = |memory: Memory| memory.now > AT_WORK;
    let holds = deployment.server.until_memory("it holds the bodies", holds);
    holds.await.unwrap();
    // Two would fit in the budget: what is full is her part.
    let answers = timeout(DEADLINE, hold_answers(straight, mallory, before)).await;
    let answers = answers.expect("her part is full");
    assert_eq!(answers.len(), 1);
    let _streams = hold_streams(straight, mallory, 3 * STREAMS).await;

    // There is still a response and a stream for each of the others, and they write.
    let head = deployment.head().await.unwrap();
    let carla = device(deployment, "carla", "carla").await;
    carla.reaches(head).await.unwrap();
    let dario = Member::new(ROOM, "dario");
    let events = straight.request(Method::GET, &dario.path("events"), Some(&dario.token));
    assert_eq!(events.send().await.unwrap().status(), 200);
    carla.reaches(head + 20).await.unwrap();
    carla
}
