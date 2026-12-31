//! The faults of a deployment: clients without a network, rooms split in two, replies that are
//! lost, and servers and clients killed at any moment. Whatever happens, once it heals every
//! replica has the rows of the log, and each write is in it as its end says.

mod common;

use common::{config, converge, device, id, team, until, CLIENT};
use std::path::Path;
use std::time::Duration;
use zemdb_client::{ClientConfig, ClientError, Freshness, Row};
use zemdb_core::RoomId;
use zemdb_e2e::{Archivist, Deployment, Device, Ending, Link, Rule, Way, ROOM};

/// A deployment with the room, and who receives its log.
async fn room(name: &str, lifecycle: serde_json::Value) -> (Deployment, Archivist) {
    let deployment = Deployment::start(name, &[]).await.unwrap();
    deployment.create_room(lifecycle).await.unwrap();
    let archivist = deployment.archivist().await.unwrap();
    (deployment, archivist)
}

/// Of `person`, who follows the room with the events, with as few heartbeats as a client may
/// have: one would hide that the events stopped.
fn live(person: &str) -> ClientConfig {
    ClientConfig {
        freshness: Freshness::Live,
        heartbeat_interval: Duration::from_secs(59),
        ..config(person)
    }
}

/// A client of `person` behind `link`.
async fn behind(link: &Link, deployment: &Deployment, name: &str, config: ClientConfig) -> Device {
    let url = deployment.url_through(link);
    let device = deployment.device(CLIENT, name, &url, config);
    device.await.unwrap()
}

fn vote(round: i64, team: i64) -> Row {
    Row::new().with("round", round).with("team", team)
}

fn offline() -> Result<(), ClientError> {
    Err(ClientError::Offline(RoomId::new(ROOM).unwrap()))
}

/// Waits until `device` finds that it has no network.
async fn finds_out(device: &Device) {
    until("offline", async || {
        let worker = device.status().await.unwrap().worker.unwrap();
        worker.connected == Some(false)
    })
    .await;
}

/// How many writes ended without being sent. That none is in the log is verified with the rest.
fn unsent(ending: &Ending) -> usize {
    let ends = ending.writes.iter().map(|written| &written.end);
    ends.filter(|end| **end == Some(offline())).count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_without_a_network_reads_and_then_receives_in_order_what_it_missed() {
    let (deployment, archivist) = room("offline", serde_json::json!({})).await;
    let link = deployment.link().await.unwrap();
    let ana = behind(&link, &deployment, "ana", config("ana")).await;
    let beto = device(&deployment, "beto", "beto").await;
    beto.insert("teams", team(1, "Reds"))
        .await
        .unwrap()
        .unwrap();
    beto.insert("votes", vote(0, 1)).await.unwrap().unwrap();
    ana.reaches(2).await.unwrap();
    link.cut();
    finds_out(&ana).await;
    let before = ana.replica().await.unwrap();
    assert_eq!((before.head, before.tables["votes"].len()), (2, 1));
    assert_eq!(ana.insert("votes", vote(0, 1)).await.unwrap(), offline());
    for round in 1..20 {
        beto.insert("votes", vote(round, 1)).await.unwrap().unwrap();
    }
    let still = ana.replica().await.unwrap();
    assert_eq!((still.head, &still.tables), (2, &before.tables));
    // What she missed is still in the log.
    assert_eq!(deployment.tail().await.unwrap(), 1);
    link.heal();
    // While the others go on, what she sees is always the votes up to a round, without a hole,
    // and more each time.
    let (mut round, mut seen) = (20, vec![2]);
    until("past what she missed, step by step", async || {
        let row = vote(round, 1);
        beto.insert("votes", row).await.unwrap().unwrap();
        round += 1;
        let replica = ana.replica().await.unwrap();
        let votes = replica.tables["votes"].iter();
        let votes: Vec<_> = votes.map(|vote| vote.get("round").cloned()).collect();
        let first: Vec<_> = (0..round).map(|n| Some(n.into())).collect();
        assert_eq!(votes, first[..votes.len()]);
        assert_eq!(replica.head, votes.len() as u64 + 1);
        assert!(replica.head >= *seen.last().unwrap(), "{seen:?}");
        seen.push(replica.head);
        seen.dedup();
        seen.len() > 4
    })
    .await;
    ana.insert("votes", vote(0, 1)).await.unwrap().unwrap();
    let ending = converge(deployment, archivist, vec![ana, beto]).await;
    assert_eq!(unsent(&ending), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_room_split_in_two_is_one_once_it_heals() {
    let (deployment, archivist) = room("split", serde_json::json!({})).await;
    let link = deployment.link().await.unwrap();
    let mut devices = Vec::new();
    for config in [live("ana"), config("beto")] {
        let name = config.person.clone();
        devices.push(behind(&link, &deployment, &name, config).await);
    }
    for name in ["caro", "dani"] {
        devices.push(device(&deployment, name, name).await);
    }
    for (n, device) in (0..).zip(&devices) {
        let row = team(n, &format!("Team {n}"));
        device.insert("teams", row).await.unwrap().unwrap();
    }
    // All write the same rows, and the network splits with writes on their way.
    let mut writes = Vec::new();
    let mut rename = |of: &[Device], when: &str| {
        for round in 0..10 {
            for device in of {
                let name = Row::new().with("name", format!("{when} {}", writes.len()));
                writes.push(device.update("teams", id(round % 4), name));
            }
        }
    };
    rename(&devices, "Before");
    link.cut();
    rename(&devices[2..], "Split");
    for device in &devices[..2] {
        finds_out(device).await;
        // It reads what it had.
        assert!(!device.replica().await.unwrap().tables["teams"].is_empty());
    }
    rename(&devices, "Later");
    let head = deployment.head().await.unwrap();
    devices[2]
        .insert("teams", team(9, "Nine"))
        .await
        .unwrap()
        .unwrap();
    devices[3].reaches(head + 1).await.unwrap();
    link.heal();
    let mut ends = Vec::new();
    for write in writes {
        ends.push(write.await.unwrap());
    }
    // Of 40, 20 and 40 writes: those of the half that went on are confirmed, and those that the
    // other half was asked for when it knew are refused. The ones on their way when it was split
    // are either, as they found the network, and none is unknown.
    let split_half = |n: usize| !(40..60).contains(&n) && n % 4 < 2;
    for (n, end) in ends.iter().enumerate() {
        let right = match (split_half(n), n >= 60) {
            (false, _) => *end == Ok(()),
            (true, true) => *end == offline(),
            (true, false) => *end == Ok(()) || *end == offline(),
        };
        assert!(right, "{n}: {end:?}");
    }
    let refused = ends.iter().filter(|end| **end == offline()).count();
    let ending = converge(deployment, archivist, devices).await;
    assert_eq!(unsent(&ending), refused);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_whose_reply_is_lost_is_sequenced_once() {
    let (deployment, archivist) = room("lost-reply", serde_json::json!({})).await;
    let link = deployment.link().await.unwrap();
    let ana = behind(&link, &deployment, "ana", config("ana")).await;
    let hasty = ClientConfig {
        write_timeout: Duration::from_secs(1),
        ..config("beto")
    };
    let beto = behind(&link, &deployment, "beto", hasty).await;
    let caro = device(&deployment, "caro", "caro").await;
    let no_replies = Rule {
        down: Way::Mute,
        ..Rule::default()
    };
    // Each write has a connection to go through: without replies, a new one does not open.
    ana.sync().await.unwrap().unwrap();
    // The reply is late: it comes once the network heals.
    link.set(no_replies);
    let late = ana.insert("teams", team(1, "Late"));
    caro.reaches(1).await.unwrap();
    link.heal();
    assert_eq!(late.await.unwrap(), Ok(()));
    // It is lost with its connection: the client asks again, in time.
    ana.sync().await.unwrap().unwrap();
    link.set(no_replies);
    let lost = ana.insert("teams", team(2, "Lost"));
    caro.reaches(2).await.unwrap();
    link.cut();
    link.heal();
    assert_eq!(lost.await.unwrap(), Ok(()));
    // The network does not come back in time.
    beto.sync().await.unwrap().unwrap();
    link.set(no_replies);
    let unknown = beto.insert("teams", team(3, "Unknown"));
    caro.reaches(3).await.unwrap();
    let end = unknown.await.unwrap();
    assert_eq!(end, Err(ClientError::OutcomeUnknown));
    link.cut();
    link.heal();
    let ending = converge(deployment, archivist, vec![ana, beto, caro]).await;
    assert_eq!(ending.log.len(), 3);
}

/// How many kills a test needs that find what it is about halfway, and how many it may take: one
/// that comes late finds nothing halfway, and does not count.
const KILLS: usize = 4;
const TRIES: usize = 60;

/// How many of the writes that `device` began ended, and how many did not.
fn ends(device: &Device) -> (usize, usize) {
    let writes = device.writes().unwrap();
    let ended = writes.iter().filter(|written| written.end.is_some());
    let ended = ended.count();
    (ended, writes.len() - ended)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_killed_with_writes_in_flight_loses_none_that_it_confirmed() {
    let (mut deployment, archivist) = room("server-killed", serde_json::json!({})).await;
    let ana = device(&deployment, "ana", "ana").await;
    let url = deployment.url();
    let beto = deployment.device(CLIENT, "beto", &url, live("beto"));
    let devices = vec![ana, beto.await.unwrap()];
    let (mut n, mut halfway) = (0, 0);
    for round in 0.. {
        assert!(round < TRIES, "{halfway} kills with writes in flight");
        let before = ends(&devices[0]).0;
        let mut writes = Vec::new();
        for _ in 0..100 {
            for device in &devices {
                n += 1;
                writes.push(device.insert("teams", team(n, &format!("Team {n}"))));
            }
        }
        // Killed once it confirmed some, each time more, with the rest on their way.
        let some = before + 1 + round % 8 * 5;
        until("some of the writes", async || ends(&devices[0]).0 >= some).await;
        deployment.server.kill().unwrap();
        halfway += usize::from(devices.iter().any(|device| ends(device).1 > 0));
        deployment.start_server().await.unwrap();
        // Nobody opens anything again: each write ends as if nothing happened.
        for write in writes {
            assert_eq!(write.await.unwrap(), Ok(()));
        }
        // And what the other writes later comes with the events, before a heartbeat is due.
        n += 1;
        let row = team(n, &format!("Team {n}"));
        devices[0].insert("teams", row).await.unwrap().unwrap();
        let arrives = devices[1].reaches(n.try_into().unwrap());
        let arrived = tokio::time::timeout(Duration::from_secs(30), arrives).await;
        arrived.expect("The events did not come back").unwrap();
        if halfway == KILLS {
            break;
        }
    }
    let ending = converge(deployment, archivist, devices).await;
    assert_eq!(ending.log.len(), usize::try_from(n).unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_killed_while_it_writes_opens_again_and_converges() {
    let (deployment, archivist) = room("client-killed", serde_json::json!({})).await;
    let mut ana = device(&deployment, "ana", "ana").await;
    let beto = device(&deployment, "beto", "beto").await;
    let (mut n, mut halfway) = (0, 0);
    for round in 0.. {
        assert!(round < TRIES, "{halfway} kills with writes in flight");
        let before = ends(&ana).0;
        let mut writes = Vec::new();
        for _ in 0..50 {
            n += 1;
            writes.push(ana.insert("teams", team(n, &format!("Team {n}"))));
        }
        let other = beto.insert("teams", team(-n, &format!("Team {}", -n)));
        // Killed once some ended, each time more.
        let some = before + 1 + round % 8 * 5;
        until("some of the writes", async || ends(&ana).0 >= some).await;
        ana.kill().unwrap();
        let mut dead = 0;
        for write in writes {
            dead += usize::from(write.await.is_err());
        }
        halfway += usize::from(dead > 0);
        assert_eq!(other.await.unwrap(), Ok(()));
        ana.open().await.unwrap();
        n += 1;
        let row = team(n, &format!("Team {n}"));
        ana.insert("teams", row).await.unwrap().unwrap();
        if halfway == KILLS {
            break;
        }
    }
    converge(deployment, archivist, vec![ana, beto]).await;
}

/// The files under `dir`, with their sizes.
fn files(dir: &Path) -> Vec<(String, u64)> {
    let mut found = Vec::new();
    let entries = std::fs::read_dir(dir).into_iter().flatten().flatten();
    for path in entries.map(|entry| entry.path()) {
        // One deleted meanwhile is not there.
        if let Ok(file) = path.metadata() {
            found.push((path.display().to_string(), file.len()));
        }
    }
    found.sort();
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_killed_while_it_installs_a_snapshot_opens_again_and_converges() {
    // The server prunes what every client has.
    let short = serde_json::json!({ "ram_max_ops": 5 });
    let (deployment, archivist) = room("snapshot", short).await;
    let beto = device(&deployment, "beto", "beto").await;
    // Rows that hardly compress, so that the snapshot takes a while.
    let mut random = 1_u64;
    let mut letter = || {
        random = random
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        char::from(b'a' + u8::try_from((random >> 33) % 26).unwrap())
    };
    for n in 0..20 {
        let name: String = (0..500_000).map(|_| letter()).collect();
        beto.insert("teams", team(n, &name)).await.unwrap().unwrap();
    }
    until("pruned", async || deployment.tail().await.unwrap() > 1).await;
    // Each new client is killed once its files changed a few times, until enough of them had
    // begun to write the snapshot, and it was not in its place.
    let mut devices = vec![beto];
    let mut halfway = 0;
    while halfway < KILLS {
        let n = devices.len();
        assert!(n < TRIES, "{halfway} kills with a snapshot on its way");
        let name = format!("caro-{n}");
        let dir = deployment.dir().join("devices").join(&name);
        let dir = dir.join("replica");
        let mut caro = device(&deployment, &name, "caro").await;
        let (mut last, mut changes) = (files(&dir), 0);
        until("installing", async || {
            let now = files(&dir);
            changes += usize::from(now != last);
            last = now;
            changes > n % 3 || caro.status().await.unwrap().head_seq.get() == 20
        })
        .await;
        caro.kill().unwrap();
        let on_its_way = |(file, _): &(String, u64)| file.contains(".snap.tmp");
        halfway += usize::from(files(&dir).iter().any(on_its_way));
        caro.open().await.unwrap();
        devices.push(caro);
    }
    let row = team(20, "After");
    devices[0].insert("teams", row).await.unwrap().unwrap();
    converge(deployment, archivist, devices).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proxy_without_its_server_is_not_a_server() {
    let (mut deployment, archivist) = room("bad-gateway", serde_json::json!({})).await;
    let ana = device(&deployment, "ana", "ana").await;
    let hasty = ClientConfig {
        write_timeout: Duration::from_secs(1),
        ..config("beto")
    };
    let url = deployment.url();
    let beto = deployment.device(CLIENT, "beto", &url, hasty);
    let beto = beto.await.unwrap();
    ana.insert("teams", team(1, "Reds")).await.unwrap().unwrap();
    beto.reaches(1).await.unwrap();
    deployment.server.kill().unwrap();
    for device in [&ana, &beto] {
        until("a request that failed", async || {
            let worker = device.status().await.unwrap().worker.unwrap();
            matches!(worker.last_error, Some(ClientError::Network(_)))
        })
        .await;
    }
    // The server does not come back in time for this one, and nothing decided on it.
    let unknown = beto.insert("teams", team(2, "Blues")).await.unwrap();
    let undecided = [Err(ClientError::OutcomeUnknown), offline()];
    assert!(undecided.contains(&unknown), "{unknown:?}");
    // The replicas are as they were, and their workers go on.
    for device in [&ana, &beto] {
        let status = device.status().await.unwrap();
        assert!(status.worker.unwrap().running && !status.failed_closed);
        assert_eq!(device.replica().await.unwrap().tables["teams"].len(), 1);
    }
    deployment.start_server().await.unwrap();
    ana.sync().await.unwrap().unwrap();
    ana.insert("teams", team(3, "Greens"))
        .await
        .unwrap()
        .unwrap();
    let ending = converge(deployment, archivist, vec![ana, beto]).await;
    // The server was dead: the write of unknown end did not reach it.
    assert_eq!(ending.log.len(), 2);
}
