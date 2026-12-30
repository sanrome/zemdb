//! The clients of the scenarios, each a process, against the deployed server: what they answer,
//! and what is left of one that is killed.

mod common;

use common::{config, device, id, team, CLIENT};
use std::time::Duration;
use zemdb_client::{ClientConfig, ClientError, Freshness, Row, Violation};
use zemdb_e2e::{alive, read_writes, Deployment, Rule, Way};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_does_not_open_fails_and_says_why() {
    let deployment = Deployment::start("no-room", &[]).await.unwrap();
    // The settings of the room reach the server, which does not take this one: there is no room.
    let unknown = serde_json::json!({ "unknown": 1 });
    let err = deployment.create_room(unknown).await.unwrap_err();
    assert!(err.to_string().contains("400"), "{err}");
    let url = deployment.url();
    let opened = deployment.device(CLIENT, "ana", &url, config("ana"));
    let err = opened.await.map(drop).unwrap_err().to_string();
    assert!(err.contains("ana did not open"), "{err}");
    assert!(err.contains("RoomNotFound"), "{err}");
    // And without a client.
    let opened = deployment.device("false", "beto", &url, config("beto"));
    let err = opened.await.map(drop).unwrap_err().to_string();
    assert!(err.contains("beto"), "{err}");
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_order_gets_its_own_answer() {
    let deployment = Deployment::start("orders", &[]).await.unwrap();
    deployment.create_room(serde_json::json!({})).await.unwrap();
    let ana = device(&deployment, "ana", "ana").await;
    ana.insert("teams", team(0, "Reds")).await.unwrap().unwrap();
    // At once: each odd one takes a team that does not exist.
    let votes: Vec<_> = (0..20)
        .map(|round| {
            let vote = Row::new().with("round", round).with("team", round % 2);
            ana.insert("votes", vote)
        })
        .collect();
    let mut ends = Vec::new();
    for vote in votes {
        ends.push(vote.await.unwrap());
    }
    let foreign_key = Err(ClientError::ConstraintViolation(Violation::ForeignKey {
        constraint: "votes_team".to_string(),
    }));
    let right = [Ok(()), foreign_key];
    assert_eq!(ends, [&right[..]; 10].concat());
    // A table that is not there is an answer too, and the registry has them all.
    let nowhere = ana.insert("nowhere", Row::new()).await.unwrap();
    assert!(nowhere.is_err());
    let replica = ana.replica().await.unwrap();
    assert_eq!((replica.name.as_str(), replica.head), ("ana", 21));
    assert_eq!(replica.tables["votes"].len(), 10);
    assert_eq!(replica.tables["players"].len(), 0);
    let writes = ana.writes().unwrap();
    let mut written: Vec<_> = writes.iter().map(|w| w.end.clone().unwrap()).collect();
    assert_eq!(written.len(), 22);
    assert_eq!(written.pop(), Some(nowhere));
    assert!(writes.iter().all(|written| written.write.owner == "ana"));
    ana.stop().await.unwrap();
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_catches_up_by_itself_or_when_it_is_told() {
    let deployment = Deployment::start("catch-up", &[]).await.unwrap();
    deployment.create_room(serde_json::json!({})).await.unwrap();
    let url = deployment.url();
    let manual = ClientConfig {
        freshness: Freshness::Manual,
        ..config("ana")
    };
    let ana = deployment.device(CLIENT, "ana", &url, manual);
    let ana = ana.await.unwrap();
    let beto = device(&deployment, "beto", "beto").await;
    let caro = device(&deployment, "caro", "caro").await;
    beto.insert("teams", team(1, "Reds"))
        .await
        .unwrap()
        .unwrap();
    caro.reaches(1).await.unwrap();
    assert_eq!(caro.status().await.unwrap().head_seq.get(), 1);
    assert_eq!(ana.status().await.unwrap().head_seq.get(), 0);
    ana.sync().await.unwrap().unwrap();
    assert_eq!(ana.replica().await.unwrap().tables["teams"].len(), 1);
    for device in [ana, beto, caro] {
        device.stop().await.unwrap();
    }
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_killed_keeps_its_replica_and_what_it_wrote_down() {
    let deployment = Deployment::start("reopened", &[]).await.unwrap();
    deployment.create_room(serde_json::json!({})).await.unwrap();
    let link = deployment.link().await.unwrap();
    let url = deployment.url_through(&link);
    let ana = deployment.device(CLIENT, "ana", &url, config("ana"));
    let mut ana = ana.await.unwrap();
    ana.insert("teams", team(1, "Reds")).await.unwrap().unwrap();
    // One that runs is not opened again.
    let pid = ana.pid().unwrap();
    let err = ana.open().await.unwrap_err().to_string();
    assert!(err.contains("ana still runs"), "{err}");
    assert_eq!(ana.pid(), Some(pid));
    link.set(Rule::both(Way::Mute));
    let lost = ana.insert("teams", team(2, "Blues"));
    // The write is written down before it ends, and does not hold back the orders after it.
    let written = async {
        while ana.writes().unwrap().len() < 2 {
            ana.status().await.unwrap();
        }
    };
    let written = tokio::time::timeout(Duration::from_secs(60), written);
    written.await.expect("the write is not written down");
    ana.status().await.unwrap();
    ana.kill().unwrap();
    assert!(!alive(pid));
    // At once, both what it did not answer and what it is asked later.
    for answer in [lost, ana.sync()] {
        let err = answer.await.unwrap_err().to_string();
        assert!(err.contains("ana ended before it answered"), "{err}");
    }
    // Without a network it opens with the rows that it had.
    link.cut();
    ana.open().await.unwrap();
    assert_ne!(ana.pid(), Some(pid));
    let replica = ana.replica().await.unwrap();
    assert_eq!((replica.head, replica.tables["teams"].len()), (1, 1));
    link.heal();
    ana.sync().await.unwrap().unwrap();
    let delete = ana.delete("teams", id(1));
    delete.await.unwrap().unwrap();
    // The writes of both runs, each with a mark of its own.
    let writes = ana.writes().unwrap();
    let marks: Vec<_> = writes.iter().map(|w| w.write.mark.as_str()).collect();
    assert_eq!(marks, ["ana-1", "ana-2", "ana-3"]);
    let ends: Vec<_> = writes.iter().map(|w| w.end.clone()).collect();
    assert_eq!(ends, [Some(Ok(())), None, Some(Ok(()))]);
    ana.stop().await.unwrap();
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_stops_leaves_every_write_with_its_end() {
    let deployment = Deployment::start("stops", &[]).await.unwrap();
    deployment.create_room(serde_json::json!({})).await.unwrap();
    let link = deployment.link().await.unwrap();
    let url = deployment.url_through(&link);
    let ana = deployment.device(CLIENT, "ana", &url, config("ana"));
    let ana = ana.await.unwrap();
    link.set(Rule::both(Way::Mute));
    let lost = ana.insert("teams", team(1, "Reds"));
    link.cut();
    ana.stop().await.unwrap();
    // Whatever it was, it is an answer.
    let end = lost.await.unwrap();
    assert!(end.is_err());
    let writes = deployment.dir().join("devices/ana/writes-1");
    let writes = read_writes(&writes).unwrap();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].end, Some(end));
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_could_not_open_opens_later() {
    let deployment = Deployment::start("later", &[]).await.unwrap();
    deployment.create_room(serde_json::json!({})).await.unwrap();
    let link = deployment.link().await.unwrap();
    let url = deployment.url_through(&link);
    let ana = deployment.device(CLIENT, "ana", &url, config("ana"));
    let mut ana = ana.await.unwrap();
    ana.kill().unwrap();
    // As a new one, it needs the network.
    let metadata = deployment.dir().join("devices/ana/metadata");
    std::fs::remove_dir_all(metadata).unwrap();
    link.cut();
    let err = ana.open().await.unwrap_err().to_string();
    assert!(err.contains("ana did not open"), "{err}");
    link.heal();
    ana.open().await.unwrap();
    ana.stop().await.unwrap();
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_fails_in_an_order_ends_and_says_why() {
    let deployment = Deployment::start("full-disk", &[]).await.unwrap();
    deployment.create_room(serde_json::json!({})).await.unwrap();
    let program = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/programs/full-disk.sh");
    let url = deployment.url();
    let ana = deployment.device(program, "ana", &url, config("ana"));
    let ana = ana.await.unwrap();
    ana.insert("teams", team(1, "Reds")).await.unwrap().unwrap();
    // It does not fit in the registry.
    let large = ana.insert("teams", team(2, &"x".repeat(5 << 20)));
    let large = tokio::time::timeout(Duration::from_secs(20), large);
    let err = large.await.expect("no answer").unwrap_err().to_string();
    assert!(err.contains("ana ended before it answered"), "{err}");
    assert!(err.contains("File too large"), "{err}");
    assert!(ana.stop().await.is_err());
    deployment.finish().await.unwrap();
}

#[tokio::test]
async fn a_client_that_does_not_answer_fails_after_a_long_time() {
    let deployment = Deployment::start("silent", &[]).await.unwrap();
    let program = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/programs/silent.sh");
    let url = deployment.url();
    let ana = deployment.device(program, "ana", &url, config("ana"));
    let mut ana = ana.await.unwrap();
    // The clock runs as soon as there is nothing to do.
    tokio::time::pause();
    let hours = Duration::from_secs(36_000);
    let status = tokio::time::timeout(hours, ana.status()).await;
    let err = status.expect("no deadline").unwrap_err().to_string();
    assert!(err.contains("ana did not answer Status"), "{err}");
    tokio::time::resume();
    ana.kill().unwrap();
    deployment.finish().await.unwrap();
}
