//! The endings of the scenarios: what the clients wrote and what their replicas have is verified
//! against the log that the archivist received, also when one of the clients was killed; and the
//! same ending, altered, fails.

mod common;

use common::{config, device, id, team, CLIENT};
use zemdb_client::{ClientConfig, ClientError, Freshness, Row, Violation};
use zemdb_e2e::{alive, ending, Deployment, Ending, Rule, Way};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clients_that_write_the_same_rows_at_once_converge_on_the_log() {
    let deployment = Deployment::start("compete", &[]).await.unwrap();
    // It keeps little of its log in memory, and nobody needs more.
    let lifecycle = serde_json::json!({ "ram_max_ops": 5 });
    deployment.create_room(lifecycle).await.unwrap();
    let archivist = deployment.archivist().await.unwrap();
    let devices = [
        device(&deployment, "ana-1", "ana").await,
        device(&deployment, "ana-2", "ana").await,
        device(&deployment, "beto", "beto").await,
    ];
    // The orders of all are out before the first ends.
    let mut writes = Vec::new();
    for round in 0..10 {
        for (n, device) in (0..).zip(&devices) {
            let own = 100 * (n + 1) + round;
            writes.push(device.insert("teams", team(round, &format!("Team {round}"))));
            writes.push(device.insert("teams", team(own, &format!("Name {round}"))));
            let name = Row::new().with("name", format!("Renamed {n} {round}"));
            writes.push(device.update("teams", id(round), name));
            let player = Row::new().with("id", own).with("team", round);
            writes.push(device.insert("players", player));
            let vote = Row::new().with("round", round).with("team", round);
            writes.push(device.insert("votes", vote));
            writes.push(device.delete("players", id(own - 1)));
        }
    }
    let mut ends = Vec::new();
    for write in writes {
        ends.push(write.await.unwrap());
    }
    // The scenario has what it is about: of the three that wanted each name, the replicas rejected
    // the two that came later.
    let unique = Err(ClientError::ConstraintViolation(Violation::Unique {
        constraint: "teams_name".to_string(),
    }));
    assert_eq!(ends.iter().filter(|end| **end == unique).count(), 20);
    assert!(ends.iter().filter(|end| end.is_ok()).count() >= 50);
    let mut right = ending(&deployment, &archivist, &devices).await.unwrap();
    assert_eq!(right.log.len(), ends.len());
    right.verify().unwrap();
    // The same, with an end that is not the one it had; and with a row less in a replica.
    let taken = right.writes.iter().position(|w| w.end == Some(Ok(())));
    let taken = taken.unwrap();
    right.writes[taken].end = Some(unique);
    let err = right.verify().unwrap_err().to_string();
    assert!(err.contains(&right.writes[taken].write.mark), "{err}");
    right.writes[taken].end = Some(Ok(()));
    let teams = right.replicas[2].tables.get_mut("teams").unwrap();
    teams.pop().unwrap();
    let err = right.verify().unwrap_err().to_string();
    assert!(err.contains("beto has other rows in teams"), "{err}");
    for device in devices {
        device.stop().await.unwrap();
    }
    archivist.stop().await.unwrap();
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_killed_with_a_write_sequenced_opens_again_and_converges() {
    let deployment = Deployment::start("killed", &[]).await.unwrap();
    deployment.create_room(serde_json::json!({})).await.unwrap();
    let archivist = deployment.archivist().await.unwrap();
    let link = deployment.link().await.unwrap();
    let url = deployment.url_through(&link);
    let ana = deployment.device(CLIENT, "ana", &url, config("ana"));
    let mut ana = ana.await.unwrap();
    let beto = device(&deployment, "beto", "beto").await;
    ana.insert("teams", team(1, "Reds")).await.unwrap().unwrap();
    // The write arrives, and its reply does not.
    link.set(Rule {
        down: Way::Mute,
        ..Rule::default()
    });
    let lost = ana.insert("teams", team(2, "Blues"));
    beto.reaches(2).await.unwrap();
    let pid = ana.pid().unwrap();
    ana.kill().unwrap();
    assert!(!alive(pid));
    assert!(lost.await.is_err());
    // Neither is an order that finds it dead ever answered.
    assert!(ana.sync().await.is_err());
    beto.insert("teams", team(3, "Greens"))
        .await
        .unwrap()
        .unwrap();
    link.heal();
    ana.open().await.unwrap();
    // The same person, on the replica it had: her worker brings what she missed.
    ana.reaches(3).await.unwrap();
    let rename = Row::new().with("name", "Whites");
    ana.update("teams", id(2), rename).await.unwrap().unwrap();
    let devices = [ana, beto];
    let mut ending = ending(&deployment, &archivist, &devices).await.unwrap();
    ending.verify().unwrap();
    let unknown = |ending: &Ending| {
        let written = ending.writes.iter().filter(|written| written.end.is_none());
        written
            .map(|written| written.write.mark.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(unknown(&ending), ["ana-2"]);
    // Without its registry of before the death, that write would be of nobody.
    ending.writes.retain(|written| written.end.is_some());
    let err = ending.verify().unwrap_err().to_string();
    assert!(err.contains("2 is of no write"), "{err}");
    for device in devices {
        device.stop().await.unwrap();
    }
    archivist.stop().await.unwrap();
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ending_is_of_replicas_that_reach_the_log_by_themselves() {
    let deployment = Deployment::start("behind", &[]).await.unwrap();
    deployment.create_room(serde_json::json!({})).await.unwrap();
    let url = deployment.url();
    // It learns nothing by itself.
    let manual = ClientConfig {
        freshness: Freshness::Manual,
        ..config("ana")
    };
    let ana = deployment.device(CLIENT, "ana", &url, manual);
    let ana = ana.await.unwrap();
    let beto = device(&deployment, "beto", "beto").await;
    beto.insert("teams", team(1, "Reds"))
        .await
        .unwrap()
        .unwrap();
    // The archivist comes later, and has the whole log all the same.
    let archivist = deployment.archivist().await.unwrap();
    assert_eq!(ana.status().await.unwrap().head_seq.get(), 0);
    assert_eq!(ana.replica().await.unwrap().head, 0);
    ana.sync().await.unwrap().unwrap();
    let devices = [ana, beto];
    let ending = ending(&deployment, &archivist, &devices).await.unwrap();
    ending.verify().unwrap();
    assert_eq!((ending.log.len(), ending.replicas.len()), (1, 2));
    assert_eq!(ending.replicas[0].tables["teams"].len(), 1);
    for device in devices {
        device.stop().await.unwrap();
    }
    archivist.stop().await.unwrap();
    deployment.finish().await.unwrap();
}
