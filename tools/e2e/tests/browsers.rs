//! Browsers and native clients in the same room, at once: tabs of the reference app in TypeScript,
//! in Chromium and in Firefox, and processes. The rows of all of them are compared at the end with
//! those of the reference model, whatever their language.
//!
//! `E2E_BROWSERS` gives the two browsers, `chromium firefox` by default: a machine without Firefox
//! runs them all with `chromium chromium`.

#[allow(dead_code)]
#[path = "../../../crates/client/examples/ranking/app.rs"]
mod app;
mod common;

use common::{config, device, until};
use std::time::Duration;
use zemdb_client::{ClientConfig, ClientError, Row, Violation};
use zemdb_core::{Schema, Value};
use zemdb_e2e::{ending, Archivist, Browser, Deployment, Device, Ends, Link, Rule, Way, MARK};

const TAB: &str = env!("CARGO_BIN_EXE_tab");

/// The ranking of the friends.
const RANKING: Value = Value::Uuid([7; 16]);

fn browsers() -> [String; 2] {
    let named = std::env::var("E2E_BROWSERS").unwrap_or("chromium firefox".to_string());
    let named: Vec<_> = named.split_whitespace().map(String::from).collect();
    named.try_into().unwrap()
}

/// The schema of the app, each table with the column of the marks, and the notes in the clear: the
/// log is compared with what was written.
fn ranking() -> Schema {
    let mut schema = serde_json::to_value(app::schema()).unwrap();
    for table in schema["tables"].as_array_mut().unwrap() {
        let columns = table["columns"].as_array_mut().unwrap();
        for column in columns.iter_mut() {
            column["encrypted"] = false.into();
        }
        columns.push(serde_json::json!({
            "name": MARK, "data_type": "String", "nullable": false, "encrypted": false,
        }));
    }
    serde_json::from_value(schema).unwrap()
}

/// As [`config`], with writes that wait for longer than the test does: one of unknown end is of a
/// page that is gone, and never of a deadline.
fn patient(person: &str) -> ClientConfig {
    ClientConfig {
        write_timeout: Duration::from_secs(600),
        ..config(person)
    }
}

async fn tab(deployment: &Deployment, browser: &Browser, name: &str, person: &str) -> Device {
    let url = deployment.url();
    let tab = deployment.tab(TAB, browser, name, &url, patient(person));
    tab.await.unwrap()
}

fn round_id(round: u8) -> Value {
    Value::Uuid([round; 16])
}

fn vote(device: &Device, round: u8, candidate: &str) -> Ends {
    let row = Row::new()
        .with("ranking_id", RANKING)
        .with("round_id", round_id(round))
        .with("candidate", candidate);
    device.insert("votes", row)
}

async fn join(device: &Device, name: &str) {
    let row = Row::new()
        .with("ranking_id", RANKING)
        .with("display_name", name);
    device.insert("members", row).await.unwrap().unwrap();
}

/// `host` opens a ranking with `rounds`, and everyone joins it.
async fn play(host: &Device, others: &[&Device], rounds: u8) {
    let ranking = Row::new().with("ranking_id", RANKING).with("name", "Mus");
    host.insert("rankings", ranking).await.unwrap().unwrap();
    join(host, "Host").await;
    for (n, other) in others.iter().enumerate() {
        join(other, &format!("Member {n}")).await;
    }
    for round in 0..rounds {
        let row = Row::new()
            .with("ranking_id", RANKING)
            .with("round_id", round_id(round))
            .with("title", format!("Round {round}"))
            .with("notes", "The one who loses pays for dinner");
        host.insert("rounds", row).await.unwrap().unwrap();
    }
}

fn rejected(violation: Violation) -> Result<(), ClientError> {
    Err(ClientError::ConstraintViolation(violation))
}

/// Ends a test that passes.
async fn end(
    deployment: Deployment,
    archivist: Archivist,
    devices: Vec<Device>,
    browsers: Vec<Browser>,
) {
    for device in devices {
        device.stop().await.unwrap();
    }
    for browser in browsers {
        browser.stop().await.unwrap();
    }
    archivist.stop().await.unwrap();
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn browsers_and_natives_that_vote_at_once_converge_on_the_log() {
    let deployment = Deployment::start("browsers", &[]).await.unwrap();
    let empty = serde_json::json!({});
    deployment.create_room_of(ranking(), empty).await.unwrap();
    let archivist = deployment.archivist().await.unwrap();
    let [one, other] = browsers();
    let (one, other) = tokio::join!(deployment.browser(&one), deployment.browser(&other));
    let (one, other) = (one.unwrap(), other.unwrap());
    let carla = device(&deployment, "carla", "carla").await;
    let devices = [
        tab(&deployment, &one, "ana-tab", "ana").await,
        tab(&deployment, &other, "beto-tab", "beto").await,
        // Another device of Ana, who has one vote in each round.
        device(&deployment, "ana-phone", "ana").await,
        device(&deployment, "dani", "dani").await,
    ];
    let members = [&devices[0], &devices[1], &devices[3]];
    play(&carla, &members, 11).await;
    // Of the eleven rounds, the last is for the votes that the schema refuses.
    let mut votes = Vec::new();
    for round in 0..10 {
        votes.push(vote(&carla, round, "ana"));
        votes.extend(devices.iter().map(|device| vote(device, round, "carla")));
    }
    votes.push(vote(&devices[0], 10, "nobody"));
    votes.push(vote(&devices[3], 10, "nobody"));
    let mut ends = Vec::new();
    for vote in votes {
        ends.push(vote.await.unwrap());
    }
    let count = |end| ends.iter().filter(|ended| **ended == end).count();
    assert_eq!(count(Ok(())), 40);
    assert_eq!(count(rejected(Violation::Duplicate)), 10);
    let constraint = "votes_candidate".to_string();
    assert_eq!(count(rejected(Violation::ForeignKey { constraint })), 2);
    let mut all = Vec::from(devices);
    all.push(carla);
    let mut ending = ending(&deployment, &archivist, &all).await.unwrap();
    ending.verify().unwrap();
    assert_eq!(ending.replicas[1].tables["votes"].len(), 40);
    assert!(ending.writes.iter().all(|written| written.end.is_some()));
    // The same, with a vote less in a tab.
    let votes = ending.replicas[1].tables.get_mut("votes").unwrap();
    votes.pop().unwrap();
    let err = ending.verify().unwrap_err().to_string();
    assert!(err.contains("beto-tab has other rows in votes"), "{err}");
    end(deployment, archivist, all, vec![one, other]).await;
}

/// Everything that the server answers waits, and what it is asked arrives. The proxy still gives
/// the page.
fn mute_the_server(network: &Link) {
    network.set(Rule {
        down: Way::Mute,
        ..Rule::default()
    });
}

/// The votes of `tab` in the first `rounds`, once the server gave them their sequences and while
/// their confirmations wait.
async fn votes_in_flight(
    deployment: &Deployment,
    network: &Link,
    tab: &Device,
    rounds: u8,
) -> Vec<Ends> {
    let head = deployment.head().await.unwrap();
    mute_the_server(network);
    let votes = (0..rounds).map(|round| vote(tab, round, "carla")).collect();
    let all = head + u64::from(rounds);
    until("the votes in the log", async || {
        deployment.head().await.unwrap() == all
    })
    .await;
    votes
}

/// Checks that `voter`, whose first vote is in the log and has no known end, has it all the same:
/// the second is a duplicate. And that it goes on writing.
async fn votes_once(voter: &Device, rounds: u8) {
    for round in 0..rounds {
        let again = vote(voter, round, "ana").await.unwrap();
        assert_eq!(again, rejected(Violation::Duplicate));
    }
    vote(voter, rounds, "carla").await.unwrap().unwrap();
}

async fn a_page_reloads(browser: &str) {
    let (deployment, network) = Deployment::start_apart("reload", &[]).await.unwrap();
    let empty = serde_json::json!({});
    deployment.create_room_of(ranking(), empty).await.unwrap();
    let archivist = deployment.archivist().await.unwrap();
    let browser = deployment.browser(browser).await.unwrap();
    let ana = tab(&deployment, &browser, "ana", "ana").await;
    let carla = device(&deployment, "carla", "carla").await;
    play(&carla, &[&ana], 6).await;
    let votes = votes_in_flight(&deployment, &network, &ana, 5).await;
    let reload = ana.reload();
    // The page that wrote is gone, and its replica stays.
    for vote in votes {
        assert_eq!(vote.await.unwrap(), Err(ClientError::OutcomeUnknown));
    }
    network.heal();
    reload.await.unwrap().unwrap();
    votes_once(&ana, 5).await;
    // Without the server, the page still has its replica.
    network.cut();
    ana.reload().await.unwrap().unwrap();
    assert!(!ana.status().await.unwrap().registered);
    assert_eq!(ana.replica().await.unwrap().tables["votes"].len(), 6);
    network.heal();
    let devices = vec![ana, carla];
    let ending = ending(&deployment, &archivist, &devices).await.unwrap();
    ending.verify().unwrap();
    assert_eq!(ending.replicas[0].tables["votes"].len(), 6);
    end(deployment, archivist, devices, vec![browser]).await;
}

async fn a_leader_closes(browser: &str) {
    let (deployment, network) = Deployment::start_apart("leader", &[]).await.unwrap();
    let empty = serde_json::json!({});
    deployment.create_room_of(ranking(), empty).await.unwrap();
    let archivist = deployment.archivist().await.unwrap();
    let browser = deployment.browser(browser).await.unwrap();
    // The first tab that opens has the replica, and the second one reaches it through the first.
    let mut leader = tab(&deployment, &browser, "ana-leads", "ana").await;
    let follower = tab(&deployment, &browser, "ana-follows", "ana").await;
    let carla = device(&deployment, "carla", "carla").await;
    play(&carla, &[&leader], 6).await;
    let votes = votes_in_flight(&deployment, &network, &follower, 5).await;
    leader.kill().unwrap();
    for vote in votes {
        assert_eq!(vote.await.unwrap(), Err(ClientError::OutcomeUnknown));
    }
    network.heal();
    votes_once(&follower, 5).await;
    // The tab opens again, and now it follows.
    leader.open().await.unwrap();
    let again = vote(&leader, 5, "ana").await.unwrap();
    assert_eq!(again, rejected(Violation::Duplicate));
    let devices = vec![leader, follower, carla];
    let ending = ending(&deployment, &archivist, &devices).await.unwrap();
    ending.verify().unwrap();
    assert_eq!(ending.replicas[1].tables["votes"].len(), 6);
    end(deployment, archivist, devices, vec![browser]).await;
}

/// Ana's device gives the snapshot from which that of Beto, new, starts: one of them is a tab, and
/// the other one a process.
async fn a_snapshot_crosses(browser: &str, from_the_tab: bool) {
    let deployment = Deployment::start("snapshot", &[]).await.unwrap();
    let short = serde_json::json!({ "ram_max_ops": 5 });
    deployment.create_room_of(ranking(), short).await.unwrap();
    let archivist = deployment.archivist().await.unwrap();
    let browser = deployment.browser(browser).await.unwrap();
    let person = async |name: &str, in_a_tab: bool| match in_a_tab {
        true => tab(&deployment, &browser, name, name).await,
        false => device(&deployment, name, name).await,
    };
    let ana = person("ana", from_the_tab).await;
    play(&ana, &[], 12).await;
    until("the log is pruned", async || {
        deployment.tail().await.unwrap() > 1
    })
    .await;
    // With the archivist away, the server can only ask Ana, who writes the last operation.
    archivist.away(true);
    vote(&ana, 0, "ana").await.unwrap().unwrap();
    let beto = person("beto", !from_the_tab).await;
    beto.reaches(deployment.head().await.unwrap())
        .await
        .unwrap();
    archivist.away(false);
    let log = deployment.server.log().unwrap();
    let asked: Vec<_> = (log.lines())
        .filter(|line| line.contains("designated to upload a snapshot"))
        .collect();
    assert!(!asked.is_empty(), "{log}");
    assert!(asked.iter().all(|line| line.contains("ana#")), "{asked:?}");
    // Both decide on the rows of the snapshot.
    join(&beto, "Beto").await;
    vote(&beto, 0, "ana").await.unwrap().unwrap();
    let title = Row::new()
        .with("ranking_id", RANKING)
        .with("round_id", round_id(99))
        .with("title", "Round 3")
        .with("notes", "Again");
    let constraint = "rounds_title".to_string();
    let taken = beto.insert("rounds", title).await.unwrap();
    assert_eq!(taken, rejected(Violation::Unique { constraint }));
    let devices = vec![ana, beto];
    let ending = ending(&deployment, &archivist, &devices).await.unwrap();
    ending.verify().unwrap();
    assert_eq!(ending.replicas[1].tables["rounds"].len(), 12);
    end(deployment, archivist, devices, vec![browser]).await;
}

async fn a_tab_loses_its_network(browser: &str) {
    let deployment = Deployment::start("offline-tab", &[]).await.unwrap();
    let empty = serde_json::json!({});
    deployment.create_room_of(ranking(), empty).await.unwrap();
    let archivist = deployment.archivist().await.unwrap();
    let browser = deployment.browser(browser).await.unwrap();
    let network = deployment.link().await.unwrap();
    let url = deployment.url_through(&network);
    let ana = deployment.tab(TAB, &browser, "ana", &url, config("ana"));
    let ana = ana.await.unwrap();
    let carla = device(&deployment, "carla", "carla").await;
    play(&carla, &[&ana], 2).await;
    ana.reaches(deployment.head().await.unwrap()).await.unwrap();
    network.cut();
    until("the tab without its network", async || {
        let worker = ana.status().await.unwrap().worker.unwrap();
        worker.connected == Some(false)
    })
    .await;
    vote(&carla, 0, "ana").await.unwrap().unwrap();
    let offline = vote(&ana, 0, "carla").await.unwrap();
    assert!(matches!(offline, Err(ClientError::Offline(_))));
    assert_eq!(ana.replica().await.unwrap().tables["votes"].len(), 0);
    network.heal();
    ana.reaches(deployment.head().await.unwrap()).await.unwrap();
    vote(&ana, 0, "carla").await.unwrap().unwrap();
    let devices = vec![ana, carla];
    let ending = ending(&deployment, &archivist, &devices).await.unwrap();
    ending.verify().unwrap();
    assert_eq!(ending.log.len(), 7);
    end(deployment, archivist, devices, vec![browser]).await;
}

/// The scenarios of a browser, in the first of [`browsers`] and in the second.
macro_rules! in_each_browser {
    ($($name:ident: $scenario:ident($($given:expr),*);)*) => {
        mod first {
            $(#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $name() {
                super::$scenario(&super::browsers()[0], $($given),*).await;
            })*
        }
        mod second {
            $(#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $name() {
                super::$scenario(&super::browsers()[1], $($given),*).await;
            })*
        }
    };
}

in_each_browser! {
    a_page_that_reloads_with_writes_in_flight_has_them_once: a_page_reloads();
    a_tab_goes_on_when_its_leader_closes_with_its_writes_in_flight: a_leader_closes();
    a_native_starts_from_the_snapshot_of_a_tab: a_snapshot_crosses(true);
    a_tab_starts_from_the_snapshot_of_a_native: a_snapshot_crosses(false);
    a_tab_without_its_network_reads_and_is_offline: a_tab_loses_its_network();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tab_that_fails_fails_the_test_and_says_why() {
    let mut deployment = Deployment::start("tab-fails", &[]).await.unwrap();
    let empty = serde_json::json!({});
    deployment.create_room_of(ranking(), empty).await.unwrap();
    let browser = deployment.browser(&browsers()[0]).await.unwrap();
    let ana = tab(&deployment, &browser, "ana", "ana").await;
    let beto = tab(&deployment, &browser, "beto", "beto").await;
    // What is not an error of the client: the page does not load.
    deployment.caddy.kill().unwrap();
    let err = ana.reload().await.unwrap_err().to_string();
    assert!(err.contains("The tab failed"), "{err}");
    assert!(err.contains("page.reload"), "{err}");
    browser.stop().await.unwrap();
    let err = beto.sync().await.unwrap_err().to_string();
    assert!(err.contains("Its browser ended"), "{err}");
    deployment.start_caddy().await.unwrap();
    deployment.finish().await.unwrap();
}

/// A browser that knew of HTTP/3 would leave the networks of the tests, which are of TCP.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_proxy_does_not_offer_http_3() {
    let deployment = Deployment::start("h3", &[]).await.unwrap();
    let get = deployment.client().unwrap().get(deployment.url());
    let response = get.send().await.unwrap();
    assert_eq!(response.headers().get("alt-svc"), None);
    deployment.finish().await.unwrap();
}
