//! The harness itself: a deployment that does not start, or that dies, fails the test and says
//! why, and nothing it started outlives a test that fails.

use std::path::Path;
use std::process::Command;
use zemdb_e2e::{alive, Deployment, ADMIN_SECRET};

/// A request to the Control Plane through the proxy, with the CA of `deployment`: its status.
async fn admin(deployment: &Deployment, path: &str, body: Option<&str>) -> u16 {
    let url = format!("{}/admin/{path}", deployment.url());
    let client = deployment.client().unwrap();
    let request = match body {
        Some(body) => client.post(url).body(body.to_string()),
        None => client.get(url),
    };
    let request = request
        .bearer_auth(ADMIN_SECRET)
        .header("content-type", "application/json");
    request.send().await.unwrap().status().as_u16()
}

/// Creates the room `room`, of a schema with a table.
async fn create_room(deployment: &Deployment) {
    let table = zemdb_core::TableSchema::builder("items")
        .primary_key("id", zemdb_core::DataType::Int)
        .column("text", zemdb_core::DataType::String);
    let schema = zemdb_core::Schema::builder().table(table).build();
    let schema = serde_json::json!({ "schema_id": "s", "schema": schema }).to_string();
    let room = r#"{"room_id":"room","schema_id":"s"}"#;
    assert_eq!(admin(deployment, "schemas", Some(&schema)).await, 201);
    assert_eq!(admin(deployment, "rooms", Some(room)).await, 201);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_does_not_start_fails_and_says_why() {
    let started = Deployment::start("bad-setting", &[("ZEMDB_MAX_CONNECTIONS", "none")]).await;
    let err = started.map(drop).unwrap_err().to_string();
    assert!(err.contains("exit status: 1"), "{err}");
    assert!(err.contains("ZEMDB_MAX_CONNECTIONS"), "{err}");
    let log = err.split("Its log, ").nth(1).unwrap();
    let dir = Path::new(log.split(":\n").next().unwrap()).parent();
    std::fs::remove_dir_all(dir.unwrap()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_or_a_proxy_that_dies_meanwhile_fails_the_end_of_the_test() {
    for proxy in [false, true] {
        let deployment = Deployment::start("dies", &[]).await.unwrap();
        let pid = match proxy {
            false => deployment.server.pid(),
            true => deployment.caddy.pid(),
        };
        let kill = Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status();
        assert!(kill.unwrap().success());
        let dir = deployment.dir().to_path_buf();
        let err = deployment.finish().await.unwrap_err().to_string();
        assert!(err.contains("signal: 9"), "{err}");
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_outlives_a_test_that_fails_and_its_files_stay() {
    let deployment = Deployment::start("fails", &[]).await.unwrap();
    let pids = [deployment.server.pid(), deployment.caddy.pid()];
    let dir = deployment.dir().to_path_buf();
    assert!(pids.into_iter().all(alive));
    let test = tokio::spawn(async move {
        assert_eq!(deployment.url(), "", "a check that fails");
    });
    assert!(test.await.unwrap_err().is_panic());
    assert!(!pids.into_iter().any(alive));
    assert!(dir.join("1-server.log").exists() && dir.join("data").exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_is_left_of_a_test_that_passes() {
    let deployment = Deployment::start("passes", &[]).await.unwrap();
    let pids = [deployment.server.pid(), deployment.caddy.pid()];
    let dir = deployment.dir().to_path_buf();
    deployment.finish().await.unwrap();
    assert!(!pids.into_iter().any(alive));
    assert!(!dir.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_killed_or_stopped_starts_again_on_its_data_and_its_port() {
    let mut deployment = Deployment::start("again", &[]).await.unwrap();
    create_room(&deployment).await;
    for kill in [true, false] {
        let pid = deployment.server.pid();
        match kill {
            true => deployment.server.kill().unwrap(),
            false => deployment.server.stop().await.unwrap(),
        }
        assert!(!alive(pid));
        // The proxy goes on, and answers for the server.
        assert_eq!(admin(&deployment, "rooms/room", None).await, 502);
        deployment.start_server().await.unwrap();
        assert_eq!(admin(&deployment, "rooms/room", None).await, 200);
    }
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proxy_killed_starts_again_with_its_certificate_and_its_port() {
    let mut deployment = Deployment::start("proxy-again", &[]).await.unwrap();
    // A client that trusts the CA of the first start.
    let client = deployment.client().unwrap();
    deployment.caddy.kill().unwrap();
    assert!(client.get(deployment.url()).send().await.is_err());
    deployment.start_caddy().await.unwrap();
    client.get(deployment.url()).send().await.unwrap();
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_starts_again_with_the_settings_of_the_test() {
    let quiet = [("RUST_LOG", "off")];
    let mut deployment = Deployment::start("settings", &quiet).await.unwrap();
    // The line of the address alone.
    let log = deployment.server.log().unwrap();
    assert_eq!(log.lines().count(), 1, "{log}");
    deployment.server.stop().await.unwrap();
    deployment.start_server().await.unwrap();
    assert_eq!(deployment.server.log().unwrap(), log);
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_or_a_proxy_that_still_runs_is_not_started_again() {
    let mut deployment = Deployment::start("second", &[]).await.unwrap();
    // Those that run stay.
    let pids = [deployment.server.pid(), deployment.caddy.pid()];
    let server = deployment.start_server().await.unwrap_err().to_string();
    let caddy = deployment.start_caddy().await.unwrap_err().to_string();
    assert!(server.contains("server still runs"), "{server}");
    assert!(caddy.contains("proxy still runs"), "{caddy}");
    assert_eq!([deployment.server.pid(), deployment.caddy.pid()], pids);
    deployment.finish().await.unwrap();
}
