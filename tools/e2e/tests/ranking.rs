//! The scenarios of the reference app against the deployed server: the binary behind Caddy, with
//! the devices in a process of their own, which reach it with TLS.

use zemdb_e2e::Deployment;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_replica_reaches_the_same_standings() {
    let deployment = Deployment::start("standings", &[]).await.unwrap();
    let app = deployment.client_process(env!("CARGO_BIN_EXE_ranking"));
    app.unwrap().wait().await.unwrap();
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scenario_that_does_not_hold_fails_and_says_why() {
    // The room of the friends is there already: the scenario finds a conflict.
    let deployment = Deployment::start("conflict", &[]).await.unwrap();
    let run = || deployment.client_process(env!("CARGO_BIN_EXE_ranking"));
    run().unwrap().wait().await.unwrap();
    let err = run().unwrap().wait().await.unwrap_err().to_string();
    assert!(err.contains("409"), "{err}");
    deployment.finish().await.unwrap();
}
