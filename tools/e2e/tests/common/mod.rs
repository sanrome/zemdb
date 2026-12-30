//! The clients of the scenarios and their rows, in the schema of [`zemdb_e2e::board`].

use std::time::Duration;
use zemdb_client::{ClientConfig, Key, Row};
use zemdb_e2e::{Deployment, Device};

pub const CLIENT: &str = env!("CARGO_BIN_EXE_client");

/// Of `person`, soon up to date. Its replica decides every write, none is refused before.
pub fn config(person: &str) -> ClientConfig {
    ClientConfig {
        heartbeat_interval: Duration::from_millis(100),
        retry_base: Duration::from_millis(100),
        retry_max: Duration::from_millis(500),
        precheck: false,
        ..ClientConfig::new(person)
    }
}

pub async fn device(deployment: &Deployment, name: &str, person: &str) -> Device {
    let url = deployment.url();
    let device = deployment.device(CLIENT, name, &url, config(person));
    device.await.unwrap()
}

pub fn team(id: i64, name: &str) -> Row {
    Row::new().with("id", id).with("name", name)
}

pub fn id(id: i64) -> Key {
    Key::new().with("id", id)
}
