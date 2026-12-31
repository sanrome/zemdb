//! The clients of the scenarios and their rows, in the schema of [`zemdb_e2e::board`], and how a
//! scenario ends. Each file of tests uses a part.

#![allow(dead_code)]

use std::time::{Duration, SystemTime, UNIX_EPOCH};
use zemdb_client::{ClientConfig, Key, Row};
use zemdb_e2e::{ending, Archivist, Deployment, Device, Ending};

/// The longest that a condition may take: it only cuts a test that hangs.
const LIMIT: Duration = Duration::from_secs(60);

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

/// Waits until `is`, which is `what`.
pub async fn until(what: &str, mut is: impl AsyncFnMut() -> bool) {
    let holds = async {
        while !is().await {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    let held = tokio::time::timeout(LIMIT, holds).await;
    held.unwrap_or_else(|_| panic!("Not {what} in {LIMIT:?}"));
}

/// Ends a scenario that heals: every replica reaches the log by itself, which verifies them and
/// every write, and every process ends well.
pub async fn converge(
    deployment: Deployment,
    archivist: Archivist,
    devices: Vec<Device>,
) -> Ending {
    let ending = ending(&deployment, &archivist, &devices).await.unwrap();
    ending.verify().unwrap();
    for device in devices {
        device.stop().await.unwrap();
    }
    archivist.stop().await.unwrap();
    deployment.finish().await.unwrap();
    ending
}

/// The milliseconds of the clock.
fn now() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_millis().try_into().unwrap()
}

/// The seeds of a long test: as many as `E2E_SEEDS`, or `count`, from `E2E_SEED`, or from the
/// clock. Each is printed before it runs. It repeats what the test chooses, and not how the
/// processes interleave.
pub fn seeds(count: u64) -> impl Iterator<Item = u64> {
    let setting = |name| std::env::var(name).ok().map(|value| value.parse().unwrap());
    let first: u64 = setting("E2E_SEED").unwrap_or_else(now);
    let count = setting("E2E_SEEDS").unwrap_or(count);
    (0..count)
        .map(move |n| first.wrapping_add(n))
        .inspect(|seed| {
            println!("E2E_SEED={seed} E2E_SEEDS=1 repeats what this run chooses");
        })
}
