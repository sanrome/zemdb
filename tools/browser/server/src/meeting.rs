//! The routes of the harness for steps in several pages at once, and for what the server keeps:
//! - `POST /harness/barrier` `{"name", "parties", "wait_ms"}`: waits until `parties` requests
//!   with that name came, within `wait_ms` (30 s by default, at most 120 s), and answers
//!   `{"arrival": i}`, the order in which this one came, from 0; past the wait, 408, with how many
//!   came;
//! - `POST /harness/disk` `{"marks": [...]}`: reads every file of the data directory of the
//!   server, and answers `{"files": n, "marks": {"<mark>": k}}`, in how many files each mark is.

use crate::{text, Harness};
use axum::body::Body;
use axum::http::{Response, StatusCode};
use serde::Deserialize;
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::watch;

const DEFAULT_WAIT_MS: u64 = 30_000;
const MAX_WAIT_MS: u64 = 120_000;

/// The barriers, by name: how many came to each.
#[derive(Default)]
pub(crate) struct Barriers(Mutex<HashMap<String, watch::Sender<usize>>>);

impl Barriers {
    pub(crate) async fn arrive(&self, body: &[u8]) -> Response<Body> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Barrier {
            name: String,
            parties: usize,
            wait_ms: Option<u64>,
        }
        let barrier = match serde_json::from_slice::<Barrier>(body) {
            Ok(barrier) => barrier,
            Err(err) => return text(StatusCode::BAD_REQUEST, err.to_string()),
        };
        let (arrival, mut came) = {
            let mut barriers = self
                .0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let sender = barriers.entry(barrier.name.clone()).or_default();
            let mut arrival = 0;
            sender.send_modify(|came| {
                arrival = *came;
                *came += 1;
            });
            (arrival, sender.subscribe())
        };
        let wait = barrier.wait_ms.unwrap_or(DEFAULT_WAIT_MS).min(MAX_WAIT_MS);
        let parties = barrier.parties;
        let all = async { came.wait_for(|came| *came >= parties).await.is_ok() };
        let all = tokio::time::timeout(Duration::from_millis(wait), all).await;
        match all {
            Ok(true) => text(StatusCode::OK, json!({ "arrival": arrival }).to_string()),
            _ => {
                let came = *came.borrow();
                let (name, parties) = (barrier.name, barrier.parties);
                let said = format!("{came} of {parties} came to the barrier {name} in {wait} ms");
                text(StatusCode::REQUEST_TIMEOUT, said)
            }
        }
    }
}

/// In how many files of the data directory of the server each mark of the body is.
pub(crate) async fn disk(harness: &Harness, body: &[u8]) -> Response<Body> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Disk {
        marks: Vec<String>,
    }
    let marks = match serde_json::from_slice::<Disk>(body) {
        Ok(disk) => disk.marks,
        Err(err) => return text(StatusCode::BAD_REQUEST, err.to_string()),
    };
    if marks.iter().any(String::is_empty) {
        return text(StatusCode::BAD_REQUEST, "an empty mark".to_string());
    }
    let dir = harness.data_dir.clone();
    let counted = tokio::task::spawn_blocking(move || count(&dir, &marks)).await;
    match counted {
        Ok(Ok((files, found))) => {
            let said = json!({ "files": files, "marks": found });
            text(StatusCode::OK, said.to_string())
        }
        Ok(Err(err)) => text(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
        Err(err) => text(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

fn count(dir: &Path, marks: &[String]) -> std::io::Result<(usize, BTreeMap<String, usize>)> {
    let mut found: BTreeMap<String, usize> = marks.iter().map(|mark| (mark.clone(), 0)).collect();
    let (mut files, mut dirs) = (0, vec![PathBuf::from(dir)]);
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir)? {
            let path = entry?.path();
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            // A file that went away meanwhile (a segment pruned, say) holds nothing.
            let Ok(bytes) = std::fs::read(&path) else {
                continue;
            };
            files += 1;
            for (mark, count) in &mut found {
                let mark = mark.as_bytes();
                if bytes.windows(mark.len()).any(|window| window == mark) {
                    *count += 1;
                }
            }
        }
    }
    Ok((files, found))
}
