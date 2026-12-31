//! Who has the whole log of the room of a scenario, and what is checked with it at the end.

use crate::deployment::AUTH_SECRET;
use crate::process::DEADLINE;
use crate::{verify, Deployment, Device, Replica, Result, Tokens, Written, ROOM};
use async_trait::async_trait;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use zemdb_client::{
    endpoint, ClientConfig, FileMetadata, RoomHandle, TransportClient, TransportError, ZemdbClient,
};
use zemdb_core::{
    decode_message, encode_message, ClientMessage, Operation, RoomId, Schema, SequencedOperation,
    ServerMessage,
};
use zemdb_storage::{DiskStorageEngine, DiskStorageOptions};

/// The operations of a log, by their sequences, or what is wrong in it.
#[derive(Debug)]
struct Log(Result<BTreeMap<u64, Operation>, String>);

impl Log {
    /// Adds `ops`, which may have come before.
    fn take(&mut self, ops: Vec<SequencedOperation>) {
        for SequencedOperation { seq, op } in ops {
            let Ok(log) = &mut self.0 else {
                return;
            };
            let logged = log.entry(seq.get()).or_insert_with(|| op.clone());
            if *logged != op {
                let seq = seq.get();
                self.0 = Err(format!("Two operations at {seq}: {logged:?} and {op:?}"));
            }
        }
    }

    /// The whole log up to `head`.
    fn up_to(&self, head: u64) -> Result<Vec<SequencedOperation>> {
        let log = self.0.as_ref().map_err(String::clone)?;
        let ops = (1..=head).map(|seq| match log.get(&seq) {
            Some(op) => Ok(SequencedOperation::new(seq, op.clone())),
            None => Err(format!("The archivist did not receive {seq}").into()),
        });
        ops.collect()
    }
}

/// The network of the archivist: straight to the server, with each operation that comes from it
/// written down.
#[derive(Debug)]
struct Recorder {
    url: String,
    http: reqwest::Client,
    log: Arc<Mutex<Log>>,
    away: Arc<AtomicBool>,
}

#[async_trait]
impl TransportClient for Recorder {
    async fn send(&self, message: &ClientMessage, token: &str) -> Result<Vec<u8>, TransportError> {
        if self.away.load(Ordering::Relaxed) {
            return Err(TransportError("The archivist is away".to_string()));
        }
        let exchange = async {
            let request = self.http.post(format!("{}{}", self.url, endpoint(message)));
            let request = request.bearer_auth(token).body(encode_message(message)?);
            let reply = request.send().await?.bytes().await?.to_vec();
            Result::<_>::Ok(reply)
        };
        let reply = (exchange.await).map_err(|err| TransportError(err.to_string()))?;
        if let Ok(ServerMessage::SyncBatch { ops, .. }) = decode_message(&reply) {
            let mut log = self.log.lock().unwrap_or_else(PoisonError::into_inner);
            log.take(ops);
        }
        Ok(reply)
    }
}

/// A client in the process of the test that writes nothing and follows the room closely, so that
/// it receives each operation before the server prunes it.
pub struct Archivist {
    client: ZemdbClient,
    room: RoomHandle,
    log: Arc<Mutex<Log>>,
    away: Arc<AtomicBool>,
}

impl Archivist {
    pub(crate) async fn open(url: String, dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let log = Arc::new(Mutex::new(Log(Ok(BTreeMap::new()))));
        let away = Arc::new(AtomicBool::new(false));
        let http = reqwest::Client::builder().no_proxy().timeout(DEADLINE);
        let recorder = Recorder {
            url,
            http: http.build()?,
            log: Arc::clone(&log),
            away: Arc::clone(&away),
        };
        let config = ClientConfig {
            heartbeat_interval: Duration::from_millis(100),
            retry_base: Duration::from_millis(100),
            retry_max: Duration::from_millis(500),
            ..ClientConfig::new("archivist")
        };
        let storage = DiskStorageEngine::new(DiskStorageOptions::new(dir.join("replica")))?;
        let metadata = FileMetadata::new(dir.join("metadata"));
        let tokens = Tokens(AUTH_SECRET.to_string());
        let client = ZemdbClient::open(config, storage, metadata, recorder, tokens, None).await?;
        let room = client.room(RoomId::new(ROOM)?).await?;
        Ok(Self {
            client,
            room,
            log,
            away,
        })
    }

    /// Leaves it without its network, or gives it back, for less than its lease: the server keeps
    /// for it what it lacks of the log, and asks a client that wrote after it for the snapshot of a
    /// new one, and not the archivist.
    pub fn away(&self, away: bool) {
        self.away.store(away, Ordering::Relaxed);
    }

    /// The whole log up to `head`, which the server reached.
    pub async fn log(&self, head: u64) -> Result<Vec<SequencedOperation>> {
        self.room.sync().await?;
        let log = self.log.lock().unwrap_or_else(PoisonError::into_inner);
        log.up_to(head)
    }

    pub async fn stop(self) -> Result<()> {
        Ok(self.client.shutdown().await?)
    }
}

/// What there is at the end of a scenario, once its faults are healed.
#[derive(Debug)]
pub struct Ending {
    /// That of the room.
    pub schema: Schema,
    pub log: Vec<SequencedOperation>,
    pub writes: Vec<Written>,
    pub replicas: Vec<Replica>,
}

impl Ending {
    /// Checks it all ([`verify`]).
    pub fn verify(&self) -> Result<()> {
        verify(&self.schema, &self.log, &self.writes, &self.replicas)
    }
}

/// Waits until every one of `devices` is by itself at the head of the server, and gives the ending
/// of the scenario at that head. The caller waited for the end of every write it ordered, or killed
/// its client: a write that one left on its way may still arrive, and then the replicas have to
/// reach it too.
pub async fn ending(
    deployment: &Deployment,
    archivist: &Archivist,
    devices: &[Device],
) -> Result<Ending> {
    let deadline = Instant::now() + DEADLINE;
    let (head, replicas) = loop {
        let head = deployment.head().await?;
        let mut replicas = Vec::new();
        for device in devices {
            device.reaches(head).await?;
            replicas.push(device.replica().await?);
        }
        if replicas.iter().all(|replica| replica.head == head) {
            break (head, replicas);
        }
        // As if the server lost what it had given them.
        if Instant::now() > deadline {
            let heads: Vec<_> = replicas.iter().map(|replica| replica.head).collect();
            return Err(format!("The server is at {head}, and the replicas at {heads:?}").into());
        }
    };
    let writes: Result<Vec<_>> = devices.iter().map(Device::writes).collect();
    Ok(Ending {
        schema: deployment.schema(),
        log: archivist.log(head).await?,
        writes: writes?.concat(),
        replicas,
    })
}

#[cfg(test)]
#[path = "tests/archivist.rs"]
mod tests;
