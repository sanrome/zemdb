//! A client of a scenario, in a process of its own, over a replica on disk: `src/bin/client.rs`,
//! which takes orders by its standard input and answers by its standard output, a JSON in each
//! line. Killed, it opens again on the same directory.

use crate::deployment::with_secrets;
use crate::process::{command, eventually, failed, Process, DEADLINE};
use crate::{read_writes, Change, Replica, Result, Write, Written, MARK};
use async_trait::async_trait;
use futures::future::{BoxFuture, FutureExt};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::io::{BufRead, BufReader, Write as _};
use std::path::PathBuf;
use std::process::{ChildStdin, ChildStdout};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::timeout;
use zemdb_client::{ClientConfig, ClientError, Key, RoomStatus, Row, TokenError, TokenProvider};
use zemdb_core::{ClientId, RoomId, Schema};
use zemdb_server::generate_client_token;

/// How a write ended.
type End = Result<(), ClientError>;

/// The end of what was ordered, to come: an error of the harness, if the process died before.
pub type Ends = BoxFuture<'static, Result<End>>;

/// The first line that a client reads: what it opens.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Setup {
    pub url: String,
    /// Where it keeps its replica and its metadata.
    pub dir: PathBuf,
    /// The file of its [`Registry`](crate::Registry), a new one.
    pub writes: PathBuf,
    pub config: ClientConfig,
    /// That of the room.
    pub schema: Schema,
    /// The socket of its browser, if it is a tab (`src/bin/tab.rs`).
    pub browser: Option<PathBuf>,
}

/// Each line after the first: `ask`, whose [`Reply`] has the same `id`. Those at once run at once.
#[derive(Debug, Serialize, Deserialize)]
pub struct Order {
    pub id: u64,
    pub ask: Ask,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Ask {
    /// Written down in the registry before it is made, and its end before it is answered.
    Write(Write),
    Sync,
    Status,
    /// The rows of the replica, at a single head.
    Replica,
    /// Of a tab: its page loads again and opens its client again, as a person does, with the
    /// writes in flight that it has, whose end nobody has then. No other order may be in flight,
    /// and none goes until it is answered.
    Reload,
}

/// The reply of the order `id`, or, with the id 0, of the open.
#[derive(Debug, Serialize, Deserialize)]
pub struct Reply {
    pub id: u64,
    pub answer: Result<Answer, ClientError>,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Answer {
    Done,
    Status(RoomStatus),
    Replica(Replica),
}

/// The tokens of the clients of the scenarios, which know the secret of the server.
#[derive(Debug)]
pub struct Tokens(pub String);

#[async_trait]
impl TokenProvider for Tokens {
    async fn token(&self, client: &ClientId, room: &RoomId) -> Result<String, TokenError> {
        let ttl = Duration::from_secs(600);
        Ok(generate_client_token(client, room, ttl, &self.0))
    }
}

type Answered = Result<Answer, ClientError>;

/// Those who wait for a reply, by its id: none, once the process closed its output.
type Waiting = Arc<Mutex<Option<HashMap<u64, oneshot::Sender<Answered>>>>>;

/// The client of a person in the room of the scenario ([`Deployment::device`](
/// crate::Deployment::device)).
#[derive(Debug)]
pub struct Device {
    name: String,
    program: String,
    ca: PathBuf,
    /// That of its last run.
    setup: Setup,
    /// How many times it started, which numbers the files of its runs.
    started: usize,
    /// The registries of the runs that opened.
    registries: Vec<PathBuf>,
    run: Option<Run>,
    /// How many orders it got, and how many writes, which number them.
    orders: AtomicU64,
    marks: AtomicU64,
}

/// A process, and what goes to it and comes from it.
#[derive(Debug)]
struct Run {
    process: Process,
    input: Mutex<ChildStdin>,
    waiting: Waiting,
}

impl Device {
    pub(crate) fn new(name: &str, program: &str, ca: PathBuf, setup: Setup) -> Self {
        Self {
            name: name.to_string(),
            program: program.to_string(),
            ca,
            setup,
            started: 0,
            registries: Vec::new(),
            run: None,
            orders: AtomicU64::new(0),
            marks: AtomicU64::new(0),
        }
    }

    /// Starts its process, once the one before was killed, on the same directory, and waits until
    /// the room is open.
    pub async fn open(&mut self) -> Result<()> {
        if self
            .run
            .as_mut()
            .is_some_and(|run| run.process.running().is_ok())
        {
            return Err(format!("{} still runs", self.name).into());
        }
        self.started += 1;
        let n = self.started;
        let dir = self.setup.dir.clone();
        std::fs::create_dir_all(&dir)?;
        self.setup.writes = dir.join(format!("writes-{n}"));
        let mut command = command(&self.program);
        command.env("SSL_CERT_FILE", &self.ca);
        with_secrets(&mut command);
        let log = dir.join(format!("{n}.log"));
        let (process, input, output) = Process::start_talking(&self.name, command, log)?;
        let (opened, open) = oneshot::channel();
        let waiting: Waiting = Arc::new(Mutex::new(Some(HashMap::from([(0, opened)]))));
        let mut run = Run {
            process,
            input: Mutex::new(input),
            waiting: Arc::clone(&waiting),
        };
        std::thread::spawn(move || deliver(output, &waiting));
        // One that ended did not read it: the lack of a reply says so.
        let _ = run.tell(&self.setup);
        let late = |_| format!("{} did not open in {DEADLINE:?}", self.name);
        match timeout(DEADLINE, open).await.map_err(late)? {
            Ok(Ok(_)) => {}
            Ok(Err(err)) => return Err(format!("{} did not open: {err}", self.name).into()),
            Err(_) => return Err(run.process.ended_before("it opened").await),
        }
        self.registries.push(self.setup.writes.clone());
        self.run = Some(run);
        Ok(())
    }

    pub fn pid(&self) -> Option<u32> {
        Some(self.run.as_ref()?.process.pid())
    }

    /// Kills its process (`SIGKILL`). What it had not answered is an error.
    pub fn kill(&mut self) -> Result<()> {
        self.run.as_mut().ok_or("It never opened")?.process.kill()
    }

    /// Ends its process, which has to end well: it closes its client first.
    pub async fn stop(mut self) -> Result<()> {
        let Run { process, input, .. } = self.run.take().ok_or("It never opened")?;
        drop(input);
        process.wait().await
    }

    /// The writes of all its runs.
    pub fn writes(&self) -> Result<Vec<Written>> {
        let writes: Result<Vec<_>> = self
            .registries
            .iter()
            .map(|path| read_writes(path))
            .collect();
        Ok(writes?.concat())
    }

    /// Orders the insert of `row`, with its mark. The order is out when this returns.
    pub fn insert(&self, table: &str, row: Row) -> Ends {
        self.write(table, |mark| Change::Insert {
            row: row.with(MARK, mark),
        })
    }

    /// As [`insert`](Self::insert), of an update.
    pub fn update(&self, table: &str, key: Key, changes: Row) -> Ends {
        self.write(table, |mark| Change::Update {
            key,
            changes: changes.with(MARK, mark),
        })
    }

    /// As [`insert`](Self::insert), of a delete.
    pub fn delete(&self, table: &str, key: Key) -> Ends {
        self.write(table, |_| Change::Delete { key })
    }

    fn write(&self, table: &str, change: impl FnOnce(&str) -> Change) -> Ends {
        let n = self.marks.fetch_add(1, Ordering::Relaxed) + 1;
        let mark = format!("{}-{n}", self.name);
        self.done(Ask::Write(Write {
            change: change(&mark),
            owner: self.setup.config.person.clone(),
            table: table.to_string(),
            mark,
        }))
    }

    pub fn sync(&self) -> Ends {
        self.done(Ask::Sync)
    }

    /// Loads the page of a tab again. The order is out when this returns.
    pub fn reload(&self) -> Ends {
        self.done(Ask::Reload)
    }

    pub async fn status(&self) -> Result<RoomStatus> {
        match self.order(Ask::Status).await?? {
            Answer::Status(status) => Ok(status),
            other => Err(format!("Not a status: {other:?}").into()),
        }
    }

    /// The rows of its replica, with or without a network.
    pub async fn replica(&self) -> Result<Replica> {
        match self.order(Ask::Replica).await?? {
            Answer::Replica(replica) => Ok(Replica {
                name: self.name.clone(),
                ..replica
            }),
            other => Err(format!("Not a replica: {other:?}").into()),
        }
    }

    /// Waits until its replica is at `head` or past it, without asking it to catch up.
    pub async fn reaches(&self, head: u64) -> Result<()> {
        eventually(&format!("{} at {head}", self.name), || async {
            let status = self.status().await?;
            Ok((status.head_seq.get() >= head).then_some(()))
        })
        .await
    }

    fn done(&self, ask: Ask) -> Ends {
        let answer = self.order(ask);
        async { Ok(answer.await?.map(drop)) }.boxed()
    }

    /// The answer to `ask`, to come: an error with the log of the process, if it ended before or if
    /// it takes too long, which is longer than a write does.
    fn order(&self, ask: Ask) -> impl Future<Output = Result<Answered>> + Send {
        let id = self.orders.fetch_add(1, Ordering::Relaxed) + 1;
        let (name, asked) = (self.name.clone(), format!("{ask:?}"));
        let run = self.run.as_ref().map(|run| {
            let answer = run.order(Order { id, ask });
            (run.process.log_path(), answer)
        });
        async move {
            let (log, answer) = run.ok_or("It never opened")?;
            let did = match timeout(DEADLINE, answer).await {
                Ok(Ok(answer)) => return Ok(answer),
                Ok(Err(_)) => format!("ended before it answered {asked}"),
                Err(_) => format!("did not answer {asked} in {DEADLINE:?}"),
            };
            Err(failed(&name, &log, &did))
        }
    }
}

impl Run {
    fn order(&self, order: Order) -> oneshot::Receiver<Answered> {
        let (reply, answer) = oneshot::channel();
        // Without anyone who waits, the reply is dropped, which the answer says.
        if let Some(waiting) = lock(&self.waiting).as_mut() {
            waiting.insert(order.id, reply);
        }
        // One that ended does not read it, and those who wait know once its output closes.
        let _ = self.tell(&order);
        answer
    }

    /// Writes `line` to the process.
    fn tell(&self, line: &impl Serialize) -> Result<()> {
        let line = serde_json::to_string(line)? + "\n";
        Ok(lock(&self.input).write_all(line.as_bytes())?)
    }
}

/// Gives each reply of the process to who waits for it, until it closes its output.
fn deliver(output: ChildStdout, waiting: &Waiting) {
    for line in BufReader::new(output).lines() {
        let reply = line.map(|line| serde_json::from_str::<Reply>(&line));
        // What is not a reply ends it: those who wait get an error.
        let Ok(Ok(Reply { id, answer })) = reply else {
            break;
        };
        let reply = lock(waiting)
            .as_mut()
            .and_then(|waiting| waiting.remove(&id));
        if let Some(reply) = reply {
            let _ = reply.send(answer);
        }
    }
    lock(waiting).take();
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
