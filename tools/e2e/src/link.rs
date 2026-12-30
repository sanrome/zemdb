//! A network between two processes, which a test breaks and heals: a front on a port of its own
//! that forwards each connection, without knowing what goes through it.

use crate::Result;
use std::io::{self, ErrorKind};
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// The most that a direction of a connection reads before it passes it on, and so all that it
/// holds: what it does not read stays in the buffers of the sockets, and then the sender waits.
const CHUNK: usize = 64 * 1024;

/// How much of what it passed on the system may hold for an end that does not read, about: by
/// itself it would hold megabytes, which would arrive also through a network muted meanwhile.
const ON_ITS_WAY: u32 = 64 * 1024;

/// How long it waits to take connections again after an error, as without file descriptors.
const PAUSE: Duration = Duration::from_millis(10);

/// What happens to the bytes of a connection in one direction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Way {
    /// They pass as they come.
    #[default]
    Pass,
    /// None passes, nor that an end closed: the connection stays open, and silent. They are not
    /// lost, as TCP would send them again: they arrive once the network heals.
    Mute,
    /// They arrive this much later: each chunk of up to 64 KiB, one after the other.
    Delay(Duration),
    /// So many pass in a second, at least one.
    Rate(u32),
    /// So many pass from now on, and then the connection closes. The last of them may be lost if
    /// the end that gets them does not read, and what it sends does not pass either.
    CutAfter(u64),
}

impl Way {
    /// The most to read at once: what passes in 10 ms, so that a slow one drips.
    fn chunk(self) -> usize {
        match self {
            Self::Rate(rate) => usize::try_from(rate / 100).map_or(CHUNK, |n| n.clamp(1, CHUNK)),
            _ => CHUNK,
        }
    }

    /// How long after it is read a chunk of `len` bytes arrives.
    fn time(self, len: usize) -> Duration {
        match self {
            Self::Delay(delay) => delay,
            Self::Rate(rate) => Duration::from_secs_f64(len as f64 / f64::from(rate.max(1))),
            _ => Duration::ZERO,
        }
    }
}

/// What happens to a connection, in each direction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Rule {
    /// From the end that connected.
    pub up: Way,
    /// To the end that connected.
    pub down: Way,
}

impl Rule {
    pub fn both(way: Way) -> Self {
        Self { up: way, down: way }
    }
}

/// The rule of each connection, by its number.
type Rules = Arc<dyn Fn(usize) -> Rule + Send + Sync>;

/// What the test chose. A connection passes its bytes while it holds the lock of this, and a
/// change waits for them.
struct State {
    /// Whether the new connections are closed at once.
    cut: bool,
    /// How many times it was cut: a connection from before the last one closes.
    cuts: usize,
    /// How many times the rules changed: what a rule counts starts again.
    changes: usize,
    rules: Rules,
}

/// The network in front of a port of this machine. A change holds from when it returns: no byte
/// passes later under the rule before it. What passed before may be on its way still, to an end
/// that did not read it: little (`ON_ITS_WAY`). Dropped, it closes its connections.
///
/// Whoever connects finds the port open also while it is cut or muted, unlike with a machine that
/// is off: the connection closes at once, or stays silent. The server only knows of it once its
/// bytes can go `up`.
pub struct Link {
    port: u16,
    accepted: Arc<AtomicUsize>,
    state: watch::Sender<State>,
    accepting: JoinHandle<()>,
}

impl Link {
    /// A network that works, on a free port, to `port`.
    pub async fn to(port: u16) -> Result<Self> {
        let socket = TcpSocket::new_v4()?;
        // Of the connections that it takes.
        socket.set_send_buffer_size(ON_ITS_WAY)?;
        socket.bind((Ipv4Addr::LOCALHOST, 0).into())?;
        let listener = socket.listen(1024)?;
        let accepted = Arc::new(AtomicUsize::new(0));
        let (state, seen) = watch::channel(State {
            cut: false,
            cuts: 0,
            changes: 0,
            rules: Arc::new(|_| Rule::default()),
        });
        Ok(Self {
            port: listener.local_addr()?.port(),
            accepting: tokio::spawn(accept(listener, port, Arc::clone(&accepted), seen)),
            accepted,
            state,
        })
    }

    /// The port to connect to.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// How many connections it took so far, and so the number of the next one.
    pub fn accepted(&self) -> usize {
        self.accepted.load(Ordering::Relaxed)
    }

    /// Closes every connection that it took, and each new one at once, until it heals.
    pub fn cut(&self) {
        self.state.send_modify(|state| {
            state.cut = true;
            state.cuts += 1;
        });
    }

    /// Gives `rule` to every connection, those that are open and those to come.
    pub fn set(&self, rule: Rule) {
        self.each(move |_| rule);
    }

    /// Gives each connection, open or to come, the rule that `rule` has for its number: they
    /// count from 0, in the order in which they were taken.
    pub fn each(&self, rule: impl Fn(usize) -> Rule + Send + Sync + 'static) {
        self.state.send_modify(|state| {
            state.changes += 1;
            state.rules = Arc::new(rule);
        });
    }

    /// Everything passes again, at once. A connection that was closed stays closed.
    pub fn heal(&self) {
        self.set(Rule::default());
        self.state.send_modify(|state| state.cut = false);
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        // The connections close by themselves, without the state.
        self.accepting.abort();
    }
}

/// Takes the connections and forwards each to `port`, until the test ends.
async fn accept(
    listener: TcpListener,
    port: u16,
    accepted: Arc<AtomicUsize>,
    seen: watch::Receiver<State>,
) {
    loop {
        let Ok((from, _)) = listener.accept().await else {
            tokio::time::sleep(PAUSE).await;
            continue;
        };
        let n = accepted.fetch_add(1, Ordering::Relaxed);
        let cuts = {
            let state = seen.borrow();
            if state.cut {
                continue;
            }
            state.cuts
        };
        let mut seen = seen.clone();
        // Its sockets close once it is cut or an end fails, or both directions end.
        tokio::spawn(async move {
            let goes = |state: &State| state.cuts != cuts || (state.rules)(n).up != Way::Mute;
            seen.wait_for(goes).await.map_err(|_| closed())?;
            let to = connect(port).await?;
            from.set_nodelay(true)?;
            to.set_nodelay(true)?;
            let ((from_end, to_end), (from_other, to_other)) = (from.into_split(), to.into_split());
            let direction = |from, to, way| Direction {
                from,
                to,
                way,
                n,
                cuts,
                seen: seen.clone(),
                changes: 0,
                passed: 0,
            };
            tokio::try_join!(
                direction(from_end, to_other, |rule| rule.up).run(),
                direction(from_other, to_end, |rule| rule.down).run(),
            )
        });
    }
}

/// A direction of a connection.
struct Direction {
    from: OwnedReadHalf,
    to: OwnedWriteHalf,
    way: fn(Rule) -> Way,
    /// The number of its connection.
    n: usize,
    /// How many times the network had been cut when it was taken.
    cuts: usize,
    seen: watch::Receiver<State>,
    /// The change of the rules since which it counts `passed`.
    changes: usize,
    /// How many bytes passed since then.
    passed: u64,
}

impl Direction {
    /// Passes the bytes until their end, and then that end: `to` closes when this is dropped.
    async fn run(mut self) -> io::Result<()> {
        let mut buffer = vec![0; CHUNK];
        loop {
            let len = self.read(&mut buffer).await?;
            // An end that takes no more may have replied before: the other direction goes on.
            if !self.pass(&buffer[..len]).await? || len == 0 {
                return Ok(());
            }
        }
    }

    /// What it has to do now, once it is not muted. An error, if the connection has to close.
    async fn way(&mut self) -> io::Result<Way> {
        loop {
            let way = {
                let state = self.seen.borrow_and_update();
                if state.cuts != self.cuts {
                    return Err(closed());
                }
                if state.changes != self.changes {
                    (self.changes, self.passed) = (state.changes, 0);
                }
                (self.way)((state.rules)(self.n))
            };
            match way {
                Way::Mute => self.seen.changed().await.map_err(|_| closed())?,
                Way::CutAfter(limit) if self.passed >= limit => return Err(closed()),
                way => return Ok(way),
            }
        }
    }

    /// Reads what there is, none at the end.
    async fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        loop {
            let chunk = self.way().await?.chunk();
            tokio::select! {
                changed = self.seen.changed() => changed.map_err(|_| closed())?,
                ready = self.from.readable() => {
                    ready?;
                    match self.from.try_read(&mut buffer[..chunk]) {
                        Err(err) if err.kind() == ErrorKind::WouldBlock => {}
                        read => return read,
                    }
                }
            }
        }
    }

    /// Passes `bytes`, just read, when their time comes. False, if the end does not take them.
    async fn pass(&mut self, bytes: &[u8]) -> io::Result<bool> {
        let read = Instant::now();
        let mut left = bytes;
        loop {
            let way = self.way().await?;
            let ready = async {
                tokio::time::sleep_until(read + way.time(bytes.len())).await;
                self.to.writable().await
            };
            tokio::select! {
                changed = self.seen.changed() => {
                    changed.map_err(|_| closed())?;
                    continue;
                }
                ready = ready => ready?,
            }
            // The lock: a change is either seen here, or waits for the write.
            let state = self.seen.borrow();
            if state.has_changed() {
                continue;
            }
            if left.is_empty() {
                return Ok(true);
            }
            let most = match way {
                Way::CutAfter(limit) => usize::try_from(limit - self.passed).unwrap_or(usize::MAX),
                _ => usize::MAX,
            };
            match self.to.try_write(&left[..left.len().min(most)]) {
                Ok(len) => {
                    left = &left[len..];
                    self.passed += len as u64;
                }
                Err(err) if err.kind() == ErrorKind::WouldBlock => {}
                Err(_) => return Ok(false),
            }
        }
    }
}

/// Connects to `port`.
async fn connect(port: u16) -> io::Result<TcpStream> {
    let socket = TcpSocket::new_v4()?;
    socket.set_send_buffer_size(ON_ITS_WAY)?;
    socket.connect((Ipv4Addr::LOCALHOST, port).into()).await
}

/// The network closes the connection.
fn closed() -> io::Error {
    ErrorKind::ConnectionAborted.into()
}
