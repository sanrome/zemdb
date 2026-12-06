//! The channels and the locks of the Workers of an origin, in memory, as the browser has them for
//! the protocol between the tabs: a `BroadcastChannel` delivers what one sends to every other
//! channel of its name open at that moment, in the order each sends it, and the Web Locks grant
//! the queue of each lock in its order, a request in shared mode only while no agent holds the
//! lock in exclusive mode, and release the locks of an agent that ends.

use async_trait::async_trait;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::{oneshot, Notify};
use zemdb_client::dispatch::{Channel, Channels, Locks, Received};
use zemdb_client::ClientError;

/// An origin of the browser, whose agents ([`TestTab`]) open channels and take locks.
pub struct TestBrowser<B> {
    origin: Arc<Mutex<Origin<B>>>,
}

impl<B> Default for TestBrowser<B> {
    fn default() -> Self {
        Self {
            origin: Arc::new(Mutex::new(Origin {
                last: 0,
                ended: HashSet::new(),
                channels: HashMap::new(),
                locks: HashMap::new(),
            })),
        }
    }
}

impl<B> TestBrowser<B> {
    pub fn new() -> Self {
        Self::default()
    }

    /// A new agent of the origin: the Worker of a tab.
    pub fn tab(&self) -> TestTab<B> {
        let agent = lock(&self.origin).next_id();
        TestTab {
            origin: Arc::clone(&self.origin),
            agent,
        }
    }

    /// How many channels of `name` are open.
    pub fn channels(&self, name: &str) -> usize {
        let origin = lock(&self.origin);
        origin
            .channels
            .values()
            .filter(|open| open.name == name)
            .count()
    }
}

struct Origin<B> {
    /// The last id given to an agent, a channel or a request of a lock.
    last: u64,
    /// The agents that ended.
    ended: HashSet<u64>,
    /// The channels open, by their ids.
    channels: HashMap<u64, Open<B>>,
    /// The locks, by their names.
    locks: HashMap<String, Lock>,
}

/// A channel open: its name, its agent, what it received and the test did not take yet, and what
/// wakes the test that waits for it.
struct Open<B> {
    name: String,
    agent: u64,
    queue: VecDeque<Received<B>>,
    arrived: Arc<Notify>,
}

/// A lock: the request that holds it in exclusive mode, with its agent, and the queue of the
/// requests that wait for it.
#[derive(Default)]
struct Lock {
    held: Option<(u64, u64)>,
    queue: VecDeque<Ask>,
}

/// A request of a lock that waits, with its agent, its mode, and what tells it that it came.
struct Ask {
    id: u64,
    agent: u64,
    shared: bool,
    grant: oneshot::Sender<()>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl<B> Origin<B> {
    fn next_id(&mut self) -> u64 {
        self.last += 1;
        self.last
    }

    /// Grants the queue of the lock of `name` in its order, up to the first request that waits:
    /// an exclusive one is held until it is released, and a shared one is released at once.
    fn grant(&mut self, name: &str) {
        let Some(lock) = self.locks.get_mut(name) else {
            return;
        };
        while lock.held.is_none() {
            let Some(ask) = lock.queue.pop_front() else {
                break;
            };
            if !ask.shared {
                lock.held = Some((ask.id, ask.agent));
            }
            // A request whose agent stopped waiting leaves the queue once it is dropped.
            let _ = ask.grant.send(());
        }
    }

    /// Takes the request `id` of the lock of `name` out of its queue, or releases the lock if it
    /// holds it, and grants what comes next.
    fn release(&mut self, name: &str, id: u64) {
        if let Some(lock) = self.locks.get_mut(name) {
            lock.queue.retain(|ask| ask.id != id);
            if lock.held.is_some_and(|(held, _)| held == id) {
                lock.held = None;
            }
        }
        self.grant(name);
    }
}

/// An agent of an origin: the Worker of a tab, with its channels and its locks.
pub struct TestTab<B> {
    origin: Arc<Mutex<Origin<B>>>,
    agent: u64,
}

impl<B> TestTab<B> {
    /// Ends the agent, as a Worker that terminates: its channels close, its locks are released,
    /// and its requests leave their queues, without coming.
    pub fn end(&self) {
        let mut origin = lock(&self.origin);
        origin.ended.insert(self.agent);
        origin.channels.retain(|_, open| open.agent != self.agent);
        let names = origin.locks.keys().cloned().collect::<Vec<_>>();
        for name in names {
            let lock = origin.locks.get_mut(&name).unwrap();
            lock.queue.retain(|ask| ask.agent != self.agent);
            if lock.held.is_some_and(|(_, agent)| agent == self.agent) {
                lock.held = None;
            }
            origin.grant(&name);
        }
    }

    /// Asks for the lock of `name` in its mode: what releases it, or takes the request out of the
    /// queue, once dropped, and what tells that it came, unless the agent ended.
    fn ask(
        &self,
        name: &str,
        shared: bool,
    ) -> Result<(TestHeld<B>, oneshot::Receiver<()>), ClientError> {
        let mut origin = lock(&self.origin);
        if origin.ended.contains(&self.agent) {
            return Err(ClientError::Config("The Worker ended".to_string()));
        }
        let (grant, granted) = oneshot::channel();
        let (id, agent) = (origin.next_id(), self.agent);
        let ask = Ask {
            id,
            agent,
            shared,
            grant,
        };
        origin
            .locks
            .entry(name.to_string())
            .or_default()
            .queue
            .push_back(ask);
        origin.grant(name);
        let held = TestHeld {
            origin: Arc::clone(&self.origin),
            name: name.to_string(),
            id,
        };
        Ok((held, granted))
    }
}

impl<B: Clone + Send + 'static> Channels<B> for TestTab<B> {
    type Channel = TestChannel<B>;

    fn open(&self, name: &str) -> Result<TestChannel<B>, ClientError> {
        let mut origin = lock(&self.origin);
        if origin.ended.contains(&self.agent) {
            return Err(ClientError::Config("The Worker ended".to_string()));
        }
        let (id, arrived) = (origin.next_id(), Arc::new(Notify::new()));
        let open = Open {
            name: name.to_string(),
            agent: self.agent,
            queue: VecDeque::new(),
            arrived: Arc::clone(&arrived),
        };
        origin.channels.insert(id, open);
        Ok(TestChannel {
            origin: Arc::clone(&self.origin),
            id,
            arrived,
        })
    }
}

#[async_trait]
impl<B: Send + 'static> Locks for TestTab<B> {
    type Held = TestHeld<B>;

    async fn exclusive(&self, name: &str) -> Result<TestHeld<B>, ClientError> {
        let (held, granted) = self.ask(name, false)?;
        let ended = |_| ClientError::Config("The Worker ended".to_string());
        granted.await.map_err(ended)?;
        Ok(held)
    }

    async fn shared(&self, name: &str) -> Result<(), ClientError> {
        let (_asked, granted) = self.ask(name, true)?;
        let ended = |_| ClientError::Config("The Worker ended".to_string());
        granted.await.map_err(ended)
    }
}

/// A request of a lock: once dropped, it releases the lock if it holds it, or leaves the queue.
pub struct TestHeld<B> {
    origin: Arc<Mutex<Origin<B>>>,
    name: String,
    id: u64,
}

impl<B> Drop for TestHeld<B> {
    fn drop(&mut self) {
        lock(&self.origin).release(&self.name, self.id);
    }
}

/// A channel of an agent, open until it is dropped or its agent ends.
pub struct TestChannel<B> {
    origin: Arc<Mutex<Origin<B>>>,
    id: u64,
    arrived: Arc<Notify>,
}

impl<B> Drop for TestChannel<B> {
    fn drop(&mut self) {
        lock(&self.origin).channels.remove(&self.id);
    }
}

#[async_trait]
impl<B: Clone + Send + 'static> Channel<B> for TestChannel<B> {
    fn send(&self, message: &[u8], beside: B) -> Result<(), ClientError> {
        let mut origin = lock(&self.origin);
        let Some(name) = origin.channels.get(&self.id).map(|open| open.name.clone()) else {
            return Err(ClientError::Config("The channel is closed".to_string()));
        };
        let others = origin.channels.iter_mut();
        for (_, open) in others.filter(|(id, open)| **id != self.id && open.name == name) {
            open.queue.push_back(Received {
                bytes: message.to_vec(),
                length: message.len() as u64,
                beside: beside.clone(),
            });
            open.arrived.notify_one();
        }
        Ok(())
    }

    async fn receive(&self) -> Received<B> {
        loop {
            let arrived = self.arrived.notified();
            let open = lock(&self.origin)
                .channels
                .get_mut(&self.id)
                .map(|open| open.queue.pop_front());
            match open {
                Some(Some(received)) => return received,
                Some(None) => arrived.await,
                // Closed: nothing comes.
                None => std::future::pending().await,
            }
        }
    }
}
