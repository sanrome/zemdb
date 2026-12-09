//! The channels and the locks of the Workers of an origin, in memory, as the browser has them for
//! the protocol between the tabs, and promising no more than it: a `BroadcastChannel` delivers what
//! one sends to every other channel of its name open at that moment, in the order of each sender,
//! but with no order between senders nor with the grant of a lock; the Web Locks grant the queue
//! of each lock in its order, a request in shared mode only while no agent holds the lock in
//! exclusive mode, and release the locks of an agent that ends.
//!
//! What is sent, and the grant of what is asked for, come from a task of Tokio of the origin, one
//! at a time, in an order that a generator of the test picks: what each sender sends, in its
//! order; and the grants of each lock, in the order of its queue, but those in shared mode that
//! come one after the other in any order among them, and the one in exclusive mode behind them
//! after all of them. Two of those in shared mode of one agent may come in either order too, which
//! the browser tells in their order: it promises less, and the protocol asks for each lock in
//! shared mode once per agent. A channel gives of each message the bytes that the reader of the
//! browser copies of it ([`tab_message_reads`]).
//!
//! A channel open only to send ([`Channels::sender`]) receives nothing.
//!
//! A test may hold the grants back while what is sent still comes ([`TestBrowser::hold_grants`]),
//! and then let those of each agent through, in the order it picks: so the lock of the directory,
//! which a platform of the test gives, comes before the release of the lock of a tab that ended is
//! told, as the browser may release the locks of a Worker that ends in any order; or the tabs that
//! wait for that release are told in a given order.
//!
//! A test that fails with one seed of its generator fails again with it as long as it runs on a
//! runtime of one thread (`current_thread`, as `#[tokio::test]`), without real I/O nor the real
//! clock deciding what runs, and creates its origin within that runtime: [`TestBrowser::new`]
//! spawns the task of the origin there. The requests enter the queue of a lock in the order of
//! their calls (the first poll of each), which the generator does not pick: two tabs that ask for
//! a lock one after the other get it in that order with every seed.

use async_trait::async_trait;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use tokio::sync::{oneshot, Notify};
use tokio::task::JoinHandle;
use zemdb_client::dispatch::{tab_message_reads, Channel, Channels, Locks, Received};
use zemdb_client::ClientError;

/// An origin of the browser, whose agents ([`TestTab`]) open channels and take locks.
pub struct TestBrowser<B> {
    origin: Arc<Mutex<Origin<B>>>,
    /// The task of the origin, until [`TestBrowser::flush`] finds that it ended.
    pump: Mutex<Option<JoinHandle<()>>>,
}

/// What picks a number below the one it is given: the next delivery or grant, and how long the
/// origin waits for it.
pub type Pick = Box<dyn FnMut(u64) -> u64 + Send>;

/// What a test runs once something comes.
type Hook = Box<dyn FnOnce() + Send>;

impl<B: Clone + Send + 'static> TestBrowser<B> {
    /// An origin whose deliveries and grants `pick` orders, from a task of the runtime of Tokio of
    /// the test.
    pub fn new(pick: Pick) -> Self {
        let queued = Arc::new(Notify::new());
        let origin = Arc::new(Mutex::new(Origin {
            last: 0,
            ended: HashSet::new(),
            channels: HashMap::new(),
            asked: HashMap::new(),
            locks: HashMap::new(),
            wires: BTreeMap::new(),
            grants: BTreeMap::new(),
            held: None,
            on_shared: HashMap::new(),
            pick,
            queued: Arc::clone(&queued),
        }));
        let pump = tokio::spawn(pump(Arc::downgrade(&origin), queued));
        Self {
            origin,
            pump: Mutex::new(Some(pump)),
        }
    }
}

impl<B> TestBrowser<B> {
    /// Holds back the grants of the locks that are not told yet, and those that come, until what
    /// it gives is dropped, but those of the agents it lets through: what is sent still comes
    /// meanwhile.
    pub fn hold_grants(&self) -> HeldGrants<B> {
        lock(&self.origin).held = Some(HashSet::new());
        HeldGrants {
            origin: Arc::clone(&self.origin),
        }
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

    /// How many requests wait in the queue of the lock of `name`.
    pub fn queued(&self, name: &str) -> usize {
        let origin = lock(&self.origin);
        origin.locks.get(name).map_or(0, |lock| lock.queue.len())
    }

    /// How many messages came to the channels of `name` and wait there, not taken.
    pub fn waiting(&self, name: &str) -> usize {
        let origin = lock(&self.origin);
        let open = origin.channels.values().filter(|open| open.name == name);
        open.map(|open| open.queue.len()).sum()
    }

    /// The names of the channels open with messages that came and wait there, not taken, with how
    /// many of them, in the order of the names.
    pub fn unread(&self) -> Vec<(String, usize)> {
        let origin = lock(&self.origin);
        let mut unread = BTreeMap::new();
        for open in origin
            .channels
            .values()
            .filter(|open| !open.queue.is_empty())
        {
            *unread.entry(open.name.clone()).or_default() += open.queue.len();
        }
        unread.into_iter().collect()
    }

    /// Once all that was sent came, and all that was granted was told: with nothing left to come,
    /// a test may assert that nothing more comes. It is not quiescence: the tasks that the last of
    /// it woke may not have run yet, and what they send next is not sent yet, so a test that
    /// waits for an effect waits for it (what a channel receives, a lock). It fails with the panic
    /// of the task of the origin, if that ended.
    pub async fn flush(&self) {
        while lock(&self.origin).pending() {
            let ended = {
                let mut pump = lock(&self.pump);
                match pump.as_ref().is_some_and(JoinHandle::is_finished) {
                    true => pump.take(),
                    false => None,
                }
            };
            if let Some(ended) = ended {
                match ended.await {
                    Err(failed) if failed.is_panic() => {
                        std::panic::resume_unwind(failed.into_panic())
                    }
                    _ => panic!("The task of the origin ended with what it did not deliver"),
                }
            }
            tokio::task::yield_now().await;
        }
    }
}

struct Origin<B> {
    /// The last id given to an agent, a channel or a request of a lock.
    last: u64,
    /// The agents that ended.
    ended: HashSet<u64>,
    /// The channels open, by their ids.
    channels: HashMap<u64, Open<B>>,
    /// How many channels each agent opened, and how many locks it asked for, by its id.
    asked: HashMap<u64, (usize, usize)>,
    /// The locks, by their names.
    locks: HashMap<String, Lock>,
    /// What was sent and did not come yet, by the ids of its sender and its receiver, each in the
    /// order of its sender.
    wires: BTreeMap<(u64, u64), VecDeque<Received<B>>>,
    /// The grants not told yet, by the names of their locks, each in the order of its queue.
    grants: BTreeMap<String, VecDeque<Granted>>,
    /// The agents whose grants the test lets through, while it holds the others back.
    held: Option<HashSet<u64>>,
    /// What runs once the next shared request of an agent comes, by the agent.
    on_shared: HashMap<u64, Hook>,
    /// What picks the next delivery or grant, and how long to wait for it.
    pick: Pick,
    /// What wakes the task that delivers and grants.
    queued: Arc<Notify>,
}

/// A channel open: its name, its agent, whether it receives (not one only to send), what came to
/// it and the test did not take yet, and what wakes the test that waits for it.
struct Open<B> {
    name: String,
    agent: u64,
    listens: bool,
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

/// Grants of a lock not told yet, which are told in any order among them, once those before them
/// were: shared ones that came one after the other, or an exclusive one alone. Of each, its agent,
/// and what tells it.
struct Granted {
    shared: bool,
    grants: Vec<(u64, oneshot::Sender<()>)>,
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

/// Delivers what was sent, and tells what was granted, one at a time, while the origin is there:
/// each a few yields of its runtime after the one before, so that the tasks of the test run in
/// between, in an order that the generator of the origin picks.
async fn pump<B: Send + 'static>(origin: Weak<Mutex<Origin<B>>>, queued: Arc<Notify>) {
    loop {
        let woken = queued.notified();
        let yields = match origin.upgrade() {
            None => return,
            Some(origin) => {
                let mut origin = lock(&origin);
                origin.pending().then(|| (origin.pick)(3))
            }
        };
        let Some(yields) = yields else {
            woken.await;
            continue;
        };
        for _ in 0..yields {
            tokio::task::yield_now().await;
        }
        match origin.upgrade() {
            None => return,
            Some(origin) => lock(&origin).step(),
        }
    }
}

impl<B> Origin<B> {
    fn next_id(&mut self) -> u64 {
        self.last += 1;
        self.last
    }

    fn pending(&self) -> bool {
        !self.wires.is_empty() || !self.next_grants().is_empty()
    }

    /// The grants that may be told next, each by the name of its lock and its place among the
    /// next grants of the lock, but those that the test holds back.
    fn next_grants(&self) -> Vec<(String, usize)> {
        let through = |agent: &u64| self.held.as_ref().is_none_or(|held| held.contains(agent));
        let mut next = Vec::new();
        for (name, granted) in &self.grants {
            let grants = granted[0].grants.iter().enumerate();
            let through = grants.filter(|(_, (agent, _))| through(agent));
            next.extend(through.map(|(at, _)| (name.clone(), at)));
        }
        next
    }

    /// Delivers the next message of one sender to one receiver, if the receiver is still open, or
    /// tells one of the next grants of one lock, whichever the generator picks: nothing, if what
    /// was pending left meanwhile (with an agent that ended).
    fn step(&mut self) {
        if !self.pending() {
            return;
        }
        let (wires, next) = (self.wires.len(), self.next_grants());
        let at = (self.pick)((wires + next.len()) as u64) as usize;
        if at < wires {
            let key = *self.wires.keys().nth(at).unwrap();
            let wire = self.wires.get_mut(&key).unwrap();
            let message = wire.pop_front().unwrap();
            if wire.is_empty() {
                self.wires.remove(&key);
            }
            // To a receiver closed meanwhile, it does not come.
            if let Some(open) = self.channels.get_mut(&key.1) {
                open.queue.push_back(message);
                open.arrived.notify_one();
            }
        } else {
            let (name, at) = next[at - wires].clone();
            let granted = self.grants.get_mut(&name).unwrap();
            let (_, grant) = granted[0].grants.remove(at);
            if granted[0].grants.is_empty() {
                granted.pop_front();
            }
            if granted.is_empty() {
                self.grants.remove(&name);
            }
            // A request whose agent stopped waiting leaves the queue once it is dropped.
            let _ = grant.send(());
        }
    }

    /// Grants the queue of the lock of `name` in its order, up to the first request that waits:
    /// an exclusive one is held until it is released, and a shared one is released at once. The
    /// grant is told later, by the task of the origin: those in shared mode that come one after the
    /// other, in any order among them.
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
            let granted = self.grants.entry(name.to_string()).or_default();
            match granted.back_mut() {
                Some(last) if last.shared && ask.shared => last.grants.push((ask.agent, ask.grant)),
                _ => granted.push_back(Granted {
                    shared: ask.shared,
                    grants: vec![(ask.agent, ask.grant)],
                }),
            }
            self.queued.notify_one();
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

/// The grants of the locks of an origin held back, until it is dropped.
pub struct HeldGrants<B> {
    origin: Arc<Mutex<Origin<B>>>,
}

impl<B> HeldGrants<B> {
    /// Lets the grants of the agent `tab` through from now on.
    pub fn let_through(&self, tab: &TestTab<B>) {
        let mut origin = lock(&self.origin);
        origin.held.get_or_insert_default().insert(tab.agent);
        origin.queued.notify_one();
    }
}

impl<B> Drop for HeldGrants<B> {
    fn drop(&mut self) {
        let mut origin = lock(&self.origin);
        origin.held = None;
        origin.queued.notify_one();
    }
}

/// An agent of an origin: the Worker of a tab, with its channels and its locks. Its clones are the
/// same agent.
pub struct TestTab<B> {
    origin: Arc<Mutex<Origin<B>>>,
    agent: u64,
}

impl<B> Clone for TestTab<B> {
    fn clone(&self) -> Self {
        Self {
            origin: Arc::clone(&self.origin),
            agent: self.agent,
        }
    }
}

impl<B> TestTab<B> {
    /// Runs `hook` once the next shared request of the agent comes, as its future gives it: in
    /// the turn of the task that waits for it, before that task goes on.
    pub fn when_shared_comes(&self, hook: impl FnOnce() + Send + 'static) {
        lock(&self.origin)
            .on_shared
            .insert(self.agent, Box::new(hook));
    }

    /// How many channels the agent has open, and how many locks it holds or waits for.
    pub fn kept(&self) -> (usize, usize) {
        let origin = lock(&self.origin);
        let open = origin.channels.values();
        let channels = open.filter(|open| open.agent == self.agent).count();
        let locks = origin.locks.values().map(|lock| {
            let held = lock.held.is_some_and(|(_, agent)| agent == self.agent);
            let waits = lock.queue.iter().filter(|ask| ask.agent == self.agent);
            usize::from(held) + waits.count()
        });
        (channels, locks.sum())
    }

    /// How many channels the agent opened, and how many locks it asked for, since it began.
    pub fn asked(&self) -> (usize, usize) {
        let origin = lock(&self.origin);
        origin.asked.get(&self.agent).copied().unwrap_or_default()
    }

    /// Ends the agent, as a Worker that terminates: its channels close, its locks are released,
    /// and its requests leave their queues, without coming. What it sent still comes.
    pub fn end(&self) {
        let mut origin = lock(&self.origin);
        origin.ended.insert(self.agent);
        origin.channels.retain(|_, open| open.agent != self.agent);
        for granted in origin.grants.values_mut() {
            for granted in granted.iter_mut() {
                granted.grants.retain(|(agent, _)| *agent != self.agent);
            }
            granted.retain(|granted| !granted.grants.is_empty());
        }
        origin.grants.retain(|_, granted| !granted.is_empty());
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
        origin.asked.entry(agent).or_default().1 += 1;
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

impl<B> TestTab<B> {
    /// Opens a channel of `name`, which receives if it `listens`.
    fn channel(&self, name: &str, listens: bool) -> Result<TestChannel<B>, ClientError> {
        let mut origin = lock(&self.origin);
        if origin.ended.contains(&self.agent) {
            return Err(ClientError::Config("The Worker ended".to_string()));
        }
        let (id, arrived) = (origin.next_id(), Arc::new(Notify::new()));
        origin.asked.entry(self.agent).or_default().0 += 1;
        let open = Open {
            name: name.to_string(),
            agent: self.agent,
            listens,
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

impl<B: Clone + Send + 'static> Channels<B> for TestTab<B> {
    type Channel = TestChannel<B>;

    fn open(&self, name: &str) -> Result<TestChannel<B>, ClientError> {
        self.channel(name, true)
    }

    fn sender(&self, name: &str) -> Result<TestChannel<B>, ClientError> {
        self.channel(name, false)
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
        granted.await.map_err(ended)?;
        let hook = lock(&self.origin).on_shared.remove(&self.agent);
        if let Some(hook) = hook {
            hook();
        }
        Ok(())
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
        let length = message.len() as u64;
        let reads = tab_message_reads(message, length).min(length) as usize;
        let to = origin.channels.iter();
        let to = to.filter(|(id, open)| **id != self.id && open.listens && open.name == name);
        let to = to.map(|(id, _)| *id).collect::<Vec<_>>();
        for receiver in to {
            let wire = origin.wires.entry((self.id, receiver)).or_default();
            wire.push_back(Received {
                bytes: message[..reads].to_vec(),
                length,
                beside: beside.clone(),
            });
            origin.queued.notify_one();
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
