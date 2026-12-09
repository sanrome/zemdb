//! A tab of a directory, from the `Open` of its page on: it follows the tab that holds the
//! directory, or holds the directory itself and serves the other tabs.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Weak};
use std::time::Duration;

use super::super::super::{Answer, Command, DispatchConfig, Message, Platform, Reply, Request};
use super::super::super::{MAX_COMMAND_BYTES, TABS_PROTOCOL_VERSION};
use super::super::search::random;
use super::super::{decode_tab_message, encode_tab_message, Body, Channel, Channels, Discovery};
use super::super::{tab_message_reads, Found, Front, Keys, Locks, NotRead, Search, TabMessage};
use super::{tab_name, Event, Inbox, Serving, PAGE};
use crate::client::check;
use crate::{rt, ClientConcurrencyBounds, ClientError};

/// The longest that an `Open` waits without a tab that serves it, and the most commands, and
/// bytes of their messages (64 MiB, twice the most of a command), that wait meanwhile.
const WAIT: Duration = Duration::from_secs(10);
const MOST_WAITING: usize = 1024;
const MOST_WAITING_BYTES: usize = 2 * MAX_COMMAND_BYTES;

/// A tab of a directory: the [`Front`] of its page, and the task that takes the commands of its
/// page, which uses the client of the tab that holds the directory, or its own.
///
/// Until the `Open` of its page, its commands go to its dispatcher, as in a page alone. The `Open`
/// enters the directory: it checks the configuration of the client, and with `names`, which the
/// platform gives, gives the server as the transport normalizes it, in place of the one of the
/// page, and the name of the channel of the directory (`Config` for a configuration that does not
/// serve, or for a person or a server that a message of discovery does not hold, and the tab does
/// not enter); it takes a new id of 128 bits at random and the lock of the tab, and opens its
/// channel and that of the directory; and the open of its dispatcher asks for the directory, in the
/// queue of its lock with `share`. With `share`, the tab searches for the leader meanwhile
/// ([`Search`]), and the `Open` ends once one of the version of the protocol, the person and the
/// server of the tab answers its `ClientId`, with the id of the leader. Once the directory is of
/// the tab, the tab stops following, opens the client, serves its page and the other tabs
/// ([`Hub`](super::Hub)), and the `Open` ends with its own `ClientId`. With a leader of another
/// version, person or server, or once 10 s passed since the lock of the tab came without a leader
/// nor the directory (they do not run while the tab follows a leader, and go on once it went away),
/// the tab stops waiting in the queue, and the `Open` ends as the open does: with `InUse`, which
/// says why, unless the directory came meanwhile. A leader that goes away before it answers leaves
/// the tab searching. An `Open` that fails leaves the directory: the tab lets go of its lock and
/// its channels, and the page may open again. Another `Open` is `Config`; a `Shutdown` while the
/// `Open` is in flight answers it as its open does.
///
/// While the `Open` is in flight, the commands of the page wait, and then go to the leader, or to
/// the dispatcher once the tab opened the client, where one that does not decode is `Config`, as
/// from another tab; with the error of an `Open` that fails; and with `InUse` past the most that
/// wait (1024 commands, or 64 MiB of their messages). A follower sends the commands of its page to
/// its leader through a channel of the name of the leader that it opens only to send
/// ([`Channels::sender`]), so what the other followers send there does not come to it, and what
/// the leader sends it goes to its front, which gives the page its ids. A command that the channel
/// does not send, for what came next to it (in the browser, what a `BroadcastChannel` does not
/// clone), gets the error of the channel, and goes neither to the leader nor, a key, to the
/// engine. It asks for the lock of the leader in shared mode: once that comes, the leader went
/// away.
///
/// Once its `Open` was answered, a follower shuts down with a farewell, its `Left` through the
/// channel of its leader. Once the leader answers it, or went away, what it had in flight with the
/// leader and got no reply ends (`Front::end`): a write or a discard with `OutcomeUnknown`, the
/// rest of a room with `RoomClosed`; its subscriptions end; and then its dispatcher shuts down,
/// which cuts its open in the queue of the lock, or shuts down the client it opens, the tab lets go
/// of the lock of its tab and of its channels, and the `Shutdown` is answered. The commands of the
/// page that come meanwhile wait, and go to the dispatcher after its `Shutdown`, as those that come
/// afterwards. Without a leader, it shuts down at once.
///
/// Once its leader went away, or the directory came while it follows one, what it had in flight
/// with the leader and got no reply ends, or goes again (`Front::end`): a write or a discard with
/// `OutcomeUnknown`, as it may have run; a `close` or an `Unwatch` with `Done`, as its room or its
/// subscription is not restored, nor the subscriptions of a room whose `close` or `discard` was
/// in flight, which end; and the rest goes again, once, to the next leader, before the commands
/// that wait. What the page sent before and the front ended, and the tab did not take yet, goes
/// to no tab: also a confirmation or the answer to a request of a token, which were for the
/// leader that went away. The `Shutdown` of the page does not end there: its dispatcher answers
/// it. The tab stays in the queue of the lock and searches on. Without a leader, its front answers
/// some commands itself, from its registry, which keeps its rooms, and its subscriptions live on
/// ([`Front`]); once the tab waited 10 s since its leader went away, or found one of another
/// version, person or server, each gets `InUse` as its value. The other commands of its page wait
/// for the next leader, each 10 s at most since the leader went away, or get `InUse` with one of
/// another version, person or server; a key waits for the commands of its room before it, and goes
/// to the engine once they went, or ended without going.
///
/// Once a leader serves the tab, or it leads, its registry is restored there first
/// (`Front::found`): its keys and the removals of keys it gave without a leader, to the leader
/// (the engine of a tab that leads has them); per room, its mode and its `room`, and once that
/// answers, its subscriptions, with their ids, each once the page confirmed the value it has; and
/// the modes of the rooms that are closed. The commands of a room whose `room` is in flight wait
/// in the tab, in their order, and go once it answered; those of the other rooms go meanwhile. A
/// room that does not open again leaves the registry, and its subscriptions end, with the error as
/// their last value. Once the directory came, the tab follows no leader, and leads once the client
/// opened, without the 10 s; if the open fails, what its page had gets the error (what waited, and
/// each subscription as its last value) and the tab leaves the directory, without going back to
/// the queue of its lock: its page may open again. Dropped, it stops waiting in the queue of the
/// lock, and lets go of the lock of its tab and of its channels.
pub struct Tab<B> {
    front: Arc<Front<B>>,
}

impl<B: Clone + Default + ClientConcurrencyBounds + 'static> Tab<B> {
    /// The tab of `worker`, which opens channels and asks for locks, whose dispatcher opens the
    /// client with `platform`, and whose front publishes to its page with `publish`, and gives its
    /// keys, and those of the other tabs, to `keys`; with `names`, which checks the configuration
    /// of an `Open` as the platform does, and gives its server as the transport normalizes it, and
    /// the name of the channel of its directory. Its task runs on the runtime it is called in,
    /// until it is dropped. `names` and `publish` are `Send + Sync`, except in WebAssembly
    /// ([`ClientConcurrencyBounds`]).
    pub fn new<W: Channels<B> + Locks + 'static>(
        worker: W,
        keys: Arc<dyn Keys<B>>,
        platform: impl Platform + 'static,
        names: impl Fn(&DispatchConfig) -> Result<(String, String), ClientError>
            + ClientConcurrencyBounds
            + 'static,
        publish: impl Fn(Message) + ClientConcurrencyBounds + 'static,
    ) -> Self {
        let (front, serving, inbox) = Serving::build([0; 16], worker, keys, platform, publish);
        drop(rt::spawn(serving.run(inbox, names)));
        Self { front }
    }

    /// Takes `command` of the page, with what came next to it (the key of a `Key`).
    pub fn take(&self, command: Command, beside: B) {
        self.front.take(command, beside);
    }
}

/// The commands of the page that wait for a tab that serves them, in their order: each with its
/// id, its message to the leader, what came next to it and when it came.
struct Waiting<B> {
    queue: VecDeque<(u64, Vec<u8>, B, rt::Instant)>,
}

impl<B> Waiting<B> {
    /// Takes the command `id`, of the message `bytes`: false once the most wait already, or with
    /// their messages and its, more than the most bytes.
    fn push(&mut self, id: u64, bytes: Vec<u8>, beside: B) -> bool {
        let held = self.queue.iter().map(|(_, waiting, ..)| waiting.len());
        let fits = self.queue.len() < MOST_WAITING
            && held.sum::<usize>() + bytes.len() <= MOST_WAITING_BYTES;
        if fits {
            self.queue.push_back((id, bytes, beside, rt::now()));
        }
        fits
    }

    fn take(&mut self) -> VecDeque<(u64, Vec<u8>, B, rt::Instant)> {
        std::mem::take(&mut self.queue)
    }

    /// Once the leader went away: what goes again to the next leader, `again`, goes first, and
    /// each command waits 10 s at most from now on, as what waits for the restoration of its room
    /// did not wait without a leader.
    fn again(&mut self, again: impl DoubleEndedIterator<Item = (u64, Vec<u8>)>)
    where
        B: Default,
    {
        let now = rt::now();
        for (.., since) in &mut self.queue {
            *since = now;
        }
        for (id, bytes) in again.rev() {
            self.queue.push_front((id, bytes, B::default(), now));
        }
    }

    /// When the first command that waits will have waited 10 s.
    fn due(&self) -> Option<rt::Instant> {
        self.queue.front().map(|(.., since)| *since + WAIT)
    }

    /// Takes the commands that waited 10 s by `now`, giving their ids.
    fn expired(&mut self, now: rt::Instant) -> Vec<u64> {
        let mut expired = Vec::new();
        while self.due().is_some_and(|due| due <= now) {
            expired.extend(self.queue.pop_front().map(|(id, ..)| id));
        }
        expired
    }

    fn holds(&self, id: u64) -> bool {
        self.queue.iter().any(|(waiting, ..)| *waiting == id)
    }
}

impl<B: Clone + Default + ClientConcurrencyBounds + 'static, W: Channels<B> + Locks + 'static>
    Serving<B, W>
{
    /// Takes the commands of the page: to the dispatcher until an `Open`, which enters the
    /// directory, and after a `Shutdown`.
    async fn run<N>(mut self, mut inbox: Inbox<B>, names: N)
    where
        N: Fn(&DispatchConfig) -> Result<(String, String), ClientError>,
    {
        while let Some(event) = inbox.recv().await {
            match event {
                Event::Page(id, Request::Open(config), _) => {
                    match self.inside(&mut inbox, id, *config, &names).await {
                        Some(left) => self = left,
                        None => return,
                    }
                }
                Event::Page(id, Request::Shutdown, _) => {
                    self.dispatch(PAGE, id, Request::Shutdown);
                    return self.after(&mut inbox, Vec::new()).await;
                }
                Event::Page(id, request, _) => self.page(id, request).await,
                Event::Published(message) => self.to_page(message),
                Event::Ended(..) => {}
            }
        }
    }

    /// Checks `config`, with the server that `names` gives in it, and enters the directory: the
    /// search of the tab, what holds the lock of its tab, its channel and that of the directory.
    async fn enter<N>(
        &mut self,
        config: &mut DispatchConfig,
        names: &N,
    ) -> Result<(Search, W::Held, W::Channel, W::Channel), ClientError>
    where
        N: Fn(&DispatchConfig) -> Result<(String, String), ClientError>,
    {
        check(&config.client)?;
        let (server, directory) = names(config)?;
        // `Config` for a person or a server that a message of discovery does not hold.
        let tab = random();
        let search = Search::new(tab, &config.client.person, &server)?;
        (config.server, self.tab) = (server, tab);
        let name = tab_name(&self.tab);
        let held = self.worker.exclusive(&name).await?;
        Ok((
            search,
            held,
            self.worker.open(&name)?,
            self.worker.open(&directory)?,
        ))
    }

    /// Enters the directory with the `Open` `o` of the page, of `config`, and takes the commands
    /// of the page until the tab leaves the directory, giving itself back, or shuts down, or
    /// holds the directory and serves until it shuts down, giving nothing.
    async fn inside<N>(
        mut self,
        inbox: &mut Inbox<B>,
        o: u64,
        mut config: DispatchConfig,
        names: &N,
    ) -> Option<Self>
    where
        N: Fn(&DispatchConfig) -> Result<(String, String), ClientError>,
    {
        let (mut search, held, own, directory) = match self.enter(&mut config, names).await {
            Ok(entered) => entered,
            Err(err) => {
                self.answer(o, Err(err));
                return Some(self);
            }
        };
        let alone = Alone(Weak::clone(&self.front));
        // The 10 s run only without a leader: what is left of them while the tab follows one.
        let (mut deadline, mut rest, share) = (rt::now() + WAIT, WAIT, config.share);
        let said = Discovery {
            nonce: [0; 16],
            version: TABS_PROTOCOL_VERSION,
            person: config.client.person.clone(),
            server: config.server.clone(),
        };
        self.dispatch(PAGE, o, Request::Open(Box::new(config)));
        let mut granting = Some(Box::pin(self.dispatcher.granted()));
        let mut waiting = Waiting {
            queue: VecDeque::new(),
        };
        // The `Open` of the page until it is answered; whether the open of the dispatcher is in
        // flight, and whether the directory is of the tab.
        let (mut open, mut opening, mut granted) = (Some(o), true, false);
        // The leader that the tab follows, with its channel, and what ends once it went away.
        let mut leader: Option<([u8; 16], W::Channel)> = None;
        let mut gone = None;
        // Why the tab gave up its `Open`, and how the `Open` failed; how the open failed while a
        // leader served the tab; the `Shutdown` that the tab takes, and that of its farewell in
        // flight; and whether it holds the directory.
        let (mut why, mut failed, mut lost) = (None, None, None);
        let (mut leave, mut farewell, mut lead) = (None, None, false);
        // When the subscriptions get `InUse` without a leader: 10 s after it went away.
        let mut told: Option<rt::Instant> = None;
        loop {
            // A farewell flies with the `Shutdown` of the page, after which the front answers
            // nothing itself.
            if let Some(front) = self.front.upgrade() {
                front.alone(leader.is_none());
            }
            let searching = share && leader.is_none() && !granted && why.is_none();
            // Once the `Open` was answered, each command waits 10 s at most without a leader.
            let due = if open.is_some() {
                Some(deadline)
            } else {
                waiting.due().into_iter().chain(told).min()
            };
            let following = open.is_none() && leader.is_some();
            tokio::select! {
                biased;
                event = self.next(inbox) => match event {
                    // The page and its front are gone: as a Worker that ends.
                    None => {
                        self.dispatcher.stop_waiting();
                        return None;
                    }
                    Some(Event::Page(id, request, beside)) => match (request, &leader) {
                        (Request::Open(_), _) => {
                            let once = ClientError::Config("the client opens once".to_string());
                            self.answer(id, Err(once));
                        }
                        (Request::Shutdown, Some((_, channel)))
                            if following && farewell.is_none() =>
                        {
                            let left = command(self.tab, id, Request::Left);
                            drop(channel.send(&left, B::default()));
                            farewell = Some(id);
                        }
                        (Request::Shutdown, _) if farewell.is_none() => leave = Some(id),
                        (request, Some((_, channel)))
                            if following && farewell.is_none() && !self.waits(id) =>
                        {
                            match channel.send(&command(self.tab, id, request), beside) {
                                Ok(()) => drop(self.give(id)),
                                Err(err) => self.answer(id, Err(err)),
                            }
                        }
                        (request, _) => {
                            if !waiting.push(id, command(self.tab, id, request), beside) {
                                let full = "too many commands wait for a tab that serves them";
                                self.answer(id, Err(ClientError::InUse(full.to_string())));
                            }
                        }
                    },
                    Some(Event::Published(Message::Reply(reply))) if opening && reply.id == o => {
                        (opening, granting) = (false, None);
                        match (reply.result, why.take()) {
                            // The client opened: the tab leads, and follows no leader.
                            (Ok(answer), _) => {
                                if let Some(o) = open.take() {
                                    self.answer(o, Ok(answer));
                                }
                                (leader, lead) = (None, true);
                            }
                            (Err(err), why) if leader.is_none() && open.is_some() => {
                                failed = match (why, err) {
                                    (Some(why), ClientError::InUse(_)) => {
                                        Some(ClientError::InUse(why))
                                    }
                                    (_, err) => Some(err),
                                };
                            }
                            // Once the `Open` was answered, the open fails once the directory
                            // came: the tab stops following, and leaves the directory without
                            // going back to the queue of its lock.
                            (Err(err), _) if open.is_none() && farewell.is_none() => {
                                (leader, failed) = (None, Some(err));
                            }
                            // A leader serves the tab: the open is out of the queue of the lock,
                            // and its error is for the `Open` of a page that shuts down first.
                            (Err(err), _) => lost = Some(err),
                        }
                    }
                    Some(Event::Published(message)) => self.to_page(message),
                    Some(Event::Ended(..)) => {}
                },
                () = or_never(gone.as_mut()) => {
                    (leader, gone, deadline) = (None, None, rt::now() + rest);
                }
                told = or_never(granting.as_mut()) => {
                    (granting, granted) = (None, told);
                    // The leader went away: the tab stops following it.
                    if told {
                        (leader, gone) = (None, None);
                    }
                }
                () = or_never(due.filter(|_| searching).map(rt::sleep_until)) => {
                    let late = "no tab served it within 10 s".to_string();
                    if open.is_some() {
                        why = Some(late);
                        self.dispatcher.stop_waiting();
                    } else {
                        let now = rt::now();
                        for id in waiting.expired(now) {
                            self.answer(id, Err(ClientError::InUse(late.clone())));
                        }
                        if told.take_if(|told| *told <= now).is_some() {
                            self.tell();
                        }
                    }
                }
                found = or_never(searching.then(|| search.next(&own, &directory))) => match found {
                    Ok(Found::Leader(tab)) => {
                        let name = tab_name(&tab);
                        // Only to send: what the other followers send the leader does not come.
                        if let Ok(channel) = self.worker.sender(&name) {
                            gone = Some(Box::pin(went(Arc::clone(&self.worker), name)));
                            // The registry goes first, in the order of its restoration: each key
                            // is one that the engine of the tab took, which the channel clones (in
                            // the browser, a `CryptoKey`).
                            for (own, request, beside) in self.found() {
                                drop(channel.send(&command(self.tab, own, request), beside));
                            }
                            // Its `Open` waits for its `ClientId`; once it was answered, what
                            // waits goes.
                            if let Some(o) = open {
                                let asked = command(self.tab, o, Request::ClientId);
                                drop(channel.send(&asked, B::default()));
                            } else {
                                self.flush(&mut waiting, &channel);
                            }
                            let left = deadline.saturating_duration_since(rt::now());
                            (leader, rest) = (Some((tab, channel)), left);
                        }
                    }
                    Ok(Found::Incompatible { why: incompatible, .. }) if open.is_some() => {
                        why = Some(incompatible);
                        self.dispatcher.stop_waiting();
                    }
                    // Once the `Open` was answered, the tab searches on.
                    Ok(Found::Incompatible { why: incompatible, .. }) => {
                        for (id, ..) in waiting.take() {
                            self.answer(id, Err(ClientError::InUse(incompatible.clone())));
                        }
                        // Its 10 s, if they come, give the subscriptions nothing more.
                        self.tell();
                    }
                    // The channel of the directory closed: the Worker ended.
                    Err(_) => {
                        self.dispatcher.stop_waiting();
                        return None;
                    }
                },
                received = or_never((!searching).then(|| own.receive())) => {
                    let read = decode_tab_message(&received.bytes, received.length);
                    let Ok(TabMessage { from, body: Body::Message(message) }) = read else {
                        continue;
                    };
                    let Some((_, to)) = leader.as_ref().filter(|(tab, _)| *tab == from) else {
                        continue;
                    };
                    // The answer to its farewell: the leader sends it nothing more.
                    if matches!(&message, Message::Reply(reply) if farewell == Some(reply.id)) {
                        leader = None;
                    } else {
                        // The answer to its `Open`: what waited goes after it.
                        if matches!(&message, Message::Reply(reply) if open == Some(reply.id)) {
                            open = None;
                            self.flush(&mut waiting, to);
                        }
                        self.to_page(message);
                        // What waited for the restoration of a room that answered goes.
                        if open.is_none() && farewell.is_none() {
                            self.flush(&mut waiting, to);
                        }
                    }
                }
                _ = or_never((!searching).then(|| directory.receive())) => {}
            }
            // Once the `Open` was answered, the tab follows no leader, and what it sent the leader
            // ends, or the shutdown of its farewell goes on.
            if following && leader.is_none() {
                match farewell {
                    Some(id) => leave = Some(id),
                    None => {
                        let again = self.end(false, &waiting).into_iter();
                        let again = again.map(|(id, request)| (id, command(self.tab, id, request)));
                        waiting.again(again);
                        told = Some(rt::now() + WAIT);
                    }
                }
            }
            // What the page had gets the error: what waited, and the `Open`, or else the
            // subscriptions, as their last value.
            let given_up = why.take_if(|_| !opening).map(ClientError::InUse);
            if let Some(err) = failed.take().or(given_up) {
                for (id, ..) in waiting.take() {
                    self.answer(id, Err(err.clone()));
                }
                match (open, self.front.upgrade()) {
                    (Some(o), _) => self.answer(o, Err(err)),
                    (None, Some(front)) => front.fail(&err),
                    (None, None) => {}
                }
                return Some(self);
            }
            if let Some(id) = leave {
                drop(alone);
                if open.is_none() {
                    self.end(true, &waiting);
                }
                if let (Some(o), Some(err)) = (open, lost.take()) {
                    self.answer(o, Err(err));
                }
                self.dispatch(PAGE, id, Request::Shutdown);
                drop((held, own, directory, search, leader, gone, granting));
                let waited = self.decoded(waiting.take());
                self.after(inbox, waited).await;
                return None;
            }
            if lead {
                // Its registry is restored in its dispatcher first, before what waited, whose keys
                // each give way once: an open that waited could end before its mode. Its engine
                // has its keys, and none that it removed.
                for (own, request, _) in self.found() {
                    if let Request::Room(..) = request {
                        self.dispatch(PAGE, own, request);
                    }
                }
                let waited = VecDeque::from(self.decoded(waiting.take()));
                drop((search, leader, gone, granting));
                self.announce(said, &directory);
                self.serve(inbox, (own, directory), held, waited).await;
                return None;
            }
        }
    }

    /// Ends what the front sent the leader and got no reply, but the commands that wait, once the
    /// leader went away or, with `shutdown`, once the tab shuts down.
    fn end(&self, shutdown: bool, waiting: &Waiting<B>) -> Vec<(u64, Request)> {
        let front = self.front.upgrade();
        let again = front.map(|front| front.end(shutdown, |own| waiting.holds(own)));
        again.unwrap_or_default()
    }

    /// Once a leader serves the tab, or it leads: the restoration of the registry of the front.
    fn found(&self) -> Vec<(u64, Request, B)> {
        self.front
            .upgrade()
            .map(|front| front.found())
            .unwrap_or_default()
    }

    /// Gives the subscriptions of the front `InUse` without a leader.
    fn tell(&self) {
        if let Some(front) = self.front.upgrade() {
            front.tell();
        }
    }

    /// Sends the leader, through `channel`, the commands that wait, in their order, but those that
    /// the front no longer holds (a key that went to its engine meanwhile went to the registry,
    /// which the leader got first), and those of a room whose restoration is in flight, which wait
    /// on. The front gives each key once it went; one that the channel does not send gets its
    /// error.
    fn flush(&self, waiting: &mut Waiting<B>, channel: &W::Channel) {
        let Some(front) = self.front.upgrade() else {
            return;
        };
        for entry @ (id, ..) in waiting.take() {
            if front.waits(id) {
                waiting.queue.push_back(entry);
            } else if front.holds(id) {
                match channel.send(&entry.1, entry.2) {
                    Ok(()) => drop(front.key(id)),
                    Err(err) => self.answer(id, Err(err)),
                }
            }
        }
    }

    /// Answers the command `id` of the page with `result`.
    fn answer(&self, id: u64, result: Result<Answer, ClientError>) {
        self.to_page(Message::Reply(Reply {
            tab: PAGE,
            id,
            result,
        }));
    }

    /// The commands of `taken`, which waited, each with its id: one that does not decode (longer
    /// than the most of a command, or with more columns than a table has) is `Config`, as from
    /// another tab.
    fn decoded(&self, taken: VecDeque<(u64, Vec<u8>, B, rt::Instant)>) -> Vec<(u64, Request)> {
        let mut requests = Vec::new();
        for (id, bytes, ..) in taken {
            let length = bytes.len() as u64;
            let read = &bytes[..tab_message_reads(&bytes, length) as usize];
            let why = match decode_tab_message(read, length) {
                Ok(TabMessage {
                    body: Body::Command(command),
                    ..
                }) => {
                    requests.push((id, command.request));
                    continue;
                }
                Err(NotRead::Command { undecodable, .. }) => undecodable.why,
                _ => "not a command".to_string(),
            };
            let undecodable = format!("The command does not decode: {why}");
            self.answer(id, Err(ClientError::Config(undecodable)));
        }
        requests
    }
}

/// The front of a tab without a leader while it lives: once dropped, as the tab leaves the
/// directory or leads, the front answers nothing more itself.
struct Alone<B: Clone + Default>(Weak<Front<B>>);

impl<B: Clone + Default> Drop for Alone<B> {
    fn drop(&mut self) {
        if let Some(front) = self.0.upgrade() {
            front.alone(false);
        }
    }
}

/// The message of the command `request`, of the id `id`, of the tab `from`.
fn command(from: [u8; 16], id: u64, request: Request) -> Vec<u8> {
    let command = Command {
        tab: 0,
        id,
        request,
    };
    let message = TabMessage {
        from,
        body: Body::Command(command),
    };
    // Only a message of discovery fails to encode.
    let encoded = encode_tab_message(&message);
    debug_assert!(encoded.is_ok(), "a command always encodes");
    encoded.unwrap_or_default()
}

/// Ends once the lock of the tab of `name` comes in shared mode, once it went away, or once the
/// request fails, once the Worker ended.
async fn went<W: Locks>(worker: Arc<W>, name: String) {
    drop(worker.shared(&name).await);
}

/// What `future` gives, or never, without one.
async fn or_never<F: Future>(future: Option<F>) -> F::Output {
    match future {
        Some(future) => future.await,
        None => std::future::pending().await,
    }
}
