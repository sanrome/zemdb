//! The front of a tab, which speaks with its page: the same in the leader and in a follower.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use zemdb_core::RoomId;

use super::super::{Answer, Command, Message, Notice, Outcome, Publish, Reply, Request, RoomCall};
use super::super::{Table, TableCall, Watch};
use super::Keys;
use crate::client::TOKEN_TIMEOUT;
use crate::rt;
use crate::{ClientConcurrencyBounds, ClientError, Freshness};

/// What sends the commands of a front on, each with the id that the front gave it and what came
/// next to it.
trait Upstream<B>: Fn(u64, Request, B) + ClientConcurrencyBounds {}

impl<B, T: Fn(u64, Request, B) + ClientConcurrencyBounds> Upstream<B> for T {}

/// The front of a tab: it takes the commands of its page, gives each an id of its own, with which
/// it sends it on (to the dispatcher of the leader, directly in the leader, and through its
/// channel in a follower), and publishes to its page what the dispatcher publishes for the tab,
/// with the ids that the page sees: those of its commands, and those that the front gives its
/// subscriptions and its requests of a token, which do not change with the leader. Its notices go
/// to the tab of the page, that of its last command.
///
/// It answers some commands itself: `Confirm` and `Token` at once (`Done`, as the dispatcher),
/// and then it sends them on with the ids of the leader, or does nothing more for a subscription
/// or a request that ended; `Unwatch` of a subscription that ended, also at once; `Key` and
/// `RemoveKey`, with the keys of the engine of its Worker ([`Keys`]), whose result is the reply,
/// and then, once the engine took them, it always sends them on, with the key next to a `Key` and
/// an id whose reply goes nowhere: in a follower, to the engine of its leader, and in the leader,
/// to its dispatcher, which refuses them unseen; and `Left`, with `Config`: a tab leaves with its
/// `Shutdown`.
///
/// It keeps the registry of the tab, what the leader confirmed to it: the rooms it opened (with a
/// `room` that answered well), each once, until their `close`, their `discard` (whatever they
/// answer: the room is of no tab either way) or a `Released`, which does not go to the page; the
/// mode it asked for each room, also for one that is closed; and its subscriptions, each with what
/// it reads, until their `Unwatch` answers or they end. A `Shutdown` that answers closes all of
/// its rooms.
///
/// It knows what it sent on to the leader and got no reply: once the leader went away, or once the
/// tab shut down, it ends it (`Front::end`).
///
/// It holds no lock while it publishes or sends a command on: either may call it back. In the
/// leader, the dispatcher publishes what is for the tab of its page with [`Front::publish`].
pub struct Front<B> {
    keys: Arc<dyn Keys<B>>,
    publish: Box<dyn Publish>,
    upstream: Box<dyn Upstream<B>>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The last id given to a command sent on, a subscription or a request of a token.
    last: u64,
    /// The tab of the page, that of its last command, which the notices go to.
    page: u64,
    /// The commands sent on, by their ids, until their replies come.
    sent: HashMap<u64, Sent>,
    rooms: HashSet<RoomId>,
    modes: HashMap<RoomId, Freshness>,
    subscriptions: HashMap<u64, Subscription>,
    /// The ids of the subscriptions, by those of the leader.
    of_leader: HashMap<u64, u64>,
    /// The requests of a token, by the ids of the front: the id of the leader, and when it came,
    /// until the page answers, while the client waits for its answer: once it waited
    /// `TOKEN_TIMEOUT`, an answer of the page does not go on, and the request leaves once the page
    /// answers or another request comes.
    tokens: HashMap<u64, (u64, rt::Instant)>,
}

/// A command sent on.
enum Sent {
    /// One of the page: its tab, its id, what its reply changes in the registry, and how it ends
    /// without its reply.
    Page(u64, u64, Change, Unanswered),
    /// A confirmation, the answer to a request of a token, or a key, whose reply goes nowhere.
    Quiet,
}

/// What the reply of a command of the page changes in the registry.
enum Change {
    Nothing,
    Open(RoomId),
    Leave(RoomId),
    Mode(RoomId, Freshness),
    Watch(Table, Watch),
    Unwatch(u64),
    Shutdown,
}

/// How a command of the page sent on ends without its reply, once the leader went away or the tab
/// shut down.
enum Unanswered {
    /// A write or a discard, which may have run: `OutcomeUnknown`.
    Unknown,
    /// An `Unwatch`: `Done`, as its subscription ends with the leader.
    Done,
    /// Another command, of the room it names, if any: `RoomClosed` once the tab shut down, as
    /// after a shutdown, and `InUse` once the leader went away.
    Of(Option<RoomId>),
}

/// A subscription of the page: its id in the leader, what it reads, and whether the page has a
/// value of it to confirm; and, once it ends, the last value that it gives the page before its
/// end, if any.
struct Subscription {
    leader: u64,
    #[cfg_attr(
        not(all(test, not(target_arch = "wasm32"))),
        expect(dead_code, reason = "a new leader restores the subscription with it")
    )]
    watch: (Table, Watch),
    pending: bool,
    ending: Option<Option<ClientError>>,
}

impl<B: Clone> Front<B> {
    /// The front of a tab, with the keys of the engine of its Worker, which publishes to its page
    /// with `publish`, and sends its commands on with `upstream`, each with what came next to it.
    /// `publish` and `upstream` are `Send + Sync`, except in WebAssembly
    /// ([`ClientConcurrencyBounds`]).
    pub fn new(
        keys: Arc<dyn Keys<B>>,
        publish: impl Fn(Message) + ClientConcurrencyBounds + 'static,
        upstream: impl Fn(u64, Request, B) + ClientConcurrencyBounds + 'static,
    ) -> Self {
        Self {
            keys,
            publish: Box::new(publish),
            upstream: Box::new(upstream),
            state: Mutex::default(),
        }
    }

    /// Takes `command` of the page, with what came next to it (the key of a `Key`).
    pub fn take(&self, command: Command, beside: B) {
        let Command { tab, id, request } = command;
        let mut state = self.state();
        state.page = tab;
        let at = (tab, id);
        let unanswered = unanswered(&request);
        let (change, request) = match request {
            Request::Key(room_id) => {
                drop(state);
                let set = self.keys.set_key(room_id.clone(), beside.clone());
                let key = set.as_ref().ok().map(|()| Request::Key(room_id));
                let set = set.map(|()| Answer::Done);
                return self.at_once(self.state(), at, set, key, beside);
            }
            Request::RemoveKey(room_id) => {
                drop(state);
                self.keys.remove_key(&room_id);
                let removed = Some(Request::RemoveKey(room_id));
                return self.at_once(self.state(), at, Ok(Answer::Done), removed, beside);
            }
            Request::Left => {
                drop(state);
                let shutdown = "A tab leaves with its shutdown".to_string();
                return self.reply(tab, id, Err(ClientError::Config(shutdown)));
            }
            Request::Confirm(subscription) => {
                let Some(of) = state.subscriptions.get_mut(&subscription) else {
                    return self.at_once(state, at, Ok(Answer::Done), None, beside);
                };
                of.pending = false;
                if of.ending.is_none() {
                    let confirm = Some(Request::Confirm(of.leader));
                    return self.at_once(state, at, Ok(Answer::Done), confirm, beside);
                }
                // One that ends gives its next notice, and goes no further.
                let next = state.step(subscription);
                drop(state);
                self.reply(tab, id, Ok(Answer::Done));
                if let Some(next) = next {
                    (self.publish)(next);
                }
                return;
            }
            Request::Token(request, token) => {
                let (leader, now) = (state.tokens.remove(&request), rt::now());
                let leader = leader.filter(|(_, since)| waits(*since, now));
                let answer = leader.map(|(leader, _)| Request::Token(leader, token));
                return self.at_once(state, at, Ok(Answer::Done), answer, beside);
            }
            Request::Unwatch(subscription) => match state.subscriptions.get(&subscription) {
                Some(of) if of.ending.is_none() => {
                    (Change::Unwatch(subscription), Request::Unwatch(of.leader))
                }
                // One that ends gives nothing more.
                _ => {
                    state.subscriptions.remove(&subscription);
                    return self.at_once(state, at, Ok(Answer::Done), None, beside);
                }
            },
            Request::Room(room_id, call) => {
                let change = match call {
                    RoomCall::Open => Change::Open(room_id.clone()),
                    RoomCall::Close | RoomCall::Discard => Change::Leave(room_id.clone()),
                    RoomCall::SetFreshness(mode) => Change::Mode(room_id.clone(), mode),
                    RoomCall::Status | RoomCall::Sync => Change::Nothing,
                };
                (change, Request::Room(room_id, call))
            }
            Request::Watch(table, watch) => {
                let change = Change::Watch(table.clone(), watch.clone());
                (change, Request::Watch(table, watch))
            }
            Request::Shutdown => (Change::Shutdown, Request::Shutdown),
            request => (Change::Nothing, request),
        };
        let own = state.next_id();
        state
            .sent
            .insert(own, Sent::Page(tab, id, change, unanswered));
        drop(state);
        (self.upstream)(own, request, beside);
    }

    /// Publishes to the page what the dispatcher publishes for the tab, with the ids of the page,
    /// once it took it for the registry.
    pub fn publish(&self, message: Message) {
        let mut state = self.state();
        let message = match message {
            Message::Reply(Reply { id, result, .. }) => {
                let Some(Sent::Page(tab, id, change, _)) = state.sent.remove(&id) else {
                    return;
                };
                let result = state.change(change, result);
                Message::Reply(Reply { tab, id, result })
            }
            Message::Notice(Notice::Value {
                subscription,
                value,
                ..
            }) => {
                let Some(&subscription) = state.of_leader.get(&subscription) else {
                    return;
                };
                if let Some(of) = state.subscriptions.get_mut(&subscription) {
                    of.pending = true;
                }
                let tab = state.page;
                Message::Notice(Notice::Value {
                    tab,
                    subscription,
                    value,
                })
            }
            Message::Notice(Notice::Ended { subscription, .. }) => {
                let Some(subscription) = state.of_leader.remove(&subscription) else {
                    return;
                };
                state.subscriptions.remove(&subscription);
                let tab = state.page;
                Message::Notice(Notice::Ended { tab, subscription })
            }
            Message::Notice(Notice::Token {
                request,
                client_id,
                room_id,
                ..
            }) => {
                let (own, now) = (state.next_id(), rt::now());
                state.tokens.retain(|_, (_, since)| waits(*since, now));
                state.tokens.insert(own, (request, now));
                let (tab, request) = (state.page, own);
                Message::Notice(Notice::Token {
                    tab,
                    request,
                    client_id,
                    room_id,
                })
            }
            Message::Notice(Notice::Released { room_id, .. }) => {
                state.rooms.remove(&room_id);
                return;
            }
        };
        drop(state);
        (self.publish)(message);
    }

    /// Ends what it sent on and got no reply, but the commands that `kept` keeps and a `Shutdown`,
    /// which the dispatcher of the tab answers, once the leader went away or, with `shutdown`,
    /// once the tab shut down: each command as [`Unanswered`] says, with what it changes in the
    /// registry; and each subscription, with its end, once the page confirmed the value it has,
    /// and, unless the tab shut down, with `InUse` as its last value before. The rooms and the
    /// requests of a token leave the registry, and what the leader sends afterwards goes nowhere.
    pub(super) fn end(&self, shutdown: bool, kept: impl Fn(u64) -> bool) {
        let mut state = self.state();
        let shutting = |sent: &Sent| matches!(sent, Sent::Page(_, _, Change::Shutdown, _));
        let mut ended = state
            .sent
            .iter()
            .filter(|(own, sent)| !kept(**own) && !shutting(sent))
            .map(|(own, _)| *own)
            .collect::<Vec<_>>();
        ended.sort_unstable();
        let mut messages = Vec::new();
        for own in ended {
            let Some(Sent::Page(tab, id, change, unanswered)) = state.sent.remove(&own) else {
                continue;
            };
            let result = match (unanswered, shutdown) {
                (Unanswered::Unknown, _) => Err(ClientError::OutcomeUnknown),
                (Unanswered::Done, _) => Ok(Answer::Done),
                (Unanswered::Of(Some(room_id)), true) => Err(ClientError::RoomClosed(room_id)),
                (Unanswered::Of(_), _) => Err(gone()),
            };
            let result = state.change(change, result);
            messages.push(Message::Reply(Reply { tab, id, result }));
        }
        state.rooms.clear();
        state.of_leader.clear();
        state.tokens.clear();
        let (last, mut ending) = ((!shutdown).then(gone), Vec::new());
        for (own, of) in &mut state.subscriptions {
            if of.ending.is_none() {
                of.ending = Some(last.clone());
                if !of.pending {
                    ending.push(*own);
                }
            }
        }
        messages.extend(ending.into_iter().filter_map(|own| state.step(own)));
        drop(state);
        for message in messages {
            (self.publish)(message);
        }
    }

    /// Whether it still has the command `own` that it sent on: once it ended it, the tab drops
    /// it, if it did not take it yet.
    pub(super) fn holds(&self, own: u64) -> bool {
        self.state().sent.contains_key(&own)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn reply(&self, tab: u64, id: u64, result: Outcome) {
        (self.publish)(Message::Reply(Reply { tab, id, result }));
    }

    /// Answers the command `id` of `tab` with `result`, and then sends `request` on, if any, with
    /// `beside` next to it, and an id whose reply goes nowhere.
    fn at_once(
        &self,
        mut state: MutexGuard<State>,
        (tab, id): (u64, u64),
        result: Outcome,
        request: Option<Request>,
        beside: B,
    ) {
        let own = request.is_some().then(|| state.next_id());
        if let Some(own) = own {
            state.sent.insert(own, Sent::Quiet);
        }
        drop(state);
        self.reply(tab, id, result);
        if let Some((own, request)) = own.zip(request) {
            (self.upstream)(own, request, beside);
        }
    }
}

/// How the command `request` of the page ends without its reply.
fn unanswered(request: &Request) -> Unanswered {
    match request {
        Request::Room(_, RoomCall::Discard) => Unanswered::Unknown,
        Request::Table(_, TableCall::Insert(_) | TableCall::Update(..)) => Unanswered::Unknown,
        Request::Table(_, TableCall::Delete(_)) => Unanswered::Unknown,
        Request::Unwatch(_) => Unanswered::Done,
        Request::Room(room_id, _) => Unanswered::Of(Some(room_id.clone())),
        Request::Table(table, _) | Request::Watch(table, _) => {
            Unanswered::Of(Some(table.room_id.clone()))
        }
        _ => Unanswered::Of(None),
    }
}

/// The error of a command, or the last value of a subscription, of a leader that went away.
fn gone() -> ClientError {
    ClientError::InUse("the tab that served it went away".to_string())
}

/// Whether the client still waits, at `now`, for the answer to a request of a token that came at
/// `since`.
fn waits(since: rt::Instant, now: rt::Instant) -> bool {
    now.saturating_duration_since(since) < TOKEN_TIMEOUT
}

impl State {
    fn next_id(&mut self) -> u64 {
        self.last += 1;
        self.last
    }

    /// Takes in the registry what the reply `result` of a command of the page changes, and gives
    /// it with the ids of the page.
    fn change(&mut self, change: Change, result: Outcome) -> Outcome {
        match (change, &result) {
            (Change::Open(room_id), Ok(_)) => drop(self.rooms.insert(room_id)),
            (Change::Leave(room_id), _) => drop(self.rooms.remove(&room_id)),
            (Change::Mode(room_id, mode), Ok(_)) => drop(self.modes.insert(room_id, mode)),
            (Change::Watch(table, watch), Ok(Answer::Subscription(leader))) => {
                let (own, leader, watch) = (self.next_id(), *leader, (table, watch));
                self.of_leader.insert(leader, own);
                let subscription = Subscription {
                    leader,
                    watch,
                    pending: false,
                    ending: None,
                };
                self.subscriptions.insert(own, subscription);
                return Ok(Answer::Subscription(own));
            }
            (Change::Unwatch(own), _) => {
                if let Some(of) = self.subscriptions.remove(&own) {
                    self.of_leader.remove(&of.leader);
                }
            }
            (Change::Shutdown, _) => self.rooms.clear(),
            _ => {}
        }
        result
    }

    /// The next notice of the subscription `own`, which ends: its last value, which the page
    /// confirms, or its end, once it leaves the registry.
    fn step(&mut self, own: u64) -> Option<Message> {
        let (tab, of) = (self.page, self.subscriptions.get_mut(&own)?);
        let notice = match of.ending.take()? {
            Some(last) => {
                of.ending = Some(None);
                Notice::Value {
                    tab,
                    subscription: own,
                    value: Err(last),
                }
            }
            None => {
                self.subscriptions.remove(&own);
                Notice::Ended {
                    tab,
                    subscription: own,
                }
            }
        };
        Some(Message::Notice(notice))
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "tests/front.rs"]
mod tests;
