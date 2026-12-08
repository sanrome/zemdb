//! The front of a tab, which speaks with its page: the same in the leader and in a follower.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use zemdb_core::RoomId;

use super::super::{Answer, Command, Message, Notice, Outcome, Publish, Reply, Request, RoomCall};
use super::super::{Table, Watch};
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
    /// One of the page: its tab, its id, and what its reply changes in the registry.
    Page(u64, u64, Change),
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

/// A subscription of the page: its id in the leader, and what it reads.
struct Subscription {
    leader: u64,
    #[cfg_attr(
        not(all(test, not(target_arch = "wasm32"))),
        expect(dead_code, reason = "a new leader restores the subscription with it")
    )]
    watch: (Table, Watch),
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
                let leader = state.subscriptions.get(&subscription);
                let confirm = leader.map(|leader| Request::Confirm(leader.leader));
                return self.at_once(state, at, Ok(Answer::Done), confirm, beside);
            }
            Request::Token(request, token) => {
                let (leader, now) = (state.tokens.remove(&request), rt::now());
                let leader = leader.filter(|(_, since)| waits(*since, now));
                let answer = leader.map(|(leader, _)| Request::Token(leader, token));
                return self.at_once(state, at, Ok(Answer::Done), answer, beside);
            }
            Request::Unwatch(subscription) => match state.subscriptions.get(&subscription) {
                Some(of) => (Change::Unwatch(subscription), Request::Unwatch(of.leader)),
                None => return self.at_once(state, at, Ok(Answer::Done), None, beside),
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
        state.sent.insert(own, Sent::Page(tab, id, change));
        drop(state);
        (self.upstream)(own, request, beside);
    }

    /// Publishes to the page what the dispatcher publishes for the tab, with the ids of the page,
    /// once it took it for the registry.
    pub fn publish(&self, message: Message) {
        let mut state = self.state();
        let message = match message {
            Message::Reply(Reply { id, result, .. }) => {
                let Some(Sent::Page(tab, id, change)) = state.sent.remove(&id) else {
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
                self.subscriptions
                    .insert(own, Subscription { leader, watch });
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
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "tests/front.rs"]
mod tests;
