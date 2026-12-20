//! The front of a tab, which speaks with its page: the same in the leader and in a follower.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use zemdb_core::RoomId;

use super::super::codec::digest;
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
/// without a leader or a request that ended; `Unwatch` of a subscription without a leader, also at
/// once; and `Left`, with `Config`: a tab leaves with its `Shutdown`. `Key` and `RemoveKey` go to
/// the keys of the engine of its Worker ([`Keys`]) and to its registry, whose result is the reply,
/// in the order of the page: it sends them on, with the key next to a `Key`, and the tab gives
/// them back to it once it sent them to its leader, after the commands before them, or in a later
/// turn than what it dispatched before them, in its own dispatcher (`Front::key`).
///
/// Without a leader (`Front::alone`), it answers some commands itself, from its registry, as the
/// dispatcher would: `set_freshness` (`Done`); `close` (`Done`, or `RoomClosed` for a room that
/// is not in the registry), unless a `room`, a `close` or a `discard` of its room waits, which it
/// goes after; and a key, unless commands of its room wait, which it goes after: once they went,
/// or ended without going. Its subscriptions live on: once the tab waited 10 s for a leader, or
/// found one that does not serve it, each gets `InUse` as its value (`Front::tell`). Once a
/// leader serves the tab, or it leads, the registry is restored there (`Front::found`): its keys
/// and the removals of keys that it gave first; then, per room, its mode and its `room`, and once
/// that answers, its subscriptions, each with its id, once the page confirmed the value it has;
/// and the modes of the rooms that are closed. The commands of a room that is restored wait for
/// its `room` to answer (`Front::waits`). A room that does not open again leaves the registry, and
/// its subscriptions get the error as their value, and end; so does a subscription that does not
/// subscribe again.
///
/// It keeps the registry of the tab, what the leader confirmed to it: the rooms it opened (with a
/// `room` that answered well), each once, until their `close`, their `discard` (whatever they
/// answer: the room is of no tab either way) or a `Released`, which goes on to the page after the
/// ends of the subscriptions of the room that it ends at once; the
/// mode it asked for each room, also for one that is closed; the keys of its page; and its
/// subscriptions, each with what it reads and the hash of the last value that its page got, until
/// their `Unwatch` answers or they end. A `Shutdown` that answers closes all of its rooms. A value
/// of a subscription that is the same as the last one that its page got, by the hash of their
/// bytes, does not go to the page, and the leader gets its confirmation at once: so the page gets
/// `InUse` once without a leader, and an error once while it does not change.
///
/// It knows what it sent on to the leader and got no reply: once the leader went away, or once the
/// tab shut down, it ends it (`Front::end`), but for what goes again to the next leader once the
/// leader went away.
///
/// It holds no lock while it publishes or sends a command on: either may call it back. In the
/// leader, the dispatcher publishes what is for the tab of its page with [`Front::publish`].
pub struct Front<B> {
    keys: Arc<dyn Keys<B>>,
    publish: Box<dyn Publish>,
    upstream: Box<dyn Upstream<B>>,
    state: Mutex<State<B>>,
}

#[derive(Default)]
struct State<B> {
    /// The last id given to a command sent on, a subscription or a request of a token.
    last: u64,
    /// The tab of the page, that of its last command, which the notices go to.
    page: u64,
    /// The commands sent on, by their ids, until their replies come.
    sent: HashMap<u64, Sent<B>>,
    /// Whether no leader serves the tab, nor its own dispatcher.
    alone: bool,
    rooms: HashSet<RoomId>,
    modes: HashMap<RoomId, Freshness>,
    /// The keys that the engine took from the page, by their rooms, and `None` for a room whose
    /// `RemoveKey` it gave without a leader, in place of its key or of none, until a leader gets
    /// the removal.
    keys: HashMap<RoomId, Option<B>>,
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
enum Sent<B> {
    /// One of the page: its tab, its id, the room it is of, if any, what its reply changes in the
    /// registry, and how it ends without its reply.
    Page(u64, u64, Option<RoomId>, Change, Unanswered),
    /// A key of the page, until it goes to the engine: its tab, its id, its room, and the key of a
    /// `Key`, which a `RemoveKey` does not have.
    Key(u64, u64, RoomId, Option<B>),
    /// A confirmation, or the answer to a request of a token, whose reply goes nowhere.
    Quiet,
    /// A command of the restoration of the registry in a leader that serves the tab.
    Restore(Restore),
}

/// A command of the restoration of the registry: the `room` of a room, or the `Watch` of a
/// subscription.
enum Restore {
    Room(RoomId),
    Watch(u64),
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
    /// An `Unwatch`: `Done`, as its subscription has no leader afterwards.
    Done,
    /// A `close`: `Done` once the leader went away, as the room is not restored, and `RoomClosed`
    /// of its room once the tab shut down.
    Close,
    /// Another command, which goes again to the next leader once the leader went away (and
    /// whether it went to the tab for that, so that the tab drops the command of the page that it
    /// did not take yet); once the tab shut down, `RoomClosed` of its room, if any, as after a
    /// shutdown, and else `InUse`.
    Again(Box<Request>, bool),
}

/// A subscription of the page: its id in the leader that serves it, if one does, what it reads,
/// whether the page has a value of it to confirm, and the hash of the last value that the page
/// got of it; the error that the front gives it next, as its value, once the page confirmed the
/// one it has, and whether it ends then; and whether it subscribes again once the page confirms
/// its value, as its room was restored.
struct Subscription {
    leader: Option<u64>,
    watch: (Table, Watch),
    pending: bool,
    last: Option<[u8; 16]>,
    next: Option<ClientError>,
    ending: bool,
    waits: bool,
}

impl<B: Clone + Default> Front<B> {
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
        if let Some((result, notices)) = state.answers(&request) {
            drop(state);
            self.reply(tab, id, result);
            return self.notify(notices);
        }
        if let Request::Key(room_id) | Request::RemoveKey(room_id) = &request {
            let own = state.next_id();
            let key = matches!(request, Request::Key(_)).then(|| beside.clone());
            state
                .sent
                .insert(own, Sent::Key(tab, id, room_id.clone(), key));
            // Without a leader, at once, unless commands of its room wait before it.
            if state.on_its_own() && !state.before(own) {
                return drop(self.give(state, own));
            }
            drop(state);
            return (self.upstream)(own, request, beside);
        }
        let (room, unanswered) = (room_of(&request), unanswered(&request));
        let (change, request) = match request {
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
                let (confirm, again) = (of.leader.map(Request::Confirm), of.waits && !of.ending);
                of.waits = false;
                // A subscription whose room was restored subscribes again; what the front gives
                // it next, if anything.
                let next = match again {
                    true => Some(state.again(subscription)),
                    false => confirm.map(|confirm| state.quiet(confirm)),
                };
                let notice = state.step(subscription);
                self.at_once(state, at, Ok(Answer::Done), next, beside);
                return self.notify(notice);
            }
            Request::Token(request, token) => {
                let (leader, now) = (state.tokens.remove(&request), rt::now());
                let leader = leader.filter(|(_, since)| waits(*since, now));
                let answer = leader.map(|(leader, _)| state.quiet(Request::Token(leader, token)));
                return self.at_once(state, at, Ok(Answer::Done), answer, beside);
            }
            Request::Unwatch(subscription) => {
                let of = state.subscriptions.get(&subscription);
                match of.and_then(|of| of.leader) {
                    Some(leader) => (Change::Unwatch(subscription), Request::Unwatch(leader)),
                    // One without a leader gives nothing more.
                    None => {
                        state.subscriptions.remove(&subscription);
                        return self.at_once(state, at, Ok(Answer::Done), None, beside);
                    }
                }
            }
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
        let sent = Sent::Page(tab, id, room, change, unanswered);
        state.sent.insert(own, sent);
        drop(state);
        (self.upstream)(own, request, beside);
    }

    /// Publishes to the page what the dispatcher publishes for the tab, with the ids of the page,
    /// once it took it for the registry.
    pub fn publish(&self, message: Message) {
        let mut state = self.state();
        let message = match message {
            Message::Reply(Reply { id, result, .. }) => match state.sent.remove(&id) {
                Some(Sent::Page(tab, id, _, change, _)) => {
                    let left = match &change {
                        Change::Leave(room_id) => state.orphans(&room_id.clone()),
                        _ => Vec::new(),
                    };
                    let result = state.change(change, result);
                    drop(state);
                    self.reply(tab, id, result);
                    self.notify(left);
                    // Without a leader, a key may wait for it no more.
                    return self.settle();
                }
                // A key that does not go: past the most commands that wait.
                Some(Sent::Key(tab, id, ..)) => Message::Reply(Reply { tab, id, result }),
                Some(Sent::Restore(restore)) => return self.restored(state, restore, result),
                _ => return,
            },
            Message::Notice(Notice::Value {
                subscription,
                value,
                ..
            }) => {
                let Some(&own) = state.of_leader.get(&subscription) else {
                    return;
                };
                match state.subscriptions.get_mut(&own).map(|of| of.fresh(&value)) {
                    Some(true) => {}
                    // The page has it: the leader gets its confirmation at once.
                    Some(false) => {
                        let (confirm, request) = state.quiet(Request::Confirm(subscription));
                        drop(state);
                        return (self.upstream)(confirm, request, B::default());
                    }
                    None => return,
                }
                let tab = state.page;
                Message::Notice(Notice::Value {
                    tab,
                    subscription: own,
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
            Message::Notice(Notice::Released { tab, room_id }) => {
                state.rooms.remove(&room_id);
                let ended = state.orphans(&room_id);
                drop(state);
                // The page, which keeps what it restores, learns it after the ends.
                let released = Message::Notice(Notice::Released { tab, room_id });
                return self.notify(ended.into_iter().chain([released]));
            }
        };
        drop(state);
        (self.publish)(message);
    }

    /// Gives the key `own` of the page, which went on, to the engine and to the registry, and
    /// answers it, if it did not already: once the tab sent it to its leader, or in its own
    /// dispatcher. The room whose key changed in the engine, if any.
    pub(super) fn key(&self, own: u64) -> Option<RoomId> {
        self.give(self.state(), own)
    }

    /// Whether no leader serves the tab, nor its own dispatcher, as the tab says: then the front
    /// answers some commands itself, and gives the keys that wait for nothing more.
    pub(super) fn alone(&self, alone: bool) {
        let was = std::mem::replace(&mut self.state().alone, alone);
        if alone && !was {
            self.settle();
        }
    }

    /// Once a leader serves the tab, or it leads: the front answers nothing more itself, and gives
    /// the restoration of its registry, in its order: its keys, each with its key, and the
    /// removals that it gave without a leader, which leave it, with no id of a command; then, per
    /// room, its mode, with no id, and its `room`, with an id whose reply restores the
    /// subscriptions of the room (the commands of the room wait for it meanwhile); and the modes of
    /// the rooms that are closed. A subscription gets no `InUse` without a leader any more.
    pub(super) fn found(&self) -> Vec<(u64, Request, B)> {
        let mut state = self.state();
        state.alone = false;
        let quiet = |request| (0, request, B::default());
        let keys = state.keys.iter().map(|(room_id, key)| match key {
            Some(key) => (0, Request::Key(room_id.clone()), key.clone()),
            None => quiet(Request::RemoveKey(room_id.clone())),
        });
        let mut restored = Vec::from_iter(keys);
        state.keys.retain(|_, key| key.is_some());
        let mode = |room_id: &RoomId, mode: &Freshness| {
            quiet(Request::Room(
                room_id.clone(),
                RoomCall::SetFreshness(*mode),
            ))
        };
        for room_id in Vec::from_iter(state.rooms.iter().cloned()) {
            restored.extend(state.modes.get(&room_id).map(|of| mode(&room_id, of)));
            let own = state.next_id();
            let room = Restore::Room(room_id.clone());
            state.sent.insert(own, Sent::Restore(room));
            restored.push((own, Request::Room(room_id, RoomCall::Open), B::default()));
        }
        let closed = state
            .modes
            .iter()
            .filter(|(of, _)| !state.rooms.contains(*of));
        restored.extend(Vec::from_iter(
            closed.map(|(room_id, of)| mode(room_id, of)),
        ));
        // One that ends keeps its last value, its error, for once the page confirms.
        for of in state.subscriptions.values_mut().filter(|of| !of.ending) {
            of.next = None;
        }
        restored
    }

    /// Whether the command `own` of the page waits for the `room` that restores its room.
    pub(super) fn waits(&self, own: u64) -> bool {
        let state = self.state();
        match state.sent.get(&own) {
            Some(Sent::Page(_, _, Some(room_id), ..) | Sent::Key(_, _, room_id, _)) => {
                state.restoring(room_id)
            }
            _ => false,
        }
    }

    /// Whether the tab drops the command `own` of the page that it takes: the front ended it, or
    /// gave it to the tab again to go to the next leader, before the tab took it.
    pub(super) fn stale(&self, own: u64) -> bool {
        let state = self.state();
        match state.sent.get(&own) {
            Some(Sent::Page(.., Unanswered::Again(_, requeued))) => *requeued,
            sent => sent.is_none(),
        }
    }

    /// Once the open of the tab failed after the directory came: the rooms leave the registry, and
    /// each subscription ends, with `err` as its last value, once the page confirmed the one it
    /// has.
    pub(super) fn fail(&self, err: &ClientError) {
        let mut state = self.state();
        state.rooms.clear();
        let ended = state.set_next(|_| Some((Some(err.clone()), true)));
        drop(state);
        self.notify(ended);
    }

    /// Once the tab waited 10 s for a leader, or found one that does not serve it: each
    /// subscription without a leader gets `InUse` as its value, once the page confirmed the one
    /// it has, and lives on.
    pub(super) fn tell(&self) {
        let mut state = self.state();
        let told = state.set_next(|of| of.leader.is_none().then(|| (Some(gone()), false)));
        drop(state);
        self.notify(told);
    }

    /// Ends what it sent on and got no reply, but the commands that `kept` keeps, a `Shutdown`,
    /// which the dispatcher of the tab answers, and the keys of the page, which the tab gives back,
    /// once the leader went away or, with `shutdown`, once the tab shut down: each command as
    /// [`Unanswered`] says, with what it changes in the registry, but those that go again to the
    /// next leader once the leader went away, which it gives, in their order, and keeps until
    /// their replies; and the restoration in flight, which starts over with the next leader. Its
    /// subscriptions have no leader from then on, and those of a room that is not in the registry
    /// end, once the page confirmed the value it has; once the tab shut down, the rooms leave the
    /// registry, and every subscription ends. Once the leader went away, the front answers some
    /// commands itself. The requests of a token leave the registry, and what the leader sends
    /// afterwards goes nowhere.
    pub(super) fn end(&self, shutdown: bool, kept: impl Fn(u64) -> bool) -> Vec<(u64, Request)> {
        let mut state = self.state();
        let ends =
            |sent: &Sent<B>| !matches!(sent, Sent::Page(.., Change::Shutdown, _) | Sent::Key(..));
        let mut ended = state
            .sent
            .iter()
            .filter(|(own, sent)| !kept(**own) && ends(sent))
            .map(|(own, _)| *own)
            .collect::<Vec<_>>();
        ended.sort_unstable();
        let (mut messages, mut again) = (Vec::new(), Vec::new());
        for own in ended {
            if let Some(Sent::Page(.., Unanswered::Again(request, requeued))) =
                state.sent.get_mut(&own).filter(|_| !shutdown)
            {
                *requeued = true;
                again.push((own, Request::clone(request)));
                continue;
            }
            let Some(Sent::Page(tab, id, room, change, unanswered)) = state.sent.remove(&own)
            else {
                continue;
            };
            let result = match (unanswered, room) {
                (Unanswered::Unknown, _) => Err(ClientError::OutcomeUnknown),
                (Unanswered::Done, _) => Ok(Answer::Done),
                (Unanswered::Close, _) if !shutdown => Ok(Answer::Done),
                (_, Some(room_id)) => Err(ClientError::RoomClosed(room_id)),
                (_, None) => Err(gone()),
            };
            let result = state.change(change, result);
            messages.push(Message::Reply(Reply { tab, id, result }));
        }
        state.alone = !shutdown;
        state.of_leader.clear();
        state.tokens.clear();
        if shutdown {
            state.rooms.clear();
        }
        let rooms = state.rooms.clone();
        for of in state.subscriptions.values_mut() {
            (of.leader, of.waits) = (None, false);
        }
        let left = |of: &Subscription| !rooms.contains(&of.watch.0.room_id);
        messages.extend(state.set_next(|of| left(of).then_some((None, true))));
        drop(state);
        self.notify(messages);
        self.settle();
        again
    }

    /// Whether it still has the command `own` that it sent on: once it ended it, or gave a key,
    /// the tab drops it, if it did not take it yet.
    pub(super) fn holds(&self, own: u64) -> bool {
        self.state().sent.contains_key(&own)
    }

    fn state(&self) -> MutexGuard<'_, State<B>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn reply(&self, tab: u64, id: u64, result: Outcome) {
        (self.publish)(Message::Reply(Reply { tab, id, result }));
    }

    fn notify(&self, messages: impl IntoIterator<Item = Message>) {
        for message in messages {
            (self.publish)(message);
        }
    }

    /// Answers the command `id` of `tab` with `result`, and then sends `request` on, if any, with
    /// its id and `beside` next to it.
    fn at_once(
        &self,
        state: MutexGuard<State<B>>,
        (tab, id): (u64, u64),
        result: Outcome,
        request: Option<(u64, Request)>,
        beside: B,
    ) {
        drop(state);
        self.reply(tab, id, result);
        if let Some((own, request)) = request {
            (self.upstream)(own, request, beside);
        }
    }

    /// Gives the key `own` of the page, if it waits, to the engine and to the registry, and
    /// answers it with what the engine says: the room whose key changed, if any.
    fn give(&self, mut state: MutexGuard<State<B>>, own: u64) -> Option<RoomId> {
        if !matches!(state.sent.get(&own), Some(Sent::Key(..))) {
            return None;
        }
        let Some(Sent::Key(tab, id, room_id, key)) = state.sent.remove(&own) else {
            return None;
        };
        // The engine calls nothing back: it takes the key under the lock, in the order in which
        // the registry does.
        let (result, changed) = match key {
            Some(key) => match self.keys.set_key(room_id.clone(), key.clone()) {
                Ok(()) => {
                    state.keys.insert(room_id.clone(), Some(key));
                    (Ok(Answer::Done), true)
                }
                Err(err) => (Err(err), false),
            },
            None => {
                // Without a leader, the next one gets the removal with the registry.
                if state.on_its_own() {
                    state.keys.insert(room_id.clone(), None);
                } else {
                    state.keys.remove(&room_id);
                }
                (Ok(Answer::Done), self.keys.remove_key(&room_id))
            }
        };
        drop(state);
        self.reply(tab, id, result);
        changed.then_some(room_id)
    }

    /// Takes the reply `result` of `restore`, a command of the restoration: once the `room` of a
    /// room answers well, its subscriptions subscribe again, each once the page confirmed the value
    /// it has, and else the room leaves the registry, and its subscriptions get the error as their
    /// value, and end; a subscription that subscribed again has its id in the leader, and one that
    /// does not, gets the error as its value, and ends. One that subscribed again, which the page
    /// no longer has, the leader lets go.
    fn restored(&self, mut state: MutexGuard<State<B>>, restore: Restore, result: Outcome) {
        let (mut again, mut notices) = (Vec::new(), Vec::new());
        match (restore, result) {
            (Restore::Room(room_id), Ok(_)) => {
                state.rooms.insert(room_id.clone());
                let of_room = state.subscriptions.iter_mut().filter(|(_, of)| {
                    of.watch.0.room_id == room_id && of.leader.is_none() && !of.ending
                });
                let mut ready = Vec::new();
                for (own, of) in of_room {
                    of.waits = of.pending;
                    if !of.pending {
                        ready.push(*own);
                    }
                }
                ready.sort_unstable();
                again.extend(ready.into_iter().map(|own| state.again(own)));
            }
            (Restore::Room(room_id), Err(err)) => {
                state.rooms.remove(&room_id);
                let of_room = |of: &Subscription| of.watch.0.room_id == room_id;
                let ended = state.set_next(|of| of_room(of).then(|| (Some(err.clone()), true)));
                notices.extend(ended);
            }
            (Restore::Watch(own), Ok(Answer::Subscription(leader))) => {
                match state.subscriptions.get_mut(&own).filter(|of| !of.ending) {
                    Some(of) => {
                        of.leader = Some(leader);
                        state.of_leader.insert(leader, own);
                    }
                    None => again.push(state.quiet(Request::Unwatch(leader))),
                }
            }
            (Restore::Watch(own), result) => {
                if let Some(of) = state.subscriptions.get_mut(&own).filter(|of| !of.ending) {
                    let err = result.err().unwrap_or_else(gone);
                    (of.next, of.ending) = (Some(err), true);
                    notices.extend(state.step(own));
                }
            }
        }
        drop(state);
        self.notify(notices);
        for (own, request) in again {
            (self.upstream)(own, request, B::default());
        }
    }

    /// Without a leader, gives the keys of the page that wait for nothing more: the commands of
    /// their rooms before them went, or ended without going.
    fn settle(&self) {
        loop {
            let state = self.state();
            if !state.on_its_own() {
                return;
            }
            let keys = state
                .sent
                .iter()
                .filter(|(_, sent)| matches!(sent, Sent::Key(..)));
            let free = keys
                .map(|(own, _)| *own)
                .filter(|own| !state.before(*own))
                .min();
            let Some(own) = free else {
                return;
            };
            drop(self.give(state, own));
        }
    }
}

/// The room of the command `request` of the page, if it is of one.
fn room_of(request: &Request) -> Option<RoomId> {
    match request {
        Request::Room(room_id, _) => Some(room_id.clone()),
        Request::Table(table, _) | Request::Watch(table, _) => Some(table.room_id.clone()),
        _ => None,
    }
}

/// How the command `request` of the page ends without its reply.
fn unanswered(request: &Request) -> Unanswered {
    match request {
        Request::Room(_, RoomCall::Discard) => Unanswered::Unknown,
        Request::Table(_, TableCall::Insert(_) | TableCall::Update(..)) => Unanswered::Unknown,
        Request::Table(_, TableCall::Delete(_)) => Unanswered::Unknown,
        Request::Unwatch(_) => Unanswered::Done,
        Request::Room(_, RoomCall::Close) => Unanswered::Close,
        request => Unanswered::Again(Box::new(request.clone()), false),
    }
}

/// The error of a command, or the value of a subscription, of a leader that went away.
fn gone() -> ClientError {
    ClientError::InUse("the tab that served it went away".to_string())
}

/// Whether the client still waits, at `now`, for the answer to a request of a token that came at
/// `since`.
fn waits(since: rt::Instant, now: rt::Instant) -> bool {
    now.saturating_duration_since(since) < TOKEN_TIMEOUT
}

impl Subscription {
    /// Whether the page did not get `value` last: then it has it, to confirm.
    fn fresh(&mut self, value: &Outcome) -> bool {
        let digest = Some(digest(value));
        let fresh = self.last != digest;
        if fresh {
            (self.last, self.pending) = (digest, true);
        }
        fresh
    }
}

impl<B> State<B> {
    fn next_id(&mut self) -> u64 {
        self.last += 1;
        self.last
    }

    /// `request`, with an id of its own whose reply goes nowhere.
    fn quiet(&mut self, request: Request) -> (u64, Request) {
        let own = self.next_id();
        self.sent.insert(own, Sent::Quiet);
        (own, request)
    }

    /// The `Watch` that subscribes the subscription `own` again, with its id.
    fn again(&mut self, own: u64) -> (u64, Request) {
        let (table, watch) = self.subscriptions[&own].watch.clone();
        let id = self.next_id();
        self.sent.insert(id, Sent::Restore(Restore::Watch(own)));
        (id, Request::Watch(table, watch))
    }

    /// Whether the `room` that restores `room_id` is in flight.
    fn restoring(&self, room_id: &RoomId) -> bool {
        let of = |sent: &Sent<B>| matches!(sent, Sent::Restore(Restore::Room(of)) if of == room_id);
        self.sent.values().any(of)
    }

    /// Ends the subscriptions of `room_id`, which left the registry, that no leader serves: those
    /// that wait for their restoration. Gives the notices that they give now.
    fn orphans(&mut self, room_id: &RoomId) -> Vec<Message> {
        let of_room = |of: &Subscription| of.watch.0.room_id == *room_id && of.leader.is_none();
        self.set_next(|of| of_room(of).then_some((None, true)))
    }

    /// Whether the front answers some commands itself: without a leader, and not after the
    /// `Shutdown` of the page.
    fn on_its_own(&self) -> bool {
        let shutting = |sent: &Sent<B>| matches!(sent, Sent::Page(.., Change::Shutdown, _));
        self.alone && !self.sent.values().any(shutting)
    }

    /// What the front answers itself to `request`, without a leader, and the notices it gives:
    /// `set_freshness`, and a `close` that waits for no `room`, `close` or `discard` of its room,
    /// which ends the subscriptions of the room, once the page confirmed the value it has.
    fn answers(&mut self, request: &Request) -> Option<(Outcome, Vec<Message>)> {
        let Request::Room(room_id, call) = request else {
            return None;
        };
        if !self.on_its_own() {
            return None;
        }
        let opens = |sent: &Sent<B>| matches!(sent, Sent::Page(.., Change::Open(of) | Change::Leave(of), _) if of == room_id);
        match call {
            RoomCall::SetFreshness(mode) => {
                self.modes.insert(room_id.clone(), *mode);
                Some((Ok(Answer::Done), Vec::new()))
            }
            RoomCall::Close if !self.sent.values().any(opens) => {
                if !self.rooms.remove(room_id) {
                    return Some((Err(ClientError::RoomClosed(room_id.clone())), Vec::new()));
                }
                let of_room = |of: &Subscription| of.watch.0.room_id == *room_id;
                let ended = self.set_next(|of| of_room(of).then_some((None, true)));
                Some((Ok(Answer::Done), ended))
            }
            _ => None,
        }
    }

    /// Whether a command of the room of the key `own` of the page, or another key of it, waits
    /// before it.
    fn before(&self, own: u64) -> bool {
        let Some(Sent::Key(_, _, room_id, _)) = self.sent.get(&own) else {
            return false;
        };
        let of_room = |sent: &Sent<B>| match sent {
            Sent::Page(_, _, room, ..) => room.as_ref() == Some(room_id),
            Sent::Key(_, _, room, _) => room == room_id,
            Sent::Quiet | Sent::Restore(_) => false,
        };
        self.sent
            .iter()
            .any(|(other, sent)| *other < own && of_room(sent))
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
                    leader: Some(leader),
                    watch,
                    pending: false,
                    last: None,
                    next: None,
                    ending: false,
                    waits: false,
                };
                self.subscriptions.insert(own, subscription);
                return Ok(Answer::Subscription(own));
            }
            (Change::Unwatch(own), _) => {
                let leader = self.subscriptions.remove(&own).and_then(|of| of.leader);
                if let Some(leader) = leader {
                    self.of_leader.remove(&leader);
                }
            }
            (Change::Shutdown, _) => self.rooms.clear(),
            _ => {}
        }
        result
    }

    /// Gives each subscription that `to` picks, unless it ends already, what `to` says: the error
    /// it gets next as its value, if any, and whether it ends then; and the notices that they give
    /// now.
    fn set_next(
        &mut self,
        to: impl Fn(&Subscription) -> Option<(Option<ClientError>, bool)>,
    ) -> Vec<Message> {
        let mut told = Vec::new();
        for (own, of) in &mut self.subscriptions {
            if let Some((next, ending)) = to(of).filter(|_| !of.ending) {
                (of.next, of.ending) = (next, ending);
                told.push(*own);
            }
        }
        told.sort_unstable();
        told.into_iter().filter_map(|own| self.step(own)).collect()
    }

    /// The next notice that the front gives of the subscription `own`, once the page confirmed
    /// the value it has: the error it gets next, unless the page has it, and then its end, if it
    /// ends, as it leaves the registry.
    fn step(&mut self, own: u64) -> Option<Message> {
        let (tab, of) = (self.page, self.subscriptions.get_mut(&own)?);
        if of.pending {
            return None;
        }
        if let Some(value) = of.next.take().map(Err).filter(|value| of.fresh(value)) {
            let notice = Notice::Value {
                tab,
                subscription: own,
                value,
            };
            return Some(Message::Notice(notice));
        }
        if !of.ending {
            return None;
        }
        self.subscriptions.remove(&own);
        Some(Message::Notice(Notice::Ended {
            tab,
            subscription: own,
        }))
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "tests/front.rs"]
mod tests;
