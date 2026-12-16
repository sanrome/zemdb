//! The dispatcher of the runtime of a browser Worker: it takes the [`Command`]s of the pages, as
//! serializable data, runs each one as a call to the facade, and publishes the [`Reply`] of each
//! and its [`Notice`]s, also serializable: the values of the subscriptions of `watch`, one at a
//! time, their ends, the requests of a token, and the rooms that another tab discarded.
//!
//! It does not depend on the browser: the [`Platform`] opens the client over the storage, the
//! metadata and the transport of the platform, and the entry point of the Worker (in WebAssembly)
//! reads the messages of the pages and posts what the dispatcher publishes with its codec: the
//! binary one (`start_worker`, [`decode_command`] and [`encode_message`]), or that of objects of
//! JavaScript (`start_js_worker`).

mod codec;
mod command;
#[cfg(target_arch = "wasm32")]
mod objects;
mod page;
#[cfg(target_arch = "wasm32")]
mod posted;
mod subscription;
mod tabs;
mod token;
#[cfg(target_arch = "wasm32")]
mod worker;

use async_trait::async_trait;
use futures::future::{join, join_all, FutureExt, OptionFuture, Shared as Ended};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use tokio::sync::oneshot::{self, error::TryRecvError};
use zemdb_core::RoomId;

pub use codec::{
    decode_command, decode_message, encode_command, encode_message, Undecodable, MAX_COMMAND_BYTES,
    TABS_PROTOCOL_VERSION,
};
pub use command::{
    Answer, Command, DispatchConfig, Message, Notice, Reply, Request, RoomCall, Table, TableCall,
    Watch,
};
#[cfg(target_arch = "wasm32")]
pub use objects::{read_object, Int64, Read, PAGE_TAB};
pub use page::{PageKey, PageRow, PageScan, PageValue};
#[cfg(target_arch = "wasm32")]
pub use posted::ERROR_CODES;
pub use tabs::{
    decode_tab_message, encode_tab_message, tab_message_reads, tab_name, Body, Channel, Channels,
    Discovery, Entered, Found, Front, Hub, Keys, Locks, NotRead, Received, Search, Tab, TabMessage,
    TAB_HEADER_BYTES,
};
pub use token::PageTokens;
#[cfg(target_arch = "wasm32")]
pub use worker::{start_js_worker, start_worker};

use crate::rt::{self, MaybeSend};
use crate::{ClientConcurrencyBounds, ClientError, Freshness, ZemdbClient};
use subscription::Watcher;

/// What a command gives.
type Outcome = Result<Answer, ClientError>;

/// What publishes the replies and the notices of a dispatcher.
trait Publish: Fn(Message) + ClientConcurrencyBounds {}

impl<T: Fn(Message) + ClientConcurrencyBounds> Publish for T {}

/// What opens the client of a dispatcher: the platform, which builds the storage engine, the
/// metadata and the transport over what the configuration names. `Send + Sync`, except in
/// WebAssembly ([`ClientConcurrencyBounds`]).
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait Platform: ClientConcurrencyBounds {
    /// Opens the client of `config`, as [`ZemdbClient::open`] does, with `tokens` as its token
    /// provider, which asks the pages for the tokens. It tells `granted` once the directory of
    /// the client is of the tab, before it opens it (`FileMetadata::on_locked`, in WebAssembly,
    /// once the store has the lock of its directory). Once `cut` ends, a `Shutdown` came, or
    /// [`Dispatcher::stop_waiting`]: an open that still waits for its directory in the queue of
    /// its lock stops waiting, and fails with `InUse` (`FileMetadata::stop_waiting`, in
    /// WebAssembly), so that the shutdown does not wait for another tab; one past the queue goes
    /// on, and a shutdown shuts down the client it opens.
    async fn open(
        &self,
        config: DispatchConfig,
        tokens: PageTokens,
        cut: Cut,
        granted: Granted,
    ) -> Result<ZemdbClient, ClientError>;
}

/// The cut of the open of the client, which [`Platform::open`] gets: it ends once a `Shutdown`
/// comes while the open is in flight, or once [`Dispatcher::stop_waiting`] cuts it.
#[derive(Debug)]
pub struct Cut(pub(crate) oneshot::Receiver<()>);

impl Cut {
    /// Ends once a `Shutdown` came, or `stop_waiting`, which drops what ends it.
    pub async fn ended(self) {
        drop(self.0.await);
    }
}

/// What tells the dispatcher that the directory of its client is of its tab, which
/// [`Platform::open`] gets, and [`Dispatcher::granted`] gives.
#[derive(Debug)]
pub struct Granted(pub(crate) oneshot::Sender<()>);

impl Granted {
    /// Tells that the directory is of the tab.
    pub fn tell(self) {
        // A dispatcher dropped meanwhile does not take it.
        let _ = self.0.send(());
    }
}

/// The dispatcher of the commands of the pages of a client, of one tab or of several.
///
/// Each command that reaches the client runs in a task of its own, and its reply carries its id
/// and its tab: a write that waits for its `CommitAck` does not hold back a read, the replies come
/// in the order the commands end, and two commands in flight have no order between them, as two
/// calls of the facade, but for the calls that open, close or discard a room, and the closes of a
/// tab that left: those of a room run one at a time, in the order they were dispatched. Each
/// command is one call to the facade, and the dispatcher never repeats a write. The client opens
/// once; once it shuts down, every command on a room is `RoomClosed`.
///
/// A room is of the tabs that opened it: a `close` closes it for its tab, and in the client once
/// no other tab holds it; a `discard` discards it for every tab, and tells each other tab that
/// held it ([`Notice::Released`]). It runs in the freshest of the modes of its tabs, each the one
/// that its `SetFreshness` asked for, or else that of the configuration.
///
/// A subscription of `watch` is of a room that its tab holds: a task that publishes the values of
/// its stream to its tab, each once the tab confirmed the one before, and then the end of its
/// stream; it also ends with `Unwatch`, once its tab closes its room or left, and once the
/// dispatcher is dropped. A request of a token goes to one tab of its room after another
/// ([`PageTokens`]).
///
/// The commands in flight of a tab, or of every tab but that of the `Open`, may be cut
/// ([`Dispatcher::cut`], [`Dispatcher::cut_others`]): they end without their replies.
///
/// A command that panics ends without a reply, in native, and the turns it took or waited for
/// end with it: the next call of each room goes on. In WebAssembly, a panic closes the Worker.
pub struct Dispatcher {
    shared: Arc<Shared>,
}

/// The state of a dispatcher, which its tasks share.
struct Shared {
    platform: Box<dyn Platform>,
    publish: Box<dyn Publish>,
    /// Held by an open and by a shutdown: an open is refused while another one or a shutdown is
    /// in flight, and a shutdown waits for the open in flight.
    life: Arc<tokio::sync::Mutex<()>>,
    /// Under a lock that no `.await` crosses.
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    client: Option<ZemdbClient>,
    shut_down: bool,
    /// The mode of the configuration of the client, once it opened.
    freshness: Freshness,
    /// The tabs that opened each room that some tab holds, until it is closed or discarded, which
    /// only the calls of the room in their turn change.
    rooms: HashMap<RoomId, HashSet<u64>>,
    /// The mode that each tab asked for each room, until it leaves.
    modes: HashMap<RoomId, HashMap<u64, Freshness>>,
    /// Per room with a call to open, close or discard it, or the notice that a tab left, in its
    /// turn, what ends once the last of them dispatched ended; until another turn starts, also
    /// per room whose turns all ended.
    turns: HashMap<RoomId, oneshot::Receiver<Before>>,
    /// The tab whose open of each room runs in its turn.
    opening: HashMap<RoomId, u64>,
    /// The tabs whose notice that they left is in flight, once per notice.
    leaving: Vec<u64>,
    /// The tab of the `Open` of the client.
    leader: Option<u64>,
    /// The number of the last command, and that of the last command of each tab, until it leaves.
    last_command: u64,
    recent: HashMap<u64, u64>,
    /// The last id given to a command in flight, a subscription or a request of a token.
    last: u64,
    /// The commands in flight that a cut cuts, until their tasks end.
    calls: HashMap<u64, Call>,
    /// The tabs cut, until they leave, and whether every tab but that of the `Open` was.
    cut_tabs: HashSet<u64>,
    others_cut: bool,
    /// The subscriptions, each with its tab, until their tasks end.
    subscriptions: HashMap<u64, (u64, Watcher)>,
    /// The asks of a token that a request waits for, each with the tab it went to.
    tokens: HashMap<u64, (u64, oneshot::Sender<Option<String>>)>,
    /// Whether the dispatcher was dropped: no tab answers a request of a token any more.
    dropped: bool,
    /// What ends the [`Cut`] of the open in flight, which a shutdown drops.
    cut: Option<oneshot::Sender<()>>,
    /// What ends once the platform told the last open that its directory is of the tab, or
    /// dropped what tells it.
    granted: Option<Ended<oneshot::Receiver<()>>>,
}

impl Dispatcher {
    /// A dispatcher whose client `platform` opens, which publishes its replies and its notices
    /// with `publish`, without holding any lock: `publish` may dispatch a command. `publish` is
    /// `Send + Sync`, except in WebAssembly ([`ClientConcurrencyBounds`]).
    pub fn new(
        platform: impl Platform + 'static,
        publish: impl Fn(Message) + ClientConcurrencyBounds + 'static,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                platform: Box::new(platform),
                publish: Box::new(publish),
                life: Arc::default(),
                state: Mutex::default(),
            }),
        }
    }

    /// Runs `command` in a task of its own (in native, of the Tokio runtime it is called in; in
    /// WebAssembly, of the event loop of the browser), and publishes
    /// its reply once it ends. A command that does not reach the client (a `ClientId`, or a
    /// command on a room before the open or after the shutdown) replies at once, and so do
    /// `Watch`, `Confirm`, `Token` and `SetFreshness`. `Unwatch`, `Confirm` and `Token` change
    /// nothing for a subscription or a request that ended, or that is not of the tab. A command
    /// of a tab that was cut, but its `Left`, does nothing and gets no reply. The open of a room
    /// and a `Watch` of a tab whose `Left` is in flight are `RoomClosed`, so that nothing of the
    /// tab outlives its `Left`.
    pub fn dispatch(&self, command: Command) {
        let Command { tab, id, request } = command;
        let shared = &self.shared;
        let mut state = shared.state();
        state.last_command += 1;
        let last = state.last_command;
        state.recent.insert(tab, last);
        if state.is_cut(tab) && !matches!(request, Request::Left) {
            return;
        }
        let leaving = state.leaving.contains(&tab);
        drop(state);
        match request {
            Request::Open(config) => shared.open(tab, id, *config),
            Request::ClientId => {
                let client_id = shared.state().client.as_ref().map(ZemdbClient::client_id);
                let not_open = || ClientError::Config("the client is not open yet".to_string());
                shared.reply(
                    tab,
                    id,
                    client_id.map(Answer::ClientId).ok_or_else(not_open),
                );
            }
            Request::Shutdown => shared.shutdown(tab, id),
            Request::Room(room_id, call) => {
                let client = match shared.client(&room_id) {
                    Ok(client) => client,
                    Err(err) => return shared.reply(tab, id, Err(err)),
                };
                let (room, it) = (client.handle(room_id.clone()), Arc::clone(shared));
                match call {
                    RoomCall::Open if leaving => {
                        shared.reply(tab, id, Err(ClientError::RoomClosed(room_id)));
                    }
                    RoomCall::Open => {
                        let call = it.open_room(client, room_id.clone(), tab);
                        shared.in_turn(tab, id, &room_id, call);
                    }
                    RoomCall::Close => {
                        let call = it.close_room(client, room_id.clone(), tab);
                        shared.in_turn(tab, id, &room_id, call);
                    }
                    RoomCall::Discard => {
                        let call = it.discard_room(client, room_id.clone(), tab);
                        shared.in_turn(tab, id, &room_id, call);
                    }
                    RoomCall::Status => shared.spawn_call(tab, id, |_| async move {
                        room.status().await.map(Answer::Status)
                    }),
                    RoomCall::Sync => shared.spawn_call(tab, id, |_| async move {
                        room.sync().await.map(|()| Answer::Done)
                    }),
                    RoomCall::SetFreshness(freshness) => {
                        let mut state = shared.state();
                        let modes = state.modes.entry(room_id.clone()).or_default();
                        modes.insert(tab, freshness);
                        state.tune(&room_id);
                        drop(state);
                        shared.reply(tab, id, Ok(Answer::Done));
                    }
                }
            }
            Request::Table(table, call) => match shared.client(&table.room_id) {
                Ok(client) => shared.spawn_call(tab, id, |_| on_table(client, table, call)),
                Err(err) => shared.reply(tab, id, Err(err)),
            },
            Request::Watch(table, watch) => subscription::start(shared, tab, id, table, watch),
            Request::Unwatch(subscription) => {
                let mut state = shared.state();
                let watcher = state.subscriptions.get_mut(&subscription);
                let ended = watcher.filter(|entry| entry.0 == tab).map(|(_, w)| w.end());
                drop(state);
                shared.spawn_call(tab, id, |_| async move {
                    OptionFuture::from(ended).await;
                    Ok(Answer::Done)
                });
            }
            Request::Confirm(subscription) => {
                let mut state = shared.state();
                let watcher = state.subscriptions.get_mut(&subscription);
                let watcher = watcher.filter(|entry| entry.0 == tab);
                if let Some(confirm) = watcher.and_then(|(_, watcher)| watcher.confirm.take()) {
                    // A task cut meanwhile does not take it.
                    let _ = confirm.send(());
                }
                drop(state);
                shared.reply(tab, id, Ok(Answer::Done));
            }
            Request::Token(request, token) => {
                if let Some(answer) = take(&mut shared.state().tokens, tab, request) {
                    // A provider that stopped waiting meanwhile does not take it.
                    let _ = answer.send(token);
                }
                shared.reply(tab, id, Ok(Answer::Done));
            }
            Request::Left => shared.left(tab, id),
            Request::Key(_) | Request::RemoveKey(_) => {
                let elsewhere = "The key of a room goes next to its command, to the entry point";
                shared.reply(tab, id, Err(ClientError::Config(elsewhere.to_string())));
            }
        }
    }

    /// What ends once the directory of the client is of the tab, as the platform tells the open
    /// in flight, or the last one: whether it told it (also for an open that failed after it), and
    /// `false` before an open, and once the open ended without telling it.
    pub fn granted(&self) -> impl Future<Output = bool> + 'static {
        let granted = self.shared.state().granted.clone();
        async move {
            OptionFuture::from(granted)
                .await
                .is_some_and(|told| told.is_ok())
        }
    }

    /// Cuts the open in flight, as a `Shutdown` does, without shutting down: if it still waits
    /// for its directory in the queue of its lock, it stops waiting and fails with `InUse`, and
    /// otherwise, also with the lock that came in the poll of the cut, it opens. Another open may
    /// come afterwards.
    pub fn stop_waiting(&self) {
        self.shared.state().cut = None;
    }

    /// Cuts the commands of `tab`, as a tab that says goodbye, without their replies: those that
    /// did not begin (an open, a close or a discard of a room that waits for its turn), its reads
    /// and its writes, its `Status` and its `Sync`, its subscriptions and the asks of a token to
    /// it; an open, a close or a discard that began goes on. Gives what ends once the tasks cut,
    /// and those that go on, ended. Until its `Left`, no command of the tab runs, and no request of
    /// a token goes to it.
    pub fn cut(&self, tab: u64) -> impl Future<Output = ()> + 'static {
        let mut state = self.shared.state();
        state.cut_tabs.insert(tab);
        state.cut(Some(tab))
    }

    /// Cuts every command of the tabs but that of the `Open`, also an open, a close or a discard
    /// that began, without their replies, and gives what ends once their tasks ended. From then
    /// on, no command of those tabs runs, but their `Left`, and the requests of a token go only to
    /// the tab of the `Open`.
    pub fn cut_others(&self) -> impl Future<Output = ()> + 'static {
        let mut state = self.shared.state();
        state.others_cut = true;
        state.cut(None)
    }

    /// Subscribes again each subscription of `room_id`, of every tab, once the engine took a key
    /// of the room or took it away: each with its id, from its value now, once its tab confirmed
    /// its value in flight, if any.
    pub(crate) fn renew(&self, room_id: &RoomId) {
        let state = self.shared.state();
        for (_, watcher) in state.subscriptions.values() {
            if watcher.room_id == *room_id {
                watcher.renew.notify_one();
            }
        }
    }
}

impl Drop for Dispatcher {
    /// Ends the subscriptions, whose tasks would keep the dispatcher otherwise, and the requests
    /// of a token, which no tab answers any more.
    fn drop(&mut self) {
        let mut state = self.shared.state();
        state.dropped = true;
        let ended = (
            std::mem::take(&mut state.subscriptions),
            std::mem::take(&mut state.tokens),
        );
        drop((state, ended));
    }
}

/// A command in flight, which a cut cuts.
struct Call {
    tab: u64,
    /// Whether it is an open, a close or a discard of a room whose call to the facade began.
    begun: bool,
    /// Whether it was cut: it gives no reply, and an open, a close or a discard does not begin.
    cut: bool,
    task: rt::Task<()>,
    /// What ends once its task ended, as many times as it is waited for.
    ended: Ended<oneshot::Receiver<()>>,
}

impl Call {
    /// Cuts the command, unless it began and `begun` is false, and gives what ends once its task
    /// ended.
    fn cut(&mut self, begun: bool) -> Ended<oneshot::Receiver<()>> {
        if begun || !self.begun {
            self.cut = true;
            self.task.abort();
        }
        self.ended.clone()
    }
}

/// What the task of a command runs with: once dropped, however the task ends, its call is
/// dropped, then the command leaves the dispatcher, and then its end is told to whoever waits for
/// it.
struct Running<F> {
    shared: Arc<Shared>,
    key: u64,
    call: Option<Pin<Box<F>>>,
    _ended: oneshot::Sender<()>,
}

impl<F> Drop for Running<F> {
    fn drop(&mut self) {
        drop(self.call.take());
        self.shared.state().calls.remove(&self.key);
    }
}

/// What a tab that lets a room go leaves of it.
enum Release {
    /// The tab did not hold it.
    NotHeld,
    /// Other tabs still hold it.
    Shared,
    /// No tab holds it any more.
    Last,
}

impl State {
    /// A new id of a command in flight, of a subscription or of an ask of a token.
    fn next_id(&mut self) -> u64 {
        self.last += 1;
        self.last
    }

    /// Whether the commands of `tab` were cut.
    fn is_cut(&self, tab: u64) -> bool {
        self.cut_tabs.contains(&tab) || (self.others_cut && self.leader != Some(tab))
    }

    /// Cuts the commands in flight of `tab`, but those that began, or with none, those of every
    /// tab but that of the `Open`, also those that began; their subscriptions and the asks of a
    /// token to them; and gives what ends once their tasks ended.
    fn cut(&mut self, tab: Option<u64>) -> impl Future<Output = ()> + 'static {
        let leader = self.leader;
        let cuts = |of: &u64| tab.map_or(leader != Some(*of), |tab| *of == tab);
        self.tokens.retain(|_, (of, _)| !cuts(of));
        let calls = self.calls.values_mut().filter(|call| cuts(&call.tab));
        let calls = Vec::from_iter(calls.map(|call| call.cut(tab.is_none())));
        let watchers = self.subscriptions.values_mut().filter(|(of, _)| cuts(of));
        let watchers = Vec::from_iter(watchers.map(|(_, watcher)| watcher.end()));
        async move {
            // Each ends without a value, once its task dropped what it ran with.
            join(join_all(calls), join_all(watchers)).await;
        }
    }

    /// Takes `tab` out of the tabs of `room_id`, and the room out of `rooms` once no tab holds it.
    fn release(&mut self, room_id: &RoomId, tab: u64) -> Release {
        let tabs = self.rooms.get_mut(room_id);
        match tabs.map(|tabs| (tabs.remove(&tab), tabs.is_empty())) {
            Some((true, false)) => Release::Shared,
            Some((true, true)) => {
                self.rooms.remove(room_id);
                Release::Last
            }
            _ => Release::NotHeld,
        }
    }

    /// Runs `room_id` in the freshest mode of the tabs that hold it or open it, each the one it
    /// asked for or else that of the configuration, and with none, in that of the configuration.
    /// Once the client shut down, it changes nothing.
    fn tune(&self, room_id: &RoomId) {
        let Some(client) = self.client.as_ref().filter(|_| !self.shut_down) else {
            return;
        };
        let asked = self.modes.get(room_id);
        let mode = |tab: &u64| asked.and_then(|modes| modes.get(tab).copied());
        let opening = self.opening.get(room_id);
        let tabs = self.rooms.get(room_id).into_iter().flatten().chain(opening);
        let modes = tabs.map(|tab| mode(tab).unwrap_or(self.freshness));
        let freshest = modes.max_by_key(|mode| match mode {
            Freshness::Manual => 0,
            Freshness::Periodic => 1,
            Freshness::Live => 2,
        });
        let room = client.handle(room_id.clone());
        room.set_freshness(freshest.unwrap_or(self.freshness));
    }

    /// Forgets `tab`, once it left: the modes it asked for, its last command and its cut.
    fn forget(&mut self, tab: u64) {
        self.modes.retain(|_, modes| {
            modes.remove(&tab);
            !modes.is_empty()
        });
        self.recent.remove(&tab);
        self.cut_tabs.remove(&tab);
    }
}

/// The entry `id` of `tab` in `entries`, taken out of them: an entry of another tab stays.
fn take<T>(entries: &mut HashMap<u64, (u64, T)>, tab: u64, id: u64) -> Option<T> {
    match entries.get(&id) {
        Some((of, _)) if *of == tab => entries.remove(&id).map(|(_, entry)| entry),
        _ => None,
    }
}

/// What undoes a change of the state of a dispatcher.
type Change = Box<dyn FnOnce(&mut State) + Send>;

/// A change of the state of a dispatcher, undone once this is dropped, also on a panic.
struct Undo(Weak<Shared>, Option<Change>);

impl Drop for Undo {
    fn drop(&mut self) {
        if let (Some(shared), Some(undo)) = (self.0.upgrade(), self.1.take()) {
            undo(&mut shared.state());
        }
    }
}

/// What ends the turn before a call of a room: a call dropped while it waits for its turn hands
/// the end of the turn before its own to the next call, so that the turn never passes before it.
struct Before(oneshot::Receiver<Before>);

/// The turn of a call of a room, once it came, and while it waits for it, the end of the turn
/// before it: dropped, the turn goes to the next call.
struct Turn {
    before: Option<oneshot::Receiver<Before>>,
    ended: Option<oneshot::Sender<Before>>,
}

impl Drop for Turn {
    fn drop(&mut self) {
        if let (Some(before), Some(ended)) = (self.before.take(), self.ended.take()) {
            // A next call dropped meanwhile does not take it.
            let _ = ended.send(Before(before));
        }
    }
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn reply(&self, tab: u64, id: u64, result: Outcome) {
        (self.publish)(Message::Reply(Reply { tab, id, result }));
    }

    fn notice(&self, notice: Notice) {
        (self.publish)(Message::Notice(notice));
    }

    /// What undoes `undo` on the state once it is dropped.
    fn undo(self: &Arc<Self>, undo: impl FnOnce(&mut State) + Send + 'static) -> Undo {
        Undo(Arc::downgrade(self), Some(Box::new(undo)))
    }

    /// Marks `tab` as the tab whose open of `room_id` runs in its turn, with the mode it asked
    /// for counted, until what it gives is dropped.
    fn opening(self: &Arc<Self>, room_id: &RoomId, tab: u64) -> Undo {
        let mut state = self.state();
        state.opening.insert(room_id.clone(), tab);
        state.tune(room_id);
        let room_id = room_id.clone();
        self.undo(move |state| {
            state.opening.remove(&room_id);
            state.tune(&room_id);
        })
    }

    /// Marks `tab` in `state` as a tab whose notice that it left is in flight, until what it gives
    /// is dropped, also on a panic: no request of a token goes to it meanwhile, and then the
    /// dispatcher forgets it.
    fn leaving(self: &Arc<Self>, state: &mut State, tab: u64) -> Undo {
        state.leaving.push(tab);
        self.undo(move |state| {
            if let Some(at) = state.leaving.iter().position(|of| *of == tab) {
                state.leaving.swap_remove(at);
            }
            state.forget(tab);
        })
    }

    /// The open client, for a command on `room_id`: `RoomClosed` before the open and once the
    /// client shuts down.
    fn client(&self, room_id: &RoomId) -> Result<ZemdbClient, ClientError> {
        let state = self.state();
        let client = state.client.clone().filter(|_| !state.shut_down);
        client.ok_or_else(|| ClientError::RoomClosed(room_id.clone()))
    }

    /// The turn of a call of `room_id` that opens, closes or discards it, dispatched now: it comes
    /// once the one dispatched before it ended, and ends once what it gives is dropped, also on a
    /// panic, and also if it is dropped before it came.
    fn turn(&self, room_id: &RoomId) -> impl Future<Output = Turn> + Send + 'static {
        let (ended, next) = oneshot::channel();
        let mut state = self.state();
        // The rooms whose turns all ended leave, so that only those with a turn in flight stay.
        state.turns.retain(|_, end| loop {
            match end.try_recv() {
                Ok(Before(before)) => *end = before,
                Err(TryRecvError::Empty) => break true,
                Err(TryRecvError::Closed) => break false,
            }
        });
        let before = state.turns.insert(room_id.clone(), next);
        // Before the future, so that it hands the turn on also if it is dropped unpolled.
        let mut turn = Turn {
            before,
            ended: Some(ended),
        };
        async move {
            while let Some(before) = turn.before.as_mut() {
                // It ends without a value once the turn before it ended.
                turn.before = before.await.ok().map(|Before(before)| before);
            }
            turn
        }
    }

    /// Runs `call` in a task of its own, and replies to the command `id` of `tab` with what it
    /// gives.
    fn spawn<F>(self: &Arc<Self>, tab: u64, id: u64, call: F)
    where
        F: Future<Output = Outcome> + MaybeSend + 'static,
    {
        let shared = Arc::clone(self);
        rt::spawn(async move {
            let result = call.await;
            shared.reply(tab, id, result);
        });
    }

    /// Runs the call that `call` gives with its key, the command `id` of `tab`, in a task of its
    /// own that a cut cuts, and replies with what it gives, unless it was cut. A command of a tab
    /// cut meanwhile does not run.
    fn spawn_call<F>(self: &Arc<Self>, tab: u64, id: u64, call: impl FnOnce(u64) -> F)
    where
        F: Future<Output = Outcome> + MaybeSend + 'static,
    {
        let key = self.state().next_id();
        let ((start, started), (ended, end)) = (oneshot::channel(), oneshot::channel());
        let mut running = Running {
            shared: Arc::clone(self),
            key,
            call: Some(Box::pin(call(key))),
            _ended: ended,
        };
        let task = rt::spawn(async move {
            let Some(call) = running.call.as_mut() else {
                return;
            };
            if started.await.is_err() {
                return;
            }
            let result = call.await;
            let calls = running.shared.state().calls.get(&key).map(|call| call.cut);
            if calls == Some(false) {
                running.shared.reply(tab, id, result);
            }
        });
        let call = Call {
            tab,
            begun: false,
            cut: false,
            task,
            ended: end.shared(),
        };
        let mut state = self.state();
        if state.is_cut(tab) {
            return;
        }
        state.calls.insert(key, call);
        drop(state);
        if start.send(()).is_err() {
            self.state().calls.remove(&key);
        }
    }

    /// Runs `call`, an open, a close or a discard of `room_id`, the command `id` of `tab`, in a
    /// task of its own that a cut cuts, once its turn comes, unless it was cut before.
    fn in_turn<F>(self: &Arc<Self>, tab: u64, id: u64, room_id: &RoomId, call: F)
    where
        F: Future<Output = Outcome> + MaybeSend + 'static,
    {
        let (turn, shared, room_id) = (self.turn(room_id), Arc::clone(self), room_id.clone());
        self.spawn_call(tab, id, move |key| async move {
            let _turn = turn.await;
            let begins = shared.state().calls.get_mut(&key).is_some_and(|call| {
                call.begun = !call.cut;
                call.begun
            });
            match begins {
                true => call.await,
                // Cut: it gives no reply.
                false => Err(ClientError::RoomClosed(room_id)),
            }
        });
    }

    /// Opens `room_id` for `tab`, in its turn, with the mode it asked for counted.
    async fn open_room(self: Arc<Self>, client: ZemdbClient, room_id: RoomId, tab: u64) -> Outcome {
        let opening = self.opening(&room_id, tab);
        let opened = client.room(room_id.clone()).await.map(|_| Answer::Done);
        let mut state = self.state();
        if opened.is_ok() && !state.shut_down {
            state.rooms.entry(room_id).or_default().insert(tab);
        }
        // The tab holds the room before the mark of its open goes.
        drop((state, opening));
        opened
    }

    /// Closes `room_id` for `tab`, in its turn: in the client once no other tab holds it, and
    /// otherwise, the subscriptions of the tab in the room end, each once its value in flight is
    /// confirmed. `RoomClosed` if the tab does not hold it.
    async fn close_room(
        self: Arc<Self>,
        client: ZemdbClient,
        room_id: RoomId,
        tab: u64,
    ) -> Outcome {
        let release = {
            let mut state = self.state();
            let release = state.release(&room_id, tab);
            if matches!(release, Release::Shared) {
                let watchers = state.subscriptions.values_mut();
                let of_tab = watchers.filter(|(of, w)| *of == tab && w.room_id == room_id);
                of_tab.for_each(|(_, watcher)| watcher.close());
                state.tune(&room_id);
            }
            release
        };
        match release {
            Release::NotHeld => Err(ClientError::RoomClosed(room_id)),
            Release::Shared => Ok(Answer::Done),
            Release::Last => client.handle(room_id).close().await.map(|()| Answer::Done),
        }
    }

    /// Discards `room_id` for every tab, in its turn, and tells each other tab that held it,
    /// before the turn goes.
    async fn discard_room(
        self: Arc<Self>,
        client: ZemdbClient,
        room_id: RoomId,
        tab: u64,
    ) -> Outcome {
        let room = client.handle(room_id.clone());
        let discarded = room.discard().await.map(|()| Answer::Done);
        let held = self.state().rooms.remove(&room_id).unwrap_or_default();
        for other in held.into_iter().filter(|other| *other != tab) {
            let room_id = room_id.clone();
            self.notice(Notice::Released {
                tab: other,
                room_id,
            });
        }
        discarded
    }

    /// Opens the client in a task that holds the life lock, unless it is open, or an open or a
    /// shutdown came before. A client that fails to open may be opened again.
    fn open(self: &Arc<Self>, tab: u64, id: u64, config: DispatchConfig) {
        let mut state = self.state();
        let life = Arc::clone(&self.life).try_lock_owned();
        let (false, None, Ok(life)) = (state.shut_down, &state.client, life) else {
            drop(state);
            let refused = ClientError::Config("the client opens once".to_string());
            return self.reply(tab, id, Err(refused));
        };
        let ((cut, ends), (granted, told)) = (oneshot::channel(), oneshot::channel());
        (state.cut, state.granted) = (Some(cut), Some(told.shared()));
        state.leader = Some(tab);
        drop(state);
        let (shared, freshness) = (Arc::clone(self), config.client.freshness);
        self.spawn(tab, id, async move {
            let tokens = PageTokens::new(&shared);
            let (cut, granted) = (Cut(ends), Granted(granted));
            let client = shared.platform.open(config, tokens, cut, granted).await?;
            let client_id = client.client_id();
            // A shutdown that came meanwhile waits for the life lock, and shuts it down.
            let mut state = shared.state();
            (state.client, state.freshness) = (Some(client), freshness);
            drop((state, life));
            Ok(Answer::ClientId(client_id))
        });
    }

    /// Shuts the client down once the open in flight, if any, ended: every command on a room
    /// that comes afterwards is `RoomClosed`, and the subscriptions end with their streams. The
    /// open in flight is cut first: one that still waits for its directory in the queue of its
    /// lock stops waiting, and fails. The tabs of the rooms are forgotten once the client shut
    /// down, so that a request of a token meanwhile (the last acknowledgement of a worker, a write
    /// in flight) goes to a tab of its room.
    fn shutdown(self: &Arc<Self>, tab: u64, id: u64) {
        let mut state = self.state();
        state.shut_down = true;
        state.cut = None;
        drop(state);
        let shared = Arc::clone(self);
        self.spawn(tab, id, async move {
            let _life = shared.life.lock().await;
            let client = shared.state().client.clone();
            let shut = match client {
                Some(client) => client.shutdown().await.map(|()| Answer::Done),
                None => Ok(Answer::Done),
            };
            shared.state().rooms.clear();
            shut
        });
    }

    /// Ends the subscriptions of `tab` and the asks of a token to it, which go to another tab,
    /// and lets go of the rooms that it holds: closes those that no other tab holds (but none
    /// once the client shuts down, which closes them), each in the turn of the room: once the
    /// calls of the room dispatched before it ended, and before those dispatched after it. It
    /// takes the turn of the rooms that the tab holds and of those with a turn in flight, which
    /// may be of the tab, and waits for each on its own, so that a room does not wait for
    /// another. Until it replies, no request of a token goes to the tab, nor does the tab open a
    /// room or subscribe, and once it replies, no notice of its subscriptions comes, and the
    /// dispatcher forgets the tab, also if it panicked.
    fn left(self: &Arc<Self>, tab: u64, id: u64) {
        let Some(client) = self.state().client.clone() else {
            self.state().forget(tab);
            return self.reply(tab, id, Ok(Answer::Done));
        };
        let (leaving, rooms, watchers) = {
            let mut state = self.state();
            // With the asks to the tab ending, so that no other goes to it.
            let leaving = self.leaving(&mut state, tab);
            state.tokens.retain(|_, (of, _)| *of != tab);
            // Also those that an `Unwatch` cut, whose tasks may not have ended yet.
            let of_tab = state
                .subscriptions
                .values_mut()
                .filter(|(of, _)| *of == tab);
            let watchers = Vec::from_iter(of_tab.map(|(_, watcher)| watcher.end()));
            let mut rooms = HashSet::<RoomId>::from_iter(state.turns.keys().cloned());
            let held = state.rooms.iter().filter(|(_, tabs)| tabs.contains(&tab));
            rooms.extend(held.map(|(room_id, _)| room_id.clone()));
            (leaving, rooms, watchers)
        };
        let closes = Vec::from_iter(rooms.into_iter().map(|room_id| {
            let (turn, shared, client) = (self.turn(&room_id), Arc::clone(self), client.clone());
            async move {
                let _turn = turn.await;
                let closes = {
                    let mut state = shared.state();
                    match state.release(&room_id, tab) {
                        Release::Shared => {
                            state.tune(&room_id);
                            false
                        }
                        // Once the client shuts down, the shutdown closes it.
                        Release::Last => !state.shut_down,
                        Release::NotHeld => false,
                    }
                };
                if !closes {
                    return Ok(());
                }
                match client.handle(room_id).close().await {
                    // A room that the client closed by another way.
                    Err(ClientError::RoomClosed(_)) => Ok(()),
                    closed => closed,
                }
            }
        }));
        self.spawn(tab, id, async move {
            // Once dropped, the dispatcher forgets the tab.
            let _leaving = leaving;
            let ended = futures::future::join_all(watchers);
            let (closed, _) = futures::future::join(futures::future::join_all(closes), ended).await;
            let closed = closed.into_iter();
            closed.collect::<Result<Vec<()>, _>>().map(|_| Answer::Done)
        });
    }
}

/// The call `call` on `table`, with its values of the page resolved against the schema of the
/// table now.
async fn on_table(client: ZemdbClient, table: Table, call: TableCall) -> Outcome {
    let table = client.handle(table.room_id).table(&table.name)?;
    match call {
        TableCall::Get(key) => {
            let columns = page::columns(&table, &key)?;
            let key = page::key(&columns, key)?;
            table.get(&key).await.map(Answer::Row)
        }
        TableCall::Scan(scan) => {
            let columns = page::columns(&table, page::bounds(&scan))?;
            let scan = page::scan(&columns, scan)?;
            table.scan(&scan).await.map(Answer::Rows)
        }
        TableCall::Insert(row) => {
            let columns = page::columns(&table, &row)?;
            let row = page::row(&columns, row)?;
            table.insert(&row).await.map(Answer::Key)
        }
        TableCall::Update(key, changes) => {
            let columns = page::columns(&table, key.iter().chain(&changes))?;
            let (key, changes) = (page::key(&columns, key)?, page::row(&columns, changes)?);
            table.update(&key, &changes).await.map(|()| Answer::Done)
        }
        TableCall::Delete(key) => {
            let columns = page::columns(&table, &key)?;
            let key = page::key(&columns, key)?;
            table.delete(&key).await.map(|()| Answer::Done)
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "../tests/dispatch.rs"]
mod tests;
