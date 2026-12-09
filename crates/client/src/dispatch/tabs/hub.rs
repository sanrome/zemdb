//! The hub of the leader: the tab that holds the directory, whose dispatcher serves its page and
//! the other tabs, which it registers as it answers their questions.

mod follow;

use futures::stream::{FuturesUnordered, StreamExt};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Weak};
use tokio::sync::{mpsc, oneshot};
use zemdb_core::RoomId;

use super::super::{Answer, Command, Dispatcher, Message, Notice, Platform, Reply, Request};
use super::super::{Undecodable, TABS_PROTOCOL_VERSION};
use super::{decode_tab_message, encode_tab_message, Body, Channel, Channels, Discovery, Front};
use super::{Keys, Locks, NotRead, Received, TabMessage};
use crate::{rt, ClientConcurrencyBounds, ClientError};

pub use follow::Tab;

/// The id in the dispatcher of the tab of the page of the leader: the other tabs get the next
/// ones, as the hub registers them.
const PAGE: u64 = 1;

/// The name of the channel and of the lock of the tab `tab`: `zemdb-tab:` and its id in
/// hexadecimal, byte after byte.
pub fn tab_name(tab: &[u8; 16]) -> String {
    let hex = tab.iter().map(|byte| format!("{byte:02x}"));
    format!("zemdb-tab:{}", hex.collect::<String>())
}

/// What a tab has once it entered its directory: its id, its Worker, which opens channels and asks
/// for locks, what holds the lock of the tab, and its channel and that of the directory, open.
pub struct Entered<W: Locks, C> {
    pub tab: [u8; 16],
    pub worker: W,
    pub held: W::Held,
    pub own: C,
    pub directory: C,
}

/// The leader of a directory: its page, through its [`Front`], and the other tabs, through their
/// channels, use the client of its dispatcher.
///
/// It answers the questions of the other tabs only once the client of its page is open, which it
/// announces on the channel of the directory then, each answer through the channel of the tab that
/// asked, with its nonce: the one it keeps for a tab it registered, each a channel of the name of
/// its tab only to send ([`Channels::sender`]). It registers a tab of its version of the protocol
/// as it answers it, once, with an id of its dispatcher and that channel, and asks for the lock of
/// the tab in shared mode: once it comes, the tab went away, and its `Left` goes to the
/// dispatcher. It dispatches only the commands of the tabs it registered, with their ids, but for
/// their keys, and their `Left`, their farewell: it cuts their commands, waits for their end,
/// dispatches their `Left`, lets the tab go and answers it. It gives a key, of a tab or of its
/// page, to the engine of its Worker ([`Keys`]) in a later turn than the commands before it, which
/// it dispatched, so that a write among them encrypts with the key before; it answers it as
/// `set_key` and `remove_key` answer; and once the key of the room changed, the subscriptions of
/// the room subscribe again (`Dispatcher::renew`). What the dispatcher publishes for a tab goes
/// through its channel, in the order it publishes it. A tab that leads once it followed restores
/// the registry of its front in its dispatcher first ([`Tab`]): the commands of its page of a
/// room whose `room` is in flight wait in the hub, in their order, until it answers, and those of
/// the other rooms go meanwhile. One task does all of it, so that none of it
/// interleaves, and takes the commands of the page of the leader and gives its front what the
/// dispatcher publishes for it, with no channel.
///
/// Its shutdown goes in this order: it takes nothing more of the other tabs, nor sends them
/// anything, and waits for the end of their commands, cut ([`Dispatcher::cut_others`]); it lets go
/// of the lock of its tab, of its requests of theirs, and of its channels; and then the `Shutdown`
/// of its page shuts the client down, whose store lets go of the lock of the directory last. The
/// commands of its page that come after its `Shutdown` go to the dispatcher after it. Dropped
/// without a shutdown, it cuts the commands of the other tabs as well, and lets go of the lock of
/// its tab once they ended, as a Worker that terminates: for them, nothing of theirs runs after.
pub struct Hub<B> {
    front: Arc<Front<B>>,
}

/// What the task of a hub takes, but the messages of the channels.
enum Event<B> {
    /// A command of the page, with the id that its front gave it, and what came next to it.
    Page(u64, Request, B),
    /// What the dispatcher publishes.
    Published(Message),
    /// The commands of a tab that said goodbye ended: the tab, its id in the dispatcher, and the
    /// id of its farewell.
    Ended([u8; 16], u64, u64),
}

/// A tab that the hub registered: its id in the dispatcher, its channel, what takes its request
/// of the lock of the tab out of the queue once dropped, and whether it said goodbye.
struct Registered<C> {
    id: u64,
    channel: C,
    _request: oneshot::Sender<()>,
    leaving: bool,
}

/// What the task of a hub runs with.
struct Serving<B, W: Channels<B>> {
    tab: [u8; 16],
    worker: Arc<W>,
    dispatcher: Dispatcher,
    front: Weak<Front<B>>,
    keys: Arc<dyn Keys<B>>,
    events: mpsc::WeakUnboundedSender<Event<B>>,
    /// The first `Open` of the page in flight, with what the hub says once it opens the client;
    /// and what it says once it did.
    opening: Option<(u64, Discovery)>,
    open: Option<Discovery>,
    registered: HashMap<[u8; 16], Registered<W::Channel>>,
    /// The last id of the dispatcher given to a tab.
    last: u64,
}

/// What the task of a tab takes from its front and its dispatcher.
type Inbox<B> = mpsc::UnboundedReceiver<Event<B>>;

impl<B: Clone + Default + ClientConcurrencyBounds + 'static> Hub<B> {
    /// The leader of the tab that `entered` its directory: its dispatcher opens the client with
    /// `platform`, and its front publishes to its page with `publish`, and gives its keys, and
    /// those of the other tabs, to `keys`. Its task runs on the runtime it is called in, until it
    /// is dropped.
    pub fn new<W: Channels<B> + Locks + 'static>(
        entered: Entered<W, W::Channel>,
        keys: Arc<dyn Keys<B>>,
        platform: impl Platform + 'static,
        publish: impl Fn(Message) + ClientConcurrencyBounds + 'static,
    ) -> Self {
        let built = Serving::build(entered.tab, entered.worker, keys, platform, publish);
        let (front, serving, mut inbox) = built;
        let channels = (entered.own, entered.directory);
        drop(rt::spawn(async move {
            let waiting = VecDeque::new();
            serving
                .serve(&mut inbox, channels, entered.held, waiting)
                .await;
        }));
        Self { front }
    }

    /// Takes `command` of the page, with what came next to it (the key of a `Key`).
    pub fn take(&self, command: Command, beside: B) {
        self.front.take(command, beside);
    }
}

impl<B: Clone + Default + ClientConcurrencyBounds + 'static, W: Channels<B> + Locks + 'static>
    Serving<B, W>
{
    /// The task of the tab `tab`, of `worker`, with its front and its dispatcher, which opens the
    /// client with `platform`, and what it takes from them.
    fn build(
        tab: [u8; 16],
        worker: W,
        keys: Arc<dyn Keys<B>>,
        platform: impl Platform + 'static,
        publish: impl Fn(Message) + ClientConcurrencyBounds + 'static,
    ) -> (Arc<Front<B>>, Self, Inbox<B>) {
        let (events, inbox) = mpsc::unbounded_channel();
        let (published, weak) = (events.downgrade(), events.downgrade());
        let dispatcher = Dispatcher::new(platform, move |message| {
            if let Some(events) = published.upgrade() {
                // Once the task ended, nothing takes it.
                drop(events.send(Event::Published(message)));
            }
        });
        let upstream = move |id, request, beside| {
            drop(events.send(Event::Page(id, request, beside)));
        };
        let front = Arc::new(Front::new(Arc::clone(&keys), publish, upstream));
        let serving = Serving {
            tab,
            worker: Arc::new(worker),
            dispatcher,
            front: Arc::downgrade(&front),
            keys,
            events: weak,
            opening: None,
            open: None,
            registered: HashMap::new(),
            last: PAGE,
        };
        (front, serving, inbox)
    }

    /// Serves the page and the other tabs, until the `Shutdown` of the page, or until the page
    /// and its front are gone. The commands of the page that wait for the restoration of their
    /// rooms, from `waiting` on, go to the dispatcher once they wait no more, in their order.
    async fn serve(
        mut self,
        inbox: &mut Inbox<B>,
        (own, directory): (W::Channel, W::Channel),
        held: W::Held,
        mut waiting: VecDeque<(u64, Request)>,
    ) {
        let mut asked = FuturesUnordered::new();
        self.release(&mut waiting).await;
        let shutdown = loop {
            tokio::select! {
                biased;
                event = self.next(inbox) => match event {
                    Some(Event::Page(id, Request::Shutdown, _)) => break Some(id),
                    Some(Event::Page(id, request, _)) if self.waits(id) => {
                        waiting.push_back((id, request));
                    }
                    Some(Event::Page(id, request @ (Request::Key(_) | Request::RemoveKey(_)), _)) => {
                        self.page(id, request).await;
                    }
                    Some(event) => {
                        self.take(event, &directory);
                        self.release(&mut waiting).await;
                    }
                    // The page and its front are gone.
                    None => break None,
                },
                Some(went) = asked.next() => {
                    if let Some((tab, id)) = went {
                        self.went(tab, id);
                    }
                }
                received = own.receive() => self.command(received).await,
                received = directory.receive() => asked.extend(self.question(&received)),
            }
        };
        self.dispatcher.cut_others().await;
        let registered = std::mem::take(&mut self.registered);
        drop((held, asked, registered, own, directory));
        let Some(shutdown) = shutdown else { return };
        self.dispatch(PAGE, shutdown, Request::Shutdown);
        self.after(inbox, Vec::from(waiting)).await;
    }

    /// Dispatches the commands of the page of `waiting` that no longer wait for the restoration of
    /// their rooms, in their order.
    async fn release(&self, waiting: &mut VecDeque<(u64, Request)>) {
        for (id, request) in std::mem::take(waiting) {
            if self.waits(id) {
                waiting.push_back((id, request));
            } else {
                self.page(id, request).await;
            }
        }
    }

    /// Whether the command `id` of the page waits for the restoration of its room.
    fn waits(&self, id: u64) -> bool {
        self.front.upgrade().is_some_and(|front| front.waits(id))
    }

    /// Once the `Shutdown` of the page went to the dispatcher, dispatches `waiting`, the commands
    /// of the page that waited, and then those that come, and gives the page what the dispatcher
    /// publishes for it, until the page and its front are gone.
    async fn after(&self, inbox: &mut Inbox<B>, waiting: Vec<(u64, Request)>) {
        for (id, request) in waiting {
            self.page(id, request).await;
        }
        while let Some(event) = self.next(inbox).await {
            match event {
                Event::Page(id, request, _) => self.page(id, request).await,
                Event::Published(message) if tab_of(&message) == PAGE => self.to_page(message),
                _ => {}
            }
        }
    }

    /// The next event of `inbox`, but a command of the page that its front no longer holds: one
    /// that it ended before it came, once the leader of the tab went away or the tab shut down,
    /// which goes nowhere, or that it gave the tab again to go to the next leader.
    async fn next(&self, inbox: &mut Inbox<B>) -> Option<Event<B>> {
        loop {
            let event = inbox.recv().await?;
            let ended = |id| self.front.upgrade().is_some_and(|front| front.stale(id));
            if !matches!(event, Event::Page(id, ..) if ended(id)) {
                return Some(event);
            }
        }
    }

    fn dispatch(&self, tab: u64, id: u64, request: Request) {
        self.dispatcher.dispatch(Command { tab, id, request });
    }

    /// Takes the command `id` of the page for the dispatcher: a key goes to the engine instead, in
    /// a later turn than what went before it, which takes the key it had (so long as the facade
    /// encrypts a write in its first poll), and then the subscriptions of its room subscribe again.
    async fn page(&self, id: u64, request: Request) {
        if !matches!(request, Request::Key(_) | Request::RemoveKey(_)) {
            return self.dispatch(PAGE, id, request);
        }
        rt::yield_now().await;
        if let Some(room_id) = self.give(id) {
            self.dispatcher.renew(&room_id);
        }
    }

    /// Gives the key `id` of the page to the engine, if it is one: the room whose key changed.
    fn give(&self, id: u64) -> Option<RoomId> {
        self.front.upgrade().and_then(|front| front.key(id))
    }

    fn to_page(&self, message: Message) {
        if let Some(front) = self.front.upgrade() {
            front.publish(message);
        }
    }

    /// Takes a command of the page, what the dispatcher publishes, or the end of the commands of
    /// a tab that said goodbye.
    fn take(&mut self, event: Event<B>, directory: &W::Channel) {
        match event {
            Event::Page(id, request, _) => {
                let first = self.opening.is_none() && self.open.is_none();
                if let (Request::Open(config), true) = (&request, first) {
                    let (person, server) = (config.client.person.clone(), config.server.clone());
                    let said = Discovery {
                        nonce: [0; 16],
                        version: TABS_PROTOCOL_VERSION,
                        person,
                        server,
                    };
                    self.opening = Some((id, said));
                }
                self.dispatch(PAGE, id, request);
            }
            Event::Published(message) => match tab_of(&message) {
                PAGE => {
                    if let Message::Reply(Reply { id, result, .. }) = &message {
                        let opened = self.opening.take_if(|(open, _)| open == id);
                        if let (Some((_, said)), Ok(_)) = (opened, result) {
                            self.announce(said, directory);
                        }
                    }
                    self.to_page(message);
                }
                to => {
                    let registered = self.registered.iter().find(|(_, tab)| tab.id == to);
                    if let Some((tab, _)) = registered {
                        self.send(*tab, message);
                    }
                }
            },
            Event::Ended(tab, id, farewell) => {
                if self.registered.get(&tab).is_some_and(|of| of.id == id) {
                    self.dispatch(id, farewell, Request::Left);
                    let reply = Message::Reply(Reply {
                        tab: id,
                        id: farewell,
                        result: Ok(Answer::Done),
                    });
                    self.send(tab, reply);
                    self.registered.remove(&tab);
                }
            }
        }
    }

    /// Announces on the channel of the directory that the client is open, and answers with
    /// `said` from then on: never, if it does not fit in a message.
    fn announce(&mut self, said: Discovery, directory: &W::Channel) {
        let announce = TabMessage {
            from: self.tab,
            body: Body::Announce(said.clone()),
        };
        if let Ok(bytes) = encode_tab_message(&announce) {
            // A channel closed, once the Worker ended, sends nothing.
            drop(directory.send(&bytes, B::default()));
            self.open = Some(said);
        }
    }

    /// Sends `message` of the dispatcher through the channel of `tab`.
    fn send(&self, tab: [u8; 16], message: Message) {
        let Some(registered) = self.registered.get(&tab) else {
            return;
        };
        let message = TabMessage {
            from: self.tab,
            body: Body::Message(message),
        };
        if let Ok(bytes) = encode_tab_message(&message) {
            // A channel closed, once the Worker ended, sends nothing.
            drop(registered.channel.send(&bytes, B::default()));
        }
    }

    /// Answers a question of another tab, once the client is open: through the channel it keeps
    /// for the tab, if it registered it, and if not, through one it opens only to send, which it
    /// keeps if it registers the tab, of its version. What ends once the lock of the tab comes,
    /// with the tab and its id in the dispatcher, or with nothing once its request is dropped.
    fn question(
        &mut self,
        received: &Received<B>,
    ) -> Option<impl Future<Output = Option<([u8; 16], u64)>> + 'static> {
        let read = decode_tab_message(&received.bytes, received.length);
        let Ok(TabMessage {
            from,
            body: Body::Question(asked),
        }) = read
        else {
            return None;
        };
        let said = self.open.as_ref().filter(|_| from != self.tab)?;
        let answer = TabMessage {
            from: self.tab,
            body: Body::Answer(Discovery {
                nonce: asked.nonce,
                ..said.clone()
            }),
        };
        let bytes = encode_tab_message(&answer).ok()?;
        // A channel closed, once the Worker ended, sends nothing.
        if let Some(registered) = self.registered.get(&from) {
            drop(registered.channel.send(&bytes, B::default()));
            return None;
        }
        let name = tab_name(&from);
        let channel = self.worker.sender(&name).ok()?;
        drop(channel.send(&bytes, B::default()));
        if asked.version != TABS_PROTOCOL_VERSION {
            return None;
        }
        self.last += 1;
        let (id, (request, dropped)) = (self.last, oneshot::channel());
        let registered = Registered {
            id,
            channel,
            _request: request,
            leaving: false,
        };
        self.registered.insert(from, registered);
        let worker = Arc::clone(&self.worker);
        Some(async move {
            tokio::select! {
                came = worker.shared(&name) => came.is_ok().then_some((from, id)),
                _ = dropped => None,
            }
        })
    }

    /// Takes a command of a tab that it registered, unless the tab said goodbye: a key goes to
    /// the engine in a later turn than the commands before it, which take the key they had, and
    /// then the subscriptions of its room subscribe again.
    async fn command(&mut self, received: Received<B>) {
        let (from, command) = match decode_tab_message(&received.bytes, received.length) {
            Ok(TabMessage {
                from,
                body: Body::Command(command),
            }) => (from, Ok(command)),
            Err(NotRead::Command { from, undecodable }) => (from, Err(undecodable)),
            _ => return,
        };
        let Some(registered) = self.registered.get_mut(&from).filter(|of| !of.leaving) else {
            return;
        };
        let id = registered.id;
        let (to, result) = match command {
            Ok(Command {
                id: to, request, ..
            }) => match request {
                Request::Key(room_id) => {
                    rt::yield_now().await;
                    let set = self.keys.set_key(room_id.clone(), received.beside);
                    if set.is_ok() {
                        self.dispatcher.renew(&room_id);
                    }
                    (to, set.map(|()| Answer::Done))
                }
                Request::RemoveKey(room_id) => {
                    rt::yield_now().await;
                    if self.keys.remove_key(&room_id) {
                        self.dispatcher.renew(&room_id);
                    }
                    (to, Ok(Answer::Done))
                }
                Request::Left => {
                    registered.leaving = true;
                    let (cut, events) = (self.dispatcher.cut(id), self.events.clone());
                    drop(rt::spawn(async move {
                        cut.await;
                        if let Some(events) = events.upgrade() {
                            // Once the task ended, nothing takes it.
                            drop(events.send(Event::Ended(from, id, to)));
                        }
                    }));
                    return;
                }
                Request::Open(_) | Request::Shutdown => {
                    let own = "A tab opens and shuts down its own Worker".to_string();
                    (to, Err(ClientError::Config(own)))
                }
                request => return self.dispatch(id, to, request),
            },
            Err(Undecodable {
                to: Some((_, to)),
                why,
            }) => {
                let undecodable = format!("The command does not decode: {why}");
                (to, Err(ClientError::Config(undecodable)))
            }
            Err(_) => return,
        };
        let reply = Message::Reply(Reply {
            tab: id,
            id: to,
            result,
        });
        self.send(from, reply);
    }

    /// The lock of `tab` came: it went away.
    fn went(&mut self, tab: [u8; 16], id: u64) {
        if self.registered.get(&tab).is_some_and(|of| of.id == id) {
            self.registered.remove(&tab);
            self.dispatch(id, 0, Request::Left);
        }
    }
}

/// The tab that `message` is for, by its id in the dispatcher.
fn tab_of(message: &Message) -> u64 {
    match message {
        Message::Reply(Reply { tab, .. })
        | Message::Notice(
            Notice::Value { tab, .. }
            | Notice::Ended { tab, .. }
            | Notice::Token { tab, .. }
            | Notice::Released { tab, .. },
        ) => *tab,
    }
}
