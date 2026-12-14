//! The suite `leader`: the tabs of a directory, each a Worker of the SDK that the Worker of the
//! harness starts as a page does (`www/sdk-worker.js`, as in the suite `worker`: [`Sdk`]), whose
//! entry point enters the directory with the `Open` of its page. The first holds the directory and
//! serves the others, which follow it through the `BroadcastChannel`s and the Web Locks of the
//! browser and use its client. Each page gives its commands ids of a range of its own, so that a
//! reply that goes to another page is not one of its own.
//!
//! A tab that opens once the leader announced itself finds it, and reads, writes and watches
//! through it, while its Worker calls the API of the OPFS for nothing (the script of the Worker
//! counts the calls); a leader over a relative server and a follower over the same one, absolute,
//! are of one server; with three tabs, each reply and each value goes to its page, and a write of a
//! follower that the client of the leader retries is one mutation id at the server; a follower of
//! another person, another server or another version of the protocol (a leader of the harness,
//! [`OTHER_VERSION`]) gets `InUse`, and sends the leader nothing; a follower that shuts down with a
//! write in flight, or whose Worker terminates, leaves nothing of its own in the leader, and its
//! write does not run after its `OutcomeUnknown`; a key behind a write of its room that waits for
//! a leader lets the write take the key before; a key that is not extractable, of a follower,
//! encrypts and decrypts in the leader, and the plaintext goes only through the channels of the
//! two tabs; and a `watch` of a follower that reads `Decryption` gives its value once the leader
//! gives the key, and `Decryption` again once it removes it.
//!
//! Listeners of the harness on the channels of the tabs ([`Listener`]) see what goes through
//! them. Each step fails if it does not end within [`LIMIT_MS`].

use crate::crypto::{key, marked_via, new_key, row, same, sealed, sent, CLEAR, SEALED};
use crate::fetch::{fail, of, seen, until, via};
use crate::files::check;
use crate::js::{failed, now, sleep, within};
use crate::lock::take_lock;
use crate::worker::{
    config, create_room, ids, lock_name, locks, locks_of, on_room, on_users, open, secrets, user,
    user_key, users, Sdk, QUIET_MS, TAB, WAIT_MS,
};
use js_sys::{Array, ArrayBuffer, Reflect, Uint8Array};
use serde_json::json;
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use web_sys::{BroadcastChannel, MessageEvent};
use zemdb_client::dispatch::{
    decode_tab_message, encode_tab_message, tab_name, Answer, Body, Discovery, DispatchConfig,
    Notice, Request, RoomCall, TabMessage, Table, TableCall, Watch, TABS_PROTOCOL_VERSION,
};
use zemdb_client::{ClientError, RoomStatus, Scan};
use zemdb_core::{ClientId, RoomId, Value};

/// The longest a step of the suite may take.
pub(crate) const LIMIT_MS: i32 = 20_000;

/// The first ids of the commands of the second page and of the third: the first starts at 1.
pub(crate) const SECOND: u64 = 1_000;
pub(crate) const THIRD: u64 = 2_000;

/// A version of the protocol between the tabs that the client does not speak, which a leader of
/// the harness says.
const OTHER_VERSION: u32 = TABS_PROTOCOL_VERSION + 1;

/// The idle timeout of the transport of a leader whose write the via holds, in milliseconds:
/// past it, the client cuts the attempt, and retries the write.
pub(crate) const IDLE_MS: i32 = 1500;

/// A `BroadcastChannel` of the Worker of the harness, of a name of the tabs, which keeps the bytes
/// of each message that comes to it, with when it came. Dropping it closes it.
pub(crate) struct Listener {
    channel: BroadcastChannel,
    came: Came,
    _on_message: Closure<dyn FnMut(MessageEvent)>,
}

/// The bytes of each message that came, with when it came.
type Came = Rc<RefCell<Vec<(f64, Vec<u8>)>>>;

impl Listener {
    pub(crate) fn new(name: &str) -> Result<Self, JsError> {
        let channel = BroadcastChannel::new(name).map_err(failed("new BroadcastChannel"))?;
        let came = Came::default();
        let into = Rc::clone(&came);
        let on_message = Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
            let at = now().unwrap_or_default();
            into.borrow_mut().push((at, bytes_of(&event.data())));
        });
        channel.set_onmessage(Some(on_message.as_ref().unchecked_ref()));
        Ok(Self {
            channel,
            came,
            _on_message: on_message,
        })
    }

    /// Sends `message`, as a tab does.
    fn send(&self, message: &TabMessage) -> Result<(), JsError> {
        let bytes = encode_tab_message(message).map_err(|err| fail(format!("{err:?}")))?;
        let buffer = Uint8Array::from(bytes.as_slice()).buffer();
        let sent = self.channel.post_message(&buffer);
        sent.map_err(failed("BroadcastChannel.postMessage"))
    }

    /// How many messages came.
    pub(crate) fn count(&self) -> usize {
        self.came.borrow().len()
    }

    /// What came that reads as a message of the tabs, with when it came.
    fn read(&self) -> Vec<(f64, TabMessage)> {
        let came = self.came.borrow();
        let read = came.iter().map(|(at, bytes)| {
            let message = decode_tab_message(bytes, bytes.len() as u64);
            message.ok().map(|message| (*at, message))
        });
        read.flatten().collect()
    }

    /// When the first message came for which `found` gives something, and what it gives, within
    /// [`WAIT_MS`].
    async fn first<T>(
        &self,
        what: &str,
        found: impl Fn(&TabMessage) -> Option<T>,
    ) -> Result<(f64, T), JsError> {
        let deadline = now()? + WAIT_MS;
        loop {
            let mut read = self.read().into_iter();
            if let Some(first) = read.find_map(|(at, message)| Some((at, found(&message)?))) {
                return Ok(first);
            }
            check(now()? < deadline, || format!("no {what} came"))?;
            sleep(5).await?;
        }
    }

    /// The first announcement of a leader that came: when, its tab, and what it says.
    pub(crate) async fn announced(&self) -> Result<(f64, [u8; 16], Discovery), JsError> {
        let found = self.first("announcement", |message| match &message.body {
            Body::Announce(said) => Some((message.from, said.clone())),
            _ => None,
        });
        let (at, (tab, said)) = found.await?;
        Ok((at, tab, said))
    }

    /// How many announcements came.
    pub(crate) fn announcements(&self) -> usize {
        let read = self.read().into_iter();
        read.filter(|(_, message)| matches!(message.body, Body::Announce(_)))
            .count()
    }

    /// The first question that came of a tab that is not one of `known`: its tab, and what it
    /// asks.
    pub(crate) async fn asked(&self, known: &[[u8; 16]]) -> Result<([u8; 16], Discovery), JsError> {
        let found = self.first("question", |message| match &message.body {
            Body::Question(asked) if !known.contains(&message.from) => {
                Some((message.from, asked.clone()))
            }
            _ => None,
        });
        Ok(found.await?.1)
    }

    /// The tab of the first announcement that came of a tab that is not one of `known`: the tab
    /// that leads once they went away.
    pub(crate) async fn led(&self, known: &[[u8; 16]]) -> Result<[u8; 16], JsError> {
        let found = self.first("announcement of another leader", |message| {
            match &message.body {
                Body::Announce(_) if !known.contains(&message.from) => Some(message.from),
                _ => None,
            }
        });
        Ok(found.await?.1)
    }

    /// How many questions of the tab `tab` came.
    pub(crate) fn questions_of(&self, tab: &[u8; 16]) -> usize {
        let read = self.read().into_iter();
        let of = read.filter(|(_, message)| message.from == *tab);
        of.filter(|(_, message)| matches!(message.body, Body::Question(_)))
            .count()
    }

    /// What the questions that came ask.
    fn questions(&self) -> Vec<Discovery> {
        let read = self.read().into_iter();
        let asked = read.map(|(_, message)| match message.body {
            Body::Question(asked) => Some(asked),
            _ => None,
        });
        asked.flatten().collect()
    }

    /// Whether a message that came holds `mark`.
    pub(crate) fn holds(&self, mark: &str) -> bool {
        let came = self.came.borrow();
        let mark = mark.as_bytes();
        let mut bytes = came.iter().map(|(_, bytes)| bytes);
        bytes.any(|bytes| bytes.windows(mark.len()).any(|window| window == mark))
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.channel.set_onmessage(None);
        self.channel.close();
    }
}

/// The bytes of a message of a channel of the tabs: an `ArrayBuffer`, or an array with one first
/// and what came next to it; none for anything else.
fn bytes_of(data: &JsValue) -> Vec<u8> {
    let buffer = match data.dyn_ref::<Array>() {
        Some(array) => array.get(0),
        None => data.clone(),
    };
    match buffer.dyn_ref::<ArrayBuffer>() {
        Some(buffer) => Uint8Array::new(buffer).to_vec(),
        None => Vec::new(),
    }
}

/// The origin of the Worker of the harness, which is that of the Workers of the SDK.
fn origin() -> Result<String, JsError> {
    let location = Reflect::get(&js_sys::global(), &"location".into());
    let origin = location.and_then(|location| Reflect::get(&location, &"origin".into()));
    let origin = origin.map_err(failed("location.origin"))?.as_string();
    origin.ok_or_else(|| fail("location.origin is not a string"))
}

/// The client id that the `Open` of `config` gives in `sdk`.
pub(crate) async fn opened(sdk: &Sdk, config: DispatchConfig) -> Result<ClientId, JsError> {
    match sdk.ok(open(config)).await? {
        Answer::ClientId(client_id) => Ok(client_id),
        other => Err(fail(format!("the open gave {other:?}"))),
    }
}

/// The subscription that `Watch` of `watch` of `table` gives in `sdk`.
pub(crate) async fn watched(sdk: &Sdk, table: Table, watch: Watch) -> Result<u64, JsError> {
    match sdk.ok(Request::Watch(table, watch)).await? {
        Answer::Subscription(subscription) => Ok(subscription),
        other => Err(fail(format!("the watch gave {other:?}"))),
    }
}

/// The next notice of `sdk`, which has to be a value of `subscription`.
pub(crate) async fn next_value(
    sdk: &Sdk,
    subscription: u64,
) -> Result<Result<Answer, ClientError>, JsError> {
    match sdk.notice().await?.2 {
        Notice::Value {
            tab: TAB,
            subscription: of,
            value,
        } if of == subscription => Ok(value),
        other => Err(fail(format!(
            "the notice {other:?}, not a value of {subscription}"
        ))),
    }
}

/// The status of `room_id` in `sdk`.
pub(crate) async fn status(sdk: &Sdk, room_id: &RoomId) -> Result<RoomStatus, JsError> {
    match sdk.ok(on_room(room_id, RoomCall::Status)).await? {
        Answer::Status(status) => Ok(status),
        other => Err(fail(format!("the status gave {other:?}"))),
    }
}

/// Waits until `room_id` has `watches` subscriptions and `writes` writes in flight in the client
/// of `sdk`, within [`WAIT_MS`].
pub(crate) async fn holds(
    sdk: &Sdk,
    room_id: &RoomId,
    watches: usize,
    writes: usize,
) -> Result<(), JsError> {
    let deadline = now()? + WAIT_MS;
    loop {
        let status = status(sdk, room_id).await?;
        let has = (status.watches, status.writes_in_flight);
        if has == (watches, writes) {
            return Ok(());
        }
        check(now()? < deadline, || {
            format!("the room has {has:?} subscriptions and writes in flight, not {watches} and {writes}")
        })?;
        sleep(20).await?;
    }
}

/// Waits until the browser holds `want.0` requests of the locks of the tabs (`zemdb-tab:` and the id
/// of a tab, as [`tab_name`] says), and `want.1` of them wait in their queues: `why` says what that
/// is.
async fn tab_locks(why: &str, want: (usize, usize)) -> Result<(), JsError> {
    let of_a_tab = |name: &str| name.starts_with("zemdb-tab:");
    until(why, || async { Ok(locks_of(of_a_tab).await? == want) }).await
}

/// The mutation ids of the commits that the via `id` saw, in the order they came.
pub(crate) async fn mutations(id: &str) -> Result<Vec<String>, JsError> {
    let saw = seen(id).await?;
    let commits = of(&saw, "commit").into_iter();
    let mutation =
        commits.map(|commit| commit["mutation"].as_str().unwrap_or_default().to_string());
    Ok(mutation.collect())
}

/// A tab that opens once the leader announced itself asks for it on the channel of the directory,
/// finds it, and its `Open` gives the client id of the leader; the announcement and the question
/// say the server as the transport normalizes it. The follower opens a room, writes, reads and
/// watches it through the leader, and the leader reads what the follower wrote; the follower waits
/// in the queue of the lock of the directory, and its Worker calls the API of the OPFS for nothing,
/// while that of the leader does. Once each shuts down, the follower first, it lets go of the lock
/// of its tab, and the leader of its request of that of the follower.
#[wasm_bindgen]
pub async fn leader_follow(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_follow", follow(&run)).await
}

async fn follow(run: &str) -> Result<(), JsError> {
    let name = "leader-follow";
    let room_id = create_room(run, name).await?;
    let directory = Listener::new(&lock_name(run, name))?;
    let leader = Sdk::start(true, true)?;
    let client_id = opened(&leader, config(run, name, "/", false)).await?;
    leader.ok(on_room(&room_id, RoomCall::Open)).await?;
    let (_, leading, said) = directory.announced().await?;
    let origin = origin()?;
    check(
        said.version == TABS_PROTOCOL_VERSION && said.person == "harness" && said.server == origin,
        || format!("the leader announced {said:?}"),
    )?;
    // Started once the leader announced itself.
    let follower = Sdk::start(true, true)?.ids_from(SECOND);
    let followed = opened(&follower, config(run, name, "/", true)).await?;
    check(followed == client_id, || {
        format!("the follower opened {followed}, not the client {client_id} of the leader")
    })?;
    let (_, asked) = directory.asked(&[leading]).await?;
    check(asked.server == origin, || {
        format!("the follower asked {asked:?}")
    })?;

    follower.ok(on_room(&room_id, RoomCall::Open)).await?;
    leader
        .ok(on_users(&room_id, TableCall::Insert(user(1).into())))
        .await?;
    let inserted = follower.ok(on_users(&room_id, TableCall::Insert(user(2).into())));
    let inserted = inserted.await?;
    check(inserted == Answer::Key(user_key(2)), || {
        format!("the insert of the follower gave {inserted:?}")
    })?;
    let rows = follower.ok(on_users(&room_id, TableCall::Scan(Scan::new().into())));
    let rows = ids(&rows.await?)?;
    check(rows == [1, 2], || format!("the follower scans {rows:?}"))?;
    let subscription = watched(&follower, users(&room_id), Watch::Row(user_key(3).into())).await?;
    let first = next_value(&follower, subscription).await?;
    check(first == Ok(Answer::Row(None)), || {
        format!("the first value of the watch is {first:?}")
    })?;
    follower.ok(Request::Confirm(subscription)).await?;
    leader
        .ok(on_users(&room_id, TableCall::Insert(user(3).into())))
        .await?;
    let next = next_value(&follower, subscription).await?;
    check(next == Ok(Answer::Row(Some(user(3)))), || {
        format!("the next value of the watch is {next:?}")
    })?;
    let theirs = leader.ok(on_users(&room_id, TableCall::Get(user_key(2).into())));
    let theirs = theirs.await?;
    check(theirs == Answer::Row(Some(user(2))), || {
        format!("the leader reads {theirs:?} of the follower")
    })?;
    let queue = locks(&lock_name(run, name)).await?;
    check(queue == (1, 1), || {
        format!("the lock of the directory is held and waited for as {queue:?}, not (1, 1)")
    })?;

    follower.ok(Request::Shutdown).await?;
    tab_locks("the follower lets go of the lock of its tab", (1, 0)).await?;
    let untouched = follower.touched().await?;
    check(untouched.is_empty(), || {
        format!("the follower called the API of the OPFS: {untouched:?}")
    })?;
    let touched = leader.touched().await?;
    check(touched.contains_key("getDirectory"), || {
        format!("the leader called the API of the OPFS as {touched:?}")
    })?;
    leader.ok(Request::Shutdown).await?;
    let queue = locks(&lock_name(run, name)).await?;
    check(queue == (0, 0), || {
        format!("once both shut down, the lock is held and waited for as {queue:?}")
    })?;
    tab_locks("the leader lets go of the lock of its tab", (0, 0)).await?;
    follower.no_strays()?;
    leader.no_strays()
}

/// A leader over the relative server `/api/`, without `share`, and followers over the same one,
/// absolute, written in other ways: the leader announces the server as the transport normalizes
/// it, each follower asks with that server, and follows the leader.
#[wasm_bindgen]
pub async fn leader_server(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_server", server(&run)).await
}

async fn server(run: &str) -> Result<(), JsError> {
    let name = "leader-server";
    let directory = Listener::new(&lock_name(run, name))?;
    let origin = origin()?;
    let host = origin.strip_prefix("http").ok_or_else(|| fail(&origin))?;
    let leader = Sdk::start(true, true)?;
    let client_id = opened(&leader, config(run, name, "/api/", false)).await?;
    let (_, _, said) = directory.announced().await?;
    let normalized = format!("{origin}/api");
    check(said.server == normalized, || {
        format!("the leader announced {said:?}, not the server {normalized}")
    })?;
    let mut followers = Vec::new();
    for (server, first) in [
        (format!("{origin}/api/"), SECOND),
        (format!("HTTP{host}/./api"), THIRD),
    ] {
        let follower = Sdk::start(true, true)?.ids_from(first);
        let followed = opened(&follower, config(run, name, &server, true)).await?;
        check(followed == client_id, || {
            format!("the follower over {server} opened {followed}, not {client_id}")
        })?;
        followers.push(follower);
    }
    let asked = directory.questions();
    check(
        !asked.is_empty() && asked.iter().all(|asked| asked.server == normalized),
        || format!("the followers asked {asked:?}"),
    )?;
    for follower in &followers {
        follower.ok(Request::Shutdown).await?;
        follower.no_strays()?;
    }
    leader.ok(Request::Shutdown).await?;
    leader.no_strays()
}

/// Three tabs over a via, each with a range of ids of its own, each watching a row of its own:
/// the first write of a follower, which the via takes and whose response it holds, is retried by
/// the client of the leader, with the same mutation id, and the server takes it once; each page
/// gets the replies to its commands, several in flight at once, and the values of its
/// subscription, and nothing else.
#[wasm_bindgen]
pub async fn leader_three(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_three", three(&run)).await
}

async fn three(run: &str) -> Result<(), JsError> {
    let name = "leader-three";
    let room_id = create_room(run, name).await?;
    let id = format!("{name}-{run}");
    let held = json!({ "stall": { "bytes": 0 } });
    let fault = json!({ "endpoint": "commit", "times": 1, "fault": held });
    let path = via(&id, json!([fault])).await?;
    let leader = Sdk::start(true, true)?;
    let leading = DispatchConfig {
        idle_timeout: Duration::from_millis(IDLE_MS as u64),
        ..config(run, name, &path, false)
    };
    let client_id = opened(&leader, leading).await?;
    let mut pages = vec![(leader, 1)];
    for (first, row) in [(SECOND, 2), (THIRD, 3)] {
        let follower = Sdk::start(true, true)?.ids_from(first);
        let followed = opened(&follower, config(run, name, &path, true)).await?;
        check(followed == client_id, || {
            format!("the follower {row} opened {followed}, not {client_id}")
        })?;
        pages.push((follower, row));
    }
    let mut subscriptions = Vec::new();
    for (page, row) in &pages {
        page.ok(on_room(&room_id, RoomCall::Open)).await?;
        let watch = Watch::Row(user_key(*row).into());
        let subscription = watched(page, users(&room_id), watch).await?;
        let first = next_value(page, subscription).await?;
        check(first == Ok(Answer::Row(None)), || {
            format!("the first value of the row {row} is {first:?}")
        })?;
        page.ok(Request::Confirm(subscription)).await?;
        subscriptions.push(subscription);
    }

    // The write of the first follower, whose first attempt the via holds.
    let (follower, row) = &pages[1];
    let inserted = follower.ok(on_users(&room_id, TableCall::Insert(user(*row).into())));
    let inserted = inserted.await?;
    check(inserted == Answer::Key(user_key(*row)), || {
        format!("the write of the follower gave {inserted:?}")
    })?;
    // The others, at once.
    let mut writes = Vec::new();
    for (page, row) in [&pages[0], &pages[2]] {
        writes.push((
            page,
            *row,
            page.send(on_users(&room_id, TableCall::Insert(user(*row).into())))?,
        ));
    }
    for (page, row, command) in writes {
        let (_, _, inserted) = page.reply(command).await?;
        check(inserted == Ok(Answer::Key(user_key(row))), || {
            format!("the write of the row {row} gave {inserted:?}")
        })?;
    }
    for ((page, row), subscription) in pages.iter().zip(&subscriptions) {
        let value = next_value(page, *subscription).await?;
        check(value == Ok(Answer::Row(Some(user(*row)))), || {
            format!("the row {row} gave {value:?}")
        })?;
        page.ok(Request::Confirm(*subscription)).await?;
    }
    // Each page reads every row at once: each reply goes to its own command.
    let mut reads = Vec::new();
    for (page, _) in &pages {
        for row in 1..=3 {
            let get = on_users(&room_id, TableCall::Get(user_key(row).into()));
            reads.push((page, row, page.send(get)?));
        }
    }
    for (page, row, command) in reads.into_iter().rev() {
        let (_, _, got) = page.reply(command).await?;
        check(got == Ok(Answer::Row(Some(user(row)))), || {
            format!("the read of the row {row} gave {got:?}")
        })?;
    }
    let commits = mutations(&id).await?;
    let taken = commits.len() == 4 && commits[0] == commits[1];
    let others = commits.get(2..).unwrap_or_default();
    check(
        taken && others[0] != others[1] && !others.contains(&commits[0]),
        || format!("the via saw the commits of the mutations {commits:?}"),
    )?;
    for (page, _) in &pages {
        check(page.no_notice().await?, || {
            "a value came to another page".to_string()
        })?;
    }
    for (page, _) in pages.iter().rev() {
        page.ok(Request::Shutdown).await?;
        page.no_strays()?;
    }
    Ok(())
}

/// Followers of another person, of another server, and of another version of the protocol (with a
/// leader of the harness, which holds the lock of its directory and answers their questions with
/// [`OTHER_VERSION`]): each `Open` gives `InUse`, which says why, and the follower leaves the
/// queue of the lock of the directory; and nothing comes to the channel of the leader.
#[wasm_bindgen]
pub async fn leader_incompatible(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_incompatible", incompatible(&run)).await
}

async fn incompatible(run: &str) -> Result<(), JsError> {
    let name = "leader-incompatible";
    let directory = Listener::new(&lock_name(run, name))?;
    let leader = Sdk::start(true, true)?;
    opened(&leader, config(run, name, "/", false)).await?;
    let (_, leading, _) = directory.announced().await?;
    let to_leader = Listener::new(&tab_name(&leading))?;
    let origin = origin()?;
    let mut someone = config(run, name, "/", true);
    someone.client.person = "someone-else".to_string();
    let elsewhere = config(run, name, "/elsewhere/", true);
    let why = [
        "of the person harness".to_string(),
        format!("over the server {origin}"),
    ];
    let mut followers = Vec::new();
    for (config, why) in [someone, elsewhere].into_iter().zip(why) {
        let follower = Sdk::start(true, true)?.ids_from(SECOND);
        let refused = follower.call(open(config)).await?;
        check(
            matches!(&refused, Err(ClientError::InUse(said)) if said.contains(&why)),
            || format!("the open of a follower {why} gave {refused:?}"),
        )?;
        followers.push(follower);
    }
    let lock = lock_name(run, name);
    until(
        "the followers that were refused leave the queue",
        || async { Ok(locks(&lock).await? == (1, 0)) },
    )
    .await?;

    // A leader of the harness, of another version.
    let other = "leader-other-version";
    let held = take_lock(&lock_name(run, other)).await?;
    let held = held.ok_or_else(|| fail("the lock of the directory is taken"))?;
    let theirs = Listener::new(&lock_name(run, other))?;
    let harness_tab = [7; 16];
    let to_harness = Listener::new(&tab_name(&harness_tab))?;
    let follower = Sdk::start(true, true)?.ids_from(THIRD);
    let opening = follower.send(open(config(run, other, "/", true)))?;
    let (asking, asked) = theirs.asked(&[]).await?;
    let answer = TabMessage {
        from: harness_tab,
        body: Body::Answer(Discovery {
            version: OTHER_VERSION,
            ..asked
        }),
    };
    Listener::new(&tab_name(&asking))?.send(&answer)?;
    let (_, _, refused) = follower.reply(opening).await?;
    let why = format!("the version {OTHER_VERSION}");
    check(
        matches!(&refused, Err(ClientError::InUse(said)) if said.contains(&why)),
        || format!("the open of a follower of a leader of {why} gave {refused:?}"),
    )?;
    followers.push(follower);
    let queue = lock_name(run, other);
    until(
        "the follower of the leader of another version leaves the queue",
        || async { Ok(locks(&queue).await? == (1, 0)) },
    )
    .await?;
    held.release().await?;

    sleep(QUIET_MS).await?;
    let (came, came_to_harness) = (to_leader.count(), to_harness.count());
    check(came == 0 && came_to_harness == 0, || {
        format!("the leaders got {came} and {came_to_harness} messages of the followers")
    })?;
    for follower in &followers {
        follower.ok(Request::Shutdown).await?;
        follower.no_strays()?;
    }
    leader.ok(Request::Shutdown).await?;
    leader.no_strays()
}

/// A follower that shuts down with a subscription and a write in flight, which a via holds without
/// an answer: the write is `OutcomeUnknown`, the leader keeps nothing of the follower in the room
/// nor of the lock of its tab, which the follower lets go of, and the write is not attempted again,
/// past the idle timeout of the leader, which would retry it. And one whose Worker terminates,
/// with the same: the leader ends its subscription at once, and lets the tab go, and its write
/// goes on to its end, as that of a page that closed, retried with its mutation id. Once the
/// leader shuts down, no lock of a tab is held.
#[wasm_bindgen]
pub async fn leader_close(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_close", close(&run)).await
}

/// A follower of the scenario `name` over `path`, whose page gives its commands the ids from
/// `first` on, with a subscription of `room_id` and a write of the row `row` in flight, which the
/// via `id` took as its commit `commits`: the follower and its write.
async fn writing(
    (run, name, path, id): (&str, &str, &str, &str),
    leader: &Sdk,
    room_id: &RoomId,
    (first, row, commits): (u64, i64, usize),
) -> Result<(Sdk, u64), JsError> {
    let follower = Sdk::start(true, true)?.ids_from(first);
    opened(&follower, config(run, name, path, true)).await?;
    follower.ok(on_room(room_id, RoomCall::Open)).await?;
    watched(&follower, users(room_id), Watch::Row(user_key(row).into())).await?;
    holds(leader, room_id, 1, 0).await?;
    let write = follower.send(on_users(room_id, TableCall::Insert(user(row).into())))?;
    until("the via takes the write", || async {
        Ok(mutations(id).await?.len() == commits)
    })
    .await?;
    holds(leader, room_id, 1, 1).await?;
    Ok((follower, write))
}

async fn close(run: &str) -> Result<(), JsError> {
    let name = "leader-close";
    let room_id = create_room(run, name).await?;
    let id = format!("{name}-{run}");
    // The first attempt of each write, and the second of that of the Worker that terminates.
    let fault = json!({ "endpoint": "commit", "times": 3, "fault": "silent" });
    let path = via(&id, json!([fault])).await?;
    let leader = Sdk::start(true, true)?;
    let leading = DispatchConfig {
        idle_timeout: Duration::from_millis(IDLE_MS as u64),
        ..config(run, name, &path, false)
    };
    opened(&leader, leading).await?;
    leader.ok(on_room(&room_id, RoomCall::Open)).await?;
    let scenario = (run, name, path.as_str(), id.as_str());

    let (follower, write) = writing(scenario, &leader, &room_id, (SECOND, 5, 1)).await?;
    let shutdown = follower.send(Request::Shutdown)?;
    let (written, _, unknown) = follower.reply(write).await?;
    check(unknown == Err(ClientError::OutcomeUnknown), || {
        format!("the write in flight gave {unknown:?}")
    })?;
    let (done, _, shut) = follower.reply(shutdown).await?;
    check(shut == Ok(Answer::Done) && done > written, || {
        format!("the shutdown gave {shut:?}, {done} after the write {written}")
    })?;
    holds(&leader, &room_id, 0, 0).await?;
    tab_locks("the follower lets go of the lock of its tab", (1, 0)).await?;
    sleep(IDLE_MS + 1000).await?;
    let commits = mutations(&id).await?;
    check(commits.len() == 1, || {
        format!("the via saw the commits {commits:?}: the write was attempted again")
    })?;
    let got = leader.ok(on_users(&room_id, TableCall::Get(user_key(5).into())));
    let got = got.await?;
    check(got == Answer::Row(None), || {
        format!("the write wrote {got:?}")
    })?;
    follower.no_strays()?;

    let (follower, _) = writing(scenario, &leader, &room_id, (THIRD, 6, 2)).await?;
    drop(follower);
    holds(&leader, &room_id, 0, 1).await?;
    tab_locks("the leader lets the tab that terminated go", (1, 0)).await?;
    holds(&leader, &room_id, 0, 0).await?;
    let commits = mutations(&id).await?;
    let retried = commits.len() == 4 && commits[1..].iter().all(|of| *of == commits[1]);
    check(retried && commits[0] != commits[1], || {
        format!("the via saw the commits {commits:?}")
    })?;
    let got = leader.ok(on_users(&room_id, TableCall::Get(user_key(6).into())));
    let got = got.await?;
    check(got == Answer::Row(Some(user(6))), || {
        format!("the write of the Worker that terminated wrote {got:?}")
    })?;
    let queue = locks(&lock_name(run, name)).await?;
    check(queue == (1, 0), || {
        format!("once the followers left, the lock is held and waited for as {queue:?}")
    })?;
    leader.ok(Request::Shutdown).await?;
    tab_locks("the leader lets go of the lock of its tab", (0, 0)).await?;
    leader.no_strays()
}

/// A follower gives its key of a room before its `Open`, and then, while the `Open` searches for
/// the leader, a write of the room and a new key of it, which wait: the leader encrypts the write
/// with the key before, as its key goes to the engine of its Worker in a later turn of the
/// browser than the write. Read with the new key, the row is `Decryption`, and with the one
/// before, it reads.
#[wasm_bindgen]
pub async fn leader_key_behind(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_key_behind", key_behind(&run)).await
}

async fn key_behind(run: &str) -> Result<(), JsError> {
    let name = "leader-key-behind";
    let room_id = create_room(run, name).await?;
    let leader = Sdk::start(true, true)?;
    let client_id = opened(&leader, config(run, name, "/", false)).await?;
    leader.ok(on_room(&room_id, RoomCall::Open)).await?;
    let (before, after) = (new_key().await?, new_key().await?);
    let follower = Sdk::start(true, true)?.ids_from(SECOND);
    let given = follower.send_with(Request::Key(room_id.clone()), &before)?;
    check(follower.reply(given).await?.2 == Ok(Answer::Done), || {
        "the key before the open was refused".to_string()
    })?;
    let secret = row(
        1,
        "a secret",
        &[("text", Value::from(sealed("one").as_str()))],
    );
    let table = secrets(&room_id);
    let opening = follower.send(open(config(run, name, "/", true)))?;
    let writing = follower.send(Request::Table(
        table.clone(),
        TableCall::Insert(secret.clone().into()),
    ))?;
    let keying = follower.send_with(Request::Key(room_id.clone()), &after)?;
    let (_, _, followed) = follower.reply(opening).await?;
    check(followed == Ok(Answer::ClientId(client_id)), || {
        format!("the open of the follower gave {followed:?}")
    })?;
    let (_, _, written) = follower.reply(writing).await?;
    check(written == Ok(Answer::Key(key(1))), || {
        format!("the write gave {written:?}")
    })?;
    let (_, _, keyed) = follower.reply(keying).await?;
    check(keyed == Ok(Answer::Done), || {
        format!("the new key gave {keyed:?}")
    })?;
    let get = || Request::Table(table.clone(), TableCall::Get(key(1).into()));
    let with_new = follower.call(get()).await?;
    check(matches!(with_new, Err(ClientError::Decryption(_))), || {
        format!("with the new key, the row reads {with_new:?}")
    })?;
    let again = follower.send_with(Request::Key(room_id.clone()), &before)?;
    check(follower.reply(again).await?.2 == Ok(Answer::Done), || {
        "the key before, given again, was refused".to_string()
    })?;
    let with_before = follower.ok(get()).await?;
    check(
        matches!(&with_before, Answer::Row(Some(got)) if same(got, &secret)),
        || format!("with the key before, the row reads {with_before:?}"),
    )?;
    follower.ok(Request::Shutdown).await?;
    leader.ok(Request::Shutdown).await?;
    follower.no_strays()?;
    leader.no_strays()
}

/// A key that is not extractable, generated in the page of a follower over a via that looks for
/// the marks of the suite `crypto`, goes next to its command to the leader, whose engine encrypts
/// the write of the follower and decrypts its read, also for the page of the leader, which gave
/// no key: the plaintext goes through the channel of the leader (the command of the write) and
/// that of the follower (the reply to the read), and through neither the channel of the directory
/// nor the via, which sees the control in the clear.
#[wasm_bindgen]
pub async fn leader_clear(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_clear", clear(&run)).await
}

async fn clear(run: &str) -> Result<(), JsError> {
    let name = "leader-clear";
    let room_id = create_room(run, name).await?;
    let id = format!("{name}-{run}");
    let path = marked_via(&id).await?;
    let directory = Listener::new(&lock_name(run, name))?;
    let leader = Sdk::start(true, true)?;
    opened(&leader, config(run, name, &path, false)).await?;
    let (_, leading, _) = directory.announced().await?;
    let to_leader = Listener::new(&tab_name(&leading))?;
    let follower = Sdk::start(true, true)?.ids_from(SECOND);
    let opening = follower.send(open(config(run, name, &path, true)))?;
    let (following, _) = directory.asked(&[leading]).await?;
    let to_follower = Listener::new(&tab_name(&following))?;
    let (_, _, followed) = follower.reply(opening).await?;
    check(matches!(followed, Ok(Answer::ClientId(_))), || {
        format!("the open of the follower gave {followed:?}")
    })?;
    let the_key = new_key().await?;
    let given = follower.send_with(Request::Key(room_id.clone()), &the_key)?;
    check(follower.reply(given).await?.2 == Ok(Answer::Done), || {
        "the key was refused".to_string()
    })?;
    follower.ok(on_room(&room_id, RoomCall::Open)).await?;
    let table = secrets(&room_id);
    let secret = row(
        1,
        "a secret",
        &[("text", Value::from(sealed("one").as_str()))],
    );
    let control = row(4, CLEAR, &[]);
    for written in [&secret, &control] {
        let insert = Request::Table(table.clone(), TableCall::Insert(written.clone().into()));
        follower.ok(insert).await?;
    }
    let get = || Request::Table(table.clone(), TableCall::Get(key(1).into()));
    for (page, which) in [(&follower, "follower"), (&leader, "leader")] {
        let read = page.ok(get()).await?;
        check(
            matches!(&read, Answer::Row(Some(got)) if same(got, &secret)),
            || format!("the {which} reads {read:?}"),
        )?;
    }
    sent(&id, 2).await?;
    let through = [
        directory.holds(SEALED),
        to_leader.holds(SEALED),
        to_follower.holds(SEALED),
    ];
    check(through == [false, true, true], || {
        format!("the plaintext went through the channels of the directory, the leader and the follower as {through:?}")
    })?;
    follower.ok(Request::Shutdown).await?;
    leader.ok(Request::Shutdown).await?;
    follower.no_strays()?;
    leader.no_strays()
}

/// A `watch` of a follower of a row that the leader wrote with a key and then removed it: its
/// value is `Decryption`; once the page of the leader gives the key, the subscription of the
/// follower subscribes again and gives the row, with one subscription and the mode of the worker
/// of the room as before, and once it removes the key, `Decryption` again.
#[wasm_bindgen]
pub async fn leader_watch_decryption(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_watch_decryption", watch_decryption(&run)).await
}

async fn watch_decryption(run: &str) -> Result<(), JsError> {
    let name = "leader-watch-decryption";
    let room_id = create_room(run, name).await?;
    let the_key = new_key().await?;
    let leader = Sdk::start(true, true)?;
    let give = |sdk: &Sdk| sdk.send_with(Request::Key(room_id.clone()), &the_key);
    let given = give(&leader)?;
    check(leader.reply(given).await?.2 == Ok(Answer::Done), || {
        "the key was refused".to_string()
    })?;
    opened(&leader, config(run, name, "/", false)).await?;
    leader.ok(on_room(&room_id, RoomCall::Open)).await?;
    let table = secrets(&room_id);
    let secret = row(
        1,
        "a secret",
        &[("text", Value::from(sealed("one").as_str()))],
    );
    let insert = Request::Table(table.clone(), TableCall::Insert(secret.clone().into()));
    leader.ok(insert).await?;
    leader.ok(Request::RemoveKey(room_id.clone())).await?;

    let follower = Sdk::start(true, true)?.ids_from(SECOND);
    opened(&follower, config(run, name, "/", true)).await?;
    follower.ok(on_room(&room_id, RoomCall::Open)).await?;
    let subscription = watched(&follower, table, Watch::Row(key(1).into())).await?;
    let undecrypted =
        |value: &Result<Answer, ClientError>| matches!(value, Err(ClientError::Decryption(_)));
    let first = next_value(&follower, subscription).await?;
    check(undecrypted(&first), || {
        format!("without the key, the watch gave {first:?}")
    })?;
    follower.ok(Request::Confirm(subscription)).await?;
    // The mode of the worker of the room, which a subscription that subscribes again keeps.
    let mode = |status: &RoomStatus| status.worker.as_ref().map(|w| (w.freshness, w.effective));
    let before = status(&leader, &room_id).await?;
    let given = give(&leader)?;
    check(leader.reply(given).await?.2 == Ok(Answer::Done), || {
        "the key given again was refused".to_string()
    })?;
    let read = next_value(&follower, subscription).await?;
    check(
        matches!(&read, Ok(Answer::Row(Some(got))) if same(got, &secret)),
        || format!("with the key, the watch gave {read:?}"),
    )?;
    let after = status(&leader, &room_id).await?;
    check(after.watches == 1 && mode(&after) == mode(&before), || {
        format!("the subscription that subscribed again left {after:?}, from {before:?}")
    })?;
    follower.ok(Request::Confirm(subscription)).await?;
    leader.ok(Request::RemoveKey(room_id.clone())).await?;
    let again = next_value(&follower, subscription).await?;
    check(undecrypted(&again), || {
        format!("once the key was removed, the watch gave {again:?}")
    })?;
    follower.ok(Request::Confirm(subscription)).await?;
    check(follower.no_notice().await?, || {
        "a value came without a change".to_string()
    })?;
    follower.ok(Request::Shutdown).await?;
    leader.ok(Request::Shutdown).await?;
    follower.no_strays()?;
    leader.no_strays()
}
