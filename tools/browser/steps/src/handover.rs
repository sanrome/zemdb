//! The handover of the leader, in the suite `leader`, and in the suite `frozen`, only in Chromium:
//! once the tab that holds a directory goes away, the first in the queue of its lock takes it over
//! and restores what its page had, and the other tabs follow it and restore theirs. The tabs are
//! Workers of the SDK, as in the suite `leader` ([`Sdk`]), and listeners of the harness on the
//! channels of the tabs ([`Listener`]) see which tab leads.
//!
//! A leader whose Worker terminates (as once its page reloads or closes), that panics, or that
//! shuts down: the next tab leads, and the others read, write and watch on, with no value given
//! twice; a write of a follower in flight with the leader that goes away is `OutcomeUnknown`, and
//! no tab attempts it again, also once a leader busy with it goes away, while a busy leader that
//! runs again runs it once; a key that the page of a follower gives behind a write of its room
//! during a handover goes to the next leader after the write, which encrypts with the key before, and
//! a `watch` of an encrypted row goes on; the open of the tab that gets the directory fails, as the
//! step holds `client.lock` past the wait for the handles of a Worker that ended: its page gets the
//! error, it does not go back to the queue, and the next opens; and the page of the leader, in the
//! second page of the harness, reloads, and then closes. In Chromium, with the page of the leader
//! frozen through CDP, a write of a follower waits, and runs once it is active again; and once the
//! page terminates the Worker of the leader on its `freeze` event, the follower takes over.
//!
//! The steps of one scenario in the two pages keep their tabs from one to the next ([`keep`]).
//! Each step fails if it does not end within [`LIMIT_MS`].

use crate::client::{note, room_id};
use crate::crypto::{key, new_key, row, same, sealed};
use crate::fetch::{fail, until, until_within, via};
use crate::files::check;
use crate::js::{failed, now, sleep, within};
use crate::leader::{
    holds, mutations, next_value, opened, watched, Listener, IDLE_MS, LIMIT_MS, SECOND, THIRD,
};
use crate::lock::{hold, let_go, queue_lock};
use crate::worker::{
    config, create_room, directory, ids, lock_name, locks, on_room, on_users, secrets, user,
    user_key, users, Sdk, WAIT_MS,
};
use js_sys::{Array, Reflect};
use serde_json::json;
use std::cell::RefCell;
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;
use web_sys::{BroadcastChannel, MessageEvent};
use zemdb_client::dispatch::{tab_name, Answer, DispatchConfig, Notice, Request, RoomCall};
use zemdb_client::dispatch::{TableCall, Watch};
use zemdb_client::Row;
use zemdb_client::{ClientError, Scan};
use zemdb_core::{RoomId, Value};

/// The first id of the commands of the fourth page: the others start at 1, [`SECOND`] and
/// [`THIRD`].
const FOURTH: u64 = 3_000;

/// How long a busy leader takes no message, in milliseconds: wide, so that what the step checks
/// while it is busy is done before it runs again.
const BUSY_MS: u32 = 3_000;

/// The channel on which the runner says that it set the lifecycle state of the second page.
const LIFECYCLE: &str = "zemdb-harness-lifecycle";

thread_local! {
    /// The tabs that a step leaves to a later step of its page, by name, each with a number of
    /// its own (a subscription).
    static KEPT: RefCell<Vec<(&'static str, Sdk, u64)>> = const { RefCell::new(Vec::new()) };
}

/// Keeps `tab` for a later step of this page, as `name`.
pub(crate) fn keep(name: &'static str, tab: Sdk, number: u64) {
    KEPT.with(|kept| kept.borrow_mut().push((name, tab, number)));
}

/// The tab `name` that an earlier step of this page kept, with its number.
pub(crate) fn kept(name: &str) -> Result<(Sdk, u64), JsError> {
    let found = KEPT.with(|kept| {
        let mut kept = kept.borrow_mut();
        let at = kept.iter().position(|(kept, ..)| *kept == name);
        at.map(|at| kept.remove(at))
    });
    let (_, tab, number) =
        found.ok_or_else(|| fail(format!("no tab {name}: the step before did not run")))?;
    Ok((tab, number))
}

/// The room of the scenario `name` of the run, which a step of the other page created.
pub(crate) fn created(run: &str, name: &str) -> Result<RoomId, JsError> {
    room_id(&format!("w-{run}-{name}"))
}

/// Waits until the lock `lock` of a directory is held, and `waiting` requests wait in its queue.
pub(crate) async fn queued(lock: &str, waiting: usize) -> Result<(), JsError> {
    let why = format!("the lock of the directory held, and {waiting} waiting for it");
    until(&why, || async { Ok(locks(lock).await? == (1, waiting)) }).await
}

/// As [`queued`], for at most `wait_ms`.
pub(crate) async fn queued_within(lock: &str, waiting: usize, wait_ms: f64) -> Result<(), JsError> {
    let why = format!("the lock of the directory held, and {waiting} waiting for it");
    until_within(&why, wait_ms, || async {
        Ok(locks(lock).await? == (1, waiting))
    })
    .await
}

/// The row `row`, read by `tab` in `room_id`.
async fn read(tab: &Sdk, room_id: &RoomId, row: i64) -> Result<Answer, JsError> {
    tab.ok(on_users(room_id, TableCall::Get(user_key(row).into())))
        .await
}

/// Checks that `tab` reads the row `row` as `user(row)`, or as missing if not `there`.
async fn reads(tab: &Sdk, room_id: &RoomId, row: i64, there: bool) -> Result<(), JsError> {
    let got = read(tab, room_id, row).await?;
    let want = Answer::Row(there.then(|| user(row)));
    check(got == want, || format!("the row {row} reads {got:?}"))
}

/// The first value of `subscription` in `tab`, which has to be `want`, confirmed.
async fn value_is(tab: &Sdk, subscription: u64, want: Option<i64>) -> Result<(), JsError> {
    let value = next_value(tab, subscription).await?;
    check(value == Ok(Answer::Row(want.map(user))), || {
        format!("the subscription {subscription} gave {value:?}, not the row {want:?}")
    })?;
    tab.ok(Request::Confirm(subscription)).await.map(drop)
}

/// A leader that goes away three times: its Worker terminates (as once its page reloads or
/// closes), then the next panics, and then the one after shuts down. Each time the first tab of
/// the queue leads, and the others read what was written, write, and watch on: the value that a
/// `watch` had does not come again, and the next does. Once the last leads alone, its room keeps
/// only its own subscription.
#[wasm_bindgen]
pub async fn leader_handover(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_handover", handover(&run)).await
}

async fn handover(run: &str) -> Result<(), JsError> {
    let name = "leader-handover";
    let room_id = create_room(run, name).await?;
    let lock = lock_name(run, name);
    let directory = Listener::new(&lock)?;
    let leader = Sdk::start(true, true)?;
    opened(&leader, config(run, name, "/", false)).await?;
    leader.ok(on_room(&room_id, RoomCall::Open)).await?;
    leader
        .ok(on_users(&room_id, TableCall::Insert(user(1).into())))
        .await?;
    let (_, first, _) = directory.announced().await?;
    // The first follower panics once it leads: its page does not terminate it.
    let mut tabs = Vec::new();
    for (terminates, ids) in [(false, SECOND), (true, THIRD), (true, FOURTH)] {
        let tab = Sdk::start(terminates, true)?.ids_from(ids);
        opened(&tab, config(run, name, "/", true)).await?;
        queued(&lock, tabs.len() + 1).await?;
        tab.ok(on_room(&room_id, RoomCall::Open)).await?;
        tabs.push(tab);
    }
    let (second, third) = (&tabs[1], &tabs[2]);
    let mut watching = Vec::new();
    for (tab, row) in [(second, 10), (third, 11)] {
        let subscription = watched(tab, users(&room_id), Watch::Row(user_key(row).into())).await?;
        value_is(tab, subscription, None).await?;
        watching.push(subscription);
    }

    let gone = now()?;
    drop(leader);
    let next = directory.led(&[first]).await?;
    let led = now()? - gone;
    for ((tab, row), subscription) in [(second, 10), (third, 11)].into_iter().zip(&watching) {
        reads(tab, &room_id, 1, true).await?;
        tab.ok(on_users(&room_id, TableCall::Insert(user(row).into())))
            .await?;
        value_is(tab, *subscription, Some(row)).await?;
    }

    tabs[0].post_raw(&"panic".into(), &Array::new())?;
    let panicked = tabs[0].string("panicked: ").await?;
    check(panicked.contains("on purpose"), || {
        format!("the leader posted {panicked}")
    })?;
    let after = directory.led(&[first, next]).await?;
    // Each deletes the row of the other, whose `watch` gives it.
    for (tab, row) in [(third, 10), (second, 11)] {
        reads(tab, &room_id, row, true).await?;
        tab.ok(on_users(&room_id, TableCall::Delete(user_key(row).into())))
            .await?;
    }
    value_is(second, watching[0], None).await?;
    value_is(third, watching[1], None).await?;

    second.ok(Request::Shutdown).await?;
    directory.led(&[first, next, after]).await?;
    third
        .ok(on_users(&room_id, TableCall::Insert(user(11).into())))
        .await?;
    value_is(third, watching[1], Some(11)).await?;
    let rows = third.ok(on_users(&room_id, TableCall::Scan(Scan::new().into())));
    let rows = ids(&rows.await?)?;
    check(rows == [1, 11], || {
        format!("the last leader scans {rows:?}")
    })?;
    holds(third, &room_id, 1, 0).await?;
    check(third.no_notice().await?, || {
        "a value came again".to_string()
    })?;
    note(&format!(
        "the next tab led {led:.1} ms after the Worker of the leader terminated"
    ));
    third.ok(Request::Shutdown).await?;
    until("no tab holds the directory", || async {
        Ok(locks(&lock).await? == (0, 0))
    })
    .await?;
    second.no_strays()?;
    third.no_strays()
}

/// A write of a follower in flight with the leader, which the via takes and holds without an
/// answer, when the Worker of the leader terminates: the write is `OutcomeUnknown`, nothing of it
/// is left in the next leader, and no tab attempts it again, past the idle timeout that would
/// retry it. A write of a follower sent to a leader busy with a long work of the CPU waits, and
/// runs once the leader runs again, once; and one sent to a leader that goes away while busy is
/// `OutcomeUnknown`, and the via never sees it.
#[wasm_bindgen]
pub async fn leader_handover_write(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_handover_write", handover_write(&run)).await
}

async fn handover_write(run: &str) -> Result<(), JsError> {
    let name = "leader-handover-write";
    let room_id = create_room(run, name).await?;
    let id = format!("{name}-{run}");
    let fault = json!({ "endpoint": "commit", "times": 1, "fault": "silent" });
    let path = via(&id, json!([fault])).await?;
    let lock = lock_name(run, name);
    let directory = Listener::new(&lock)?;
    // Each tab retries a write whose attempt is silent past the idle timeout, once it leads.
    let configured = |share| DispatchConfig {
        idle_timeout: Duration::from_millis(IDLE_MS as u64),
        ..config(run, name, &path, share)
    };
    let leader = Sdk::start(true, true)?;
    opened(&leader, configured(false)).await?;
    leader.ok(on_room(&room_id, RoomCall::Open)).await?;
    let (_, first, _) = directory.announced().await?;
    let next = Sdk::start(true, true)?.ids_from(SECOND);
    opened(&next, configured(true)).await?;
    queued(&lock, 1).await?;
    let writer = Sdk::start(true, true)?.ids_from(THIRD);
    opened(&writer, configured(true)).await?;
    queued(&lock, 2).await?;
    for tab in [&next, &writer] {
        tab.ok(on_room(&room_id, RoomCall::Open)).await?;
    }

    let write = writer.send(on_users(&room_id, TableCall::Insert(user(5).into())))?;
    until("the via takes the write", || async {
        Ok(mutations(&id).await?.len() == 1)
    })
    .await?;
    holds(&leader, &room_id, 0, 1).await?;
    drop(leader);
    let (_, _, unknown) = writer.reply(write).await?;
    check(unknown == Err(ClientError::OutcomeUnknown), || {
        format!("the write in flight with the leader that went away gave {unknown:?}")
    })?;
    let second = directory.led(&[first]).await?;
    holds(&next, &room_id, 0, 0).await?;
    sleep(IDLE_MS + 1000).await?;
    let commits = mutations(&id).await?;
    check(commits.len() == 1, || {
        format!("the via saw the commits {commits:?}: the write was attempted again")
    })?;
    reads(&writer, &room_id, 5, false).await?;

    // The next leader, busy: the write that the follower sends it waits, and runs once it runs
    // again.
    let to_next = Listener::new(&tab_name(&second))?;
    next.busy(BUSY_MS).await?;
    let sent = to_next.count();
    let write = writer.send(on_users(&room_id, TableCall::Insert(user(6).into())))?;
    until("the follower sends the busy leader its write", || async {
        Ok(to_next.count() > sent)
    })
    .await?;
    let waited = !writer.replied(write) && mutations(&id).await?.len() == 1;
    check(waited, || {
        "the write ran while the leader was busy".to_string()
    })?;
    let (_, _, written) = writer.reply(write).await?;
    check(written == Ok(Answer::Key(user_key(6))), || {
        format!("the write that waited for the busy leader gave {written:?}")
    })?;

    // Busy again, the next leader goes away with a write of the follower that it never ran.
    next.busy(BUSY_MS).await?;
    let sent = to_next.count();
    let write = writer.send(on_users(&room_id, TableCall::Insert(user(7).into())))?;
    until("the follower sends the busy leader its write", || async {
        Ok(to_next.count() > sent)
    })
    .await?;
    drop(next);
    let (_, _, unknown) = writer.reply(write).await?;
    check(unknown == Err(ClientError::OutcomeUnknown), || {
        format!("the write sent to the busy leader that went away gave {unknown:?}")
    })?;
    directory.led(&[first, second]).await?;
    sleep(IDLE_MS + 1000).await?;
    let commits = mutations(&id).await?;
    check(commits.len() == 2 && commits[0] != commits[1], || {
        format!("the via saw the commits {commits:?}")
    })?;
    reads(&writer, &room_id, 6, true).await?;
    reads(&writer, &room_id, 7, false).await?;
    holds(&writer, &room_id, 0, 0).await?;
    writer.ok(Request::Shutdown).await?;
    writer.no_strays()
}

/// A follower that gave a key of its room, and watches an encrypted row of it: once the leader
/// went away, and the follower asked for the next one, its page writes an encrypted value of the
/// room, and gives a new key of it, which wait. The next leader takes the key before first, then
/// the write, which encrypts with it, and then the new key: read with the new key, the row is
/// `Decryption`, and with the one before, given again, it reads. The `watch` goes on: its value
/// does not come again, and an encrypted value written after the handover comes.
#[wasm_bindgen]
pub async fn leader_handover_key(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_handover_key", handover_key(&run)).await
}

async fn handover_key(run: &str) -> Result<(), JsError> {
    let name = "leader-handover-key";
    let room_id = create_room(run, name).await?;
    let lock = lock_name(run, name);
    let directory = Listener::new(&lock)?;
    let leader = Sdk::start(true, true)?;
    opened(&leader, config(run, name, "/", false)).await?;
    leader.ok(on_room(&room_id, RoomCall::Open)).await?;
    let (_, first, _) = directory.announced().await?;
    let next = Sdk::start(true, true)?.ids_from(SECOND);
    opened(&next, config(run, name, "/", true)).await?;
    let (leading, _) = directory.asked(&[first]).await?;
    queued(&lock, 1).await?;
    let (before, after) = (new_key().await?, new_key().await?);
    let follower = Sdk::start(true, true)?.ids_from(THIRD);
    let given = follower.send_with(Request::Key(room_id.clone()), &before)?;
    check(follower.reply(given).await?.2 == Ok(Answer::Done), || {
        "the key was refused".to_string()
    })?;
    opened(&follower, config(run, name, "/", true)).await?;
    let (following, _) = directory.asked(&[first, leading]).await?;
    queued(&lock, 2).await?;
    follower.ok(on_room(&room_id, RoomCall::Open)).await?;
    let table = secrets(&room_id);
    let subscription = watched(&follower, table.clone(), Watch::Row(key(2).into())).await?;
    let none = next_value(&follower, subscription).await?;
    check(none == Ok(Answer::Row(None)), || {
        format!("the first value of the encrypted row is {none:?}")
    })?;
    follower.ok(Request::Confirm(subscription)).await?;

    let asked = directory.questions_of(&following);
    drop(leader);
    until("the follower asks for the next leader", || async {
        Ok(directory.questions_of(&following) > asked)
    })
    .await?;
    let secret = |id: i64, text: &str| row(id, "a secret", &[("text", Value::from(text))]);
    let one = secret(1, &sealed("one"));
    let insert =
        |written: &Row| Request::Table(table.clone(), TableCall::Insert(written.clone().into()));
    let writing = follower.send(insert(&one))?;
    let keying = follower.send_with(Request::Key(room_id.clone()), &after)?;
    let (_, _, written) = follower.reply(writing).await?;
    check(written == Ok(Answer::Key(key(1))), || {
        format!("the write during the handover gave {written:?}")
    })?;
    let (_, _, keyed) = follower.reply(keying).await?;
    check(keyed == Ok(Answer::Done), || {
        format!("the new key gave {keyed:?}")
    })?;
    directory.led(&[first]).await?;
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
        matches!(&with_before, Answer::Row(Some(got)) if same(got, &one)),
        || format!("with the key before, the row reads {with_before:?}"),
    )?;
    let two = secret(2, &sealed("two"));
    follower.ok(insert(&two)).await?;
    let value = next_value(&follower, subscription).await?;
    check(
        matches!(&value, Ok(Answer::Row(Some(got))) if same(got, &two)),
        || format!("after the handover, the watch of the encrypted row gave {value:?}"),
    )?;
    follower.ok(Request::Confirm(subscription)).await?;
    check(follower.no_notice().await?, || {
        "a value came again".to_string()
    })?;
    follower.ok(Request::Shutdown).await?;
    next.ok(Request::Shutdown).await?;
    follower.no_strays()?;
    next.no_strays()
}

/// The open of the tab that gets the directory fails: the step waits for the lock of the
/// directory behind the leader and before two followers, and once the Worker of the leader
/// terminated and its handles were let go of, it holds `client.lock` and lets the lock go. The
/// first follower gets it, and its open fails once `client.lock` stays taken past the wait for the
/// handles of a Worker that ended: what its page had gets the error (a command that waited, and
/// its `watch`, as its last value, which then ends), and it does not go back to the queue. Once
/// the step lets `client.lock` go, the next follower opens, and leads.
#[wasm_bindgen]
pub async fn leader_open_fails(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_open_fails", open_fails(&run)).await
}

async fn open_fails(run: &str) -> Result<(), JsError> {
    let name = "leader-open-fails";
    let room_id = create_room(run, name).await?;
    let lock = lock_name(run, name);
    let announcements = Listener::new(&lock)?;
    let leader = Sdk::start(true, true)?;
    opened(&leader, config(run, name, "/", false)).await?;
    leader.ok(on_room(&room_id, RoomCall::Open)).await?;
    leader
        .ok(on_users(&room_id, TableCall::Insert(user(1).into())))
        .await?;
    let (_, first, _) = announcements.announced().await?;
    let waiting = queue_lock(&lock)?;
    queued(&lock, 1).await?;
    let mut tabs = Vec::new();
    for ids in [SECOND, THIRD] {
        let tab = Sdk::start(true, true)?.ids_from(ids);
        opened(&tab, config(run, name, "/", true)).await?;
        queued(&lock, tabs.len() + 2).await?;
        tab.ok(on_room(&room_id, RoomCall::Open)).await?;
        tabs.push(tab);
    }
    let (failing, next) = (&tabs[0], &tabs[1]);
    let subscription = watched(failing, users(&room_id), Watch::Row(user_key(1).into())).await?;
    value_is(failing, subscription, Some(1)).await?;

    drop(leader);
    let held = waiting.held().await?;
    let dir = directory(run, name);
    let deadline = now()? + WAIT_MS;
    while hold(Path::new(&dir), "client.lock").await.is_err() {
        check(now()? < deadline, || {
            "client.lock stayed taken once the leader went away".to_string()
        })?;
        sleep(5).await?;
    }
    let command = failing.send(on_users(&room_id, TableCall::Get(user_key(1).into())))?;
    held.release().await?;
    let (_, _, refused) = failing.reply(command).await?;
    let_go("client.lock")?;
    let taken = |err: &Result<Answer, ClientError>| matches!(err, Err(ClientError::InUse(said)) if said.contains("still taken"));
    check(taken(&refused), || {
        format!("a command of the tab whose open failed gave {refused:?}")
    })?;
    let last = next_value(failing, subscription).await?;
    check(taken(&last), || {
        format!("the last value of its watch is {last:?}")
    })?;
    failing.ok(Request::Confirm(subscription)).await?;
    let ended = failing.notice().await?.2;
    check(
        matches!(ended, Notice::Ended { subscription: of, .. } if of == subscription),
        || format!("after its last value, its watch gave {ended:?}"),
    )?;
    announcements.led(&[first]).await?;
    reads(next, &room_id, 1, true).await?;
    next.ok(on_users(&room_id, TableCall::Insert(user(2).into())))
        .await?;
    queued(&lock, 0).await?;
    // Its client did not open; a new `Open` of its page follows the tab that leads.
    let refused = failing.call(Request::ClientId).await?;
    check(matches!(refused, Err(ClientError::Config(_))), || {
        format!("once its open failed, the client id gave {refused:?}")
    })?;
    opened(failing, config(run, name, "/", true)).await?;
    queued(&lock, 1).await?;
    for tab in &tabs {
        tab.ok(Request::Shutdown).await?;
        tab.no_strays()?;
    }
    Ok(())
}

/// The scenario of the page of the leader that reloads and then closes, across steps of the two
/// pages of the harness.
const PAGE: &str = "leader-page";

/// In the second page: the leader of the scenario, which writes the row 1, and which this page
/// keeps until it reloads.
#[wasm_bindgen]
pub async fn leader_page_lead(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_page_lead", page_lead(&run)).await
}

async fn page_lead(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, PAGE).await?;
    let leader = Sdk::start(true, true)?;
    opened(&leader, config(run, PAGE, "/", false)).await?;
    leader.ok(on_room(&room_id, RoomCall::Open)).await?;
    leader
        .ok(on_users(&room_id, TableCall::Insert(user(1).into())))
        .await?;
    keep("leader", leader, 0);
    Ok(())
}

/// In the first page: a tab that follows the leader of the second page, reads its row, and
/// watches the row 2, which this page keeps.
#[wasm_bindgen]
pub async fn leader_page_follow(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_page_follow", page_follow(&run)).await
}

async fn page_follow(run: &str) -> Result<(), JsError> {
    let room_id = created(run, PAGE)?;
    let follower = Sdk::start(true, true)?.ids_from(SECOND);
    opened(&follower, config(run, PAGE, "/", true)).await?;
    queued(&lock_name(run, PAGE), 1).await?;
    follower.ok(on_room(&room_id, RoomCall::Open)).await?;
    reads(&follower, &room_id, 1, true).await?;
    let subscription = watched(&follower, users(&room_id), Watch::Row(user_key(2).into())).await?;
    value_is(&follower, subscription, None).await?;
    keep("follower", follower, subscription);
    Ok(())
}

/// In the second page, once it reloaded: the tab of the first page leads, and a new tab of this
/// page follows it, reads the row of the leader before, and writes the row 2.
#[wasm_bindgen]
pub async fn leader_page_reloaded(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_page_reloaded", page_reloaded(&run)).await
}

async fn page_reloaded(run: &str) -> Result<(), JsError> {
    let room_id = created(run, PAGE)?;
    let tab = Sdk::start(true, true)?.ids_from(THIRD);
    opened(&tab, config(run, PAGE, "/", true)).await?;
    queued(&lock_name(run, PAGE), 1).await?;
    tab.ok(on_room(&room_id, RoomCall::Open)).await?;
    reads(&tab, &room_id, 1, true).await?;
    tab.ok(on_users(&room_id, TableCall::Insert(user(2).into())))
        .await?;
    keep("reloaded", tab, 0);
    Ok(())
}

/// In the first page: the `watch` of the tab that leads gave the row that the tab of the page that
/// reloaded wrote through it. A new tab of this page follows it, and the tab that leads shuts
/// down: the tab of the second page leads, and the new one follows it, and reads.
#[wasm_bindgen]
pub async fn leader_page_led(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_page_led", page_led(&run)).await
}

async fn page_led(run: &str) -> Result<(), JsError> {
    let room_id = created(run, PAGE)?;
    let lock = lock_name(run, PAGE);
    let (leading, subscription) = kept("follower")?;
    value_is(&leading, subscription, Some(2)).await?;
    holds(&leading, &room_id, 1, 0).await?;
    let next = Sdk::start(true, true)?.ids_from(FOURTH);
    opened(&next, config(run, PAGE, "/", true)).await?;
    queued(&lock, 2).await?;
    next.ok(on_room(&room_id, RoomCall::Open)).await?;
    leading.ok(Request::Shutdown).await?;
    leading.no_strays()?;
    queued(&lock, 1).await?;
    reads(&next, &room_id, 2, true).await?;
    keep("next", next, 0);
    Ok(())
}

/// In the first page, once the second page closed with the tab that led: the tab of this page
/// leads, reads and writes, and then shuts down.
#[wasm_bindgen]
pub async fn leader_page_closed(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "leader_page_closed", page_closed(&run)).await
}

async fn page_closed(run: &str) -> Result<(), JsError> {
    let room_id = created(run, PAGE)?;
    let lock = lock_name(run, PAGE);
    let (tab, _) = kept("next")?;
    // The second page closes without waiting for its Workers, whose tab could still answer what
    // this one sends it: this one waits until it holds the directory, once that tab went away. A
    // read in flight with that tab goes again to the next leader, which is this one: the write
    // after it goes to no other.
    queued(&lock, 0).await?;
    reads(&tab, &room_id, 2, true).await?;
    tab.ok(on_users(&room_id, TableCall::Insert(user(3).into())))
        .await?;
    let rows = tab.ok(on_users(&room_id, TableCall::Scan(Scan::new().into())));
    let rows = ids(&rows.await?)?;
    check(rows == [1, 2, 3], || format!("the last tab scans {rows:?}"))?;
    tab.ok(Request::Shutdown).await?;
    until("no tab holds the directory", || async {
        Ok(locks(&lock).await? == (0, 0))
    })
    .await?;
    tab.no_strays()
}

/// The scenario of the suite `frozen`.
const FROZEN: &str = "frozen";

/// The via of the suite `frozen`, which holds without an answer each commit of its second room.
fn frozen_via(run: &str) -> (String, String) {
    let id = format!("{FROZEN}-{run}");
    let path = format!("/harness/via/{id}");
    (id, path)
}

/// The configuration of a tab of the suite `frozen`, over its via, which retries a write whose
/// attempt is silent past the idle timeout.
fn frozen_config(run: &str, share: bool) -> DispatchConfig {
    DispatchConfig {
        idle_timeout: Duration::from_millis(IDLE_MS as u64),
        ..config(run, FROZEN, &frozen_via(run).1, share)
    }
}

/// The two rooms of the suite `frozen`: the via holds the commits of the second.
fn frozen_rooms(run: &str) -> Result<(RoomId, RoomId), JsError> {
    let first = created(run, &format!("{FROZEN}-1"))?;
    Ok((first, created(run, &format!("{FROZEN}-2"))?))
}

/// Asks the runner to set the lifecycle state of the second page through CDP (`frozen` or
/// `active`), and waits until it says it did.
async fn lifecycle(state: &str) -> Result<(), JsError> {
    let channel = BroadcastChannel::new(LIFECYCLE).map_err(failed("new BroadcastChannel"))?;
    let said = Rc::new(RefCell::new(Vec::new()));
    let into = Rc::clone(&said);
    let on_message = Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
        into.borrow_mut()
            .push(event.data().as_string().unwrap_or_default());
    });
    channel.set_onmessage(Some(on_message.as_ref().unchecked_ref()));
    web_sys::console::log_1(&format!("harness lifecycle: {state}").into());
    let deadline = now()? + WAIT_MS;
    let answer = loop {
        let answer = said.borrow_mut().pop();
        if let Some(answer) = answer {
            break answer;
        }
        if now()? >= deadline {
            break "no answer of the runner".to_string();
        }
        sleep(5).await?;
    };
    channel.set_onmessage(None);
    channel.close();
    check(answer == state, || {
        format!("the runner did not make the second page {state}: {answer}")
    })
}

/// In the second page: the leader of the suite `frozen`, over a via that holds each commit of the
/// second room without an answer, which this page keeps.
#[wasm_bindgen]
pub async fn frozen_lead(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "frozen_lead", lead_frozen(&run)).await
}

async fn lead_frozen(run: &str) -> Result<(), JsError> {
    let first = create_room(run, &format!("{FROZEN}-1")).await?;
    let second = create_room(run, &format!("{FROZEN}-2")).await?;
    let (id, path) = frozen_via(run);
    let fault = json!({ "endpoint": "commit", "room": second.as_str(), "fault": "silent" });
    let made = via(&id, json!([fault])).await?;
    check(made == path, || format!("the via is under {made}"))?;
    let leader = Sdk::start(true, true)?;
    opened(&leader, frozen_config(run, false)).await?;
    for room_id in [&first, &second] {
        leader.ok(on_room(room_id, RoomCall::Open)).await?;
    }
    keep("leader", leader, 0);
    Ok(())
}

/// In the first page: a tab that follows the leader of the second page, which the runner freezes
/// through CDP: a write of the follower waits, and the via sees nothing of it; once the page is
/// active again, the write runs, once. This page keeps the follower.
#[wasm_bindgen]
pub async fn frozen_waits(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "frozen_waits", waits_frozen(&run)).await
}

async fn waits_frozen(run: &str) -> Result<(), JsError> {
    let (first, second) = frozen_rooms(run)?;
    let (id, _) = frozen_via(run);
    let follower = Sdk::start(true, true)?.ids_from(SECOND);
    opened(&follower, frozen_config(run, true)).await?;
    queued(&lock_name(run, FROZEN), 1).await?;
    for room_id in [&first, &second] {
        follower.ok(on_room(room_id, RoomCall::Open)).await?;
    }
    lifecycle("frozen").await?;
    let write = follower.send(on_users(&first, TableCall::Insert(user(1).into())))?;
    sleep(1000).await?;
    let waited = !follower.replied(write) && mutations(&id).await?.is_empty();
    lifecycle("active").await?;
    check(waited, || {
        "the write of the follower ran while the leader was frozen".to_string()
    })?;
    let (_, _, written) = follower.reply(write).await?;
    check(written == Ok(Answer::Key(user_key(1))), || {
        format!("once the leader was active again, the write gave {written:?}")
    })?;
    sleep(IDLE_MS + 500).await?;
    let commits = mutations(&id).await?;
    check(commits.len() == 1, || {
        format!("the via saw the commits {commits:?}")
    })?;
    keep("follower", follower, 0);
    Ok(())
}

/// In the second page: from now on, the page terminates its Worker on its `freeze` event, and
/// with it the Worker of the leader, as a page of the SDK would terminate the Worker of the SDK.
#[wasm_bindgen]
pub async fn frozen_terminates(_run: String) -> Result<(), JsError> {
    let post = Reflect::get(&js_sys::global(), &"postMessage".into());
    let post: js_sys::Function = post.map_err(failed("postMessage"))?.unchecked_into();
    let posted = post.call1(&js_sys::global(), &"terminate on freeze".into());
    posted.map(drop).map_err(failed("postMessage"))
}

/// In the first page: a write of the follower in the second room, which the via takes and holds,
/// when the runner freezes the page of the leader, which terminates its Worker on its `freeze`
/// event: the follower takes over, its write is `OutcomeUnknown`, and no tab attempts it again;
/// the follower reads and writes as the leader.
#[wasm_bindgen]
pub async fn frozen_handover(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "frozen_handover", handover_frozen(&run)).await
}

async fn handover_frozen(run: &str) -> Result<(), JsError> {
    let (first, second) = frozen_rooms(run)?;
    let (id, _) = frozen_via(run);
    let lock = lock_name(run, FROZEN);
    let directory = Listener::new(&lock)?;
    let (follower, _) = kept("follower")?;
    let write = follower.send(on_users(&second, TableCall::Insert(user(2).into())))?;
    until("the via takes the write", || async {
        Ok(mutations(&id).await?.len() == 2)
    })
    .await?;
    let frozen = now()?;
    lifecycle("frozen").await?;
    let (_, _, unknown) = follower.reply(write).await?;
    let (led, _, _) = directory.announced().await?;
    lifecycle("active").await?;
    check(unknown == Err(ClientError::OutcomeUnknown), || {
        format!("the write in flight with the frozen leader gave {unknown:?}")
    })?;
    note(&format!(
        "the follower led {:.1} ms after the page of the leader froze",
        led - frozen
    ));
    sleep(IDLE_MS + 1000).await?;
    let commits = mutations(&id).await?;
    check(commits.len() == 2, || {
        format!("the via saw the commits {commits:?}: the write was attempted again")
    })?;
    reads(&follower, &first, 1, true).await?;
    follower
        .ok(on_users(&first, TableCall::Insert(user(3).into())))
        .await?;
    queued(&lock, 0).await?;
    follower.ok(Request::Shutdown).await?;
    follower.no_strays()
}
