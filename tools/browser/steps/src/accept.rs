//! The acceptance of the client in the browser, in the suite `accept`: through the entry point of
//! the Worker of the SDK, as in the suite `worker` ([`Sdk`]), against the test server, with a
//! native client of the server (`/harness/native/...`, a `ZemdbClient` of `zemdb-client`) as
//! the other client of each room.
//!
//! - A replica across a reload of the page (`accept_write`, and once it reloaded,
//!   `accept_offline`): the tab writes and syncs, and its Worker goes with the page; another
//!   Worker opens the room without network, from its metadata, with the same rows, and once the
//!   network is back, catches up with what the native client wrote meanwhile.
//! - A Worker terminated in the middle of a batch (`accept_cut`): the room opens again at a
//!   prefix of the log, at the end of a batch that the server served, and then catches up.
//! - Two tabs in two pages, the second through the leader, its handover, and an encrypted column
//!   (`accept_lead` in the second page, `accept_follow` in the first one, and once the second
//!   page closed, `accept_led`): what the followers read and write goes through the leader,
//!   without the OPFS; the plaintext of the column reaches only the tab that asked for it, and
//!   never the server, its disk, or the files of the replica; once the leader goes away, the
//!   first tab of the queue leads, with what the leader applied, without the key that the page of
//!   the leader gave.
//!
//! Each step fails if it does not end within [`LIMIT_MS`].

use crate::client::note;
use crate::crypto::{
    key, marked_via, marks, new_key, none_sealed, row, same, sealed, CLEAR, SEALED,
};
use crate::fetch::{fail, of, seen, until};
use crate::files::{check, layer};
use crate::handover::{created, keep, kept, queued};
use crate::js::{now, sleep, within};
use crate::leader::{opened, status, Listener, SECOND, THIRD};
use crate::server::{harness, set_network};
use crate::worker::{
    config, create_room, directory, lock_name, locks, on_room, on_users, secrets, user, Sdk,
};
use serde_json::{json, Value as Json};
use std::cell::RefCell;
use std::future::Future;
use std::path::Path;
use wasm_bindgen::prelude::*;
use zemdb_client::dispatch::{tab_name, Answer, Request, RoomCall, TableCall};
use zemdb_client::{ClientError, RoomStatus, Row, Scan};
use zemdb_core::{RoomId, Value};
use zemdb_storage::files::{OpfsFiles, RoomFile, RoomFiles};

/// The longest a step of the suite may take, in milliseconds: under the limit of the page.
pub(crate) const LIMIT_MS: i32 = 50_000;

/// The rows that the native client writes in the room of `accept_cut`: a batch of the server
/// takes at most 1000.
const CUT_ROWS: i64 = 2_500;

/// How long a sync of many rows may take, in milliseconds: wide, for a slow browser, and under
/// [`LIMIT_MS`], so that a step that waits for one says what it waited for.
const SYNC_WAIT_MS: f64 = 30_000.0;

/// How many times `accept_cut` terminates a Worker, until it terminated one in each of its two
/// ways, one in the middle of a batch.
const CUT_ATTEMPTS: usize = 4;

/// How long `accept_cut` waits between two looks at the batches served and the head, in
/// milliseconds: short against a batch, so that the cut comes soon after what it waits for, and
/// without many requests that compete with the sync it looks at.
const POLL_MS: i32 = 5;

thread_local! {
    /// The tab of `accept_write`, which the reload of the page ends.
    static UNTIL_RELOAD: RefCell<Option<Sdk>> = const { RefCell::new(None) };
}

/// The native client of the scenario `name` of the run.
pub(crate) fn native_name(run: &str, name: &str) -> String {
    format!("{run}/{name}")
}

/// Opens the native client `native` and its room `room_id`, unless it is open.
pub(crate) async fn native_open(native: &str, room_id: &RoomId) -> Result<(), JsError> {
    let asked = json!({ "name": native, "room_id": room_id.as_str() });
    harness("/harness/native/open", asked, 200).await.map(drop)
}

/// The native client `native` inserts `rows` in `users`, one after another, or in the background.
pub(crate) async fn native_write(
    native: &str,
    rows: &[(i64, String)],
    background: bool,
) -> Result<(), JsError> {
    let asked = json!({ "name": native, "rows": rows, "background": background });
    let expected = if background { 202 } else { 200 };
    harness("/harness/native/write", asked, expected)
        .await
        .map(drop)
}

/// The head and the rows of `users` of the native client `native`, once it reached `head`.
pub(crate) async fn native_rows(native: &str, head: u64) -> Result<(u64, Rows), JsError> {
    let asked = json!({ "name": native, "head": head });
    let read = harness("/harness/native/rows", asked, 200).await?;
    let read: Json = serde_json::from_str(&read).map_err(|err| fail(err.to_string()))?;
    let rows = serde_json::from_value(read["rows"].clone());
    let rows = rows.map_err(|err| fail(format!("{read}: {err}")))?;
    Ok((read["head"].as_u64().unwrap_or_default(), rows))
}

pub(crate) async fn native_close(native: &str) -> Result<(), JsError> {
    let asked = json!({ "name": native });
    harness("/harness/native/close", asked, 200).await.map(drop)
}

/// Waits at the barrier `name` until `parties` came, within `wait_ms`: the order in which this
/// one came, from 0; past the wait, an error that says how many came. It comes with an id of its
/// own (`party`), so that a request that the browser sends again does not come as another one.
pub(crate) async fn barrier(name: &str, parties: usize, wait_ms: u32) -> Result<u64, JsError> {
    let party = format!("{:x}", (js_sys::Math::random() * 2f64.powi(53)) as u64);
    let asked = json!({ "name": name, "parties": parties, "wait_ms": wait_ms, "party": party });
    let came = harness("/harness/barrier", asked, 200).await?;
    let came: Json = serde_json::from_str(&came).map_err(|err| fail(err.to_string()))?;
    came["arrival"]
        .as_u64()
        .ok_or_else(|| fail(format!("the barrier {name} said {came}")))
}

/// Rows of `users`: their ids and names.
pub(crate) type Rows = Vec<(i64, String)>;

/// The rows `from..=to` of `users`, as [`user`] writes them.
pub(crate) fn named(from: i64, to: i64) -> Rows {
    (from..=to).map(|id| (id, format!("user {id}"))).collect()
}

/// The ids and the names of the rows of a scan of `users`.
fn pairs(answer: &Answer) -> Result<Rows, JsError> {
    let Answer::Rows(rows) = answer else {
        return Err(fail(format!("{answer:?} is not rows")));
    };
    let pair = |row: &Row| match (row.get("id"), row.get("name")) {
        (Some(Value::Int(id)), Some(Value::String(name))) => Ok((*id, name.to_string())),
        _ => Err(fail(format!("a row of users is {row:?}"))),
    };
    rows.iter().map(pair).collect()
}

/// The rows of `users` that `tab` scans in `room_id`.
pub(crate) async fn scanned(tab: &Sdk, room_id: &RoomId) -> Result<Rows, JsError> {
    pairs(
        &tab.ok(on_users(room_id, TableCall::Scan(Scan::new().into())))
            .await?,
    )
}

/// Fails unless `tab` scans `rows` in `room_id`, at the head `head`, registered if `registered`.
pub(crate) async fn expect(
    tab: &Sdk,
    room_id: &RoomId,
    rows: &[(i64, String)],
    head: u64,
    registered: bool,
) -> Result<(), JsError> {
    let got = scanned(tab, room_id).await?;
    let RoomStatus {
        head_seq,
        registered: is,
        ..
    } = status(tab, room_id).await?;
    check(
        got == rows && head_seq.get() == head && is == registered,
        || {
            format!(
                "the tab scans {got:?} at the head {head_seq:?}, registered: {is}, not {rows:?} \
                 at {head}, registered: {registered}"
            )
        },
    )
}

/// Runs `with` with the network between the page and the router cut, and then restores it.
pub(crate) async fn offline<T>(
    with: impl Future<Output = Result<T, JsError>>,
) -> Result<T, JsError> {
    set_network(false).await?;
    let mut cut = Cut { restored: false };
    let done = with.await;
    set_network(true).await?;
    cut.restored = true;
    done
}

/// The network cut by [`offline`]: if the step ended before `offline` restored it (its limit
/// dropped it), it restores it as it drops, in a task of its own, which nothing waits for. It
/// does not run after a panic, which aborts the module, and the page may terminate the Worker
/// before its task restores the network: the page restores it itself once a run fails, before it
/// terminates the Worker (`finish` in `www/harness.js`).
struct Cut {
    restored: bool,
}

impl Drop for Cut {
    fn drop(&mut self) {
        if !self.restored {
            wasm_bindgen_futures::spawn_local(async {
                if let Err(err) = set_network(true).await {
                    note(&format!("the network was not restored: {err:?}"));
                }
            });
        }
    }
}

/// The scenario of the reload.
const RELOADED: &str = "accept-reload";

/// The native client writes the rows 1 and 2, and a tab opens the room, syncs, and writes the
/// rows 3 and 4; the page keeps it until it reloads.
#[wasm_bindgen]
pub async fn accept_write(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "accept_write", write(&run)).await
}

async fn write(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, RELOADED).await?;
    let native = native_name(run, RELOADED);
    native_open(&native, &room_id).await?;
    native_write(&native, &named(1, 2), false).await?;
    let tab = Sdk::start(true, true)?;
    opened(&tab, config(run, RELOADED, "/", false)).await?;
    tab.ok(on_room(&room_id, RoomCall::Open)).await?;
    tab.ok(on_room(&room_id, RoomCall::Sync)).await?;
    for id in [3, 4] {
        tab.ok(on_users(&room_id, TableCall::Insert(user(id).into())))
            .await?;
    }
    tab.ok(on_room(&room_id, RoomCall::Sync)).await?;
    expect(&tab, &room_id, &named(1, 4), 4, true).await?;
    UNTIL_RELOAD.with(|kept| kept.borrow_mut().replace(tab));
    Ok(())
}

/// Once the page reloaded, with the network cut, the native client writes the rows 5 and 6, and
/// another Worker opens the room from its metadata: not registered, at the head before, with the
/// same rows. Once the network is back, it catches up with the rows of the native client, which
/// has those of the tab.
#[wasm_bindgen]
pub async fn accept_offline(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "accept_offline", after_reload(&run)).await
}

async fn after_reload(run: &str) -> Result<(), JsError> {
    let room_id = created(run, RELOADED)?;
    let native = native_name(run, RELOADED);
    let tab = offline(async {
        native_write(&native, &named(5, 6), false).await?;
        let tab = Sdk::start(true, true)?;
        opened(&tab, config(run, RELOADED, "/", false)).await?;
        tab.ok(on_room(&room_id, RoomCall::Open)).await?;
        expect(&tab, &room_id, &named(1, 4), 4, false).await?;
        Ok(tab)
    })
    .await?;
    tab.ok(on_room(&room_id, RoomCall::Sync)).await?;
    expect(&tab, &room_id, &named(1, 6), 6, true).await?;
    let (head, rows) = native_rows(&native, 6).await?;
    check(head == 6 && rows == named(1, 6), || {
        format!("the native client has {rows:?} at {head}")
    })?;
    tab.ok(Request::Shutdown).await?;
    native_close(&native).await?;
    tab.no_strays()
}

/// The scenario of the Worker terminated in the middle of a batch.
const CUT: &str = "accept-cut";

/// The native client writes [`CUT_ROWS`] rows. A tab opens the room through a via that records
/// the sequences of each batch that the server serves, and syncs, and the page terminates its
/// Worker: in turns, as soon as the server served the second batch, which the replica receives and
/// applies, and as soon as the head of the replica, as its status says, moved past the first one.
/// Another Worker opens the room without network: its head is at least the end of the first batch
/// (the client asks for a batch once it applied the one before), and the end of a batch that the
/// server served, and the rows are the prefix of the log up to it. Until a Worker was terminated
/// both ways, one in the middle of a batch (a batch served and not kept), within
/// [`CUT_ATTEMPTS`]. Once the network is back, the last one catches up.
#[wasm_bindgen]
pub async fn accept_cut(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "accept_cut", cut(&run)).await
}

async fn cut(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, CUT).await?;
    let native = native_name(run, CUT);
    native_open(&native, &room_id).await?;
    let started = now()?;
    native_write(&native, &named(1, CUT_ROWS), false).await?;
    let written = now()? - started;
    note(&format!(
        "accept_cut: the native client wrote {CUT_ROWS} rows in {written:.0} ms"
    ));
    let (mut cuts, mut moved, mut between) = (Vec::new(), false, false);
    for attempt in 1..=CUT_ATTEMPTS {
        let served = attempt % 2 == 1;
        let name = format!("{CUT}-{attempt}");
        let id = format!("{name}-{run}");
        let path = crate::fetch::via(&id, json!([])).await?;
        let tab = Sdk::start(true, true)?;
        opened(&tab, config(run, &name, &path, false)).await?;
        tab.ok(on_room(&room_id, RoomCall::Open)).await?;
        let syncing = tab.send(on_room(&room_id, RoomCall::Sync))?;
        let deadline = now()? + SYNC_WAIT_MS;
        let mut synced = None;
        loop {
            let ends = batch_ends(&id).await?;
            let cut = match (served, ends.first()) {
                (true, _) => ends.len() >= 2,
                (false, Some(first)) => status(&tab, &room_id).await?.head_seq.get() > *first,
                (false, None) => false,
            };
            if cut {
                break;
            }
            if synced.is_none() && tab.replied(syncing) {
                synced = Some(tab.reply(syncing).await?.2);
            }
            if matches!(synced, Some(Err(_))) || now()? >= deadline {
                let saw = requests(&id).await?;
                return Err(fail(format!(
                    "the sync of the Worker {attempt} did not get that far: the batches served \
                     ended at {ends:?}; the reply of the sync: {synced:?}; the requests of the \
                     via: {saw}"
                )));
            }
            sleep(POLL_MS).await?;
        }
        drop(tab);
        let (tab, head) = offline(async {
            let tab = Sdk::start(true, true)?;
            opened(&tab, config(run, &name, &path, false)).await?;
            tab.ok(on_room(&room_id, RoomCall::Open)).await?;
            let head = status(&tab, &room_id).await?.head_seq.get();
            let prefix = named(1, head as i64);
            expect(&tab, &room_id, &prefix, head, false).await?;
            Ok((tab, head))
        })
        .await?;
        let ends = batch_ends(&id).await?;
        check(head >= ends[0] && ends.contains(&head), || {
            format!(
                "the room opened again at {head}, and the batches that the server served ended at \
                 {ends:?}"
            )
        })?;
        cuts.push((served, head, ends.clone()));
        moved |= !served;
        between |= served && ends.iter().any(|end| *end > head);
        if (moved && between) || attempt == CUT_ATTEMPTS {
            check(moved && between, || {
                format!("no Worker was terminated in the middle of a batch: {cuts:?}")
            })?;
            caught_up(&tab, &room_id).await?;
            let all = CUT_ROWS as u64;
            expect(&tab, &room_id, &named(1, CUT_ROWS), all, true).await?;
            tab.ok(Request::Shutdown).await?;
            break;
        }
        tab.ok(Request::Shutdown).await?;
    }
    note(&format!(
        "accept_cut: the Workers terminated (whether once the server served the second batch, or \
         else once the head moved past the first; the head opened again; the ends of the batches \
         served): {cuts:?}"
    ));
    native_close(&native).await
}

/// Syncs the room of `tab` up to the head, which may take longer than the reply of a command
/// waits ([`WAIT_MS`](crate::worker::WAIT_MS)) with many rows in a slow browser: within
/// [`SYNC_WAIT_MS`].
async fn caught_up(tab: &Sdk, room_id: &RoomId) -> Result<(), JsError> {
    let syncing = tab.send(on_room(room_id, RoomCall::Sync))?;
    let deadline = now()? + SYNC_WAIT_MS;
    while !tab.replied(syncing) {
        check(now()? < deadline, || "the sync did not end".to_string())?;
        sleep(20).await?;
    }
    match tab.reply(syncing).await?.2 {
        Ok(_) => Ok(()),
        Err(err) => Err(fail(format!("the sync gave {err:?}"))),
    }
}

/// The requests that the via `id` saw: of each, its endpoint, its status, and the sequences of
/// its batch.
async fn requests(id: &str) -> Result<String, JsError> {
    let saw = seen(id).await?;
    let requests = saw["requests"].as_array().into_iter().flatten();
    let each = requests.map(|request| {
        let (endpoint, status) = (&request["endpoint"], &request["status"]);
        format!("{endpoint} {status} {}", request["batch"])
    });
    Ok(each.collect::<Vec<_>>().join(", "))
}

/// The last sequence of each batch that the via `id` saw the server serve.
async fn batch_ends(id: &str) -> Result<Vec<u64>, JsError> {
    let saw = seen(id).await?;
    let ends = of(&saw, "sync")
        .into_iter()
        .filter_map(|sync| sync["batch"][1].as_u64());
    Ok(ends.collect())
}

/// The scenario of the two tabs, the handover and the encrypted column.
const TABS: &str = "accept-tabs";

/// The encrypted value of the scenario, and the control in the clear, both of the run.
fn marked(run: &str) -> (String, String) {
    (
        sealed(&format!("accept {run}")),
        format!("{CLEAR} accept {run}"),
    )
}

/// In the second page: the native client writes the rows 1 and 2; the leader, over a via that
/// records the marks of each request, opens the room and syncs, and its page gives the key of the
/// room and writes an encrypted value and the control, and reads the value. This page keeps it.
#[wasm_bindgen]
pub async fn accept_lead(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "accept_lead", lead(&run)).await
}

async fn lead(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, TABS).await?;
    let native = native_name(run, TABS);
    native_open(&native, &room_id).await?;
    native_write(&native, &named(1, 2), false).await?;
    let path = marked_via(&format!("{TABS}-{run}")).await?;
    let leader = Sdk::start(true, true)?;
    opened(&leader, config(run, TABS, &path, false)).await?;
    leader.ok(on_room(&room_id, RoomCall::Open)).await?;
    leader.ok(on_room(&room_id, RoomCall::Sync)).await?;
    let the_key = new_key().await?;
    let given = leader.send_with(Request::Key(room_id.clone()), &the_key)?;
    check(leader.reply(given).await?.2 == Ok(Answer::Done), || {
        "the key was refused".to_string()
    })?;
    let (secret, control) = rows_of(run);
    for written in [&secret, &control] {
        let insert = Request::Table(secrets(&room_id), TableCall::Insert(written.clone().into()));
        leader.ok(insert).await?;
    }
    let read = leader.ok(get_secret(&room_id)).await?;
    check(
        matches!(&read, Answer::Row(Some(got)) if same(got, &secret)),
        || format!("the leader reads {read:?}"),
    )?;
    keep("accept-leader", leader, 0);
    Ok(())
}

/// The encrypted row and the control of the run.
fn rows_of(run: &str) -> (Row, Row) {
    let (sealed, clear) = marked(run);
    let secret = row(1, "a secret", &[("text", Value::from(sealed.as_str()))]);
    (secret, row(4, &clear, &[]))
}

fn get_secret(room_id: &RoomId) -> Request {
    Request::Table(secrets(room_id), TableCall::Get(key(1).into()))
}

/// In the first page: two tabs follow the leader of the second page. Through it, without a call to
/// the OPFS, they read the rows of the native client, one writes the row 3, and the other reads
/// the encrypted value in the clear: the plaintext goes only through the channel of that tab, and
/// never through the one of the directory or of the other tab. This page keeps them.
#[wasm_bindgen]
pub async fn accept_follow(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "accept_follow", follow(&run)).await
}

async fn follow(run: &str) -> Result<(), JsError> {
    let room_id = created(run, TABS)?;
    let path = format!("/harness/via/{TABS}-{run}");
    let directory = Listener::new(&lock_name(run, TABS))?;
    let mut tabs: Vec<([u8; 16], Sdk, Listener)> = Vec::new();
    for first in [SECOND, THIRD] {
        let tab = Sdk::start(true, true)?.ids_from(first);
        let opening = tab.send(crate::worker::open(config(run, TABS, &path, true)))?;
        let known: Vec<[u8; 16]> = tabs.iter().map(|(id, ..)| *id).collect();
        let (asking, _) = directory.asked(&known).await?;
        let channel = Listener::new(&tab_name(&asking))?;
        let (_, _, followed) = tab.reply(opening).await?;
        check(matches!(followed, Ok(Answer::ClientId(_))), || {
            format!("the open of a follower gave {followed:?}")
        })?;
        tab.ok(on_room(&room_id, RoomCall::Open)).await?;
        tabs.push((asking, tab, channel));
    }
    queued(&lock_name(run, TABS), 2).await?;
    let (asker, other) = (&tabs[0].1, &tabs[1].1);
    for tab in [asker, other] {
        let rows = scanned(tab, &room_id).await?;
        check(rows == named(1, 2), || format!("a follower scans {rows:?}"))?;
    }
    other
        .ok(on_users(&room_id, TableCall::Insert(user(3).into())))
        .await?;
    let (secret, _) = rows_of(run);
    let read = asker.ok(get_secret(&room_id)).await?;
    check(
        matches!(&read, Answer::Row(Some(got)) if same(got, &secret)),
        || format!("the follower that asked reads {read:?}"),
    )?;
    for (_, tab, _) in &tabs {
        let touched = tab.touched().await?;
        check(touched.values().all(|calls| *calls == 0), || {
            format!("a follower called the OPFS: {touched:?}")
        })?;
    }
    let through = [&directory, &tabs[0].2, &tabs[1].2].map(|channel| channel.holds(SEALED));
    check(through == [false, true, false], || {
        format!(
            "the plaintext went through the channels of the directory, of the tab that asked and \
             of the other one as {through:?}"
        )
    })?;
    for (name, (_, tab, _)) in ["accept-asker", "accept-other"].into_iter().zip(tabs) {
        keep(name, tab, 0);
    }
    Ok(())
}

/// In the first page, once the second page closed with the leader: the tab that asked first
/// leads, and opens the replica that the leader left, which, without network, has what the leader
/// applied, and not the key that its page gave. With the network, the tabs catch up with what the
/// native client wrote meanwhile, and the native client with what they write. The plaintext of the
/// encrypted value was not in any request, nor in any file of the server or of the replica, which
/// hold the control.
#[wasm_bindgen]
pub async fn accept_led(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "accept_led", led(&run)).await
}

async fn led(run: &str) -> Result<(), JsError> {
    let room_id = created(run, TABS)?;
    let native = native_name(run, TABS);
    let lock = lock_name(run, TABS);
    let (asker, _) = kept("accept-asker")?;
    let (other, _) = kept("accept-other")?;
    queued(&lock, 1).await?;
    offline(async {
        let rows = scanned(&asker, &room_id).await?;
        check(rows == named(1, 3), || {
            format!("the new leader scans {rows:?} offline")
        })?;
        let read = asker.call(get_secret(&room_id)).await?;
        check(matches!(read, Err(ClientError::Decryption(_))), || {
            format!("without the key of the page of the leader, the encrypted row reads {read:?}")
        })
    })
    .await?;
    let opfs = [asker.touched().await?, other.touched().await?]
        .map(|touched| touched.values().sum::<u64>() > 0);
    check(opfs == [true, false], || {
        format!("the tab that asked and the other one called the OPFS as {opfs:?}")
    })?;
    native_write(&native, &[(5, "user 5".to_string())], false).await?;
    // The room opened without network: in `Manual`, a write is `Offline` until a sync registers.
    asker.ok(on_room(&room_id, RoomCall::Sync)).await?;
    other
        .ok(on_users(&room_id, TableCall::Insert(user(6).into())))
        .await?;
    asker.ok(on_room(&room_id, RoomCall::Sync)).await?;
    let mut all = named(1, 3);
    all.extend([(5, "user 5".to_string()), (6, "user 6".to_string())]);
    // The rows of `users`, the encrypted row and the control.
    expect(&asker, &room_id, &all, 7, true).await?;
    let (head, rows) = native_rows(&native, 7).await?;
    check(head == 7 && rows == all, || {
        format!("the native client has {rows:?} at {head}")
    })?;
    other.ok(Request::Shutdown).await?;
    asker.ok(Request::Shutdown).await?;
    until("no tab holds the directory", || async {
        Ok(locks(&lock).await? == (0, 0))
    })
    .await?;
    native_close(&native).await?;
    other.no_strays()?;
    asker.no_strays()?;
    sealed_nowhere(run).await
}

/// Fails unless the plaintext of the run is in no request of the via, no file of the server and
/// no file of the replica, and the control is in each.
async fn sealed_nowhere(run: &str) -> Result<(), JsError> {
    let (sealed, clear) = marked(run);
    let saw = seen(&format!("{TABS}-{run}")).await?;
    none_sealed(&saw)?;
    let carried = saw["requests"].as_array().into_iter().flatten();
    let carried = carried.filter(|request| marks(request).contains(&CLEAR));
    let disk = json!({ "marks": [&sealed, &clear] });
    let disk: Json = serde_json::from_str(&harness("/harness/disk", disk, 200).await?)
        .map_err(|err| fail(err.to_string()))?;
    let files = opfs_marks(Path::new(&directory(run, TABS)), &[&sealed, &clear]).await?;
    let found = [
        carried.count(),
        disk["marks"][&clear].as_u64().unwrap_or_default() as usize,
        files[1],
        disk["marks"][&sealed].as_u64().unwrap_or(1) as usize + files[0],
    ];
    check(
        found[..3].iter().all(|count| *count > 0) && found[3] == 0,
        || {
            format!(
                "the control went in {} requests, and is in {} files of the server and {} of the \
             replica; the plaintext is in {} files: {disk}",
                found[0], found[1], found[2], found[3]
            )
        },
    )
}

/// In how many files of the directory `dir` of the OPFS each of `marks` is.
async fn opfs_marks(dir: &Path, marks: &[&str]) -> Result<Vec<usize>, JsError> {
    let mut found = vec![0; marks.len()];
    for path in OpfsFiles.list(dir, "").await.map_err(layer("list"))? {
        let file = OpfsFiles
            .open_read(&path)
            .await
            .map_err(layer("open_read"))?;
        let size = file.size().await.map_err(layer("size"))?;
        let bytes = file
            .read_at(0, size as usize)
            .await
            .map_err(layer("read_at"))?;
        for (mark, count) in marks.iter().zip(&mut found) {
            let mark = mark.as_bytes();
            *count += usize::from(bytes.windows(mark.len()).any(|window| window == mark));
        }
    }
    Ok(found)
}
