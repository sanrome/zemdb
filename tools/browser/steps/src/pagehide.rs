//! The page of the leader that goes away, in the suites `pagehide_lead` and `pagehide_follow`,
//! which the runner runs at once in two pages of one context, with the same run id (by hand: two
//! tabs of one window). The page of `pagehide_lead` terminates its Worker on its `pagehide` event,
//! with the Workers of the SDK that it started, as a page of the SDK terminates the Worker of the
//! SDK, and goes to another page and comes back (the action `away` of the page; the runner brings
//! it back once the follower said that it leads). The steps of the two pages wait for each other
//! at barriers of the test server.
//!
//! The leader writes and applies, and goes with its page; the follower in the other page, the
//! first in the queue of the directory, leads while that page is away, with what the leader
//! applied, without network; and the page that came back starts another Worker, which follows
//! the new leader.

use crate::accept::{
    barrier, expect, named, native_close, native_name, native_open, native_write, offline, scanned,
    LIMIT_MS,
};
use crate::client::note;
use crate::files::check;
use crate::handover::{created, keep, kept, queued, queued_within};
use crate::js::within;
use crate::leader::{opened, SECOND, THIRD};
use crate::worker::{config, create_room, lock_name, on_room, on_users, user, Sdk};
use wasm_bindgen::prelude::*;
use zemdb_client::dispatch::{Request, RoomCall, TableCall};

/// The scenario.
const NAME: &str = "pagehide";

/// How long a page waits for the other one at a barrier, in milliseconds: by hand, the time to
/// open the other tab, or to come back to the page that went away.
const BARRIER_MS: u32 = 45_000;

/// How long the follower waits to lead once the page of the leader asks to go away, in
/// milliseconds: by hand, the time to go to another page in its tab, which that page asks for.
/// The runner waits longer at `away.html` for the note that says that the tab leads
/// (`LED_WAIT_MS` of `run.mjs`).
const LEAD_WAIT_MS: i32 = 15_000;

fn at(run: &str, barrier: &str) -> String {
    format!("{run}/{NAME}/{barrier}")
}

/// In the page that goes away: the native client writes the rows 1 and 2, and the leader opens
/// the room, syncs and writes the row 3, which it applies; once the other page follows it, this
/// page keeps it until it goes away.
#[wasm_bindgen]
pub async fn pagehide_lead(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "pagehide_lead", lead(&run)).await
}

async fn lead(run: &str) -> Result<(), JsError> {
    let room_id = create_room(run, NAME).await?;
    let native = native_name(run, NAME);
    native_open(&native, &room_id).await?;
    native_write(&native, &named(1, 2), false).await?;
    let leader = Sdk::start(true, true)?;
    opened(&leader, config(run, NAME, "/", false)).await?;
    leader.ok(on_room(&room_id, RoomCall::Open)).await?;
    leader
        .ok(on_users(&room_id, TableCall::Insert(user(3).into())))
        .await?;
    leader.ok(on_room(&room_id, RoomCall::Sync)).await?;
    expect(&leader, &room_id, &named(1, 3), 3, true).await?;
    barrier(&at(run, "led"), 2, BARRIER_MS).await?;
    barrier(&at(run, "following"), 2, BARRIER_MS).await?;
    keep("pagehide-leader", leader, 0);
    Ok(())
}

/// In the other page: a tab follows the leader, reads its rows without a call to the OPFS, and
/// waits in the queue of the directory. This page keeps it.
#[wasm_bindgen]
pub async fn pagehide_follow(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "pagehide_follow", follow(&run)).await
}

async fn follow(run: &str) -> Result<(), JsError> {
    barrier(&at(run, "led"), 2, BARRIER_MS).await?;
    let room_id = created(run, NAME)?;
    let follower = Sdk::start(true, true)?.ids_from(SECOND);
    opened(&follower, config(run, NAME, "/", true)).await?;
    queued(&lock_name(run, NAME), 1).await?;
    follower.ok(on_room(&room_id, RoomCall::Open)).await?;
    let rows = scanned(&follower, &room_id).await?;
    let touched = follower.touched().await?;
    check(
        rows == named(1, 3) && touched.values().all(|calls| *calls == 0),
        || format!("the follower scans {rows:?}, and called the OPFS {touched:?}"),
    )?;
    barrier(&at(run, "following"), 2, BARRIER_MS).await?;
    keep("pagehide-follower", follower, 0);
    Ok(())
}

/// In the other page, once the page of the leader went away: the follower leads, within
/// [`LEAD_WAIT_MS`], which it says (the runner waits for it before it takes the page that went
/// away back, and the page shows it, for a person), and its replica, without network, has what
/// the leader applied; with the network, it writes the row 4. Once the page that went away came
/// back and read through it, it shuts down. The step has [`LIMIT_MS`] after its wait to lead.
#[wasm_bindgen]
pub async fn pagehide_led(run: String) -> Result<(), JsError> {
    within(LEAD_WAIT_MS + LIMIT_MS, "pagehide_led", led(&run)).await
}

async fn led(run: &str) -> Result<(), JsError> {
    let room_id = created(run, NAME)?;
    let (tab, _) = kept("pagehide-follower")?;
    queued_within(&lock_name(run, NAME), 0, f64::from(LEAD_WAIT_MS)).await?;
    note("pagehide_led: the tab of the follower leads");
    offline(async { expect(&tab, &room_id, &named(1, 3), 3, false).await }).await?;
    tab.ok(on_room(&room_id, RoomCall::Sync)).await?;
    tab.ok(on_users(&room_id, TableCall::Insert(user(4).into())))
        .await?;
    let touched = tab.touched().await?;
    check(touched.values().sum::<u64>() > 0, || {
        "the tab that leads did not call the OPFS".to_string()
    })?;
    barrier(&at(run, "took over"), 2, BARRIER_MS).await?;
    barrier(&at(run, "read"), 2, BARRIER_MS).await?;
    tab.ok(Request::Shutdown).await?;
    native_close(&native_name(run, NAME)).await?;
    tab.no_strays()
}

/// In the page that came back: another Worker of the SDK follows the tab that leads, and reads the
/// rows, also the row 4, which that tab wrote.
#[wasm_bindgen]
pub async fn pagehide_back(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "pagehide_back", back(&run)).await
}

async fn back(run: &str) -> Result<(), JsError> {
    barrier(&at(run, "took over"), 2, BARRIER_MS).await?;
    let room_id = created(run, NAME)?;
    let tab = Sdk::start(true, true)?.ids_from(THIRD);
    opened(&tab, config(run, NAME, "/", true)).await?;
    queued(&lock_name(run, NAME), 1).await?;
    tab.ok(on_room(&room_id, RoomCall::Open)).await?;
    let rows = scanned(&tab, &room_id).await?;
    check(rows == named(1, 4), || {
        format!("the tab of the page that came back scans {rows:?}")
    })?;
    tab.ok(Request::Shutdown).await?;
    barrier(&at(run, "read"), 2, BARRIER_MS).await?;
    tab.no_strays()
}
