//! The convergence of two browsers and a native client, in the suite `converge`, which the runner
//! runs in two contexts of the browser at once, each with an OPFS of its own, with the same run
//! id (by hand: the same URL in a window and in a private window). The steps of the two pages wait
//! for each other at barriers of the test server, which also give each page its part.
//!
//! In one room, each page and the native client of the server (`/harness/native/...`) write at
//! once, each its own rows and the rows that all of them write, one write at a time. Once all of
//! them wrote, each page syncs: its head is the number of writes, none twice, and its rows are
//! those of the native client at that head, with its own rows as it wrote them.

use crate::accept::{
    barrier, native_close, native_name, native_open, native_rows, native_write, scanned, Rows,
    LIMIT_MS,
};
use crate::fetch::fail;
use crate::files::check;
use crate::handover::created;
use crate::js::{now, within};
use crate::leader::{opened, status};
use crate::worker::{config, create_room, on_room, on_users, Sdk, WAIT_MS};
use wasm_bindgen::prelude::*;
use zemdb_client::dispatch::{Request, RoomCall, TableCall};
use zemdb_client::Row;
use zemdb_core::Value;

/// The scenario.
const NAME: &str = "converge";

/// The pages of the scenario.
const PAGES: usize = 2;

/// How long a page waits for the other one at the first barrier, in milliseconds: by hand, the
/// time to open the other window.
const MEET_MS: u32 = 45_000;

/// How long a page waits for the other one at the other barriers, in milliseconds.
const BARRIER_MS: u32 = 30_000;

/// The writes of each client, the pages and the native one.
const WRITES: i64 = 12;

/// The rows that every client writes: `1..=SHARED`.
const SHARED: i64 = 4;

fn at(run: &str, barrier: &str) -> String {
    format!("{run}/{NAME}/{barrier}")
}

/// The writes of the client `part` (0 and 1 the pages, 2 the native client): each third, one of
/// the rows that every client writes; the others, rows of its own.
fn writes(part: i64) -> Rows {
    let write = |i: i64| match i % 3 {
        0 => ((i / 3) % SHARED + 1, format!("client {part} write {i}")),
        _ => (100 * (part + 1) + i, format!("client {part} write {i}")),
    };
    (0..WRITES).map(write).collect()
}

/// Both pages came: the first one creates the room, and opens the native client.
#[wasm_bindgen]
pub async fn converge_meet(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "converge_meet", meet(&run)).await
}

async fn meet(run: &str) -> Result<(), JsError> {
    if barrier(&at(run, "meet"), PAGES, MEET_MS).await? == 0 {
        let room_id = create_room(run, NAME).await?;
        native_open(&native_name(run, NAME), &room_id).await?;
    }
    barrier(&at(run, "created"), PAGES, BARRIER_MS)
        .await
        .map(drop)
}

/// Each page opens the room, and once both did, the first one sets the native client writing in
/// the background, and each page writes; once all of them wrote, each page syncs until its head is
/// the number of writes, and has the rows of the native client at that head.
#[wasm_bindgen]
pub async fn converge(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "converge", converging(&run)).await
}

async fn converging(run: &str) -> Result<(), JsError> {
    let room_id = created(run, NAME)?;
    let native = native_name(run, NAME);
    let tab = Sdk::start(true, true)?;
    opened(&tab, config(run, NAME, "/", false)).await?;
    tab.ok(on_room(&room_id, RoomCall::Open)).await?;
    tab.ok(on_room(&room_id, RoomCall::Sync)).await?;
    let part = barrier(&at(run, "open"), PAGES, BARRIER_MS).await?;
    if part == 0 {
        native_write(&native, &writes(2), true).await?;
    }
    let mine = writes(part as i64);
    for (id, name) in &mine {
        let row = Row::new()
            .with("id", Value::Int(*id))
            .with("name", Value::from(name.as_str()));
        tab.ok(on_users(&room_id, TableCall::Insert(row.into())))
            .await?;
    }
    barrier(&at(run, "written"), PAGES, BARRIER_MS).await?;
    let all = 3 * WRITES as u64;
    let deadline = now()? + WAIT_MS;
    let head = loop {
        tab.ok(on_room(&room_id, RoomCall::Sync)).await?;
        let head = status(&tab, &room_id).await?.head_seq.get();
        if head >= all {
            break head;
        }
        check(now()? < deadline, || {
            format!("the page reached the head {head}, not {all}")
        })?;
    };
    let rows = scanned(&tab, &room_id).await?;
    let (native_head, native_rows) = native_rows(&native, all).await?;
    check(head == all && native_head == all, || {
        format!(
            "{all} writes, and the page is at the head {head}, the native client at {native_head}"
        )
    })?;
    check(rows == native_rows, || {
        format!("the page has {rows:?}, and the native client {native_rows:?}")
    })?;
    let own = mine.iter().filter(|(id, _)| *id > SHARED);
    let lost: Vec<_> = own.filter(|row| !rows.contains(row)).collect();
    let shared = (1..=SHARED).all(|id| rows.iter().any(|(row, _)| *row == id));
    check(lost.is_empty() && shared, || {
        format!("the rows {lost:?} of the page are not as it wrote them, in {rows:?}")
    })?;
    barrier(&at(run, "compared"), PAGES, BARRIER_MS).await?;
    if part == 0 {
        native_close(&native).await?;
    }
    tab.ok(Request::Shutdown).await?;
    tab.no_strays()
        .map_err(|err| fail(format!("the page {part}: {err:?}")))
}
