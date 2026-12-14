//! The subscriptions of `watch` of a dispatcher: a task per subscription reads its stream and
//! publishes each value as a notice to its tab, and does not read the next one until the tab
//! confirms it, so that a subscription has at most one value in flight, and its stream keeps the
//! last one meanwhile. A subscription is of a room that its tab holds, and ends once the tab
//! closes the room.

use futures::future::{FutureExt, Shared as Ended};
use futures::stream::StreamExt;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{oneshot, Notify};
use zemdb_core::RoomId;

use super::page::{self, Read};
use super::{Answer, Notice, Outcome, Shared, State, Table, Watch};
use crate::rt::{self, BoxStream};
use crate::{ClientError, ZemdbClient};

/// A subscription in the dispatcher, until its task ended, also once an `Unwatch` or the notice
/// that its tab left cut it.
pub(super) struct Watcher {
    /// The room it reads.
    pub(super) room_id: RoomId,
    /// Confirms the value in flight, if any, until the task is cut.
    pub(super) confirm: Option<oneshot::Sender<()>>,
    /// Whether its task was cut.
    cut: bool,
    /// Ends the subscription as the end of its stream would, once its tab closed its room.
    close: Option<oneshot::Sender<()>>,
    /// Subscribes it again, once its value in flight, if any, is confirmed.
    pub(super) renew: Arc<Notify>,
    task: rt::Task<()>,
    /// What ends once its task ended, as many times as it is waited for.
    ended: Ended<oneshot::Receiver<()>>,
}

impl Watcher {
    /// Ends the subscription as the end of its stream does: once its value in flight, if any, is
    /// confirmed, its task reads nothing more and publishes its end.
    pub(super) fn close(&mut self) {
        if let Some(close) = self.close.take() {
            // A task that ended meanwhile does not take it.
            let _ = close.send(());
        }
    }

    /// Cuts the task of the subscription now, if it was not cut, and gives what ends once it
    /// ended: no notice of the subscription comes afterwards.
    pub(super) fn end(&mut self) -> impl Future<Output = ()> + Send + 'static {
        (self.cut, self.confirm) = (true, None);
        self.task.abort();
        let ended = self.ended.clone();
        async move {
            // It ends without a value, once the task dropped what it ran with.
            let _ = ended.await;
        }
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// What the task of a subscription runs with: once dropped, however the task ends (with its
/// stream, cut, or with a panic), the subscription leaves the dispatcher, then its stream is
/// dropped, and then its end is told to whoever waits for it.
pub(super) struct Running {
    shared: Arc<Shared>,
    subscription: u64,
    /// What it reads, with its values of the page resolved as it subscribed, and its stream.
    read: (Table, Read),
    values: BoxStream<'static, Outcome>,
    _ended: oneshot::Sender<()>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.shared.state().subscriptions.remove(&self.subscription);
    }
}

/// Subscribes `tab` to `watch` of `table`, with the command `id`, whose reply, with the id of the
/// subscription, comes before its first value. Its values of the page are resolved now against
/// the schema of the table, once, and the stream subscribes now, before its first read: a replica
/// that is not open is `RoomClosed`, and a table that is not of its schema or a value that its
/// column does not take, `InvalidOperation`, with no subscription.
/// A room that the tab does not hold, or whose `Left` is in flight, is `RoomClosed`, with no
/// subscription: checked as the stream subscribes and the subscription enters the dispatcher, all
/// under the lock under which a close or the `Left` of the tab ends its subscriptions of the room
/// (the locks of the facade and of the core come after it). A tab cut meanwhile gets nothing.
pub(super) fn start(shared: &Arc<Shared>, tab: u64, id: u64, table: Table, watch: Watch) {
    let room_id = table.room_id.clone();
    let mut state = shared.state();
    if state.is_cut(tab) {
        return;
    }
    let client = state.client.clone();
    let client = client.filter(|_| !state.shut_down && state.holds(&room_id, tab));
    let not_held = || ClientError::RoomClosed(room_id.clone());
    let client = client.ok_or_else(not_held);
    let resolved = client.and_then(|client| {
        let handle = client.handle(room_id.clone()).table(&table.name)?;
        let columns = page::columns(&handle, page::watched(&watch))?;
        let read = (table, page::watch(&columns, watch)?);
        Ok((stream(&client, &read)?, read))
    });
    let (values, read) = match resolved {
        Ok(resolved) => resolved,
        Err(err) => {
            drop(state);
            return shared.reply(tab, id, Err(err));
        }
    };
    let subscription = state.next_id();
    let (watcher, start) = entered(shared, tab, read, subscription, values);
    state.subscriptions.insert(subscription, (tab, watcher));
    drop(state);
    shared.reply(tab, id, Ok(Answer::Subscription(subscription)));
    // A subscription ended meanwhile does not take it.
    let _ = start.send(());
}

/// The stream of `read` in `client`, which subscribes now, before its first read.
fn stream(
    client: &ZemdbClient,
    (table, read): &(Table, Read),
) -> Result<BoxStream<'static, Outcome>, ClientError> {
    let table = client.handle(table.room_id.clone()).table(&table.name)?;
    Ok(match read {
        Read::Row(key) => rt::boxed(table.watch(key).map(|row| row.map(Answer::Row))),
        Read::Rows(scan) => rt::boxed(table.watch_scan(scan).map(|rows| rows.map(Answer::Rows))),
    })
}

impl State {
    /// Whether `tab` holds `room_id`, and its notice that it left is not in flight.
    pub(super) fn holds(&self, room_id: &RoomId, tab: u64) -> bool {
        let tabs = self.rooms.get(room_id);
        tabs.is_some_and(|tabs| tabs.contains(&tab)) && !self.leaving.contains(&tab)
    }
}

/// The subscription `subscription` of `tab` to `values` of `read`, with its task, which starts
/// once what it gives besides is sent.
pub(super) fn entered(
    shared: &Arc<Shared>,
    tab: u64,
    read: (Table, Read),
    subscription: u64,
    values: BoxStream<'static, Outcome>,
) -> (Watcher, oneshot::Sender<()>) {
    let ((start, started), (ended, end)) = (oneshot::channel(), oneshot::channel());
    let (close, closed) = oneshot::channel();
    let (room_id, renew) = (read.0.room_id.clone(), Arc::new(Notify::new()));
    let running = Running {
        shared: Arc::clone(shared),
        subscription,
        read,
        values,
        _ended: ended,
    };
    let watcher = Watcher {
        room_id,
        confirm: None,
        cut: false,
        close: Some(close),
        renew: Arc::clone(&renew),
        task: rt::spawn(run(running, tab, (started, closed), renew)),
        ended: end.shared(),
    };
    (watcher, start)
}

/// Publishes to `tab`, once `started`, each value of its subscription, once the tab confirmed the
/// one before, and then the end of its stream, or of the subscription once `closed`. Once told to
/// `renew`, it reads from a new stream of what it reads, which starts with its value now, if the
/// client gives one: it takes it before it drops the old one, so that the facade counts one of
/// them for `live` throughout.
async fn run(
    mut running: Running,
    tab: u64,
    (started, closed): (oneshot::Receiver<()>, oneshot::Receiver<()>),
    renew: Arc<Notify>,
) {
    let subscription = running.subscription;
    if started.await.is_err() {
        return;
    }
    // Only a close ends it so: a watcher dropped cuts its task.
    let closed = closed.then(|closed| async move {
        if closed.is_err() {
            std::future::pending::<()>().await;
        }
    });
    let mut closed = std::pin::pin!(closed);
    loop {
        let value = tokio::select! {
            biased;
            () = &mut closed => None,
            () = renew.notified() => {
                let state = running.shared.state();
                let client = state.client.as_ref().filter(|_| !state.shut_down);
                let renewed = client.and_then(|client| stream(client, &running.read).ok());
                drop(state);
                if let Some(renewed) = renewed {
                    drop(std::mem::replace(&mut running.values, renewed));
                }
                continue;
            }
            value = running.values.next() => value,
        };
        let Some(value) = value else {
            break;
        };
        let (confirm, confirmed) = oneshot::channel();
        match running.shared.state().subscriptions.get_mut(&subscription) {
            Some((_, watcher)) if !watcher.cut => watcher.confirm = Some(confirm),
            _ => return,
        }
        running.shared.notice(Notice::Value {
            tab,
            subscription,
            value,
        });
        // The stream keeps the last value meanwhile.
        if confirmed.await.is_err() {
            return;
        }
    }
    running.shared.notice(Notice::Ended { tab, subscription });
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "tests/subscription.rs"]
mod tests;
