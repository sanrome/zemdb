use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// A platform that opens no client: the turns, the tabs of the rooms, the marks and the cuts do
/// not need one.
struct Closed;

#[async_trait]
impl Platform for Closed {
    async fn open(
        &self,
        _: DispatchConfig,
        _: PageTokens,
        _: Cut,
        _: Granted,
    ) -> Result<ZemdbClient, ClientError> {
        Err(ClientError::Config("No client".to_string()))
    }
}

fn dispatcher() -> Dispatcher {
    Dispatcher::new(Closed, |_| {})
}

fn room(id: &str) -> RoomId {
    RoomId::new(id).unwrap()
}

#[tokio::test]
async fn a_room_keeps_its_turn_only_while_a_call_of_it_is_in_flight() {
    let dispatcher = dispatcher();
    let shared = &dispatcher.shared;
    // The next turn of a room waits for the one in flight, and a turn of another room does not.
    let first = shared.turn(&room("room-a")).await;
    let mut second = Box::pin(shared.turn(&room("room-a")));
    let other = shared.turn(&room("room-b")).await;
    assert!(futures::poll!(&mut second).is_pending());
    assert_eq!(shared.state().turns.len(), 2);
    drop(first);
    let second = second.await;
    // Once the turns of a room all ended, the next turn of any room takes the room out.
    drop((second, other));
    let last = shared.turn(&room("room-c")).await;
    let rooms = Vec::from_iter(shared.state().turns.keys().cloned());
    assert_eq!(rooms, [room("room-c")]);
    // Many rooms whose turns ended, one after another, leave one entry.
    drop(last);
    for index in 0..100 {
        drop(shared.turn(&room(&format!("room-{index}"))).await);
    }
    assert_eq!(shared.state().turns.len(), 1);
}

#[tokio::test]
async fn a_call_dropped_while_it_waits_for_its_turn_does_not_let_the_next_one_go_before_it() {
    let dispatcher = dispatcher();
    let shared = &dispatcher.shared;
    let (a, b) = (room("room-a"), room("room-b"));
    // Dropped before it came, polled or not, the next one still waits for the one before it.
    let first = shared.turn(&a).await;
    let mut second = Box::pin(shared.turn(&a));
    assert!(futures::poll!(&mut second).is_pending());
    let third = shared.turn(&a);
    let mut fourth = Box::pin(shared.turn(&a));
    drop((second, third));
    assert!(futures::poll!(&mut fourth).is_pending());
    drop(first);
    drop(fourth.await);
    // The last one dropped while it waits leaves the room with the turn before it, also once
    // a turn of another room takes the rooms whose turns ended out.
    let first = shared.turn(&a).await;
    drop(shared.turn(&a));
    drop(shared.turn(&b).await);
    let mut next = Box::pin(shared.turn(&a));
    assert!(futures::poll!(&mut next).is_pending());
    drop(first);
    drop(next.await);
    drop(shared.turn(&b).await);
    assert_eq!(Vec::from_iter(shared.state().turns.keys()), [&b]);
}

#[test]
fn a_room_leaves_the_tabs_of_the_rooms_once_no_tab_holds_it() {
    let dispatcher = dispatcher();
    let mut state = dispatcher.shared.state();
    let a = room("room-a");
    state.rooms.insert(a.clone(), HashSet::from([1, 2]));
    assert!(matches!(state.release(&a, 1), Release::Shared));
    assert!(matches!(state.release(&a, 3), Release::NotHeld));
    assert_eq!(state.rooms[&a], HashSet::from([2]));
    assert!(matches!(state.release(&a, 2), Release::Last));
    assert!(state.rooms.is_empty());
    assert!(matches!(state.release(&a, 2), Release::NotHeld));
}

#[tokio::test]
async fn the_marks_of_an_open_and_of_a_tab_that_left_are_undone_once_dropped() {
    let dispatcher = dispatcher();
    let shared = &dispatcher.shared;
    let opening = shared.opening(&room("room-a"), 4);
    assert_eq!(shared.state().opening[&room("room-a")], 4);
    drop(opening);
    assert!(shared.state().opening.is_empty());
    // A tab is marked once per notice in flight: the first undone leaves the other.
    let first = shared.leaving(&mut shared.state(), 4);
    let second = shared.leaving(&mut shared.state(), 4);
    let other = shared.leaving(&mut shared.state(), 5);
    assert_eq!(shared.state().leaving, [4, 4, 5]);
    drop(first);
    assert_eq!(shared.state().leaving, [5, 4]);
    drop((second, other));
    assert!(shared.state().leaving.is_empty());
    // Also on a panic; and once a tab no longer leaves, it is forgotten: its cut, the modes it
    // asked for and its last command.
    {
        let mut state = shared.state();
        state.cut_tabs.insert(5);
        state.recent.insert(5, 1);
        let modes = state.modes.entry(room("room-b")).or_default();
        modes.insert(5, Freshness::Live);
    }
    let shared_too = Arc::clone(shared);
    let panicked = tokio::spawn(async move {
        let _opening = shared_too.opening(&room("room-b"), 5);
        let _leaving = shared_too.leaving(&mut shared_too.state(), 5);
        panic!("The notice panics");
    });
    assert!(panicked.await.unwrap_err().is_panic());
    let state = shared.state();
    assert!(state.opening.is_empty() && state.leaving.is_empty());
    assert!(state.cut_tabs.is_empty() && state.modes.is_empty() && state.recent.is_empty());
}

/// The replies of a dispatcher, as their tabs and their ids, in order.
type Replies = Arc<Mutex<Vec<(u64, u64)>>>;

/// A dispatcher whose replies go to what it gives besides.
fn replying() -> (Dispatcher, Replies) {
    let replies = Arc::new(Mutex::new(Vec::new()));
    let published = Arc::clone(&replies);
    let dispatcher = Dispatcher::new(Closed, move |message| {
        if let Message::Reply(reply) = message {
            published.lock().unwrap().push((reply.tab, reply.id));
        }
    });
    (dispatcher, replies)
}

/// The calls of a test: how many began, and how many were dropped.
#[derive(Default)]
struct Probe {
    began: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
}

/// Counts its drop.
struct Dropped(Arc<AtomicUsize>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Probe {
    /// A call, which ends once what it gives besides is sent or dropped.
    fn call(
        &self,
    ) -> (
        impl Future<Output = Outcome> + Send + 'static,
        oneshot::Sender<()>,
    ) {
        let (go, gone) = oneshot::channel();
        let (began, dropped) = (Arc::clone(&self.began), Dropped(Arc::clone(&self.dropped)));
        let call = async move {
            let _dropped = dropped;
            began.fetch_add(1, Ordering::SeqCst);
            let _ = gone.await;
            Ok(Answer::Done)
        };
        (call, go)
    }

    fn began(&self) -> usize {
        self.began.load(Ordering::SeqCst)
    }

    fn dropped(&self) -> usize {
        self.dropped.load(Ordering::SeqCst)
    }
}

/// Waits until `check` holds, within a few seconds.
async fn until(check: impl Fn() -> bool) {
    let wait = async {
        while !check() {
            tokio::task::yield_now().await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(5), wait).await;
    waited.expect("It did not come");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_of_a_tab_cuts_what_did_not_begin_and_its_reads_and_waits_for_what_began() {
    let (dispatcher, replies) = replying();
    let shared = &dispatcher.shared;
    let a = room("room-a");
    let (began, waits, read, close, other): (Probe, Probe, Probe, Probe, Probe) =
        Default::default();
    // Tab 1: an open of the room that began, another one that waits for its turn, and a read;
    // tab 2: a close of the room that waits for its turn after them, and a read.
    let (call, go_began) = began.call();
    shared.in_turn(1, 10, &a, call);
    let (call, _go_waits) = waits.call();
    shared.in_turn(1, 11, &a, call);
    let (call, go_close) = close.call();
    shared.in_turn(2, 20, &a, call);
    let (call, _go_read) = read.call();
    shared.spawn_call(1, 12, |_| call);
    let (call, go_other) = other.call();
    shared.spawn_call(2, 21, |_| call);
    until(|| began.began() == 1 && read.began() == 1 && other.began() == 1).await;
    let mut cut = Box::pin(dispatcher.cut(1));
    // The read and the open that waits are cut, and the cut waits for the open that began.
    until(|| read.dropped() == 1 && waits.dropped() == 1).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(futures::poll!(&mut cut).is_pending());
    assert_eq!(close.began(), 0);
    go_began.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), cut)
        .await
        .unwrap();
    assert_eq!(*replies.lock().unwrap(), [(1, 10)]);
    // The close of tab 2 begins once the open that began ended, not before, and it and the read
    // of tab 2 reply.
    until(|| close.began() == 1).await;
    go_close.send(()).unwrap();
    go_other.send(()).unwrap();
    until(|| replies.lock().unwrap().len() == 3).await;
    assert_eq!(waits.began(), 0);
    // A command of the cut tab, but its `Left`, does not run, nor reply.
    let (call, _go) = read.call();
    shared.spawn_call(1, 13, |_| call);
    let request = Request::ClientId;
    dispatcher.dispatch(Command {
        tab: 1,
        id: 14,
        request,
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!((read.began(), read.dropped()), (1, 2));
    assert_eq!(replies.lock().unwrap().len(), 3);
    until(|| shared.state().calls.is_empty()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_of_the_other_tabs_cuts_also_what_began_and_not_the_tab_of_the_open() {
    let (dispatcher, replies) = replying();
    let shared = &dispatcher.shared;
    shared.state().leader = Some(7);
    let (began, read, own): (Probe, Probe, Probe) = Default::default();
    let (call, _go_began) = began.call();
    shared.in_turn(1, 10, &room("room-a"), call);
    let (call, _go_read) = read.call();
    shared.spawn_call(2, 20, |_| call);
    let (call, go_own) = own.call();
    shared.in_turn(7, 70, &room("room-b"), call);
    until(|| began.began() == 1 && read.began() == 1 && own.began() == 1).await;
    let cut = dispatcher.cut_others();
    tokio::time::timeout(Duration::from_secs(5), cut)
        .await
        .unwrap();
    assert_eq!((began.dropped(), read.dropped(), own.dropped()), (1, 1, 0));
    go_own.send(()).unwrap();
    until(|| !replies.lock().unwrap().is_empty()).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(*replies.lock().unwrap(), [(7, 70)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_of_a_tab_does_not_wait_for_what_began_of_another_tab_cut_before() {
    let dispatcher = dispatcher();
    let began = Probe::default();
    let (call, go) = began.call();
    dispatcher.shared.in_turn(1, 10, &room("room-a"), call);
    until(|| began.began() == 1).await;
    let mut first = Box::pin(dispatcher.cut(1));
    assert!(futures::poll!(&mut first).is_pending());
    let second = tokio::time::timeout(Duration::from_secs(5), dispatcher.cut(2));
    second.await.expect("The cut waited for another tab");
    assert!(futures::poll!(&mut first).is_pending());
    go.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), first)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_cut_once_its_turn_came_and_before_it_began_does_not_begin() {
    let dispatcher = dispatcher();
    let shared = &dispatcher.shared;
    let a = room("room-a");
    let first = shared.turn(&a).await;
    let second = Probe::default();
    let (call, _go) = second.call();
    shared.in_turn(2, 20, &a, call);
    // The turn of the call comes while the state is locked, from out of the tasks, so that a task
    // takes it meanwhile, and the cut comes under that lock: once the lock is let go, the call
    // sees its cut, and does not begin.
    let cut = {
        let mut state = shared.state();
        drop(first);
        std::thread::sleep(Duration::from_millis(100));
        state.cut_tabs.insert(2);
        state.cut(Some(2))
    };
    tokio::time::timeout(Duration::from_secs(5), cut)
        .await
        .unwrap();
    assert_eq!((second.began(), second.dropped()), (0, 1));
}

#[test]
fn a_watch_of_a_tab_cut_once_it_was_dispatched_gets_no_reply_and_no_subscription() {
    let (dispatcher, replies) = replying();
    let shared = &dispatcher.shared;
    // The tab is cut once its watch was dispatched, and before the watch starts.
    shared.state().cut_tabs.insert(1);
    let table = Table {
        room_id: room("room-a"),
        name: "notes".to_string(),
    };
    subscription::start(shared, 1, 10, table, Watch::Rows(crate::Scan::new().into()));
    assert!(replies.lock().unwrap().is_empty());
    assert!(shared.state().subscriptions.is_empty());
}

/// What a call sees once it is dropped: whether its command is still in the dispatcher, and
/// whether its end was told.
struct Sees {
    shared: Arc<Shared>,
    key: u64,
    seen: Arc<Mutex<Option<(bool, bool)>>>,
}

impl Drop for Sees {
    fn drop(&mut self) {
        let state = self.shared.state();
        let call = state.calls.get(&self.key);
        let told = call.is_some_and(|call| call.ended.clone().now_or_never().is_some());
        *self.seen.lock().unwrap() = Some((call.is_some(), told));
    }
}

#[tokio::test]
async fn a_command_cut_leaves_the_dispatcher_once_its_call_was_dropped_and_then_tells_its_end() {
    let dispatcher = dispatcher();
    let shared = &dispatcher.shared;
    let seen = Arc::new(Mutex::new(None));
    let (it, seen_by) = (Arc::clone(shared), Arc::clone(&seen));
    shared.spawn_call(1, 10, move |key| {
        let sees = Sees {
            shared: it,
            key,
            seen: seen_by,
        };
        async move {
            let _sees = sees;
            std::future::pending::<Outcome>().await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), dispatcher.cut(1))
        .await
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), Some((true, false)));
    assert!(shared.state().calls.is_empty());
}
