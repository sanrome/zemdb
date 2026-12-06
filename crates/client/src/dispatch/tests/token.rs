use super::*;
use crate::dispatch::{
    Command, Cut, DispatchConfig, Dispatcher, Granted, Message, Platform, Request,
};
use crate::{ClientError, ZemdbClient};
use std::collections::HashSet;
use std::sync::Mutex;
use std::time::Duration;

/// A platform that opens no client: the requests of a token do not need one.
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

/// A dispatcher whose notices go to the vector it gives.
fn noticing() -> (Dispatcher, Arc<Mutex<Vec<Notice>>>) {
    let notices = Arc::new(Mutex::new(Vec::new()));
    let published = Arc::clone(&notices);
    let dispatcher = Dispatcher::new(Closed, move |message| {
        if let Message::Notice(notice) = message {
            published.lock().unwrap().push(notice);
        }
    });
    (dispatcher, notices)
}

fn room(id: &str) -> RoomId {
    RoomId::new(id).unwrap()
}

/// The command of `tab` that answers `request` with `token`.
fn answer(tab: u64, request: u64, token: Option<&str>) -> Command {
    let request = Request::Token(request, token.map(str::to_string));
    Command {
        tab,
        id: 0,
        request,
    }
}

/// What `asked` gives, which comes within a few seconds.
async fn soon<T>(asked: impl std::future::Future<Output = T>) -> T {
    let asked = tokio::time::timeout(Duration::from_secs(5), asked);
    asked.await.expect("The request of a token still waits")
}

/// The id of the last request of a token in `notices`.
fn last_request(notices: &Mutex<Vec<Notice>>) -> u64 {
    match notices.lock().unwrap().last() {
        Some(Notice::Token { request, .. }) => *request,
        notice => panic!("{notice:?}"),
    }
}

/// The tabs asked in `notices`, each with the id of its ask, in their order.
fn asked(notices: &Mutex<Vec<Notice>>) -> Vec<(u64, u64)> {
    let notices = notices.lock().unwrap();
    let asks = notices.iter().filter_map(|notice| match notice {
        Notice::Token { tab, request, .. } => Some((*tab, *request)),
        _ => None,
    });
    asks.collect()
}

#[test]
fn a_request_of_a_token_goes_to_the_tab_that_opens_the_room_then_to_that_of_the_open_and_then_by_their_last_commands(
) {
    let dispatcher = Dispatcher::new(Closed, |_| {});
    let mut state = dispatcher.shared.state();
    let (a, b) = (room("room-a"), room("room-b"));
    state
        .rooms
        .insert(a.clone(), HashSet::from([3, 2, 7, 4, 6]));
    // The tab whose last command came last first, and those without one last, the lowest first.
    state.recent.extend([(3, 5), (2, 9), (7, 1)]);
    assert_eq!(state.token_tab(&a, &[]), Some(2));
    assert_eq!(state.token_tab(&a, &[2]), Some(3));
    assert_eq!(state.token_tab(&a, &[2, 3]), Some(7));
    assert_eq!(state.token_tab(&a, &[2, 3, 7]), Some(4));
    assert_eq!(state.token_tab(&a, &[2, 3, 7, 4, 6]), None);
    // The tab of the open of the client before them, if it holds the room.
    state.leader = Some(8);
    assert_eq!(state.token_tab(&a, &[]), Some(2));
    state.leader = Some(7);
    assert_eq!(state.token_tab(&a, &[]), Some(7));
    assert_eq!(state.token_tab(&a, &[7]), Some(2));
    // And the tab whose open of the room runs in its turn before it, also one that does not hold
    // it.
    state.opening.insert(a.clone(), 9);
    assert_eq!(state.token_tab(&a, &[]), Some(9));
    assert_eq!(state.token_tab(&a, &[9]), Some(7));
    // A tab whose notice that it left is in flight gets none, nor one cut.
    state.leaving.extend([9, 2]);
    state.cut_tabs.insert(7);
    assert_eq!(state.token_tab(&a, &[]), Some(3));
    // Once the other tabs were cut, only that of the open of the client.
    state.cut_tabs.clear();
    state.others_cut = true;
    assert_eq!(state.token_tab(&a, &[]), Some(7));
    assert_eq!(state.token_tab(&a, &[7]), None);
    state.others_cut = false;
    // A room that no tab holds nor opens has no tab to ask.
    state.opening.insert(b.clone(), 5);
    assert_eq!(state.token_tab(&b, &[]), Some(5));
    state.opening.remove(&b);
    assert_eq!(state.token_tab(&b, &[]), None);
    // Nor any room once the dispatcher was dropped.
    state.leaving.clear();
    state.dropped = true;
    assert_eq!(state.token_tab(&a, &[]), None);
}

/// A provider of `dispatcher`, a client and a room that tabs 1, 2 and 3 hold, tab 1 the one whose
/// last command came last, and tab 3 the one whose came first.
fn three_tabs(dispatcher: &Dispatcher) -> (PageTokens, ClientId, RoomId) {
    let a = room("room-a");
    let mut state = dispatcher.shared.state();
    state.rooms.insert(a.clone(), HashSet::from([1, 2, 3]));
    state.recent.extend([(1, 3), (2, 2), (3, 1)]);
    drop(state);
    let tokens = PageTokens::new(&dispatcher.shared);
    (tokens, ClientId::new("ana#7").unwrap(), a)
}

/// Lets the tasks of the runtime run, with the clock paused.
async fn idle() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_tab_that_does_not_answer_within_5_s_leaves_the_request_to_the_next_one_too_and_the_first_answer_wins(
) {
    let (dispatcher, notices) = noticing();
    let (tokens, client_id, a) = three_tabs(&dispatcher);
    let asking = {
        let (tokens, client_id, a) = (tokens.clone(), client_id.clone(), a.clone());
        tokio::spawn(async move { tokens.token(&client_id, &a).await })
    };
    idle().await;
    assert_eq!(Vec::from_iter(asked(&notices).iter().map(|ask| ask.0)), [1]);
    tokio::time::sleep(Duration::from_millis(4999)).await;
    assert_eq!(asked(&notices).len(), 1);
    tokio::time::sleep(Duration::from_millis(2)).await;
    assert_eq!(
        Vec::from_iter(asked(&notices).iter().map(|ask| ask.0)),
        [1, 2]
    );
    // The first tab is not asked again, and may still answer: its answer wins, and that of the
    // second, later, changes nothing.
    let asks = asked(&notices);
    dispatcher.dispatch(answer(1, asks[0].1, Some("v1.first")));
    assert_eq!(soon(asking).await.unwrap(), Ok("v1.first".to_string()));
    dispatcher.dispatch(answer(2, asks[1].1, Some("v1.second")));
    assert!(dispatcher.shared.state().tokens.is_empty());

    // Every 5 s, one more, by their last commands (the second answered last), and an answer
    // without a token is final: the others change nothing.
    let sent = asked(&notices).len();
    let asking = {
        let (tokens, client_id, a) = (tokens.clone(), client_id.clone(), a.clone());
        tokio::spawn(async move { tokens.token(&client_id, &a).await })
    };
    tokio::time::sleep(Duration::from_millis(10_001)).await;
    let asks = Vec::from_iter(asked(&notices).into_iter().skip(sent));
    assert_eq!(Vec::from_iter(asks.iter().map(|ask| ask.0)), [2, 1, 3]);
    dispatcher.dispatch(answer(3, asks[2].1, None));
    assert!(soon(asking).await.unwrap().is_err());
    dispatcher.dispatch(answer(1, asks[1].1, Some("v1.first")));
    assert!(dispatcher.shared.state().tokens.is_empty());

    // With every tab asked, it waits for their answers, and asks no other.
    let sent = asked(&notices).len();
    let asking = {
        let (tokens, client_id, a) = (tokens.clone(), client_id.clone(), a.clone());
        tokio::spawn(async move { tokens.token(&client_id, &a).await })
    };
    tokio::time::sleep(Duration::from_secs(40)).await;
    let asks = Vec::from_iter(asked(&notices).into_iter().skip(sent));
    assert_eq!(Vec::from_iter(asks.iter().map(|ask| ask.0)), [1, 3, 2]);
    dispatcher.dispatch(answer(2, asks[2].1, Some("v1.second")));
    assert_eq!(soon(asking).await.unwrap(), Ok("v1.second".to_string()));
}

#[tokio::test(start_paused = true)]
async fn a_request_whose_tab_is_cut_goes_to_the_next_one_at_once_and_without_one_ends_without_a_token(
) {
    let (dispatcher, notices) = noticing();
    let (tokens, client_id, a) = three_tabs(&dispatcher);
    let asking = {
        let (tokens, client_id, a) = (tokens.clone(), client_id.clone(), a.clone());
        tokio::spawn(async move { tokens.token(&client_id, &a).await })
    };
    idle().await;
    // Cut, the tab asked counts as one that does not answer, and its answer changes nothing.
    let started = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(1), dispatcher.cut(1))
        .await
        .unwrap();
    idle().await;
    let asks = asked(&notices);
    assert_eq!(Vec::from_iter(asks.iter().map(|ask| ask.0)), [1, 2]);
    assert_eq!(started.elapsed(), Duration::ZERO);
    dispatcher.dispatch(answer(1, asks[0].1, Some("v1.cut")));
    dispatcher.dispatch(answer(2, asks[1].1, Some("v1.second")));
    assert_eq!(soon(asking).await.unwrap(), Ok("v1.second".to_string()));
    // A tab asked before, beyond its 5 s, that is cut asks no other one: the one asked last still
    // has its 5 s. Tab 4 holds the room too, and has no last command.
    let tabs = HashSet::from([1, 2, 3, 4]);
    dispatcher.shared.state().rooms.insert(a.clone(), tabs);
    let sent = asked(&notices).len();
    let asking = {
        let (tokens, client_id, a) = (tokens.clone(), client_id.clone(), a.clone());
        tokio::spawn(async move { tokens.token(&client_id, &a).await })
    };
    tokio::time::sleep(Duration::from_millis(5001)).await;
    let asks = Vec::from_iter(asked(&notices).into_iter().skip(sent));
    assert_eq!(Vec::from_iter(asks.iter().map(|ask| ask.0)), [2, 3]);
    tokio::time::timeout(Duration::from_secs(1), dispatcher.cut(2))
        .await
        .unwrap();
    idle().await;
    assert_eq!(asked(&notices).len(), sent + 2);
    // The one asked last cut, the next one is asked at once; and the last one cut, with no other,
    // ends it without a token, at once.
    tokio::time::timeout(Duration::from_secs(1), dispatcher.cut(3))
        .await
        .unwrap();
    idle().await;
    let asks = Vec::from_iter(asked(&notices).into_iter().skip(sent));
    assert_eq!(Vec::from_iter(asks.iter().map(|ask| ask.0)), [2, 3, 4]);
    tokio::time::timeout(Duration::from_secs(1), dispatcher.cut(4))
        .await
        .unwrap();
    assert!(soon(asking).await.unwrap().is_err());
    assert_eq!(asked(&notices).len(), sent + 3);
    assert!(dispatcher.shared.state().tokens.is_empty());
}

#[tokio::test]
async fn a_request_of_a_token_leaves_the_dispatcher_once_answered_or_once_its_caller_stops_waiting()
{
    let (dispatcher, notices) = noticing();
    let shared = Arc::clone(&dispatcher.shared);
    let tokens = PageTokens::new(&shared);
    let client_id = ClientId::new("ana#7").unwrap();
    let a = room("room-a");
    shared.state().rooms.insert(a.clone(), HashSet::from([1]));

    // Asked, the tab gets the request, which waits for its answer: an answer of another tab
    // changes nothing.
    let mut asking = Box::pin(tokens.token(&client_id, &a));
    assert!(futures::poll!(&mut asking).is_pending());
    let Notice::Token { tab, request, .. } = notices.lock().unwrap()[0].clone() else {
        panic!("{notices:?}");
    };
    assert_eq!(tab, 1);
    assert_eq!(shared.state().tokens.len(), 1);
    dispatcher.dispatch(answer(2, request, Some("v1.token")));
    assert!(futures::poll!(&mut asking).is_pending());
    dispatcher.dispatch(answer(1, request, Some("v1.token")));
    assert_eq!(soon(asking).await, Ok("v1.token".to_string()));
    assert!(shared.state().tokens.is_empty());

    // An answer without a token is none.
    let mut asking = Box::pin(tokens.token(&client_id, &a));
    assert!(futures::poll!(&mut asking).is_pending());
    dispatcher.dispatch(answer(1, last_request(&notices), None));
    assert!(soon(asking).await.is_err());
    assert!(shared.state().tokens.is_empty());

    // A caller that stops waiting takes the request out, and an answer that comes later changes
    // nothing.
    let mut asking = Box::pin(tokens.token(&client_id, &a));
    assert!(futures::poll!(&mut asking).is_pending());
    assert_eq!(shared.state().tokens.len(), 1);
    drop(asking);
    assert!(shared.state().tokens.is_empty());
    dispatcher.dispatch(answer(1, last_request(&notices), Some("v1.token")));
    assert!(shared.state().tokens.is_empty());

    // A room without a tab to ask has no token, and nothing is asked.
    let sent = notices.lock().unwrap().len();
    let given = tokens.token(&client_id, &room("room-b")).await;
    assert!(given.is_err(), "{given:?}");
    assert_eq!(notices.lock().unwrap().len(), sent);
    assert!(shared.state().tokens.is_empty());

    // Dropping the dispatcher, while a command in flight still holds what it shares, ends the
    // request in flight, and a new one asks nothing.
    let mut asking = Box::pin(tokens.token(&client_id, &a));
    assert!(futures::poll!(&mut asking).is_pending());
    drop(dispatcher);
    assert!(soon(asking).await.is_err());
    let sent = notices.lock().unwrap().len();
    assert!(soon(tokens.token(&client_id, &a)).await.is_err());
    assert_eq!(notices.lock().unwrap().len(), sent);
    assert!(shared.state().tokens.is_empty());
    // Nor once nothing holds it.
    drop(shared);
    assert!(soon(tokens.token(&client_id, &a)).await.is_err());
}
