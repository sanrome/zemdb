use super::*;
use crate::{Key, Scan};
use std::time::Duration;
use zemdb_core::ClientId;

/// The tab of the page of the tests.
const PAGE: u64 = 4;

/// Keys that take every key: the registry does not hold them.
struct AnyKeys;

impl Keys<()> for AnyKeys {
    fn set_key(&self, _: RoomId, _: ()) -> Result<(), ClientError> {
        Ok(())
    }

    fn remove_key(&self, _: &RoomId) -> bool {
        true
    }
}

/// A front whose page and leader are the test: what it publishes to its page, and what it sends
/// on, each with its id, go to the vectors it gives.
struct Test {
    front: Front<()>,
    page: Arc<Mutex<Vec<Message>>>,
    sent: Arc<Mutex<Vec<(u64, Request)>>>,
    last: u64,
}

impl Test {
    fn new() -> Self {
        let page = Arc::<Mutex<Vec<Message>>>::default();
        let sent = Arc::<Mutex<Vec<(u64, Request)>>>::default();
        let (published, upstream) = (Arc::clone(&page), Arc::clone(&sent));
        let front = Front::new(
            Arc::new(AnyKeys),
            move |message| published.lock().unwrap().push(message),
            move |id, request, ()| upstream.lock().unwrap().push((id, request)),
        );
        Self {
            front,
            page,
            sent,
            last: 0,
        }
    }

    /// Sends `request` from the page: the id of the front that it went on with, if it went on.
    fn send(&mut self, request: Request) -> Option<u64> {
        let before = self.sent.lock().unwrap().len();
        self.last += 1;
        let id = self.last;
        self.front.take(
            Command {
                tab: PAGE,
                id,
                request,
            },
            (),
        );
        let sent = self.sent.lock().unwrap();
        (sent.len() > before).then(|| sent.last().unwrap().0)
    }

    /// Answers the command `own` of the front with `result`, as the dispatcher of the leader:
    /// what the page receives.
    fn answer(&self, own: u64, result: Result<Answer, ClientError>) -> Vec<Message> {
        self.publish(Message::Reply(Reply {
            tab: 1,
            id: own,
            result,
        }))
    }

    /// Publishes `message` of the dispatcher to the front: what the page receives.
    fn publish(&self, message: Message) -> Vec<Message> {
        let before = self.page.lock().unwrap().len();
        self.front.publish(message);
        self.page.lock().unwrap()[before..].to_vec()
    }

    /// Opens `room_id` from the page, with the leader answering `result`.
    fn open(&mut self, room_id: &RoomId, result: Result<Answer, ClientError>) {
        let own = self.send(Request::Room(room_id.clone(), RoomCall::Open));
        self.answer(own.unwrap(), result);
    }

    fn rooms(&self) -> HashSet<RoomId> {
        self.front.state().rooms.clone()
    }

    /// The subscriptions of the registry: the id of each in the leader, and what it reads.
    fn subscriptions(&self) -> HashMap<u64, (u64, Table, Watch)> {
        let state = self.front.state();
        let subscriptions = state.subscriptions.iter();
        let of = |(own, of): (&u64, &Subscription)| {
            let (table, watch) = of.watch.clone();
            assert_eq!(state.of_leader.get(&of.leader), Some(own));
            (*own, (of.leader, table, watch))
        };
        let subscriptions = subscriptions.map(of).collect::<HashMap<_, _>>();
        assert_eq!(state.of_leader.len(), subscriptions.len());
        subscriptions
    }
}

fn room(id: &str) -> RoomId {
    RoomId::new(id).unwrap()
}

fn closed(room_id: &RoomId) -> Result<Answer, ClientError> {
    Err(ClientError::RoomClosed(room_id.clone()))
}

fn notes(room_id: &RoomId) -> Table {
    Table {
        room_id: room_id.clone(),
        name: "notes".to_string(),
    }
}

#[test]
fn a_room_opened_twice_is_in_the_registry_once_and_leaves_with_its_close_its_discard_or_a_released()
{
    let mut test = Test::new();
    let (room_a, room_b) = (room("room-a"), room("room-b"));
    // Only once it answers well, and once however often it opens.
    let own = test
        .send(Request::Room(room_a.clone(), RoomCall::Open))
        .unwrap();
    assert!(test.rooms().is_empty());
    test.answer(own, Ok(Answer::Done));
    test.open(&room_a, Ok(Answer::Done));
    test.open(&room_b, Err(ClientError::Network("down".to_string())));
    assert_eq!(test.rooms(), HashSet::from([room_a.clone()]));
    // A `close`, whatever it answers: the room is of the tab no more.
    for result in [Ok(Answer::Done), closed(&room_a)] {
        test.open(&room_a, Ok(Answer::Done));
        let own = test.send(Request::Room(room_a.clone(), RoomCall::Close));
        assert_eq!(test.rooms(), HashSet::from([room_a.clone()]));
        test.answer(own.unwrap(), result);
        assert!(test.rooms().is_empty());
    }
    // A `discard`, also one that fails: the room is of no tab either way.
    for result in [
        Ok(Answer::Done),
        Err(ClientError::Storage("disk".to_string())),
    ] {
        test.open(&room_a, Ok(Answer::Done));
        let own = test.send(Request::Room(room_a.clone(), RoomCall::Discard));
        test.answer(own.unwrap(), result);
        assert!(test.rooms().is_empty());
    }
    // A `Released`, which does not go to the page; one of a room it does not hold changes nothing.
    test.open(&room_a, Ok(Answer::Done));
    test.open(&room_b, Ok(Answer::Done));
    let released = |room_id: &RoomId| {
        let room_id = room_id.clone();
        Message::Notice(Notice::Released { tab: 1, room_id })
    };
    assert!(test.publish(released(&room_a)).is_empty());
    assert!(test.publish(released(&room("room-c"))).is_empty());
    assert_eq!(test.rooms(), HashSet::from([room_b.clone()]));
    // Its mode, once it answers well, also of a room that is closed; and a `Shutdown`, whatever it
    // answers, closes them all.
    let mode = |freshness| Request::Room(room_a.clone(), RoomCall::SetFreshness(freshness));
    let refused = test.send(mode(Freshness::Live)).unwrap();
    test.answer(refused, Err(ClientError::Config("not open".to_string())));
    let manual = test.send(mode(Freshness::Manual));
    assert!(test.front.state().modes.is_empty());
    test.answer(manual.unwrap(), Ok(Answer::Done));
    let failed = test.send(Request::Shutdown).unwrap();
    test.answer(failed, Err(ClientError::Storage("disk".to_string())));
    assert!(test.rooms().is_empty());
    test.open(&room_b, Ok(Answer::Done));
    let shutdown = test.send(Request::Shutdown).unwrap();
    test.answer(shutdown, Ok(Answer::Done));
    assert!(test.rooms().is_empty());
    let modes = test.front.state().modes.clone();
    assert_eq!(modes, HashMap::from([(room_a, Freshness::Manual)]));
    // What the page saw: a reply to each of its commands, with its id.
    let page = test.page.lock().unwrap();
    let ids = page.iter().map(|message| match message {
        Message::Reply(reply) => (reply.tab, reply.id),
        message => panic!("{message:?}"),
    });
    let ids = ids.collect::<Vec<_>>();
    assert_eq!(
        ids,
        (1..=test.last).map(|id| (PAGE, id)).collect::<Vec<_>>()
    );
}

#[test]
fn a_subscription_is_in_the_registry_with_what_it_reads_until_its_unwatch_or_its_end() {
    let mut test = Test::new();
    let room_a = room("room-a");
    let row = Watch::Row(Key::new().with("number", 1));
    let rows = Watch::Rows(Scan::new().limit(3));
    let watch = |watch: &Watch| Request::Watch(notes(&room_a), watch.clone());
    // Once it answers with a subscription, with the id that the front gives it.
    let own = test.send(watch(&row)).unwrap();
    assert!(test.subscriptions().is_empty());
    let replied = test.answer(own, Ok(Answer::Subscription(60)));
    let [Message::Reply(Reply {
        result: Ok(Answer::Subscription(first)),
        ..
    })] = replied[..]
    else {
        panic!("{replied:?}");
    };
    assert_ne!(first, 60);
    let failed = test.send(watch(&rows)).unwrap();
    test.answer(failed, closed(&room_a));
    let second = test.send(watch(&rows)).unwrap();
    test.answer(second, Ok(Answer::Subscription(70)));
    let read = |of: u64, watch: &Watch| (of, notes(&room_a), watch.clone());
    let subscriptions = test.subscriptions();
    assert_eq!(subscriptions.len(), 2);
    assert_eq!(subscriptions[&first], read(60, &row));
    let (&third, of) = (subscriptions.iter())
        .find(|(own, _)| **own != first)
        .unwrap();
    assert_eq!(*of, read(70, &rows));
    // Until its `Unwatch` answers: after it, a value of it goes nowhere.
    let unwatch = test.send(Request::Unwatch(first)).unwrap();
    assert_eq!(
        test.sent.lock().unwrap().last().unwrap().1,
        Request::Unwatch(60)
    );
    assert_eq!(test.subscriptions().len(), 2);
    test.answer(unwatch, Ok(Answer::Done));
    let value = |subscription: u64| {
        let value = Ok(Answer::Row(None));
        Message::Notice(Notice::Value {
            tab: 1,
            subscription,
            value,
        })
    };
    assert!(test.publish(value(60)).is_empty());
    // Or until it ends.
    let to_page = Notice::Value {
        tab: PAGE,
        subscription: third,
        value: Ok(Answer::Row(None)),
    };
    assert_eq!(test.publish(value(70)), [Message::Notice(to_page)]);
    let ended = Message::Notice(Notice::Ended {
        tab: 1,
        subscription: 70,
    });
    let to_page = Notice::Ended {
        tab: PAGE,
        subscription: third,
    };
    assert_eq!(test.publish(ended.clone()), [Message::Notice(to_page)]);
    assert!(test.subscriptions().is_empty());
    assert!(test.publish(ended).is_empty());
    // An `Unwatch` and a `Confirm` of one that ended answer at once, and go nowhere.
    let sent = test.sent.lock().unwrap().len();
    for request in [Request::Unwatch(third), Request::Confirm(third)] {
        assert_eq!(test.send(request), None);
        let replied = test.page.lock().unwrap().last().cloned();
        let done = Message::Reply(Reply {
            tab: PAGE,
            id: test.last,
            result: Ok(Answer::Done),
        });
        assert_eq!(replied, Some(done));
    }
    assert_eq!(test.sent.lock().unwrap().len(), sent);
}

#[tokio::test(start_paused = true)]
async fn a_request_of_a_token_is_kept_as_long_as_the_client_waits_for_its_answer() {
    let mut test = Test::new();
    let (client_id, room_id) = (ClientId::new("ana#7").unwrap(), room("room-a"));
    let ask = |request: u64| {
        let (client_id, room_id) = (client_id.clone(), room_id.clone());
        Message::Notice(Notice::Token {
            tab: 1,
            request,
            client_id,
            room_id,
        })
    };
    let asked = |messages: Vec<Message>| match messages[..] {
        [Message::Notice(Notice::Token { tab, request, .. })] if tab == PAGE => request,
        _ => panic!("{messages:?}"),
    };
    // To the tab of the page, that of its last command; it answers the first after the client
    // stopped waiting for it, and the second before.
    test.send(Request::ClientId);
    let first = asked(test.publish(ask(30)));
    tokio::time::sleep(TOKEN_TIMEOUT - Duration::from_millis(1)).await;
    let second = asked(test.publish(ask(31)));
    tokio::time::sleep(Duration::from_millis(1)).await;
    let third = asked(test.publish(ask(32)));
    assert_eq!(test.front.state().tokens.len(), 2);
    assert_eq!(test.send(Request::Token(first, None)), None);
    let token = Some("token".to_string());
    assert!(test.send(Request::Token(second, token.clone())).is_some());
    let answered = test.sent.lock().unwrap().last().unwrap().1.clone();
    assert_eq!(answered, Request::Token(31, token));
    // Once.
    assert_eq!(test.send(Request::Token(second, None)), None);
    assert_eq!(test.front.state().tokens.len(), 1);
    assert!(test.front.state().tokens.contains_key(&third));
    // Without another request that comes, one whose client stopped waiting for it does not go on
    // either, an hour after it came.
    tokio::time::sleep(Duration::from_secs(3600)).await;
    let page = test.page.lock().unwrap().len();
    assert_eq!(test.send(Request::Token(third, None)), None);
    let replies = test.page.lock().unwrap()[page..].to_vec();
    let done = Message::Reply(Reply {
        tab: PAGE,
        id: test.last,
        result: Ok(Answer::Done),
    });
    assert_eq!(replies, [done]);
    assert!(test.front.state().tokens.is_empty());
}

/// The replies that `messages` hold, each with its id.
fn replies(messages: &[Message]) -> Vec<(u64, Result<Answer, ClientError>)> {
    let reply = |message: &Message| match message {
        Message::Reply(reply) if reply.tab == PAGE => (reply.id, reply.result.clone()),
        message => panic!("{message:?}"),
    };
    messages.iter().map(reply).collect()
}

/// What the page receives once the front ends what it sent, but `kept`, with `shutdown`.
fn end(test: &Test, shutdown: bool, kept: Option<u64>) -> Vec<Message> {
    let before = test.page.lock().unwrap().len();
    test.front.end(shutdown, |own| Some(own) == kept);
    test.page.lock().unwrap()[before..].to_vec()
}

/// A subscription that `test` opens from its page, of the id `leader` in the leader: its id in the
/// front.
fn subscribed(test: &mut Test, leader: u64) -> u64 {
    let watch = Request::Watch(notes(&room("room-a")), Watch::Rows(Scan::new()));
    let own = test.send(watch).unwrap();
    match &test.answer(own, Ok(Answer::Subscription(leader)))[..] {
        [Message::Reply(Reply {
            result: Ok(Answer::Subscription(subscription)),
            ..
        })] => *subscription,
        replied => panic!("{replied:?}"),
    }
}

/// A value of the leader for its subscription `subscription`.
fn value_of(subscription: u64) -> Message {
    Message::Notice(Notice::Value {
        tab: 1,
        subscription,
        value: Ok(Answer::Row(None)),
    })
}

#[test]
fn what_went_on_without_a_reply_ends_as_its_command_says_once_the_leader_went_away_or_the_tab_shut_down(
) {
    for shutdown in [false, true] {
        let mut test = Test::new();
        let (room_a, room_b) = (room("room-a"), room("room-b"));
        // Two rooms: the page closes A, and nothing goes on of C.
        test.open(&room_a, Ok(Answer::Done));
        test.open(&room("room-c"), Ok(Answer::Done));
        let subscription = subscribed(&mut test, 60);
        let token = Message::Notice(Notice::Token {
            tab: 1,
            request: 30,
            client_id: ClientId::new("ana#7").unwrap(),
            room_id: room_a.clone(),
        });
        test.publish(token);
        let table = |call| Request::Table(notes(&room_b), call);
        let key = || Key::new().with("number", 1);
        let row = || crate::Row::new().with("text", "Hi");
        let of_room = |room_id: &RoomId| {
            if shutdown {
                closed(room_id)
            } else {
                Err(gone())
            }
        };
        let unknown = Err(ClientError::OutcomeUnknown);
        // Each command, and how it ends.
        let commands = [
            (table(TableCall::Insert(row())), unknown.clone()),
            (table(TableCall::Update(key(), row())), unknown.clone()),
            (table(TableCall::Delete(key())), unknown.clone()),
            (Request::Room(room_b.clone(), RoomCall::Discard), unknown),
            (Request::Unwatch(subscription), Ok(Answer::Done)),
            (
                Request::Room(room_a.clone(), RoomCall::Close),
                of_room(&room_a),
            ),
            (
                Request::Room(room_b.clone(), RoomCall::Open),
                of_room(&room_b),
            ),
            (
                Request::Room(room_b.clone(), RoomCall::SetFreshness(Freshness::Manual)),
                of_room(&room_b),
            ),
            (
                Request::Room(room_b.clone(), RoomCall::Sync),
                of_room(&room_b),
            ),
            (table(TableCall::Get(key())), of_room(&room_b)),
            (table(TableCall::Scan(Scan::new())), of_room(&room_b)),
            (
                Request::Watch(notes(&room_a), Watch::Rows(Scan::new())),
                of_room(&room_a),
            ),
            (Request::ClientId, Err(gone())),
        ];
        let mut ended = Vec::new();
        for (request, result) in commands {
            test.send(request).unwrap();
            ended.push((test.last, result));
        }
        let first = test.sent.lock().unwrap()[3].0;
        // A confirmation, whose reply goes nowhere, a command that the tab keeps, and a
        // `Shutdown`, which the dispatcher of the tab answers.
        let confirm = test.send(Request::Confirm(subscription)).unwrap();
        let kept = test.send(Request::Room(room_b.clone(), RoomCall::Status));
        let status = test.last;
        let shutting = test.send(Request::Shutdown).unwrap();
        assert_eq!(replies(&end(&test, shutdown, kept)), ended, "{shutdown}");
        // What it ended it no longer holds, for the tab to drop it if it did not take it yet.
        assert!(!test.front.holds(first) && !test.front.holds(confirm));
        assert!(test.front.holds(kept.unwrap()) && test.front.holds(shutting));
        // The registry: no room, no subscription and no request of a token.
        assert!(test.rooms().is_empty());
        assert!(test.subscriptions().is_empty());
        assert!(test.front.state().tokens.is_empty());
        // What the leader sends afterwards goes nowhere, but the replies of the command kept and
        // of the `Shutdown`.
        assert!(test.answer(first, Ok(Answer::Key(key()))).is_empty());
        let replied = test.answer(kept.unwrap(), closed(&room_b));
        assert_eq!(replies(&replied), [(status, closed(&room_b))]);
        let replied = test.answer(shutting, Ok(Answer::Done));
        assert_eq!(replies(&replied), [(test.last, Ok(Answer::Done))]);
        assert!(test.front.state().sent.is_empty());
    }
}

#[test]
fn a_subscription_ends_once_its_value_is_confirmed_with_in_use_before_once_the_leader_went_away() {
    for shutdown in [false, true] {
        let mut test = Test::new();
        let (idle, busy) = (subscribed(&mut test, 60), subscribed(&mut test, 70));
        // The second has a value that the page did not confirm.
        assert_eq!(test.publish(value_of(70)).len(), 1);
        let last = |subscription| {
            Message::Notice(Notice::Value {
                tab: PAGE,
                subscription,
                value: Err(gone()),
            })
        };
        let ended = |subscription| {
            Message::Notice(Notice::Ended {
                tab: PAGE,
                subscription,
            })
        };
        let next = |of| if shutdown { ended(of) } else { last(of) };
        assert_eq!(end(&test, shutdown, None), [next(idle)]);
        // Ending again, also with the shutdown once the leader went away, changes nothing of them.
        assert!(end(&test, true, None).is_empty());
        // What the leader sends of them goes nowhere.
        assert!(test.publish(value_of(60)).is_empty());
        assert!(test.publish(value_of(70)).is_empty());
        // Each confirmation answers at once, gives the next notice, and goes no further.
        let sent = test.sent.lock().unwrap().len();
        let confirmed = |test: &mut Test, of| {
            assert_eq!(test.send(Request::Confirm(of)), None);
            let page = test.page.lock().unwrap();
            let done = Message::Reply(Reply {
                tab: PAGE,
                id: test.last,
                result: Ok(Answer::Done),
            });
            assert_eq!(page[page.len() - 2], done);
            page.last().cloned().unwrap()
        };
        assert_eq!(confirmed(&mut test, busy), next(busy));
        if !shutdown {
            assert_eq!(confirmed(&mut test, idle), ended(idle));
            assert_eq!(confirmed(&mut test, busy), ended(busy));
        }
        assert!(test.front.state().subscriptions.is_empty());
        assert_eq!(test.sent.lock().unwrap().len(), sent);
    }
    // An `Unwatch` of one that ends answers at once, goes no further, and nothing more comes of
    // it, also with a confirmation.
    let mut test = Test::new();
    let subscription = subscribed(&mut test, 60);
    assert_eq!(end(&test, false, None).len(), 1);
    let page = test.page.lock().unwrap().len();
    assert_eq!(test.send(Request::Unwatch(subscription)), None);
    assert_eq!(test.send(Request::Confirm(subscription)), None);
    let came = test.page.lock().unwrap()[page..].to_vec();
    let done = Ok(Answer::Done);
    assert_eq!(
        replies(&came),
        [(test.last - 1, done.clone()), (test.last, done)]
    );
    assert!(test.front.state().subscriptions.is_empty());
}
