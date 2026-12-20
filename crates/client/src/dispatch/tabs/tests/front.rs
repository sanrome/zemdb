use super::*;
use crate::{Key, Scan};
use std::time::Duration;
use zemdb_core::ClientId;

/// The tab of the page of the tests.
const PAGE: u64 = 4;

/// Keys that take every key, and keep what they were asked: each room, and whether it got a key
/// or lost it.
#[derive(Default)]
struct AnyKeys(Mutex<Vec<(RoomId, bool)>>);

impl Keys<()> for AnyKeys {
    fn set_key(&self, room_id: RoomId, _: ()) -> Result<(), ClientError> {
        self.0.lock().unwrap().push((room_id, true));
        Ok(())
    }

    fn remove_key(&self, room_id: &RoomId) -> bool {
        self.0.lock().unwrap().push((room_id.clone(), false));
        true
    }
}

/// A front whose page and leader are the test: what it publishes to its page, and what it sends
/// on, each with its id, go to the vectors it gives; and the keys of its engine.
struct Test {
    front: Front<()>,
    page: Arc<Mutex<Vec<Message>>>,
    sent: Arc<Mutex<Vec<(u64, Request)>>>,
    keys: Arc<AnyKeys>,
    last: u64,
}

impl Test {
    fn new() -> Self {
        let page = Arc::<Mutex<Vec<Message>>>::default();
        let sent = Arc::<Mutex<Vec<(u64, Request)>>>::default();
        let keys = Arc::<AnyKeys>::default();
        let (published, upstream) = (Arc::clone(&page), Arc::clone(&sent));
        let front = Front::new(
            Arc::clone(&keys) as _,
            move |message| published.lock().unwrap().push(message),
            move |id, request, ()| upstream.lock().unwrap().push((id, request)),
        );
        Self {
            front,
            page,
            sent,
            keys,
            last: 0,
        }
    }

    /// What the page received since `before` messages.
    fn since(&self, before: usize) -> Vec<Message> {
        self.page.lock().unwrap()[before..].to_vec()
    }

    /// What the page receives once `then` ran.
    fn came(&self, then: impl FnOnce()) -> Vec<Message> {
        let before = self.page.lock().unwrap().len();
        then();
        self.since(before)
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
            let ((table, watch), leader) = (of.watch.clone(), of.leader.unwrap());
            assert_eq!(state.of_leader.get(&leader), Some(own));
            (*own, (leader, table, watch))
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
    // A `Released`, which goes on to the page; one of a room it does not hold changes nothing, and
    // goes on too.
    test.open(&room_a, Ok(Answer::Done));
    test.open(&room_b, Ok(Answer::Done));
    let released = |room_id: &RoomId| {
        let room_id = room_id.clone();
        Message::Notice(Notice::Released { tab: 1, room_id })
    };
    assert_eq!(test.publish(released(&room_a)), [released(&room_a)]);
    let room_c = room("room-c");
    assert_eq!(test.publish(released(&room_c)), [released(&room_c)]);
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
    // What the page saw: a reply to each of its commands, with its id, and the two `Released`.
    let page = test.page.lock().unwrap();
    let ids = page.iter().filter_map(|message| match message {
        Message::Reply(reply) => Some((reply.tab, reply.id)),
        Message::Notice(Notice::Released { .. }) => None,
        message => panic!("{message:?}"),
    });
    let ids = ids.collect::<Vec<_>>();
    let released = |message: &&Message| matches!(message, Message::Notice(Notice::Released { .. }));
    assert_eq!(page.iter().filter(released).count(), 2);
    assert_eq!(
        ids,
        (1..=test.last).map(|id| (PAGE, id)).collect::<Vec<_>>()
    );
}

#[test]
fn a_subscription_is_in_the_registry_with_what_it_reads_until_its_unwatch_or_its_end() {
    let mut test = Test::new();
    let room_a = room("room-a");
    let row = Watch::Row(Key::new().with("number", 1).into());
    let rows = Watch::Rows(Scan::new().limit(3).into());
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
    let watch = Request::Watch(notes(&room("room-a")), Watch::Rows(Scan::new().into()));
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
fn what_went_on_without_a_reply_ends_or_goes_again_as_its_command_says_once_the_leader_went_away_or_the_tab_shut_down(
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
        // Once the leader went away, what can run again goes again to the next leader; once the
        // tab shut down, it ends as after a shutdown.
        let of_room = |room_id: &RoomId| shutdown.then(|| closed(room_id));
        let unknown = Some(Err(ClientError::OutcomeUnknown));
        let close = match shutdown {
            true => closed(&room_a),
            false => Ok(Answer::Done),
        };
        // Each command, and how it ends.
        let commands = [
            (table(TableCall::Insert(row().into())), unknown.clone()),
            (
                table(TableCall::Update(key().into(), row().into())),
                unknown.clone(),
            ),
            (table(TableCall::Delete(key().into())), unknown.clone()),
            (Request::Room(room_b.clone(), RoomCall::Discard), unknown),
            (Request::Unwatch(subscription), Some(Ok(Answer::Done))),
            (Request::Room(room_a.clone(), RoomCall::Close), Some(close)),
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
            (table(TableCall::Get(key().into())), of_room(&room_b)),
            (table(TableCall::Scan(Scan::new().into())), of_room(&room_b)),
            (
                Request::Watch(notes(&room_a), Watch::Rows(Scan::new().into())),
                of_room(&room_a),
            ),
            (Request::ClientId, shutdown.then(|| Err(gone()))),
        ];
        let (mut ended, mut again) = (Vec::new(), Vec::new());
        for (request, result) in commands {
            let own = test.send(request.clone()).unwrap();
            match result {
                Some(result) => ended.push((test.last, result)),
                None => again.push((own, test.last, request)),
            }
        }
        let first = test.sent.lock().unwrap()[3].0;
        // A confirmation, whose reply goes nowhere, a command that the tab keeps, and a
        // `Shutdown`, which the dispatcher of the tab answers.
        let confirm = test.send(Request::Confirm(subscription)).unwrap();
        let kept = test.send(Request::Room(room_b.clone(), RoomCall::Status));
        let status = test.last;
        let shutting = test.send(Request::Shutdown).unwrap();
        let mut given = Vec::new();
        let came = test.came(|| given = test.front.end(shutdown, |own| Some(own) == kept));
        assert_eq!(replies(&came), ended, "{shutdown}");
        let to_go = again
            .iter()
            .map(|(own, _, request)| (*own, request.clone()));
        assert_eq!(given, to_go.collect::<Vec<_>>());
        // What it ended it no longer holds, for the tab to drop it if it did not take it yet; what
        // goes again it holds, but the tab drops the command of the page that it did not take.
        assert!(!test.front.holds(first) && !test.front.holds(confirm));
        assert!(test.front.stale(first) && test.front.stale(confirm));
        assert!(test.front.holds(kept.unwrap()) && test.front.holds(shutting));
        assert!(!test.front.stale(kept.unwrap()) && !test.front.stale(shutting));
        for (own, ..) in &again {
            assert!(test.front.holds(*own) && test.front.stale(*own));
        }
        // The registry: no subscription and no request of a token; once the leader went away, the
        // rooms that nothing closed stay, and once the tab shut down, none does.
        let rooms = (!shutdown).then(|| room("room-c")).into_iter();
        assert_eq!(test.rooms(), rooms.collect());
        assert!(test.subscriptions().is_empty());
        assert!(test.front.state().tokens.is_empty());
        // What the leader sends afterwards goes nowhere, but the replies of the command kept and
        // of the `Shutdown`.
        assert!(test.answer(first, Ok(Answer::Key(key()))).is_empty());
        let replied = test.answer(kept.unwrap(), closed(&room_b));
        assert_eq!(replies(&replied), [(status, closed(&room_b))]);
        let replied = test.answer(shutting, Ok(Answer::Done));
        assert_eq!(replies(&replied), [(test.last, Ok(Answer::Done))]);
        // What went again gets the reply of the next leader, once.
        for (own, id, _) in again {
            let replied = test.answer(own, closed(&room_b));
            assert_eq!(replies(&replied), [(id, closed(&room_b))]);
            assert!(test.answer(own, closed(&room_b)).is_empty());
        }
        assert!(test.front.state().sent.is_empty());
    }
}

#[test]
fn a_key_that_went_on_does_not_end_and_goes_to_the_engine_once_the_leader_went_away_or_given_back()
{
    for shutdown in [false, true] {
        let mut test = Test::new();
        let room_a = room("room-a");
        // A key that went on to the leader, which the tab did not give back yet.
        let keyed = test.send(Request::Key(room_a.clone())).unwrap();
        let id = test.last;
        let given = [(id, Ok(Answer::Done))];
        let came = end(&test, shutdown, None);
        if shutdown {
            // Once the tab shut down, it waits for the tab, which gives it back.
            assert!(came.is_empty());
            assert!(test.keys.0.lock().unwrap().is_empty());
            assert!(test.front.holds(keyed));
            let mut changed = None;
            let came = test.came(|| changed = test.front.key(keyed));
            assert_eq!(changed, Some(room_a.clone()));
            assert_eq!(replies(&came), given);
        } else {
            // Once the leader went away, the front gives it at once, and the tab drops it.
            assert_eq!(replies(&came), given);
            assert!(!test.front.holds(keyed));
            let came = test.came(|| assert_eq!(test.front.key(keyed), None));
            assert!(came.is_empty());
        }
        assert_eq!(*test.keys.0.lock().unwrap(), [(room_a, true)]);
    }
}

#[test]
fn a_removal_that_went_to_a_leader_leaves_no_mark_and_the_next_leader_does_not_get_it() {
    let mut test = Test::new();
    let room_a = room("room-a");
    // With a leader, a key of A and then its removal go on, and the tab gives each back: the
    // removal takes A out of the registry, and leaves no mark of it.
    let keyed = test.send(Request::Key(room_a.clone())).unwrap();
    assert_eq!(test.front.key(keyed), Some(room_a.clone()));
    let removed = test.send(Request::RemoveKey(room_a.clone())).unwrap();
    assert_eq!(test.front.key(removed), Some(room_a.clone()));
    assert!(test.front.state().keys.is_empty());
    // The leader goes away, and once another serves the tab, the removal does not go to it again:
    // it could take out a key of A that the leader that went away got since, from another tab.
    test.front.alone(true);
    let restored = test.front.found();
    let restored = restored.into_iter().map(|(_, request, ())| request);
    assert_eq!(restored.collect::<Vec<_>>(), []);
}

#[test]
fn without_a_leader_a_key_that_comes_while_the_front_gives_those_of_its_room_waits_for_them() {
    // A front whose page, once it gets the reply of the first key of A that the front gives,
    // sends another key of A, as it may with several threads while the front gives the keys that
    // waited.
    let (keys, sent) = (Arc::<AnyKeys>::default(), Arc::<Mutex<Vec<u64>>>::default());
    let front = Arc::new(std::sync::OnceLock::<Front<()>>::new());
    let (hooked, upstream) = (Arc::clone(&front), Arc::clone(&sent));
    let room_a = room("room-a");
    let take = |front: &Front<()>, id, request| {
        front.take(
            Command {
                tab: PAGE,
                id,
                request,
            },
            (),
        )
    };
    let late = Request::Key(room_a.clone());
    let built = Front::new(
        Arc::clone(&keys) as _,
        move |message| {
            if matches!(message, Message::Reply(Reply { id: 2, .. })) {
                take(hooked.get().unwrap(), 4, late.clone());
            }
        },
        move |own, _, ()| upstream.lock().unwrap().push(own),
    );
    let front = front.get_or_init(|| built);
    front.alone(true);
    // A write of A, and then a key and the removal of the key of A, which wait for it.
    let row = crate::Row::new().with("text", "Hi");
    let write = Request::Table(notes(&room_a), TableCall::Insert(row.into()));
    take(front, 1, write);
    take(front, 2, Request::Key(room_a.clone()));
    take(front, 3, Request::RemoveKey(room_a.clone()));
    assert!(keys.0.lock().unwrap().is_empty());
    // Once the write ended, the keys go to the engine in the order of the page, also the one that
    // came meanwhile.
    let written = sent.lock().unwrap()[0];
    front.publish(Message::Reply(Reply {
        tab: 1,
        id: written,
        result: Ok(Answer::Done),
    }));
    let given = [
        (room_a.clone(), true),
        (room_a.clone(), false),
        (room_a, true),
    ];
    assert_eq!(*keys.0.lock().unwrap(), given);
}

/// The value `InUse` of the front, and the end, of the subscription `subscription` of the page.
fn in_use(subscription: u64) -> Message {
    Message::Notice(Notice::Value {
        tab: PAGE,
        subscription,
        value: Err(gone()),
    })
}

fn ended(subscription: u64) -> Message {
    Message::Notice(Notice::Ended {
        tab: PAGE,
        subscription,
    })
}

/// What the page receives once it confirms `subscription`, after the reply `Done`, which comes
/// first; and that the confirmation went nowhere.
fn confirmed(test: &mut Test, subscription: u64) -> Vec<Message> {
    let before = (
        test.page.lock().unwrap().len(),
        test.sent.lock().unwrap().len(),
    );
    assert_eq!(test.send(Request::Confirm(subscription)), None);
    let came = test.since(before.0);
    let done = Message::Reply(Reply {
        tab: PAGE,
        id: test.last,
        result: Ok(Answer::Done),
    });
    assert_eq!(came.first(), Some(&done));
    assert_eq!(test.sent.lock().unwrap().len(), before.1);
    came[1..].to_vec()
}

#[test]
fn a_released_room_goes_on_to_the_page_after_the_ends_of_its_subscriptions_that_it_ends() {
    let mut test = Test::new();
    let room_a = room("room-a");
    test.open(&room_a, Ok(Answer::Done));
    let subscription = subscribed(&mut test, 60);
    // No leader serves it: the `Released` ends it at once, and goes on to the page after its end.
    assert!(end(&test, false, None).is_empty());
    let released = Message::Notice(Notice::Released {
        tab: PAGE,
        room_id: room_a,
    });
    assert_eq!(
        test.publish(released.clone()),
        [ended(subscription), released]
    );
    assert!(test.rooms().is_empty());
    assert!(test.front.state().subscriptions.is_empty());
}

#[test]
fn without_a_leader_a_subscription_lives_on_and_ends_once_the_tab_shut_down() {
    let mut test = Test::new();
    test.open(&room("room-a"), Ok(Answer::Done));
    let (idle, busy) = (subscribed(&mut test, 60), subscribed(&mut test, 70));
    // The second has a value that the page did not confirm.
    assert_eq!(test.publish(value_of(70)).len(), 1);
    // The leader went away: nothing comes of them, and what it sends of them goes nowhere.
    assert!(end(&test, false, None).is_empty());
    assert!(test.publish(value_of(60)).is_empty());
    assert_eq!(test.front.state().subscriptions.len(), 2);
    assert!(test.front.state().of_leader.is_empty());
    // Once the tab shut down, each ends once its value is confirmed, and the registry does not
    // hold their rooms; ending again changes nothing of them.
    assert_eq!(end(&test, true, None), [ended(idle)]);
    assert!(test.rooms().is_empty());
    assert!(end(&test, true, None).is_empty());
    assert_eq!(confirmed(&mut test, busy), [ended(busy)]);
    assert!(test.front.state().subscriptions.is_empty());
    // An `Unwatch` of one without a leader answers at once, goes no further, and nothing more
    // comes of it, also with a confirmation.
    let mut test = Test::new();
    test.open(&room("room-a"), Ok(Answer::Done));
    let subscription = subscribed(&mut test, 60);
    assert!(end(&test, false, None).is_empty());
    let page = test.page.lock().unwrap().len();
    assert_eq!(test.send(Request::Unwatch(subscription)), None);
    assert_eq!(test.send(Request::Confirm(subscription)), None);
    let done = Ok(Answer::Done);
    assert_eq!(
        replies(&test.since(page)),
        [(test.last - 1, done.clone()), (test.last, done)]
    );
    assert!(test.front.state().subscriptions.is_empty());
    assert!(test.came(|| test.front.tell()).is_empty());
    // Once the leader went away, one of a room that left the registry with its `close` in flight
    // ends once the page confirmed the value it has, without `InUse`; the rest live on.
    let mut test = Test::new();
    let room_b = room("room-b");
    test.open(&room("room-a"), Ok(Answer::Done));
    test.open(&room_b, Ok(Answer::Done));
    let lives = subscribed(&mut test, 60);
    let watch = Request::Watch(notes(&room_b), Watch::Rows(Scan::new().into()));
    let own = test.send(watch).unwrap();
    test.answer(own, Ok(Answer::Subscription(70)));
    let of_b = |(own, (leader, ..)): (&u64, &(u64, Table, Watch))| (*leader == 70).then_some(*own);
    let left = test.subscriptions().iter().find_map(of_b).unwrap();
    assert_eq!(test.publish(value_of(70)).len(), 1);
    test.send(Request::Room(room_b.clone(), RoomCall::Close))
        .unwrap();
    let closing = test.last;
    assert_eq!(
        replies(&end(&test, false, None)),
        [(closing, Ok(Answer::Done))]
    );
    assert_eq!(test.rooms(), HashSet::from([room("room-a")]));
    assert_eq!(confirmed(&mut test, left), [ended(left)]);
    let subscriptions = test
        .front
        .state()
        .subscriptions
        .keys()
        .copied()
        .collect::<Vec<_>>();
    assert_eq!(subscriptions, [lives]);
}

#[test]
fn without_a_leader_each_subscription_gets_in_use_once_after_the_value_it_has_and_lives_on() {
    let mut test = Test::new();
    test.open(&room("room-a"), Ok(Answer::Done));
    let (idle, busy) = (subscribed(&mut test, 60), subscribed(&mut test, 70));
    assert_eq!(test.publish(value_of(70)).len(), 1);
    // With its leader, none.
    assert!(test.came(|| test.front.tell()).is_empty());
    assert!(end(&test, false, None).is_empty());
    // Without one, the first at once, and the second once its value is confirmed; each once.
    assert_eq!(test.came(|| test.front.tell()), [in_use(idle)]);
    assert!(test.came(|| test.front.tell()).is_empty());
    assert_eq!(confirmed(&mut test, busy), [in_use(busy)]);
    assert!(confirmed(&mut test, idle).is_empty());
    assert!(test.came(|| test.front.tell()).is_empty());
    assert!(confirmed(&mut test, busy).is_empty());
    assert!(test.came(|| test.front.tell()).is_empty());
    assert_eq!(test.front.state().subscriptions.len(), 2);
    // Once a leader serves the tab, nothing comes of them until their room is restored.
    assert!(test.came(|| drop(test.front.found())).is_empty());
    assert_eq!(test.front.state().subscriptions.len(), 2);
}

#[test]
fn a_value_the_same_as_the_last_that_the_page_got_does_not_go_to_it_and_the_leader_gets_its_confirmation_at_once(
) {
    let mut test = Test::new();
    let subscription = subscribed(&mut test, 60);
    let row = |text: Option<&str>| Ok(Answer::Row(text.map(note)));
    let of_leader = |value| {
        Message::Notice(Notice::Value {
            tab: 1,
            subscription: 60,
            value,
        })
    };
    let to_page = |value| {
        Message::Notice(Notice::Value {
            tab: PAGE,
            subscription,
            value,
        })
    };
    let sent = |test: &Test| test.sent.lock().unwrap().len();
    let confirm = |test: &mut Test| {
        let before = test.sent.lock().unwrap().len();
        test.send(Request::Confirm(subscription)).unwrap();
        assert_eq!(test.sent.lock().unwrap().len(), before + 1);
        assert_eq!(last_request(test), Request::Confirm(60));
    };
    // The first goes to the page, whose confirmation goes on.
    assert_eq!(test.publish(of_leader(row(None))), [to_page(row(None))]);
    confirm(&mut test);
    // The same again does not go to the page, and the leader gets its confirmation at once.
    let before = sent(&test);
    assert!(test.publish(of_leader(row(None))).is_empty());
    assert_eq!(sent(&test), before + 1);
    assert_eq!(last_request(&test), Request::Confirm(60));
    // Another goes to the page, and its confirmation waits for that of the page.
    let before = sent(&test);
    let hi = row(Some("Hi"));
    assert_eq!(test.publish(of_leader(hi.clone())), [to_page(hi.clone())]);
    assert_eq!(sent(&test), before);
    confirm(&mut test);
    // An error goes to the page once: the same again does not, and the value before it does.
    let error = Err(ClientError::Decryption("no key".to_string()));
    assert_eq!(
        test.publish(of_leader(error.clone())),
        [to_page(error.clone())]
    );
    confirm(&mut test);
    let before = sent(&test);
    assert!(test.publish(of_leader(error)).is_empty());
    assert_eq!(sent(&test), before + 1);
    assert_eq!(test.publish(of_leader(hi.clone())), [to_page(hi)]);
    // A value with the same bits as another of other bytes goes to the page.
    confirm(&mut test);
    let other = Ok(Answer::Rows(Vec::new()));
    assert_eq!(test.publish(of_leader(other.clone())), [to_page(other)]);
}

fn note(text: &str) -> crate::Row {
    crate::Row::new().with("text", text)
}

/// The last command that the front sent on.
fn last_request(test: &Test) -> Request {
    test.sent.lock().unwrap().last().unwrap().1.clone()
}

#[test]
fn without_a_leader_the_front_answers_a_close_a_mode_and_a_key_from_its_registry_in_the_order_of_each_room(
) {
    let mut test = Test::new();
    let (room_a, room_b, room_c) = (room("room-a"), room("room-b"), room("room-c"));
    let call = |room_id: &RoomId, call| Request::Room(room_id.clone(), call);
    test.open(&room_a, Ok(Answer::Done));
    test.open(&room_b, Ok(Answer::Done));
    let subscription = subscribed(&mut test, 60);
    // With a leader, each goes on.
    let leading = test.send(call(&room_c, RoomCall::Close)).unwrap();
    assert!(test.send(Request::Key(room_c.clone())).is_some());
    assert!(test.keys.0.lock().unwrap().is_empty());
    // The leader goes away: the key that went on, with nothing of its room before it, goes to the
    // engine and is answered, and the tab, which gives it back, gives nothing.
    test.answer(leading, Ok(Answer::Done));
    let page = test.page.lock().unwrap().len();
    test.front.alone(true);
    let given = [(room_c.clone(), true)];
    assert_eq!(*test.keys.0.lock().unwrap(), given);
    assert_eq!(replies(&test.since(page)), [(test.last, Ok(Answer::Done))]);
    // A mode, and a close of a room of the registry, which ends its subscriptions, or of one that
    // is not, at once.
    let sent = test.sent.lock().unwrap().len();
    assert_eq!(
        test.send(call(&room_c, RoomCall::SetFreshness(Freshness::Live))),
        None
    );
    let page = test.page.lock().unwrap().len();
    assert_eq!(test.send(call(&room_a, RoomCall::Close)), None);
    let came = test.since(page);
    assert_eq!(replies(&came[..1]), [(test.last, Ok(Answer::Done))]);
    assert_eq!(came[1..], [ended(subscription)]);
    assert_eq!(test.send(call(&room_c, RoomCall::Close)), None);
    assert_eq!(
        replies(&test.since(page + 2)),
        [(test.last, closed(&room_c))]
    );
    assert_eq!(test.rooms(), HashSet::from([room_b.clone()]));
    assert_eq!(test.front.state().modes[&room_c], Freshness::Live);
    // A key of a room with nothing that waits, at once.
    assert_eq!(test.send(Request::RemoveKey(room_c.clone())), None);
    assert_eq!(test.sent.lock().unwrap().len(), sent);
    // A room that waits: a close of it waits after it, and the keys of the room after them, in
    // their order, until they ended.
    let opening = test.send(call(&room_b, RoomCall::Open)).unwrap();
    let closing = test.send(call(&room_b, RoomCall::Close)).unwrap();
    let keyed = test.send(Request::Key(room_b.clone())).unwrap();
    let removed = test.send(Request::RemoveKey(room_b.clone())).unwrap();
    let ids = test.last;
    assert_eq!(test.keys.0.lock().unwrap().len(), 2);
    let replied = test.answer(opening, Err(gone()));
    assert_eq!(replies(&replied), [(ids - 3, Err(gone()))]);
    // So does a close after a close or a discard of its room that waits.
    let page = test.page.lock().unwrap().len();
    let again = test.send(call(&room_b, RoomCall::Close)).unwrap();
    let discarding = test.send(call(&room_a, RoomCall::Discard)).unwrap();
    let after = test.send(call(&room_a, RoomCall::Close)).unwrap();
    assert!(test.since(page).is_empty());
    let replied = test.answer(closing, Err(gone()));
    let done = Ok(Answer::Done);
    let in_order = [(ids - 2, Err(gone())), (ids - 1, done.clone()), (ids, done)];
    assert_eq!(replies(&replied), in_order);
    let keys = test.keys.0.lock().unwrap()[2..].to_vec();
    assert_eq!(keys, [(room_b.clone(), true), (room_b.clone(), false)]);
    assert_eq!(
        (test.front.key(keyed), test.front.key(removed)),
        (None, None)
    );
    for own in [again, discarding, after] {
        test.answer(own, Err(gone()));
    }
    // A key that does not go, past the most commands that wait: the engine does not take it.
    let opening = test.send(call(&room_b, RoomCall::Open)).unwrap();
    let keyed = test.send(Request::Key(room_b.clone())).unwrap();
    let full = Err(ClientError::InUse("full".to_string()));
    assert_eq!(
        replies(&test.answer(keyed, full.clone())),
        [(test.last, full)]
    );
    test.answer(opening, Ok(Answer::Done));
    assert_eq!(test.keys.0.lock().unwrap().len(), 4);
    // A key after a removal of its room takes its place in the registry.
    assert_eq!(test.send(Request::Key(room_c.clone())), None);
    // The registry: its keys, the removals that it gave without a leader, which leave it, its
    // rooms and the modes of those closed go to the next leader, and the front answers nothing
    // more itself.
    let restored = test.front.found();
    let restored = restored.into_iter().map(|(_, request, ())| request);
    let restored = restored.collect::<Vec<_>>();
    let keys = [
        Request::RemoveKey(room_b.clone()),
        Request::Key(room_c.clone()),
    ];
    assert!(keys.iter().all(|key| restored[..2].contains(key)));
    let mode = call(&room_c, RoomCall::SetFreshness(Freshness::Live));
    assert_eq!(restored[2..], [call(&room_b, RoomCall::Open), mode]);
    let registry = test.front.state().keys.keys().cloned().collect::<Vec<_>>();
    assert_eq!(registry, std::slice::from_ref(&room_c));
    assert!(test.send(call(&room_c, RoomCall::Close)).is_some());
    // Nor after the `Shutdown` of the page.
    let shutdown = test.send(Request::Shutdown).unwrap();
    test.front.alone(true);
    assert!(test
        .send(call(&room_c, RoomCall::SetFreshness(Freshness::Manual)))
        .is_some());
    test.answer(shutdown, Ok(Answer::Done));
    let mode = call(&room_c, RoomCall::SetFreshness(Freshness::Periodic));
    assert_eq!(test.send(mode), None);
}

#[test]
fn a_subscription_restored_keeps_its_id_and_one_that_does_not_subscribe_again_ends_with_its_error_or_is_let_go(
) {
    let mut test = Test::new();
    let room_a = room("room-a");
    test.open(&room_a, Ok(Answer::Done));
    let kept = subscribed(&mut test, 60);
    let failing = subscribed(&mut test, 70);
    let unwatched = subscribed(&mut test, 80);
    end(&test, false, None);
    // The next leader: the room goes first, and what the page sends of it waits for its reply.
    let restored = test.front.found();
    let [(own, Request::Room(of, RoomCall::Open), ())] = &restored[..] else {
        panic!("{restored:?}");
    };
    assert_eq!(*of, room_a);
    let status = test.send(Request::Room(room_a.clone(), RoomCall::Status));
    let status = status.unwrap();
    assert!(test.front.waits(status));
    let before = test.sent.lock().unwrap().len();
    assert_eq!(test.answer(*own, Ok(Answer::Done)), []);
    assert!(!test.front.waits(status));
    // Once it answered, the three subscribe again, in their order.
    let again = test.sent.lock().unwrap()[before..].to_vec();
    let watch = Request::Watch(notes(&room_a), Watch::Rows(Scan::new().into()));
    assert_eq!(again.len(), 3, "{again:?}");
    assert!(again.iter().all(|(_, request)| *request == watch));
    // The page lets go of the third meanwhile, at once, as it has no leader yet.
    assert_eq!(test.send(Request::Unwatch(unwatched)), None);
    // The first has its id in the leader: its value comes with its own id.
    assert_eq!(test.answer(again[0].0, Ok(Answer::Subscription(90))), []);
    let value = Message::Notice(Notice::Value {
        tab: PAGE,
        subscription: kept,
        value: Ok(Answer::Row(None)),
    });
    assert_eq!(test.publish(value_of(90)), [value]);
    // The second does not subscribe again: its error is its value, and it ends once confirmed.
    let refused = ClientError::Storage("It does not subscribe".to_string());
    let failed = Message::Notice(Notice::Value {
        tab: PAGE,
        subscription: failing,
        value: Err(refused.clone()),
    });
    assert_eq!(test.answer(again[1].0, Err(refused)), [failed]);
    assert_eq!(confirmed(&mut test, failing), [ended(failing)]);
    // The third subscribed again once the page let go of it: the leader lets go of it.
    let before = test.sent.lock().unwrap().len();
    assert_eq!(test.answer(again[2].0, Ok(Answer::Subscription(100))), []);
    let sent = test.sent.lock().unwrap()[before..].to_vec();
    assert!(matches!(sent[..], [(_, Request::Unwatch(100))]), "{sent:?}");
    let watching = (90, notes(&room_a), Watch::Rows(Scan::new().into()));
    assert_eq!(test.subscriptions(), HashMap::from([(kept, watching)]));
}

#[test]
fn a_restoration_that_got_no_reply_starts_over_with_the_next_leader_and_a_late_reply_changes_nothing(
) {
    let mut test = Test::new();
    let room_a = room("room-a");
    test.open(&room_a, Ok(Answer::Done));
    subscribed(&mut test, 60);
    end(&test, false, None);
    let first = test.front.found();
    // That leader goes away before it answers: the next one gets the room again.
    assert_eq!(end(&test, false, None), []);
    let second = test.front.found();
    let open = Request::Room(room_a.clone(), RoomCall::Open);
    let ([(late, of_first, ())], [(own, of_second, ())]) = (&first[..], &second[..]) else {
        panic!("{first:?} {second:?}");
    };
    assert_eq!((of_first, of_second), (&open, &open));
    assert_ne!(late, own);
    // The late reply of the first goes nowhere; that of the next restores the subscription.
    let before = test.sent.lock().unwrap().len();
    assert_eq!(test.answer(*late, Ok(Answer::Done)), []);
    assert_eq!(test.sent.lock().unwrap().len(), before);
    assert_eq!(test.answer(*own, Ok(Answer::Done)), []);
    let watch = Request::Watch(notes(&room_a), Watch::Rows(Scan::new().into()));
    let sent = test.sent.lock().unwrap()[before..].to_vec();
    assert!(
        matches!(&sent[..], [(_, request)] if *request == watch),
        "{sent:?}"
    );
}

#[test]
fn a_subscription_whose_room_does_not_open_again_keeps_its_error_as_its_last_value_also_once_another_leader_serves_the_tab_before_the_confirmation(
) {
    let mut test = Test::new();
    test.open(&room("room-a"), Ok(Answer::Done));
    let subscription = subscribed(&mut test, 60);
    // A value that the page does not confirm yet; the leader goes away, and the room does not open
    // again with the next: its error waits for the confirmation.
    assert_eq!(test.publish(value_of(60)).len(), 1);
    end(&test, false, None);
    let restored = test.front.found();
    let [(own, ..)] = &restored[..] else {
        panic!("{restored:?}");
    };
    let refused = ClientError::Storage("It does not open".to_string());
    assert_eq!(test.answer(*own, Err(refused.clone())), []);
    // That leader goes away too, and another serves the tab before the page confirms.
    end(&test, false, None);
    let again = test.front.found();
    assert!(again.is_empty(), "{again:?}");
    let failed = Message::Notice(Notice::Value {
        tab: PAGE,
        subscription,
        value: Err(refused),
    });
    assert_eq!(confirmed(&mut test, subscription), [failed]);
    assert_eq!(confirmed(&mut test, subscription), [ended(subscription)]);
}

/// A subscription of `room-a` whose value the page did not confirm, past the 10 s without a leader,
/// and whose room the next leader restored, so that it subscribes again once the page confirms:
/// its id in the front.
fn waits_for_its_confirmation(test: &mut Test) -> u64 {
    test.open(&room("room-a"), Ok(Answer::Done));
    let subscription = subscribed(test, 60);
    assert_eq!(test.publish(value_of(60)).len(), 1);
    end(test, false, None);
    // Its `InUse` waits for that confirmation.
    assert!(test.came(|| test.front.tell()).is_empty());
    let restored = test.front.found();
    let [(own, ..)] = &restored[..] else {
        panic!("{restored:?}");
    };
    assert_eq!(test.answer(*own, Ok(Answer::Done)), []);
    subscription
}

#[test]
fn a_subscription_that_waits_for_a_confirmation_to_subscribe_again_gets_no_in_use_of_before_and_ends_with_a_close_or_a_release_of_its_room(
) {
    // Once the page confirms, it subscribes again, without the `InUse` of the 10 s.
    let mut test = Test::new();
    let subscription = waits_for_its_confirmation(&mut test);
    let page = test.page.lock().unwrap().len();
    let own = test.send(Request::Confirm(subscription)).unwrap();
    assert_eq!(replies(&test.since(page)), [(test.last, Ok(Answer::Done))]);
    let watch = Request::Watch(notes(&room("room-a")), Watch::Rows(Scan::new().into()));
    assert_eq!(last_request(&test), watch);
    assert_eq!(test.answer(own, Ok(Answer::Subscription(90))), []);
    // A `close` of its room that answers, or a `Released` of it, ends it once the page confirms,
    // and it does not subscribe again.
    for released in [false, true] {
        let mut test = Test::new();
        let subscription = waits_for_its_confirmation(&mut test);
        let room_id = room("room-a");
        if released {
            let notice = Message::Notice(Notice::Released { tab: 1, room_id });
            assert_eq!(test.publish(notice.clone()), [notice]);
        } else {
            let close = test.send(Request::Room(room_id, RoomCall::Close));
            let closed = test.answer(close.unwrap(), Ok(Answer::Done));
            assert_eq!(replies(&closed), [(test.last, Ok(Answer::Done))]);
        }
        assert!(test.rooms().is_empty());
        assert_eq!(confirmed(&mut test, subscription), [ended(subscription)]);
        assert!(test.front.state().subscriptions.is_empty());
    }
}

#[test]
fn a_subscription_that_waits_for_its_confirmation_as_that_leader_goes_away_too_subscribes_once_with_the_one_after(
) {
    let mut test = Test::new();
    let subscription = waits_for_its_confirmation(&mut test);
    // That leader goes away too, and the page confirms without a leader.
    end(&test, false, None);
    let before = test.sent.lock().unwrap().len();
    test.send(Request::Confirm(subscription));
    // The one after restores the room, and the subscription subscribes once.
    let restored = test.front.found();
    let [(own, ..)] = &restored[..] else {
        panic!("{restored:?}");
    };
    assert_eq!(test.answer(*own, Ok(Answer::Done)), []);
    let watch = Request::Watch(notes(&room("room-a")), Watch::Rows(Scan::new().into()));
    let sent = test.sent.lock().unwrap()[before..].to_vec();
    let watches = sent.iter().filter(|(_, request)| *request == watch).count();
    assert_eq!(watches, 1, "{sent:?}");
}
