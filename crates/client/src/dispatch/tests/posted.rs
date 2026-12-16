//! The unit tests of the publication of the codec of objects of JavaScript, in a dedicated Worker
//! of a browser with `wasm-bindgen-test`: each type of value there and back, in both modes of the
//! page; a `Uuid` in lowercase; `OutOfRange`, with the table and the column, in a reply and in a
//! value of a subscription; the shape of each message and of each answer, also the diagnosis of a
//! room with its `bigint`s and its worker; each error with its code and its details, against the
//! list of the codes; and what the codec keeps to name a table, and when it lets it go. Through
//! the entry point, in the tests of the entry point.

use super::*;
use crate::dispatch::{PageRow, PageValue, TableCall};
use crate::{Key, Row};
use js_sys::{ArrayBuffer, Function};
use std::collections::BTreeSet;
use wasm_bindgen::JsCast;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};
use zemdb_core::{ClientId, RoomId, SequenceNumber};

wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The value of the expression of JavaScript `source`.
fn js(source: &str) -> JsValue {
    let function = Function::new_no_args(&format!("return ({source});"));
    function.call0(&JsValue::UNDEFINED).unwrap()
}

/// `name` of `object`.
fn get(object: &JsValue, name: &str) -> JsValue {
    Reflect::get(object, &name.into()).unwrap()
}

/// Whether `object` has its own property `name`.
fn has(object: &JsValue, name: &str) -> bool {
    Reflect::has(object, &name.into()).unwrap()
}

/// The names of the own properties of `object`, in order.
fn keys(object: &JsValue) -> Vec<String> {
    let keys = Object::keys(object.unchecked_ref::<Object>());
    keys.iter().map(|key| key.as_string().unwrap()).collect()
}

/// The command of the message `source`, which the codec reads.
fn read(objects: &Objects, source: &str) -> Command {
    let (command, _) = objects.read(&js(source)).expect("a message").unwrap();
    command
}

/// The reply of `id` with `result`.
fn reply(id: u64, result: Result<Answer, ClientError>) -> Message {
    Message::Reply(Reply {
        tab: PAGE_TAB,
        id,
        result,
    })
}

/// The value of a subscription.
fn notice(subscription: u64, value: Result<Answer, ClientError>) -> Message {
    Message::Notice(Notice::Value {
        tab: PAGE_TAB,
        subscription,
        value,
    })
}

/// A codec whose page opened in `mode`.
fn opened(mode: &str) -> Objects {
    let objects = Objects::default();
    let open = format!(
        "{{ id: 1, type: 'open', options: {{ server: 's', person: 'p', directory: 'd', \
         int64: '{mode}' }} }}"
    );
    read(&objects, &open);
    let client_id = ClientId::new("p#1").unwrap();
    objects.message(reply(1, Ok(Answer::ClientId(client_id))));
    objects
}

/// The rows with each value of each type that fits in `mode`.
fn rows(mode: Int64) -> Vec<Row> {
    let ints = match mode {
        Int64::Number => vec![0, 1, -1, 9_007_199_254_740_991, -9_007_199_254_740_991],
        Int64::BigInt => vec![0, -1, i64::MAX, i64::MIN, 9_007_199_254_740_993],
    };
    let floats = [0.5, f64::NAN, f64::INFINITY, f64::NEG_INFINITY, f64::MAX];
    let times = [
        0,
        -1,
        8_640_000_000_000_000,
        -8_640_000_000_000_000,
        1_700_000_000_123,
    ];
    let uuids = [
        [0u8; 16],
        [0xab; 16],
        [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0, 0, 0, 0, 0, 0, 0xfe, 0xff,
        ],
    ];
    let strings = ["", "plain", "ñandú 😀 \u{0}"];
    let bytes: [&[u8]; 3] = [&[], &[0, 255], &[7; 1000]];
    (0..6)
        .map(|i| {
            Row::new()
                .with("id", ints[i % ints.len()])
                .with("int", ints[(i + 1) % ints.len()])
                .with("float", floats[i % floats.len()])
                .with("time", Value::Timestamp(times[i % times.len()]))
                .with("uuid", Value::Uuid(uuids[i % uuids.len()]))
                .with("string", strings[i % strings.len()])
                .with("bytes", bytes[i % bytes.len()])
                .with("bool", i % 2 == 0)
        })
        .chain([Row::new()
            .with("id", 3)
            .with("int", Value::Null)
            .with("time", Value::Null)
            // A `-0`, as a value that the facade did not build may hold it.
            .with("float", Value::Float(-0.0))])
        .collect()
}

/// A `Uuid` as the page writes it: in lowercase, with hyphens.
fn uuid_text(bytes: &[u8; 16]) -> String {
    let hex: Vec<String> = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    let [a, b, c, d, e] = [0..4, 4..6, 6..8, 8..10, 10..16].map(|range| hex[range].concat());
    format!("{a}-{b}-{c}-{d}-{e}")
}

/// The value of the page that `value` reads back as, in `mode`: what the page posted, unchanged.
fn as_page(value: &Value, mode: Int64) -> PageValue {
    match value {
        Value::Null => PageValue::Null,
        Value::Bool(bool) => PageValue::Bool(*bool),
        Value::Int(int) => match mode {
            Int64::Number => PageValue::Number(*int as f64),
            Int64::BigInt => PageValue::BigInt(*int),
        },
        Value::Float(float) => PageValue::Number(*float),
        Value::Timestamp(time) => PageValue::Date(*time as f64),
        Value::Uuid(bytes) => PageValue::String(uuid_text(bytes)),
        Value::String(string) => PageValue::String(string.to_string()),
        Value::Bytes(bytes) => PageValue::Bytes(bytes.to_vec()),
    }
}

/// Whether `value`, posted, is of the kind of JavaScript of `of`, in `mode`.
fn of_its_kind(value: &JsValue, of: &Value, mode: Int64) -> bool {
    match of {
        Value::Null => value.is_null(),
        Value::Bool(_) => value.as_bool().is_some(),
        Value::Int(_) if mode == Int64::BigInt => value.is_bigint(),
        Value::Int(_) | Value::Float(_) => value.as_f64().is_some(),
        Value::Timestamp(_) => value.is_instance_of::<Date>(),
        Value::Uuid(_) | Value::String(_) => value.is_string(),
        Value::Bytes(_) => value.is_instance_of::<Uint8Array>(),
    }
}

#[wasm_bindgen_test]
fn each_type_goes_there_and_back_in_both_modes() {
    for (mode, name) in [(Int64::Number, "number"), (Int64::BigInt, "bigint")] {
        let objects = opened(name);
        read(
            &objects,
            "{ id: 2, type: 'scan', roomId: 'r', table: 'kinds' }",
        );
        let rows = rows(mode);
        let posted = objects.message(reply(2, Ok(Answer::Rows(rows.clone()))));
        let posted: Array = get(&posted, "value").unchecked_into();
        assert_eq!(posted.length() as usize, rows.len());
        for (row, object) in rows.iter().zip(posted.iter()) {
            assert_eq!(keys(&object).len(), row.len());
            for (column, value) in row.iter() {
                let got = get(&object, column);
                assert!(
                    of_its_kind(&got, value, mode),
                    "{column} in {name}: {got:?}"
                );
            }
            // Back, as the page writes it: each value as it was posted, with its bits.
            let message = Object::new();
            Reflect::set(&message, &"id".into(), &3.into()).unwrap();
            Reflect::set(&message, &"type".into(), &"insert".into()).unwrap();
            Reflect::set(&message, &"roomId".into(), &"r".into()).unwrap();
            Reflect::set(&message, &"table".into(), &"kinds".into()).unwrap();
            Reflect::set(&message, &"row".into(), &object).unwrap();
            let (back, _) = objects.read(&message).unwrap().unwrap();
            let Request::Table(_, TableCall::Insert(page)) = back.request else {
                panic!("{back:?}");
            };
            let expected: PageRow = row
                .iter()
                .map(|(column, value)| (column.clone(), as_page(value, mode)))
                .collect();
            assert_eq!(page, expected, "in {name}");
        }
    }
}

#[wasm_bindgen_test]
fn a_uuid_reads_in_lowercase_with_hyphens() {
    let objects = opened("number");
    read(
        &objects,
        "{ id: 2, type: 'get', roomId: 'r', table: 'kinds', key: { id: 1 } }",
    );
    let uuid = Value::parse_uuid("0123ABCD89ABCDEF0123456789ABCDEF").unwrap();
    let row = Row::new().with("uuid", Value::Uuid(uuid));
    let posted = objects.message(reply(2, Ok(Answer::Row(Some(row)))));
    let uuid = get(&get(&posted, "value"), "uuid");
    assert_eq!(
        uuid.as_string().unwrap(),
        "0123abcd-89ab-cdef-0123-456789abcdef"
    );
}

/// Whether `error` is the `OutOfRange` of `column` of `table`, without the value `value`.
fn out_of_range(error: &JsValue, table: &str, column: &str, value: &str) -> bool {
    let details = get(error, "details");
    let message = get(error, "message").as_string().unwrap();
    get(error, "code").as_string().as_deref() == Some("OutOfRange")
        && get(&details, "table").as_string().as_deref() == Some(table)
        && get(&details, "column").as_string().as_deref() == Some(column)
        && message.contains(&format!("'{table}'"))
        && message.contains(&format!("'{column}'"))
        && !message.contains(value)
}

#[wasm_bindgen_test]
fn a_value_past_the_range_of_the_page_is_out_of_range_in_a_reply_and_in_a_subscription() {
    let past = [
        (
            "number",
            "int",
            Value::Int(9_007_199_254_740_992),
            "9007199254740992",
        ),
        (
            "number",
            "int",
            Value::Int(-9_007_199_254_740_992),
            "9007199254740992",
        ),
        ("number", "int", Value::Int(i64::MIN), "9223372036854775808"),
        (
            "number",
            "time",
            Value::Timestamp(8_640_000_000_000_001),
            "8640000000000001",
        ),
        (
            "bigint",
            "time",
            Value::Timestamp(-8_640_000_000_000_001),
            "8640000000000001",
        ),
        (
            "bigint",
            "time",
            Value::Timestamp(i64::MIN),
            "9223372036854775808",
        ),
    ];
    for (mode, column, value, text) in past {
        let objects = opened(mode);
        // In a reply.
        read(
            &objects,
            "{ id: 2, type: 'get', roomId: 'r', table: 'kinds', key: { id: 1 } }",
        );
        let row = Row::new().with("id", 1).with(column, value.clone());
        let posted = objects.message(reply(2, Ok(Answer::Row(Some(row.clone())))));
        assert!(!has(&posted, "value"), "{mode} {value:?}");
        assert!(
            out_of_range(&get(&posted, "error"), "kinds", column, text),
            "{mode} {value:?}"
        );
        // In a key, that of an insert.
        read(
            &objects,
            "{ id: 3, type: 'insert', roomId: 'r', table: 'kinds', row: {} }",
        );
        let key = Key::new().with(column, value.clone());
        let posted = objects.message(reply(3, Ok(Answer::Key(key))));
        assert!(out_of_range(&get(&posted, "error"), "kinds", column, text));
        // In a value of a subscription, among other rows.
        read(
            &objects,
            "{ id: 4, type: 'watchScan', roomId: 'r', table: 'kinds' }",
        );
        objects.message(reply(4, Ok(Answer::Subscription(9))));
        let rows = vec![Row::new().with("id", 0), row];
        let posted = objects.message(notice(9, Ok(Answer::Rows(rows))));
        assert_eq!(get(&posted, "subscription").as_f64(), Some(9.0));
        assert!(out_of_range(&get(&posted, "error"), "kinds", column, text));
    }
    // In the mode `bigint`, every `Int` fits.
    let objects = opened("bigint");
    read(
        &objects,
        "{ id: 2, type: 'get', roomId: 'r', table: 'kinds', key: { id: 1 } }",
    );
    let row = Row::new().with("int", i64::MIN);
    let posted = objects.message(reply(2, Ok(Answer::Row(Some(row)))));
    let int = get(&get(&posted, "value"), "int");
    assert_eq!(i64::try_from(int).unwrap(), i64::MIN);
}

#[wasm_bindgen_test]
fn the_mode_of_the_page_holds_once_its_open_opened() {
    let row = || Ok(Answer::Row(Some(Row::new().with("int", 5))));
    let get_row = "{ id: 2, type: 'get', roomId: 'r', table: 'kinds', key: { id: 1 } }";
    // By default, `number`.
    let objects = Objects::default();
    read(&objects, get_row);
    let posted = objects.message(reply(2, row()));
    assert_eq!(get(&get(&posted, "value"), "int").as_f64(), Some(5.0));
    // An open that fails leaves the mode as it was.
    let open = "{ id: 1, type: 'open', options: { server: 's', person: 'p', directory: 'd', \
                int64: 'bigint' } }";
    read(&objects, open);
    let failed = Err(ClientError::Config("it opened".into()));
    objects.message(reply(1, failed));
    read(&objects, get_row);
    let posted = objects.message(reply(2, row()));
    assert_eq!(get(&get(&posted, "value"), "int").as_f64(), Some(5.0));
    // One that opens takes it.
    let objects = opened("bigint");
    read(&objects, get_row);
    let posted = objects.message(reply(2, row()));
    assert!(get(&get(&posted, "value"), "int").is_bigint());
}

#[wasm_bindgen_test]
fn each_message_and_each_answer_has_its_shape() {
    let objects = opened("number");
    let room_id = RoomId::new("room-1").unwrap();
    // A reply without a value.
    let posted = objects.message(reply(5, Ok(Answer::Done)));
    assert_eq!(keys(&posted), ["type", "id"]);
    assert_eq!(get(&posted, "type").as_string().unwrap(), "reply");
    assert_eq!(get(&posted, "id").as_f64(), Some(5.0));
    // The client id, a row that the replica lacks, the id of a subscription.
    let client_id = ClientId::new("ana#1").unwrap();
    let posted = objects.message(reply(6, Ok(Answer::ClientId(client_id))));
    assert_eq!(get(&posted, "value").as_string().unwrap(), "ana#1");
    let posted = objects.message(reply(7, Ok(Answer::Row(None))));
    assert!(has(&posted, "value") && get(&posted, "value").is_null());
    let posted = objects.message(reply(8, Ok(Answer::Subscription(12))));
    assert_eq!(get(&posted, "value").as_f64(), Some(12.0));
    // The rows of a scan, an array, and a key; a column named `__proto__` is a column.
    let row = Row::new().with("__proto__", 1).with("b", "x");
    let posted = objects.message(reply(9, Ok(Answer::Rows(vec![row.clone(), Row::new()]))));
    let rows: Array = get(&posted, "value").unchecked_into();
    assert_eq!(rows.length(), 2);
    assert_eq!(keys(&rows.get(0)), ["__proto__", "b"]);
    assert_eq!(get(&rows.get(0), "__proto__").as_f64(), Some(1.0));
    assert_eq!(
        Object::get_prototype_of(&rows.get(0)),
        Object::get_prototype_of(&Object::new())
    );
    assert!(keys(&rows.get(1)).is_empty());
    let posted = objects.message(reply(10, Ok(Answer::Key(Key::new().with("id", 4)))));
    assert_eq!(keys(&get(&posted, "value")), ["id"]);
    // The notices.
    let ended = Message::Notice(Notice::Ended {
        tab: PAGE_TAB,
        subscription: 3,
    });
    let posted = objects.message(ended);
    assert_eq!(keys(&posted), ["type", "subscription"]);
    assert_eq!(get(&posted, "type").as_string().unwrap(), "ended");
    let token = Message::Notice(Notice::Token {
        tab: PAGE_TAB,
        request: 4,
        client_id: ClientId::new("ana#1").unwrap(),
        room_id: room_id.clone(),
    });
    let posted = objects.message(token);
    assert_eq!(keys(&posted), ["type", "request", "clientId", "roomId"]);
    assert_eq!(get(&posted, "request").as_f64(), Some(4.0));
    assert_eq!(get(&posted, "clientId").as_string().unwrap(), "ana#1");
    assert_eq!(get(&posted, "roomId").as_string().unwrap(), "room-1");
    let released = Message::Notice(Notice::Released {
        tab: PAGE_TAB,
        room_id,
    });
    let posted = objects.message(released);
    assert_eq!(keys(&posted), ["type", "roomId"]);
    assert_eq!(get(&posted, "type").as_string().unwrap(), "released");
    // A value and an error of a subscription.
    let posted = objects.message(notice(3, Ok(Answer::Row(None))));
    assert_eq!(keys(&posted), ["type", "subscription", "value"]);
    let posted = objects.message(notice(3, Err(ClientError::RowMissing)));
    assert_eq!(keys(&posted), ["type", "subscription", "error"]);
}

#[wasm_bindgen_test]
fn the_bytes_of_a_value_are_a_copy_out_of_the_memory_of_the_module() {
    let objects = opened("number");
    let row = Row::new().with("bytes", &[1u8, 2, 3][..]);
    let posted = objects.message(reply(2, Ok(Answer::Row(Some(row)))));
    let bytes: Uint8Array = get(&get(&posted, "value"), "bytes").unchecked_into();
    assert_eq!(bytes.to_vec(), [1, 2, 3]);
    let memory: ArrayBuffer = get(&wasm_bindgen::memory(), "buffer").unchecked_into();
    assert_ne!(JsValue::from(bytes.buffer()), JsValue::from(memory));
    assert_eq!(bytes.buffer().byte_length(), 3);
}

/// The diagnosis of a room, with `worker`.
fn status(worker: Option<WorkerStatus>) -> RoomStatus {
    RoomStatus {
        head_seq: SequenceNumber::new(u64::MAX - 1),
        epoch: (1 << 60) + 1,
        registered: true,
        failed_closed: false,
        writes_in_flight: 3,
        retained: 4,
        worker,
        watches: 5,
    }
}

#[wasm_bindgen_test]
fn the_diagnosis_of_a_room_has_its_bigints_its_counts_and_its_worker() {
    let objects = opened("number");
    let posted = objects.message(reply(2, Ok(Answer::Status(status(None)))));
    let value = get(&posted, "value");
    assert_eq!(
        keys(&value),
        [
            "headSeq",
            "epoch",
            "registered",
            "failedClosed",
            "writesInFlight",
            "retained",
            "worker",
            "watches"
        ]
    );
    assert_eq!(u64::try_from(get(&value, "headSeq")).unwrap(), u64::MAX - 1);
    assert_eq!(u64::try_from(get(&value, "epoch")).unwrap(), (1 << 60) + 1);
    assert_eq!(get(&value, "registered").as_bool(), Some(true));
    assert_eq!(get(&value, "failedClosed").as_bool(), Some(false));
    assert_eq!(get(&value, "writesInFlight").as_f64(), Some(3.0));
    assert_eq!(get(&value, "retained").as_f64(), Some(4.0));
    assert_eq!(get(&value, "watches").as_f64(), Some(5.0));
    assert!(get(&value, "worker").is_null());
    // In the mode `bigint` too, and with a worker.
    let objects = opened("bigint");
    let worker = WorkerStatus {
        freshness: Freshness::Live,
        effective: Freshness::Periodic,
        stream_open: false,
        running: true,
        connected: None,
        last_error: Some(ClientError::Offline(RoomId::new("room-1").unwrap())),
    };
    let posted = objects.message(reply(2, Ok(Answer::Status(status(Some(worker.clone()))))));
    let of = get(&get(&posted, "value"), "worker");
    assert_eq!(
        keys(&of),
        [
            "freshness",
            "effective",
            "streamOpen",
            "running",
            "connected",
            "lastError"
        ]
    );
    assert_eq!(get(&of, "freshness").as_string().unwrap(), "live");
    assert_eq!(get(&of, "effective").as_string().unwrap(), "periodic");
    assert_eq!(get(&of, "streamOpen").as_bool(), Some(false));
    assert_eq!(get(&of, "running").as_bool(), Some(true));
    assert!(get(&of, "connected").is_null());
    let last = get(&of, "lastError");
    assert_eq!(get(&last, "code").as_string().unwrap(), "Offline");
    assert_eq!(
        get(&get(&last, "details"), "roomId").as_string().unwrap(),
        "room-1"
    );
    let worker = WorkerStatus {
        freshness: Freshness::Manual,
        connected: Some(true),
        last_error: None,
        ..worker
    };
    let posted = objects.message(reply(2, Ok(Answer::Status(status(Some(worker))))));
    let of = get(&get(&posted, "value"), "worker");
    assert_eq!(get(&of, "freshness").as_string().unwrap(), "manual");
    assert_eq!(get(&of, "connected").as_bool(), Some(true));
    assert!(get(&of, "lastError").is_null());
}

/// The details of an error, by their names.
type Details = Vec<(&'static str, &'static str)>;

#[wasm_bindgen_test]
fn each_error_has_its_code_and_its_details_and_the_codes_are_those_of_the_list() {
    let room = || RoomId::new("room-1").unwrap();
    let named = |constraint: &str| constraint.to_string();
    let violations = [
        (
            Violation::Unique {
                constraint: named("u"),
            },
            "unique",
            Some("u"),
        ),
        (
            Violation::ForeignKey {
                constraint: named("f"),
            },
            "foreignKey",
            Some("f"),
        ),
        (
            Violation::Restrict {
                constraint: named("r"),
            },
            "restrict",
            Some("r"),
        ),
        (Violation::Duplicate, "duplicate", None),
        (Violation::NotOwner, "notOwner", None),
    ];
    let mut cases: Vec<(ClientError, &str, Details)> = vec![
        (ClientError::Config("c".into()), "Config", vec![]),
        (ClientError::Storage("s".into()), "Storage", vec![]),
        (
            ClientError::RoomClosed(room()),
            "RoomClosed",
            vec![("roomId", "room-1")],
        ),
        (ClientError::Network("n".into()), "Network", vec![]),
        (
            ClientError::FailedClosed(room()),
            "FailedClosed",
            vec![("roomId", "room-1")],
        ),
        (ClientError::RowMissing, "RowMissing", vec![]),
        (ClientError::OutcomeUnknown, "OutcomeUnknown", vec![]),
        (ClientError::Validation("v".into()), "Validation", vec![]),
        (
            ClientError::InvalidOperation("i".into()),
            "InvalidOperation",
            vec![],
        ),
        (ClientError::Crypto("c".into()), "Crypto", vec![]),
        (ClientError::Decryption("d".into()), "Decryption", vec![]),
        (
            ClientError::Offline(room()),
            "Offline",
            vec![("roomId", "room-1")],
        ),
        (ClientError::InUse("u".into()), "InUse", vec![]),
        (
            ClientError::PrecheckFailed(Rejection::RowMissing),
            "PrecheckFailed",
            vec![("violation", "rowMissing")],
        ),
    ];
    for (violation, kind, constraint) in violations {
        let mut details = vec![("violation", kind)];
        details.extend(constraint.map(|constraint| ("constraint", constraint)));
        let precheck = ClientError::PrecheckFailed(Rejection::Constraint(violation.clone()));
        cases.push((precheck, "PrecheckFailed", details.clone()));
        cases.push((
            ClientError::ConstraintViolation(violation),
            "ConstraintViolation",
            details,
        ));
    }
    let mut codes = BTreeSet::new();
    for (err, code, details) in cases {
        let posted = error(&err);
        assert_eq!(keys(&posted), ["code", "message", "details"]);
        assert_eq!(get(&posted, "code").as_string().unwrap(), code, "{err:?}");
        assert_eq!(
            get(&posted, "message").as_string().unwrap(),
            err.to_string()
        );
        let got = get(&posted, "details");
        let names: Vec<_> = details.iter().map(|(name, _)| name.to_string()).collect();
        assert_eq!(keys(&got), names, "{err:?}");
        for (name, value) in details {
            assert_eq!(get(&got, name).as_string().unwrap(), value, "{err:?}");
        }
        codes.insert(code.to_string());
    }
    // The codes of the package.
    codes.insert("OutOfRange".into());
    codes.insert("Terminated".into());
    let listed: BTreeSet<_> = ERROR_CODES.iter().map(|code| code.to_string()).collect();
    assert_eq!(listed.len(), ERROR_CODES.len(), "a code twice");
    assert_eq!(codes, listed);
}

/// How many commands in flight and subscriptions the codec keeps.
fn kept(objects: &Objects) -> (usize, usize) {
    let kept = objects.kept.borrow();
    (kept.commands.len(), kept.subscriptions.len())
}

#[wasm_bindgen_test]
fn what_the_codec_keeps_to_name_a_table_goes_in_each_case() {
    let objects = opened("number");
    assert_eq!(kept(&objects), (0, 0));
    // A command that names no table keeps nothing; one of a table, until its reply.
    read(&objects, "{ id: 2, type: 'status', roomId: 'r' }");
    read(&objects, "{ id: 3, type: 'confirm', subscription: 1 }");
    assert_eq!(kept(&objects), (0, 0));
    read(
        &objects,
        "{ id: 2, type: 'delete', roomId: 'r', table: 't', key: { id: 1 } }",
    );
    assert_eq!(kept(&objects), (1, 0));
    objects.message(reply(2, Err(ClientError::RowMissing)));
    assert_eq!(kept(&objects), (0, 0));
    // A subscription that fails keeps nothing.
    read(
        &objects,
        "{ id: 2, type: 'watch', roomId: 'r', table: 't', key: { id: 1 } }",
    );
    objects.message(reply(
        2,
        Err(ClientError::RoomClosed(RoomId::new("r").unwrap())),
    ));
    assert_eq!(kept(&objects), (0, 0));
    // Four subscriptions, of two rooms.
    let watch = |id: u64, room: &str, subscription: u64| {
        let source = format!("{{ id: {id}, type: 'watchScan', roomId: '{room}', table: 't' }}");
        read(&objects, &source);
        objects.message(reply(id, Ok(Answer::Subscription(subscription))));
    };
    watch(2, "a", 10);
    watch(3, "a", 11);
    watch(4, "b", 12);
    watch(5, "b", 13);
    assert_eq!(kept(&objects), (0, 4));
    // Its end.
    let ended = |subscription| {
        Message::Notice(Notice::Ended {
            tab: PAGE_TAB,
            subscription,
        })
    };
    objects.message(ended(10));
    assert_eq!(kept(&objects), (0, 3));
    // The reply to its `unwatch`, not before, also one that fails, as the front of the tab
    // ends it then.
    read(&objects, "{ id: 6, type: 'unwatch', subscription: 13 }");
    assert_eq!(kept(&objects), (1, 3));
    objects.message(reply(6, Err(ClientError::InUse("full".into()))));
    assert_eq!(kept(&objects), (0, 2));
    let posted = objects.message(notice(12, Ok(Answer::Rows(Vec::new()))));
    assert!(has(&posted, "value"));
    // The `released` of its room, which keeps those of the others.
    let released = |room: &str| {
        Message::Notice(Notice::Released {
            tab: PAGE_TAB,
            room_id: RoomId::new(room).unwrap(),
        })
    };
    objects.message(released("a"));
    assert_eq!(kept(&objects), (0, 1));
    assert!(objects.kept.borrow().subscriptions.contains_key(&12));
    // The reply to the `shutdown`, whatever it answers, as the front of the tab ends them then.
    watch(7, "c", 14);
    read(&objects, "{ id: 8, type: 'shutdown' }");
    assert_eq!(kept(&objects), (1, 2));
    objects.message(reply(8, Err(ClientError::Storage("it failed".into()))));
    assert_eq!(kept(&objects), (0, 0));
    watch(9, "c", 15);
    read(&objects, "{ id: 10, type: 'shutdown' }");
    objects.message(reply(10, Ok(Answer::Done)));
    assert_eq!(kept(&objects), (0, 0));
    // A message that does not read keeps nothing.
    let refused = objects.read(&js("{ id: 9, type: 'get', roomId: 'r', table: 't' }"));
    assert!(matches!(refused, Some(Err(_))));
    assert_eq!(kept(&objects), (0, 0));
}
