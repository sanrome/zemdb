//! The unit tests of the reading of the codec of objects of JavaScript, in a dedicated Worker of a
//! browser with `wasm-bindgen-test`: each command, from the objects that a page posts, with the
//! options of an `open` and its mode; each kind of value of a column, also those that cannot be
//! represented (a lone surrogate, a `bigint` past 64 bits, a value of no column), and a lone
//! surrogate in what names something; `undefined` as absent; what is not a message, and a message
//! that does not convert; the key next to its command; the `limit` of a scan; and the limits of a
//! command, in UTF-8 bytes and in columns, before anything is copied.

use super::*;
use crate::Scan;
use js_sys::{ArrayBuffer, Function};
use std::ops::Bound;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};

wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The value of the expression of JavaScript `source`.
fn js(source: &str) -> JsValue {
    let function = Function::new_no_args(&format!("return ({source});"));
    function.call0(&JsValue::UNDEFINED).unwrap()
}

/// The command of the message `source`, which converts.
fn command(source: &str) -> Read {
    let (_, read) = read_object(&js(source)).expect("a message");
    read.unwrap()
}

/// The error of the message `source`, of the id 7, which does not convert.
fn refused(source: &str) -> ClientError {
    let (id, read) = read_object(&js(source)).expect("a message");
    assert_eq!(id, 7);
    read.unwrap_err()
}

/// Whether `err` is `Config`.
fn is_config(err: &ClientError) -> bool {
    matches!(err, ClientError::Config(_))
}

fn room() -> RoomId {
    RoomId::new("r").unwrap()
}

fn table() -> Table {
    Table {
        room_id: room(),
        name: "t".to_string(),
    }
}

fn of(id: u64, request: Request) -> Command {
    Command {
        tab: PAGE_TAB,
        id,
        request,
    }
}

#[wasm_bindgen_test]
fn the_commands_of_a_client_and_of_a_room_read_from_their_objects() {
    let open = command(
        "{ id: 1, type: 'open', options: { server: 'https://s', person: 'p', directory: 'd' } }",
    );
    let config = DispatchConfig::new("p", "https://s", "d");
    assert_eq!(open.command, of(1, Request::Open(Box::new(config))));
    assert_eq!(open.int64, Some(Int64::Number));
    assert!(open.beside.is_undefined());
    let cases = [
        ("{ id: 2, type: 'clientId' }", Request::ClientId),
        ("{ id: 3, type: 'shutdown' }", Request::Shutdown),
        (
            "{ id: 4, type: 'room', roomId: 'r' }",
            Request::Room(room(), RoomCall::Open),
        ),
        (
            "{ id: 5, type: 'close', roomId: 'r' }",
            Request::Room(room(), RoomCall::Close),
        ),
        (
            "{ id: 6, type: 'discard', roomId: 'r' }",
            Request::Room(room(), RoomCall::Discard),
        ),
        (
            "{ id: 7, type: 'status', roomId: 'r' }",
            Request::Room(room(), RoomCall::Status),
        ),
        (
            "{ id: 8, type: 'sync', roomId: 'r' }",
            Request::Room(room(), RoomCall::Sync),
        ),
        (
            "{ id: 9, type: 'setFreshness', roomId: 'r', freshness: 'live' }",
            Request::Room(room(), RoomCall::SetFreshness(Freshness::Live)),
        ),
        (
            "{ id: 10, type: 'removeKey', roomId: 'r' }",
            Request::RemoveKey(room()),
        ),
        (
            "{ id: 11, type: 'unwatch', subscription: 3 }",
            Request::Unwatch(3),
        ),
        (
            "{ id: 12, type: 'confirm', subscription: 4 }",
            Request::Confirm(4),
        ),
        (
            "{ id: 13, type: 'token', request: 5, token: 'jwt' }",
            Request::Token(5, Some("jwt".to_string())),
        ),
        (
            "{ id: 14, type: 'token', request: 6, token: null }",
            Request::Token(6, None),
        ),
        (
            "{ id: 15, type: 'token', request: 6 }",
            Request::Token(6, None),
        ),
    ];
    for (source, request) in cases {
        let read = command(source);
        assert_eq!(read.command.request, request, "{source}");
        assert_eq!(read.int64, None);
    }
    // The largest id of a message.
    let read = command("{ id: Number.MAX_SAFE_INTEGER, type: 'clientId' }");
    assert_eq!(read.command.id, (1 << 53) - 1);
    // A freshness of each mode.
    for (mode, freshness) in [
        ("periodic", Freshness::Periodic),
        ("manual", Freshness::Manual),
    ] {
        let source = format!("{{ id: 1, type: 'setFreshness', roomId: 'r', freshness: '{mode}' }}");
        let call = RoomCall::SetFreshness(freshness);
        assert_eq!(
            command(&source).command.request,
            Request::Room(room(), call)
        );
    }
}

#[wasm_bindgen_test]
fn the_options_of_an_open_read_with_their_names_in_camel_case_and_the_mode_of_the_page() {
    let read = command(
        "{ id: 1, type: 'open', options: {
            server: 'https://s', person: 'p', directory: 'd', share: true, int64: 'bigint',
            freshness: 'manual', precheck: false, writeTimeout: 1001, backoffBase: 1002,
            backoffMax: 1003, heartbeatInterval: 1004, retryBase: 1005, retryMax: 1006,
            eventsRetry: Number.MAX_SAFE_INTEGER, idleTimeout: 1008, maxSnapshotBytes: 2 ** 40,
            maxStreams: 4294967295, token: () => null,
        } }",
    );
    let mut config = DispatchConfig::new("p", "https://s", "d");
    config.share = true;
    config.client.freshness = Freshness::Manual;
    config.client.precheck = false;
    config.client.write_timeout = Duration::from_millis(1001);
    config.client.backoff_base = Duration::from_millis(1002);
    config.client.backoff_max = Duration::from_millis(1003);
    config.client.heartbeat_interval = Duration::from_millis(1004);
    config.client.retry_base = Duration::from_millis(1005);
    config.client.retry_max = Duration::from_millis(1006);
    config.client.events_retry = Duration::from_millis((1 << 53) - 1);
    config.idle_timeout = Duration::from_millis(1008);
    config.client.max_snapshot_bytes = 1 << 40;
    config.max_streams = u32::MAX;
    assert_eq!(read.command.request, Request::Open(Box::new(config)));
    assert_eq!(read.int64, Some(Int64::BigInt));
    let numbers = command(
        "{ id: 1, type: 'open', options: { server: 's', person: 'p', directory: 'd', int64: 'number' } }",
    );
    assert_eq!(numbers.int64, Some(Int64::Number));
    // An option that does not convert, and one that the open needs.
    for options in [
        "server: 's', person: 'p'",
        "server: 's', person: 'p', directory: 4",
        "server: 's', person: 'p', directory: 'd', int64: 'BigInt'",
        "server: 's', person: 'p', directory: 'd', share: 1",
        "server: 's', person: 'p', directory: 'd', freshness: 'often'",
        "server: 's', person: 'p', directory: 'd', writeTimeout: -1",
        "server: 's', person: 'p', directory: 'd', writeTimeout: 1.5",
        "server: 's', person: 'p', directory: 'd', writeTimeout: Infinity",
        "server: 's', person: 'p', directory: 'd', writeTimeout: 1n",
        "server: 's', person: 'p', directory: 'd', maxSnapshotBytes: 2 ** 53",
        "server: 's', person: 'p', directory: 'd', maxStreams: 4294967296",
    ] {
        let err = refused(&format!(
            "{{ id: 7, type: 'open', options: {{ {options} }} }}"
        ));
        assert!(is_config(&err), "{options}: {err:?}");
    }
    assert!(is_config(&refused("{ id: 7, type: 'open' }")));
    assert!(is_config(&refused("{ id: 7, type: 'open', options: 'd' }")));
}

#[wasm_bindgen_test]
fn the_calls_of_a_table_read_with_their_rows_their_keys_and_their_scans() {
    let key = PageKey::new().with("k", PageValue::Number(1.0));
    let row = PageRow::new()
        .with("k", PageValue::Number(1.0))
        .with("v", PageValue::String("a".into()));
    let changes = PageRow::new().with("v", PageValue::Null);
    let cases = [
        (
            "{ id: 1, type: 'get', roomId: 'r', table: 't', key: { k: 1 } }",
            Request::Table(table(), TableCall::Get(key.clone())),
        ),
        (
            "{ id: 1, type: 'insert', roomId: 'r', table: 't', row: { k: 1, v: 'a' } }",
            Request::Table(table(), TableCall::Insert(row)),
        ),
        (
            "{ id: 1, type: 'update', roomId: 'r', table: 't', key: { k: 1 }, changes: { v: null } }",
            Request::Table(table(), TableCall::Update(key.clone(), changes)),
        ),
        (
            "{ id: 1, type: 'delete', roomId: 'r', table: 't', key: { k: 1 } }",
            Request::Table(table(), TableCall::Delete(key.clone())),
        ),
        (
            "{ id: 1, type: 'watch', roomId: 'r', table: 't', key: { k: 1 } }",
            Request::Watch(table(), Watch::Row(key.clone())),
        ),
        (
            "{ id: 1, type: 'scan', roomId: 'r', table: 't' }",
            Request::Table(table(), TableCall::Scan(Scan::new().into())),
        ),
        (
            "{ id: 1, type: 'watchScan', roomId: 'r', table: 't', scan: {} }",
            Request::Watch(table(), Watch::Rows(Scan::new().into())),
        ),
    ];
    for (source, request) in cases {
        assert_eq!(command(source).command.request, request, "{source}");
    }
    let scan = command(
        "{ id: 1, type: 'scan', roomId: 'r', table: 't', scan: {
            from: { key: { k: 1 } }, to: { key: { k: 9 }, exclusive: true }, backward: true,
            limit: 4294967295, columns: ['k', 'v'],
        } }",
    );
    let expected = PageScan {
        start: Bound::Included(key),
        end: Bound::Excluded(PageKey::new().with("k", PageValue::Number(9.0))),
        direction: Direction::Backward,
        limit: Some(u32::MAX as usize),
        columns: Some(vec!["k".to_string(), "v".to_string()]),
    };
    assert_eq!(
        scan.command.request,
        Request::Table(table(), TableCall::Scan(expected))
    );
    let inclusive = command(
        "{ id: 1, type: 'scan', roomId: 'r', table: 't', scan: { from: { key: {}, exclusive: false }, backward: false } }",
    );
    let mut expected = PageScan::from(Scan::new());
    expected.start = Bound::Included(PageKey::new());
    assert_eq!(
        inclusive.command.request,
        Request::Table(table(), TableCall::Scan(expected))
    );
}

#[wasm_bindgen_test]
fn each_kind_of_value_of_a_column_reads_as_its_value_of_the_page() {
    let read = command(
        "{ id: 1, type: 'insert', roomId: 'r', table: 't', row: {
            null: null, true: true, false: false, number: 1.5, zero: -0, nan: NaN,
            infinity: -Infinity, min: -(2n ** 63n), max: 2n ** 63n - 1n, string: 'añ€😀',
            empty: '', bytes: new Uint8Array([1, 2, 3]),
            view: new Uint8Array(new Uint8Array([9, 8, 7, 6]).buffer, 1, 2),
            none: new Uint8Array(new ArrayBuffer(0)), date: new Date(-1), invalid: new Date(NaN),
            far: new Date(8.64e15),
        } }",
    );
    let Request::Table(_, TableCall::Insert(row)) = read.command.request else {
        panic!("an insert");
    };
    let expected = [
        ("null", PageValue::Null),
        ("true", PageValue::Bool(true)),
        ("false", PageValue::Bool(false)),
        ("number", PageValue::Number(1.5)),
        ("zero", PageValue::Number(-0.0)),
        ("nan", PageValue::Number(f64::NAN)),
        ("infinity", PageValue::Number(f64::NEG_INFINITY)),
        ("min", PageValue::BigInt(i64::MIN)),
        ("max", PageValue::BigInt(i64::MAX)),
        ("string", PageValue::String("añ€😀".to_string())),
        ("empty", PageValue::String(String::new())),
        ("bytes", PageValue::Bytes(vec![1, 2, 3])),
        ("view", PageValue::Bytes(vec![8, 7])),
        ("none", PageValue::Bytes(Vec::new())),
        ("date", PageValue::Date(-1.0)),
        ("invalid", PageValue::Date(f64::NAN)),
        ("far", PageValue::Date(8.64e15)),
    ];
    assert_eq!(row.len(), expected.len());
    for (column, value) in expected {
        // By their bits: `-0` and `NaN` too.
        assert_eq!(row.get(column), Some(&value), "{column}");
    }
}

#[wasm_bindgen_test]
fn a_value_that_cannot_be_represented_is_an_invalid_operation_with_its_table_and_its_column() {
    for value in [
        "'a\\ud800b'",
        "'\\udc00'",
        "'a\\ud800'",
        "'\\udc00\\ud800'",
        "2n ** 63n",
        "-(2n ** 63n) - 1n",
        "[1]",
        "{ a: 1 }",
        "new Uint16Array(1)",
        "new ArrayBuffer(1)",
        "new Map()",
    ] {
        let source = format!(
            "{{ id: 7, type: 'insert', roomId: 'r', table: 'notes', row: {{ body: {value} }} }}"
        );
        let ClientError::InvalidOperation(why) = refused(&source) else {
            panic!("{value}: not an invalid operation");
        };
        assert!(why.contains("'notes'") && why.contains("'body'"), "{why}");
        assert!(!why.contains("ud800") && !why.contains('\u{fffd}'), "{why}");
    }
    // Also in a key, in the changes, and in a bound of a scan.
    for source in [
        "{ id: 7, type: 'get', roomId: 'r', table: 'notes', key: { body: 2n ** 64n } }",
        "{ id: 7, type: 'update', roomId: 'r', table: 'notes', key: { k: 1 }, changes: { body: '\\ud800' } }",
        "{ id: 7, type: 'watchScan', roomId: 'r', table: 'notes', scan: { to: { key: { body: [] } } } }",
    ] {
        let ClientError::InvalidOperation(why) = refused(source) else {
            panic!("{source}: not an invalid operation");
        };
        assert!(why.contains("'notes'") && why.contains("'body'"), "{why}");
    }
    // A pair is not lone.
    let read =
        command("{ id: 1, type: 'insert', roomId: 'r', table: 't', row: { v: '\\ud83d\\ude00' } }");
    let Request::Table(_, TableCall::Insert(row)) = read.command.request else {
        panic!("an insert");
    };
    assert_eq!(row.get("v"), Some(&PageValue::String("😀".to_string())));
}

#[wasm_bindgen_test]
fn a_lone_surrogate_in_what_names_something_is_config() {
    for source in [
        "{ id: 7, type: 'get', roomId: 'r', table: 't\\ud800', key: { k: 1 } }",
        "{ id: 7, type: 'get', roomId: 'r', table: 't', key: { ['k\\udc00']: 1 } }",
        "{ id: 7, type: 'insert', roomId: 'r', table: 't', row: { ['\\ud800']: 1 } }",
        "{ id: 7, type: 'room', roomId: 'r\\ud800' }",
        "{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: { columns: ['k', 'v\\ud800'] } }",
        "{ id: 7, type: 'token', request: 1, token: 'a\\ud800' }",
        "{ id: 7, type: 'open', options: { server: 's\\ud800', person: 'p', directory: 'd' } }",
        "{ id: 7, type: 'open', options: { server: 's', person: 'p', directory: '\\udc00' } }",
    ] {
        let err = refused(source);
        assert!(is_config(&err), "{source}: {err:?}");
        assert!(!format!("{err}").contains('\u{fffd}'), "{err}");
    }
}

#[wasm_bindgen_test]
fn undefined_is_absent_in_a_row_in_the_changes_and_in_the_fields_of_a_message() {
    let read = command(
        "{ id: 1, type: 'update', roomId: 'r', table: 't', key: { k: 1, j: undefined },
          changes: { v: undefined, w: 2 } }",
    );
    let key = PageKey::new().with("k", PageValue::Number(1.0));
    let changes = PageRow::new().with("w", PageValue::Number(2.0));
    assert_eq!(
        read.command.request,
        Request::Table(table(), TableCall::Update(key, changes))
    );
    let read =
        command("{ id: 1, type: 'insert', roomId: 'r', table: 't', row: { k: 1, v: undefined } }");
    let row = PageRow::new().with("k", PageValue::Number(1.0));
    assert_eq!(
        read.command.request,
        Request::Table(table(), TableCall::Insert(row))
    );
    // In the optional fields of a scan, of a bound and of the options.
    let read = command(
        "{ id: 1, type: 'scan', roomId: 'r', table: 't', scan: {
            limit: undefined, columns: undefined, backward: undefined,
            from: undefined, to: { key: {}, exclusive: undefined },
        } }",
    );
    let mut expected = PageScan::from(Scan::new());
    expected.end = Bound::Included(PageKey::new());
    assert_eq!(
        read.command.request,
        Request::Table(table(), TableCall::Scan(expected))
    );
    let read = command("{ id: 1, type: 'scan', roomId: 'r', table: 't', scan: undefined }");
    let scan = Scan::new().into();
    assert_eq!(
        read.command.request,
        Request::Table(table(), TableCall::Scan(scan))
    );
    let read = command(
        "{ id: 1, type: 'open', options: { server: 's', person: 'p', directory: 'd',
          share: undefined, int64: undefined, writeTimeout: undefined } }",
    );
    let config = DispatchConfig::new("p", "s", "d");
    assert_eq!(read.command.request, Request::Open(Box::new(config)));
    assert_eq!(read.int64, Some(Int64::Number));
    // In a field that the message needs, it is `Config`.
    for source in [
        "{ id: 7, type: 'get', roomId: 'r', table: 't', key: undefined }",
        "{ id: 7, type: 'insert', roomId: 'r', table: undefined, row: {} }",
        "{ id: 7, type: 'room', roomId: undefined }",
        "{ id: 7, type: 'confirm', subscription: undefined }",
        "{ id: 7, type: undefined }",
        "{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: { from: { key: undefined } } }",
    ] {
        assert!(is_config(&refused(source)), "{source}");
    }
}

#[wasm_bindgen_test]
fn what_is_not_an_object_with_an_id_is_not_a_message() {
    for source in [
        "undefined",
        "null",
        "1",
        "'open'",
        "new ArrayBuffer(16)",
        "[1, { id: 1, type: 'clientId' }]",
        "{ type: 'clientId' }",
        "{ id: -1, type: 'clientId' }",
        "{ id: 1.5, type: 'clientId' }",
        "{ id: 2 ** 53, type: 'clientId' }",
        "{ id: NaN, type: 'clientId' }",
        "{ id: '1', type: 'clientId' }",
        "{ id: 1n, type: 'clientId' }",
        "{ id: undefined, type: 'clientId' }",
    ] {
        assert!(read_object(&js(source)).is_none(), "{source}");
    }
}

#[wasm_bindgen_test]
fn a_message_with_an_id_that_does_not_convert_is_config_for_its_id() {
    for source in [
        "{ id: 7 }",
        "{ id: 7, type: 'left' }",
        "{ id: 7, type: 'Open' }",
        "{ id: 7, type: 4 }",
        "{ id: 7, type: 'room' }",
        "{ id: 7, type: 'room', roomId: 'Not An Id' }",
        "{ id: 7, type: 'room', roomId: 4 }",
        "{ id: 7, type: 'get', roomId: 'r', key: { k: 1 } }",
        "{ id: 7, type: 'get', roomId: 'r', table: 't', key: 1 }",
        "{ id: 7, type: 'get', roomId: 'r', table: 't', key: [1] }",
        "{ id: 7, type: 'insert', roomId: 'r', table: 't', row: null }",
        "{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: 1 }",
        "{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: { from: { k: 1 } } }",
        "{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: { from: 1 } }",
        "{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: { backward: 'yes' } }",
        "{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: { columns: 'k' } }",
        "{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: { columns: [1] } }",
        "{ id: 7, type: 'setFreshness', roomId: 'r', freshness: 'Live' }",
        "{ id: 7, type: 'unwatch', subscription: -1 }",
        "{ id: 7, type: 'confirm', subscription: '1' }",
        "{ id: 7, type: 'token', request: 1, token: 4 }",
        "{ id: 7, type: 'setKey', roomId: 'r' }",
        // A row, a key, a scan, a bound or the options that are not a plain object.
        "{ id: 7, type: 'insert', roomId: 'r', table: 't', row: new Date() }",
        "{ id: 7, type: 'insert', roomId: 'r', table: 't', row: new Map([['k', 1]]) }",
        "{ id: 7, type: 'insert', roomId: 'r', table: 't', row: new Uint8Array(2) }",
        "{ id: 7, type: 'get', roomId: 'r', table: 't', key: [] }",
        "{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: [] }",
        "{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: { from: new Date() } }",
        "{ id: 7, type: 'open', options: [] }",
    ] {
        let err = refused(source);
        assert!(is_config(&err), "{source}: {err:?}");
    }
}

#[wasm_bindgen_test]
fn a_row_without_a_prototype_is_a_plain_object() {
    let read = command(
        "{ id: 1, type: 'insert', roomId: 'r', table: 't', row: Object.assign(Object.create(null), { k: 1 }) }",
    );
    let row = PageRow::new().with("k", PageValue::Number(1.0));
    assert_eq!(
        read.command.request,
        Request::Table(table(), TableCall::Insert(row))
    );
}

#[wasm_bindgen_test]
fn the_key_of_a_set_key_goes_next_to_its_command() {
    let message = js("{ id: 1, type: 'setKey', roomId: 'r', key: { a: 'key' } }");
    let key = Reflect::get(&message, &"key".into()).unwrap();
    let (_, read) = read_object(&message).unwrap();
    let read = read.unwrap();
    assert_eq!(read.command, of(1, Request::Key(room())));
    assert_eq!(read.beside, key);
    // Any value: the engine of the Worker refuses what is not a key of it.
    let read = command("{ id: 1, type: 'setKey', roomId: 'r', key: null }");
    assert!(read.beside.is_null());
    // Next to no other command.
    let read = command("{ id: 1, type: 'removeKey', roomId: 'r', key: {} }");
    assert!(read.beside.is_undefined());
}

#[wasm_bindgen_test]
fn the_limit_of_a_scan_is_an_integer_up_to_u32_max() {
    for limit in ["0", "1", "4294967295"] {
        let source = format!(
            "{{ id: 1, type: 'scan', roomId: 'r', table: 't', scan: {{ limit: {limit} }} }}"
        );
        let Request::Table(_, TableCall::Scan(scan)) = command(&source).command.request else {
            panic!("a scan");
        };
        assert_eq!(scan.limit, Some(limit.parse().unwrap()));
    }
    for limit in [
        "4294967296",
        "2 ** 53",
        "-1",
        "1.5",
        "NaN",
        "Infinity",
        "1n",
        "'1'",
        "null",
    ] {
        let source = format!(
            "{{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: {{ limit: {limit} }} }}"
        );
        assert!(is_config(&refused(&source)), "{limit}");
    }
}

/// The bytes of the memory of the module.
fn memory_bytes() -> usize {
    let memory = wasm_bindgen::memory();
    let buffer: ArrayBuffer = Reflect::get(&memory, &"buffer".into())
        .unwrap()
        .unchecked_into();
    buffer.byte_length() as usize
}

/// Blocks that take the free memory of the module, so that what comes next grows it as in a new
/// instance, without reusing what the tests before freed: blocks of each size until one grows it,
/// from 1 MiB down to 16 bytes.
fn taking_the_free_memory() -> Vec<Vec<u8>> {
    let mut taken = Vec::with_capacity(1 << 16);
    for size in [1 << 20, 64 << 10, 4 << 10, 256, 64, 16] {
        loop {
            let before = memory_bytes();
            taken.push(vec![1u8; size]);
            if memory_bytes() > before || taken.len() == taken.capacity() {
                break;
            }
        }
    }
    taken
}

/// Reads `message` once, with the free memory of the module taken, and gives how much the memory
/// grew.
fn read_growth(message: &JsValue) -> (Result<Read, ClientError>, usize) {
    let taken = taking_the_free_memory();
    let before = memory_bytes();
    let (_, read) = read_object(message).expect("a message");
    let grown = memory_bytes() - before;
    drop(taken);
    (read, grown)
}

/// The insert into the table `t` of the room `r` of a row whose column `c` holds the expression
/// `value`: 3 bytes besides those of the value.
fn insert_of(value: &str) -> JsValue {
    js(&format!(
        "{{ id: 7, type: 'insert', roomId: 'r', table: 't', row: {{ c: {value} }} }}"
    ))
}

#[wasm_bindgen_test]
fn a_command_as_long_as_the_limit_reads_and_a_byte_more_is_config_without_a_copy() {
    // 3 bytes go to the id of the room, the table and the column.
    let left = MAX_COMMAND_BYTES - 3;
    let (read, _) = read_growth(&insert_of(&format!("'a'.repeat({left})")));
    let Request::Table(_, TableCall::Insert(row)) = read.unwrap().command.request else {
        panic!("an insert");
    };
    assert!(matches!(row.get("c"), Some(PageValue::String(s)) if s.len() == left));
    // A byte more, in the value, in the name of the table, or in a second value: nothing copied.
    for message in [
        insert_of(&format!("'a'.repeat({})", left + 1)),
        js(&format!(
            "{{ id: 7, type: 'insert', roomId: 'r', table: 'tt', row: {{ c: 'a'.repeat({left}) }} }}"
        )),
        js(&format!(
            "{{ id: 7, type: 'insert', roomId: 'r', table: 't', row: {{ c: 'a'.repeat({left}), d: '' }} }}"
        )),
        insert_of(&format!("new Uint8Array({})", left + 1)),
        insert_of("'a'.repeat(2 ** 28)"),
        // The name of a command or of a mode is a word: a long one is not copied.
        js("{ id: 7, type: 'a'.repeat(2 ** 25) }"),
        js("{ id: 7, type: 'setFreshness', roomId: 'r', freshness: 'a'.repeat(2 ** 25) }"),
        js("{ id: 7, type: 'open', options: { server: 's', person: 'p', directory: 'd', int64: 'a'.repeat(2 ** 25) } }"),
    ] {
        let (read, grown) = read_growth(&message);
        assert!(matches!(read, Err(ClientError::Config(_))), "not Config");
        assert!(grown <= 1 << 20, "the memory grew {grown} bytes");
    }
    let (read, _) = read_growth(&insert_of(&format!("new Uint8Array({left})")));
    assert!(read.is_ok());
}

#[wasm_bindgen_test]
fn the_limit_is_in_bytes_of_utf_8() {
    // Of 3 bytes each: as many as fit, with the rest in a byte each.
    let (threes, ones) = ((MAX_COMMAND_BYTES - 3) / 3, (MAX_COMMAND_BYTES - 3) % 3);
    let fits = format!("'€'.repeat({threes}) + 'a'.repeat({ones})");
    let (read, _) = read_growth(&insert_of(&fits));
    let Request::Table(_, TableCall::Insert(row)) = read.unwrap().command.request else {
        panic!("an insert");
    };
    let expected = MAX_COMMAND_BYTES - 3;
    assert!(matches!(row.get("c"), Some(PageValue::String(s)) if s.len() == expected));
    // A byte more, in fewer UTF-16 units than the limit: measured, not counted by its units.
    let past = format!("'€'.repeat({threes}) + 'a'.repeat({})", ones + 1);
    let (read, grown) = read_growth(&insert_of(&past));
    assert!(matches!(read, Err(ClientError::Config(_))), "not Config");
    assert!(grown <= 1 << 20, "the memory grew {grown} bytes");
    // A pair of surrogates is 4 bytes, and the name of a column is measured too: as long as the
    // limit, and a byte more.
    let message = js(&format!(
        "{{ id: 7, type: 'insert', roomId: 'r', table: 't', row: {{ ['😀']: 'a'.repeat({}) }} }}",
        MAX_COMMAND_BYTES - 6
    ));
    assert!(read_growth(&message).0.is_ok());
    let message = js(&format!(
        "{{ id: 7, type: 'insert', roomId: 'r', table: 't', row: {{ ['😀']: 'a'.repeat({}) }} }}",
        MAX_COMMAND_BYTES - 5
    ));
    let (read, _) = read_growth(&message);
    assert!(matches!(read, Err(ClientError::Config(_))), "not Config");
}

#[wasm_bindgen_test]
fn a_row_a_key_or_the_columns_of_a_scan_past_the_columns_of_a_table_are_config() {
    let max = MAX_COLUMNS;
    let fill = |count: usize| {
        format!("Object.fromEntries(Array.from({{ length: {count} }}, (_, i) => ['c' + i, i]))")
    };
    let full = format!(
        "{{ id: 1, type: 'insert', roomId: 'r', table: 't', row: {} }}",
        fill(max)
    );
    let (read, _) = read_growth(&js(&full));
    let Request::Table(_, TableCall::Insert(row)) = read.unwrap().command.request else {
        panic!("an insert");
    };
    assert_eq!(row.len(), max);
    for message in [
        js(&format!("{{ id: 7, type: 'insert', roomId: 'r', table: 't', row: {} }}", fill(max + 1))),
        js(&format!("{{ id: 7, type: 'get', roomId: 'r', table: 't', key: {} }}", fill(max + 1))),
        js(&format!(
            "{{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: {{ to: {{ key: {} }} }} }}",
            fill(max + 1)
        )),
        js(&format!(
            "{{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: {{ columns: Array.from({{ length: {} }}, (_, i) => 'c' + i) }} }}",
            max + 1
        )),
    ] {
        let (read, grown) = read_growth(&message);
        assert!(matches!(read, Err(ClientError::Config(_))), "not Config");
        assert!(grown <= 1 << 20, "the memory grew {grown} bytes");
    }
}

#[wasm_bindgen_test]
fn a_message_reads_into_a_command_of_the_tab_of_the_page() {
    let read = command("{ id: 3, type: 'confirm', subscription: 9 }");
    assert_eq!(read.command.tab, PAGE_TAB);
    // The values of the page are what the leader resolves: a typed one never comes from a page.
    let read = command("{ id: 1, type: 'insert', roomId: 'r', table: 't', row: { k: 1n } }");
    let Request::Table(_, TableCall::Insert(row)) = read.command.request else {
        panic!("an insert");
    };
    assert_eq!(row.get("k"), Some(&PageValue::BigInt(1)));
}

#[wasm_bindgen_test]
fn the_name_of_a_table_is_copied_once_whatever_its_columns() {
    // A name of 1 MiB, with as many columns as a table has: copied once, by the second reading.
    let mib = 1 << 20;
    let full = format!(
        "{{ id: 1, type: 'insert', roomId: 'r', table: 'x'.repeat({mib}),
           row: Object.fromEntries(Array.from({{ length: {MAX_COLUMNS} }}, (_, i) => ['c' + i, i])) }}"
    );
    let (read, grown) = read_growth(&js(&full));
    assert!(read.is_ok());
    assert!(grown <= 24 << 20, "the memory grew {grown} bytes");
    // A name as long as almost the limit, with a value past it: nothing copied.
    let past = format!(
        "{{ id: 7, type: 'insert', roomId: 'r', table: 'x'.repeat({}), row: {{ c: 'ab' }} }}",
        MAX_COMMAND_BYTES - 3
    );
    let (read, grown) = read_growth(&js(&past));
    assert!(matches!(read, Err(ClientError::Config(_))), "not Config");
    assert!(grown <= 1 << 20, "the memory grew {grown} bytes");
}

#[wasm_bindgen_test]
fn a_boxed_primitive_is_a_value_of_no_column() {
    // Structured clone keeps a `Number`, a `String`, a `Boolean` and a `BigInt` boxed: none is a
    // value of a column, and none is read as the primitive it boxes.
    for value in [
        "new Number(1)",
        "new String('a')",
        "new Boolean(true)",
        "Object(1n)",
        "new Uint8ClampedArray(1)",
    ] {
        let source = format!(
            "{{ id: 7, type: 'insert', roomId: 'r', table: 'notes', row: {{ body: {value} }} }}"
        );
        let ClientError::InvalidOperation(why) = refused(&source) else {
            panic!("{value}: not an invalid operation");
        };
        assert!(why.contains("'notes'") && why.contains("'body'"), "{why}");
    }
}

#[wasm_bindgen_test]
fn a_column_named_proto_reads_its_own_value() {
    // An own property `__proto__` (as `JSON.parse` makes one) is a column like the others, in a
    // row and in a key, and is never the prototype.
    let read = command(
        r#"{ id: 1, type: 'insert', roomId: 'r', table: 't', row: JSON.parse('{"__proto__": 5, "a": -0}') }"#,
    );
    let Request::Table(_, TableCall::Insert(row)) = read.command.request else {
        panic!("an insert");
    };
    assert_eq!(row.get("__proto__"), Some(&PageValue::Number(5.0)));
    assert_eq!(row.get("a"), Some(&PageValue::Number(-0.0)));
    let read = command(
        r#"{ id: 2, type: 'get', roomId: 'r', table: 't', key: JSON.parse('{"__proto__": "x"}') }"#,
    );
    let Request::Table(_, TableCall::Get(key)) = read.command.request else {
        panic!("a get");
    };
    assert_eq!(key.get("__proto__"), Some(&PageValue::String("x".into())));
}

#[wasm_bindgen_test]
fn a_limit_of_minus_zero_is_zero_and_one_of_a_fraction_is_config() {
    let read = command("{ id: 1, type: 'scan', roomId: 'r', table: 't', scan: { limit: -0 } }");
    let Request::Table(_, TableCall::Scan(scan)) = read.command.request else {
        panic!("a scan");
    };
    assert_eq!(scan.limit, Some(0));
    for limit in ["0.5", "-1", "NaN", "Infinity", "1n", "'1'"] {
        let source = format!(
            "{{ id: 7, type: 'scan', roomId: 'r', table: 't', scan: {{ limit: {limit} }} }}"
        );
        assert!(is_config(&refused(&source)), "{limit}");
    }
}
