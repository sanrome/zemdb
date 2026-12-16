//! The unit tests of the entry point of the Worker, in a dedicated Worker of a browser with
//! `wasm-bindgen-test`: what the steps of the browser harness do not reach. A message of the page
//! read for its bytes and its key, also one that is not a message, one longer than a command may
//! be, and one whose buffer was transferred away; a message for the page in a buffer of its own,
//! out of the memory of the module; a command that declares lengths beyond what it holds, which
//! grows that memory by little, one with more columns than a table has, which does not decode,
//! and those with their collections full, or with values just past a power of two or as long as
//! the limit, which grow it at most by the bound of a command, measured with its free memory
//! taken; the length of a buffer past 4 GiB; where the entry point runs, and that it starts once;
//! once the module panicked, an entry point that takes no message and posts nothing, with either
//! codec; and, with the codec of objects of JavaScript, what is not a message, which gets nothing,
//! and what does not read, which gets its error.

use super::*;
use crate::dispatch::{Answer, Command, PageRow, PageValue, Request, Table, TableCall};
use crate::rt;
use crate::{Key, Row, Scan};
use js_sys::{Function, Object, Reflect};
use std::cell::RefCell;
use std::ops::Bound;
use std::rc::Rc;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};
use zemdb_core::schema::MAX_COLUMNS;
use zemdb_core::{RoomId, Value};

wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The bytes of the memory of the module.
fn memory_bytes() -> usize {
    let memory = wasm_bindgen::memory();
    let buffer: ArrayBuffer = Reflect::get(&memory, &"buffer".into())
        .unwrap()
        .unchecked_into();
    buffer.byte_length() as usize
}

/// A buffer with `bytes`, as a page posts it.
fn buffer(bytes: &[u8]) -> ArrayBuffer {
    Uint8Array::from(bytes).buffer()
}

/// `buffer`, transferred away: detached.
fn detached(buffer: &ArrayBuffer) {
    let options = Object::new();
    Reflect::set(&options, &"transfer".into(), &Array::of1(buffer)).unwrap();
    let clone: js_sys::Function = Reflect::get(&js_sys::global(), &"structuredClone".into())
        .unwrap()
        .unchecked_into();
    clone.call2(&JsValue::UNDEFINED, buffer, &options).unwrap();
    assert_eq!(buffer.byte_length(), 0);
}

#[wasm_bindgen_test]
fn a_message_of_the_page_is_its_buffer_and_what_comes_next_to_it() {
    let bytes = [1, 2, 3, 4, 5];
    let (got, length, beside) = read(&buffer(&bytes)).unwrap();
    assert_eq!((got, length), (bytes.to_vec(), 5));
    assert!(beside.is_undefined());
    let key = Object::new();
    let (got, length, beside) = read(&Array::of2(&buffer(&bytes), &key)).unwrap();
    assert_eq!((got, length), (bytes.to_vec(), 5));
    assert_eq!(beside, JsValue::from(key));
    let (got, length, _) = read(&Array::of1(&buffer(&[]))).unwrap();
    assert_eq!((got, length), (Vec::new(), 0));
}

#[wasm_bindgen_test]
fn what_is_not_a_buffer_is_not_a_message() {
    let others = [
        JsValue::from_str("a string"),
        JsValue::from_f64(7.0),
        JsValue::NULL,
        JsValue::UNDEFINED,
        Object::new().into(),
        Array::new().into(),
        Array::of2(&"x".into(), &buffer(&[1]).into()).into(),
        Uint8Array::from(&[1u8; 20][..]).into(),
    ];
    for other in others {
        assert!(read(&other).is_none(), "{other:?}");
    }
}

#[wasm_bindgen_test]
fn of_a_message_longer_than_a_command_only_its_tab_and_its_id_are_copied() {
    let long = ArrayBuffer::new((codec::MAX_COMMAND_BYTES + 1) as u32);
    let head = Uint8Array::new_with_byte_offset_and_length(&long, 0, 16);
    head.copy_from(&[3, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0]);
    let (got, length, _) = read(&long).unwrap();
    assert_eq!(
        (got.len(), length),
        (16, codec::MAX_COMMAND_BYTES as u64 + 1)
    );
    let refused = codec::decode_command(&got, length).unwrap_err();
    assert_eq!(refused.to, Some((3, 9)));
}

#[wasm_bindgen_test]
fn a_buffer_transferred_away_is_read_empty_without_throwing() {
    let gone = buffer(&[1; 32]);
    detached(&gone);
    let (got, length, _) = read(&gone).unwrap();
    assert_eq!((got, length), (Vec::new(), 0));
}

#[wasm_bindgen_test]
fn a_message_for_the_page_is_a_copy_in_a_buffer_of_its_own() {
    let bytes = vec![7; 1000];
    let posted = transferable(&bytes);
    let memory = Reflect::get(&wasm_bindgen::memory(), &"buffer".into()).unwrap();
    assert_ne!(JsValue::from(posted.clone()), memory);
    assert_eq!(posted.byte_length(), 1000);
    // Transferring it leaves the memory of the module as it was, and what it holds is its own.
    let before = memory_bytes();
    let copy = Uint8Array::new(&posted).to_vec();
    detached(&posted);
    assert_eq!(copy, bytes);
    assert!(memory_bytes() >= before);
}

#[wasm_bindgen_test]
fn a_command_that_declares_lengths_beyond_what_it_holds_grows_the_memory_by_little() {
    let table = Table {
        room_id: RoomId::new("room-a").unwrap(),
        name: "notes".to_string(),
    };
    let row = Row::new()
        .with("blob", Value::Bytes(vec![0xab; 3].into()))
        .with("text", Value::from("xyz"));
    let command = Command {
        tab: 1,
        id: 2,
        request: Request::Table(table, TableCall::Insert(row.into())),
    };
    let bytes = codec::encode_command(&command);
    // The bytes of the blob, or the string, declare 2^31 instead of 3, as a varint of `bincode`.
    let declaring = |marked: &[u8]| {
        let window = [&[3][..], marked].concat();
        let at = bytes.windows(4).position(|w| w == window).unwrap();
        let declared = [&[252][..], &(1u32 << 31).to_le_bytes()].concat();
        [&bytes[..at], &declared[..], &bytes[at + 1..]].concat()
    };
    let huge = [declaring(&[0xab; 3]), declaring(b"xyz")];
    let before = memory_bytes();
    for _ in 0..100 {
        for bytes in &huge {
            let refused = codec::decode_command(bytes, bytes.len() as u64).unwrap_err();
            assert_eq!(refused.to, Some((1, 2)));
        }
    }
    let grown = memory_bytes() - before;
    assert!(grown <= 4 << 20, "the memory grew {grown} bytes");
}

fn table() -> Table {
    Table {
        room_id: RoomId::new("room-a").unwrap(),
        name: "notes".to_string(),
    }
}

/// `count` columns of their own, of the shortest names, with `value`.
fn columns<T: FromIterator<(String, Value)>>(count: usize, value: &Value) -> T {
    (0..count)
        .map(|at| (format!("{at:x}"), value.clone()))
        .collect()
}

/// The bytes of a command of the page with `request`.
fn command_of(request: Request) -> Vec<u8> {
    codec::encode_command(&Command {
        tab: 1,
        id: 2,
        request,
    })
}

/// `value` as a varint of `bincode`.
fn varint(value: usize) -> Vec<u8> {
    match value {
        0..=250 => vec![value as u8],
        251..=0xffff => [&[251][..], &(value as u16).to_le_bytes()].concat(),
        _ => [&[252][..], &(value as u32).to_le_bytes()].concat(),
    }
}

/// Appends to `bytes` those of `count` columns of their own, of the shortest names (their index,
/// in hexadecimal), each with the bytes of a value, `value`, as `bincode` encodes a `Row` or a
/// `Key`; or of the names alone, as it encodes the columns of a scan, without `value`. Written in
/// place, without the columns or a string for each name, so that decoding them is what grows the
/// memory of the module, without blocks that writing them freed.
fn push_columns(bytes: &mut Vec<u8>, count: usize, value: &[u8]) {
    bytes.extend(varint(count));
    for at in 0..count {
        let digits = (usize::BITS - at.leading_zeros()).div_ceil(4).max(1);
        bytes.push(digits as u8);
        for digit in (0..digits).rev() {
            bytes.push(b"0123456789abcdef"[(at >> (4 * digit)) & 0xf]);
        }
        bytes.extend(value);
    }
}

/// Appends to `bytes` those of the value of a column `name` of one character: a `Uint8Array` of
/// the page, of `len` bytes.
fn push_bytes_value(bytes: &mut Vec<u8>, name: u8, len: usize) {
    bytes.extend([1, name, 5]);
    bytes.extend(varint(len));
    bytes.resize(bytes.len() + len, 0xab);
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

/// Decodes `bytes` once, with the free memory of the module taken, and gives how much the memory
/// grew.
fn decoded_growth(bytes: &[u8]) -> (Result<Command, Undecodable>, usize) {
    let taken = taking_the_free_memory();
    let before = memory_bytes();
    let decoded = codec::decode_command(bytes, bytes.len() as u64);
    let grown = memory_bytes() - before;
    drop(taken);
    (decoded, grown)
}

#[wasm_bindgen_test]
fn a_command_of_more_columns_than_a_table_has_does_not_decode_and_reserves_nothing() {
    // A scan that names one column, and then one that declares as many empty names as fit in a
    // command: one byte each.
    let scan = Scan {
        columns: Some(vec!["q".to_string()]),
        ..Scan::new()
    };
    let bytes = command_of(Request::Table(table(), TableCall::Scan(scan.into())));
    let at = bytes.windows(3).position(|w| w == [1, 1, b'q']).unwrap();
    let count = codec::MAX_COMMAND_BYTES - bytes.len() - 8;
    let mut huge = bytes[..at].to_vec();
    huge.extend(varint(count));
    huge.resize(huge.len() + count, 0);
    huge.extend(&bytes[at + 3..]);
    assert!(huge.len() <= codec::MAX_COMMAND_BYTES);
    let (decoded, grown) = decoded_growth(&huge);
    assert_eq!(decoded.unwrap_err().to, Some((1, 2)));
    assert!(grown <= 1 << 20, "the memory grew {grown} bytes");
    // Nor do one more column than a table has, nor one more name.
    let more = Request::Table(
        table(),
        TableCall::Insert(columns(MAX_COLUMNS + 1, &Value::Null)),
    );
    let refused = codec::decode_command(&command_of(more), 0);
    assert_eq!(refused.unwrap_err().to, Some((1, 2)));
}

#[wasm_bindgen_test]
fn a_command_with_its_collections_full_decodes_within_the_bound_of_a_command() {
    // An update whose key and changes have every column of a table, each a string of one
    // character, and a scan whose bounds and names do: the most elements of a command.
    // A string of the page of one character.
    let text: &[u8] = &[4, 1, b'x'];
    let update = command_of(Request::Table(
        table(),
        TableCall::Update(Key::new().into(), Row::new().into()),
    ));
    let (head, tail) = update.split_at(update.len() - 2);
    assert_eq!(tail, [0, 0]);
    let mut full_update = Vec::with_capacity(4 << 20);
    full_update.extend(head);
    push_columns(&mut full_update, MAX_COLUMNS, text);
    push_columns(&mut full_update, MAX_COLUMNS, text);
    let bounded = Scan {
        start: Bound::Included(Key::new()),
        end: Bound::Excluded(Key::new()),
        columns: Some(Vec::new()),
        ..Scan::new()
    };
    let scan = command_of(Request::Table(table(), TableCall::Scan(bounded.into())));
    let (head, tail) = scan.split_at(scan.len() - 8);
    assert_eq!(tail, [1, 0, 2, 0, 0, 0, 1, 0]);
    let mut full_scan = Vec::with_capacity(4 << 20);
    full_scan.extend(head);
    full_scan.push(1);
    push_columns(&mut full_scan, MAX_COLUMNS, text);
    full_scan.push(2);
    push_columns(&mut full_scan, MAX_COLUMNS, text);
    full_scan.extend([0, 0, 1]);
    push_columns(&mut full_scan, MAX_COLUMNS, &[]);
    for bytes in [full_update, full_scan] {
        let (decoded, grown) = decoded_growth(&bytes);
        let collections = match decoded.map(|command| command.request) {
            Ok(Request::Table(_, TableCall::Update(key, row))) => [key.len(), row.len(), 0],
            Ok(Request::Table(_, TableCall::Scan(scan))) => match (scan.start, scan.end) {
                (Bound::Included(start), Bound::Excluded(end)) => [
                    start.len(),
                    end.len(),
                    scan.columns.map_or(0, |names| names.len()),
                ],
                other => panic!("the bounds of the scan are {other:?}"),
            },
            other => panic!("the command decodes as {other:?}"),
        };
        assert!(
            collections[..2] == [MAX_COLUMNS, MAX_COLUMNS],
            "{collections:?}"
        );
        assert!(grown <= ELEMENTS_BOUND, "the memory grew {grown} bytes");
    }
}

#[wasm_bindgen_test]
fn a_command_of_one_value_as_long_as_the_limit_decodes_within_the_bound_of_a_command() {
    let blob = command_of(Request::Table(
        table(),
        TableCall::Insert(PageRow::new().with("blob", PageValue::Bytes(vec![0xab]))),
    ));
    let at = blob.windows(2).position(|w| w == [1, 0xab]).unwrap();
    let room = codec::MAX_COMMAND_BYTES - blob.len() - 8;
    let mut bytes = blob[..at].to_vec();
    bytes.extend(varint(room));
    bytes.resize(bytes.len() + room, 0xab);
    bytes.extend(&blob[at + 2..]);
    assert!(bytes.len() <= codec::MAX_COMMAND_BYTES);
    let (decoded, grown) = decoded_growth(&bytes);
    let row = match decoded.map(|command| command.request) {
        Ok(Request::Table(_, TableCall::Insert(row))) => row,
        other => panic!("the command decodes as {other:?}"),
    };
    assert!(matches!(row.get("blob"), Some(PageValue::Bytes(blob)) if blob.len() == room));
    assert!(grown <= VALUE_BOUND, "the memory grew {grown} bytes");
}

#[wasm_bindgen_test]
fn a_command_of_values_just_past_a_power_of_two_decodes_within_the_bound_of_a_command() {
    // A value of 16 MiB and a byte, whose bytes grow by doubling up to 32 MiB as they are read,
    // and leave the blocks they freed: some 4 times its bytes.
    let insert = command_of(Request::Table(
        table(),
        TableCall::Insert(Row::new().into()),
    ));
    let (head, tail) = insert.split_at(insert.len() - 1);
    assert_eq!(tail, [0]);
    let past = (16 << 20) + 1;
    let mut one = Vec::with_capacity(past + 64);
    one.extend(head);
    one.push(1);
    push_bytes_value(&mut one, b'a', past);
    let (decoded, grown) = decoded_growth(&one);
    assert!(decoded.is_ok(), "{decoded:?}");
    assert!(grown <= VALUE_BOUND, "the memory grew {grown} bytes");
    // An update whose key has every column of a table, and whose changes are that value and
    // another up to the limit of a command: within the bound of a command, with its copy.
    let update = command_of(Request::Table(
        table(),
        TableCall::Update(Key::new().into(), Row::new().into()),
    ));
    let (head, tail) = update.split_at(update.len() - 2);
    assert_eq!(tail, [0, 0]);
    let mut full = Vec::with_capacity(codec::MAX_COMMAND_BYTES);
    full.extend(head);
    push_columns(&mut full, MAX_COLUMNS, &[4, 1, b'x']);
    full.push(2);
    push_bytes_value(&mut full, b'a', past);
    let rest = codec::MAX_COMMAND_BYTES - full.len() - 16;
    push_bytes_value(&mut full, b'b', rest);
    assert!(full.len() <= codec::MAX_COMMAND_BYTES);
    let (decoded, grown) = decoded_growth(&full);
    match decoded.map(|command| command.request) {
        Ok(Request::Table(_, TableCall::Update(key, row))) => {
            assert_eq!((key.len(), row.len()), (MAX_COLUMNS, 2));
        }
        other => panic!("the command decodes as {other:?}"),
    }
    assert!(
        grown <= VALUE_BOUND + ELEMENTS_BOUND && full.len() + grown <= COMMAND_BOUND,
        "the memory grew {grown} bytes"
    );
}

/// How much decoding the elements of the collections of a command grows the memory of the
/// module, at most: some 100 bytes for each of three collections of [`MAX_COLUMNS`] elements (a
/// full update grows it some 12.7 MiB, and a full scan some 14.4 MiB).
const ELEMENTS_BOUND: usize = 20 << 20;

/// How much decoding the values of a command grows the memory of the module, at most: some
/// 64 MiB, twice the limit of a command. The bytes of a `Value::Bytes` grow by doubling as they
/// are read, and leave the blocks they freed: up to some 4 times the bytes of one just past a
/// power of two, and some twice those of one as long as the limit.
const VALUE_BOUND: usize = 2 * codec::MAX_COMMAND_BYTES;

/// How much a command takes in the memory of the module, at most: its copy, at most the limit,
/// and what decoding it grows.
const COMMAND_BOUND: usize = codec::MAX_COMMAND_BYTES + VALUE_BOUND + ELEMENTS_BOUND;

#[wasm_bindgen_test]
fn the_length_of_a_buffer_past_4_gib_is_read_whole() {
    let past = Object::new();
    Reflect::set(
        &past,
        &"byteLength".into(),
        &JsValue::from_f64(4_294_967_313.0),
    )
    .unwrap();
    assert_eq!(byte_length(past.unchecked_ref()), 4_294_967_313);
    assert_eq!(byte_length(&buffer(&[1, 2, 3])), 3);
}

#[wasm_bindgen_test]
fn the_entry_point_runs_only_in_a_dedicated_worker_and_starts_once() {
    let refused = dedicated(Object::new().into()).unwrap_err();
    assert!(matches!(refused, ClientError::Config(_)), "{refused:?}");
    assert!(dedicated(js_sys::global().into()).is_ok());
    assert_eq!(started(), Ok(()));
    assert!(matches!(started(), Err(ClientError::Config(_))));
}

/// How many buffers the global scope posts while it lives, in place of its `postMessage`, which it
/// gives back once dropped: what the console of the tests posts, which is not a buffer, goes on.
struct Posted {
    count: Rc<RefCell<usize>>,
    original: JsValue,
    _listener: Closure<dyn FnMut(JsValue, JsValue)>,
}

impl Posted {
    fn record() -> Self {
        let original = Reflect::get(&js_sys::global(), &"postMessage".into()).unwrap();
        let forward: Function = original.clone().unchecked_into();
        let posted = Rc::new(RefCell::new(0));
        let counting = Rc::clone(&posted);
        let listener =
            Closure::<dyn FnMut(JsValue, JsValue)>::new(move |data: JsValue, more| match data
                .is_instance_of::<ArrayBuffer>(
            ) {
                true => *counting.borrow_mut() += 1,
                false => drop(forward.call2(&js_sys::global(), &data, &more)),
            });
        let function: &Function = listener.as_ref().unchecked_ref();
        Reflect::set(&js_sys::global(), &"postMessage".into(), function).unwrap();
        Self {
            count: posted,
            original,
            _listener: listener,
        }
    }

    fn count(&self) -> usize {
        *self.count.borrow()
    }
}

impl Drop for Posted {
    fn drop(&mut self) {
        Reflect::set(&js_sys::global(), &"postMessage".into(), &self.original).unwrap();
    }
}

/// A new non-extractable key of AES-GCM of 256 bits, generated in the Worker.
async fn generated_key() -> JsValue {
    let crypto = Reflect::get(&js_sys::global(), &"crypto".into()).unwrap();
    let subtle = Reflect::get(&crypto, &"subtle".into()).unwrap();
    let generate: Function = Reflect::get(&subtle, &"generateKey".into())
        .unwrap()
        .unchecked_into();
    let algorithm = Object::new();
    Reflect::set(&algorithm, &"name".into(), &"AES-GCM".into()).unwrap();
    Reflect::set(&algorithm, &"length".into(), &256.into()).unwrap();
    let usages = Array::of2(&"encrypt".into(), &"decrypt".into());
    let promise = generate.call3(&subtle, &algorithm, &false.into(), &usages);
    let promise: js_sys::Promise = promise.unwrap().unchecked_into();
    wasm_bindgen_futures::JsFuture::from(promise).await.unwrap()
}

#[wasm_bindgen_test]
async fn once_the_module_panicked_the_entry_point_takes_nothing_and_posts_nothing() {
    let key = generated_key().await;
    let posted = Posted::record();
    let scope = dedicated(js_sys::global().into()).unwrap();
    let crypto = Arc::new(WebCryptoEngine::new());
    let entry = Entry::new(scope.clone(), Binary, &crypto);
    // A command of a key, which the front of the tab gives the engine in a later turn, and
    // answers: what it took shows in the rooms of the engine.
    let key_of = |room: &str| {
        let command = command_of(Request::Key(RoomId::new(room).unwrap()));
        Array::of2(&buffer(&command), &key).into()
    };
    let reply = Message::Reply(Reply {
        tab: 1,
        id: 3,
        result: Ok(Answer::Done),
    });
    entry.take(&key_of("room-before"));
    post(&scope, &Binary, reply.clone());
    let deadline = rt::now() + std::time::Duration::from_secs(2);
    while posted.count() < 2 && rt::now() < deadline {
        rt::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(posted.count(), 2);
    PANICKED.store(true, Ordering::SeqCst);
    entry.take(&key_of("room-after"));
    post(&scope, &Binary, reply);
    // What the tab would do with it, in a later turn.
    rt::sleep(std::time::Duration::from_millis(50)).await;
    PANICKED.store(false, Ordering::SeqCst);
    assert_eq!(posted.count(), 2);
    let rooms = format!("{crypto:?}");
    assert!(
        rooms.contains("room-before") && !rooms.contains("room-after"),
        "{rooms}"
    );
}

/// The messages of the codec of objects that the global scope posts while it lives (objects with a
/// `type`), in place of its `postMessage`, which it gives back once dropped: anything else, as
/// what the console of the tests posts, goes on.
struct PostedObjects {
    messages: Rc<RefCell<Vec<JsValue>>>,
    original: JsValue,
    _listener: Closure<dyn FnMut(JsValue, JsValue)>,
}

impl PostedObjects {
    fn record() -> Self {
        let original = Reflect::get(&js_sys::global(), &"postMessage".into()).unwrap();
        let forward: Function = original.clone().unchecked_into();
        let messages = Rc::new(RefCell::new(Vec::new()));
        let recording = Rc::clone(&messages);
        let listener = Closure::<dyn FnMut(JsValue, JsValue)>::new(move |data: JsValue, more| {
            let typed = !data.is_instance_of::<Array>()
                && data.is_object()
                && Reflect::get(&data, &"type".into()).is_ok_and(|kind| kind.is_string());
            match typed {
                true => recording.borrow_mut().push(data),
                false => drop(forward.call2(&js_sys::global(), &data, &more)),
            }
        });
        let function: &Function = listener.as_ref().unchecked_ref();
        Reflect::set(&js_sys::global(), &"postMessage".into(), function).unwrap();
        Self {
            messages,
            original,
            _listener: listener,
        }
    }

    /// The messages posted, once there are `count` or after 5 s, and then 50 ms more, for one
    /// that should not come.
    async fn messages(&self, count: usize) -> Vec<JsValue> {
        let deadline = rt::now() + std::time::Duration::from_secs(5);
        while self.messages.borrow().len() < count && rt::now() < deadline {
            rt::sleep(std::time::Duration::from_millis(5)).await;
        }
        rt::sleep(std::time::Duration::from_millis(50)).await;
        self.messages.borrow().clone()
    }
}

impl Drop for PostedObjects {
    fn drop(&mut self) {
        Reflect::set(&js_sys::global(), &"postMessage".into(), &self.original).unwrap();
    }
}

/// The value of the expression of JavaScript `source`.
fn js(source: &str) -> JsValue {
    let function = Function::new_no_args(&format!("return ({source});"));
    function.call0(&JsValue::UNDEFINED).unwrap()
}

#[wasm_bindgen_test]
async fn with_objects_what_is_not_a_message_gets_nothing_and_what_does_not_read_gets_its_error() {
    let posted = PostedObjects::record();
    let scope = dedicated(js_sys::global().into()).unwrap();
    let entry = Entry::new(scope, Objects::default(), &Arc::new(WebCryptoEngine::new()));
    for other in [
        "'a string'",
        "7",
        "null",
        "[1, 2]",
        "{ type: 'clientId' }",
        "{ id: -1, type: 'clientId' }",
        "{ id: 1.5, type: 'clientId' }",
        "new ArrayBuffer(8)",
    ] {
        entry.take(&js(other));
    }
    // One that does not read, one of no command, and one that the dispatcher refuses before the
    // client opens: each gets its error.
    entry.take(&js("{ id: 4, type: 'get', roomId: 'r', table: 't' }"));
    entry.take(&js("{ id: 5, type: 'nothing' }"));
    entry.take(&js("{ id: 6, type: 'clientId' }"));
    let messages = posted.messages(3).await;
    let mut ids: Vec<_> = messages
        .iter()
        .map(|message| {
            let get = |of: &JsValue, name: &str| Reflect::get(of, &name.into()).unwrap();
            assert_eq!(get(message, "type").as_string().unwrap(), "reply");
            let code = get(&get(message, "error"), "code");
            assert_eq!(code.as_string().unwrap(), "Config", "{message:?}");
            get(message, "id").as_f64().unwrap()
        })
        .collect();
    ids.sort_by(f64::total_cmp);
    assert_eq!(ids, [4.0, 5.0, 6.0]);
    // Once the module panicked, it takes and posts nothing.
    PANICKED.store(true, Ordering::SeqCst);
    entry.take(&js("{ id: 7, type: 'nothing' }"));
    entry.take(&js("{ id: 8, type: 'clientId' }"));
    let messages = posted.messages(5).await;
    PANICKED.store(false, Ordering::SeqCst);
    assert_eq!(messages.len(), 3);
}
