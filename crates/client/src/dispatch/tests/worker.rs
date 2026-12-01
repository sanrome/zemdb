//! The unit tests of the entry point of the Worker, in a dedicated Worker of a browser with
//! `wasm-bindgen-test`: what the steps of the browser harness do not reach. A message of the page
//! read for its bytes and its key, also one that is not a message, one longer than a command may
//! be, and one whose buffer was transferred away; a message for the page in a buffer of its own,
//! out of the memory of the module; and a command that declares lengths beyond what it holds,
//! which grows that memory by little.

use super::*;
use crate::dispatch::{Command, Table, TableCall};
use crate::Row;
use js_sys::{Object, Reflect};
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};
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
    assert_eq!((got.len(), length), (16, codec::MAX_COMMAND_BYTES + 1));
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
        request: Request::Table(table, TableCall::Insert(row)),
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
            let refused = codec::decode_command(bytes, bytes.len()).unwrap_err();
            assert_eq!(refused.to, Some((1, 2)));
        }
    }
    let grown = memory_bytes() - before;
    assert!(grown <= 4 << 20, "the memory grew {grown} bytes");
}
