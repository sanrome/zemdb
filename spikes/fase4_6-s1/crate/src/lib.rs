//! Spike of the step S1 of 4.6: the real entry point (for the weight of the wasm) and a probe of
//! `JsString::is_valid_utf16`.
#![cfg(target_arch = "wasm32")]
use js_sys::{Array, JsString};
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
pub fn start(early: &Array) -> Result<(), JsValue> {
    zemdb_client::dispatch::start_worker(early).map_err(|e| JsValue::from_str(&e.to_string()))
}

#[wasm_bindgen]
pub fn valid_utf16(s: &JsString) -> bool {
    s.is_valid_utf16()
}

/// What `as_string` makes of it: the UTF-8 length and whether U+FFFD appeared.
#[wasm_bindgen]
pub fn as_string_probe(s: &JsString) -> String {
    match s.as_string() {
        Some(t) => format!("len={} fffd={}", t.len(), t.contains('\u{FFFD}')),
        None => "none".into(),
    }
}
