//! The module of the Worker of the package `zemdb`: the entry point of the client in a dedicated
//! Worker, which takes the commands of its page as objects of JavaScript, and the codes of the
//! errors that reach the page. All its logic lives in `zemdb-client`; this crate only exports it,
//! so that a Rust application in wasm32 that links the client does not bring the exports.
#![cfg(target_arch = "wasm32")]

use js_sys::Array;
use wasm_bindgen::prelude::*;
use zemdb_client::dispatch;

/// Starts the entry point of the client in the dedicated Worker it is called in, once, with the
/// messages that came before it (`early`), in their order, with the codec of objects of
/// JavaScript. It throws the error of the client if it does not start: outside a dedicated Worker,
/// or once it started.
#[wasm_bindgen]
pub fn start(early: &Array) -> Result<(), JsError> {
    dispatch::start_js_worker(early).map_err(|err| JsError::new(&err.to_string()))
}

/// The codes of the errors that reach the page, in their order: one of each error of the client,
/// and `OutOfRange` and `Terminated`, of the package.
#[wasm_bindgen(js_name = errorCodes)]
pub fn error_codes() -> Array {
    dispatch::ERROR_CODES
        .iter()
        .copied()
        .map(JsValue::from_str)
        .collect()
}
