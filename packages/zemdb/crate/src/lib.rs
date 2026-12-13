//! The module of the Worker of the package `zemdb`: one export, the entry point of the client in
//! a dedicated Worker, which takes the commands of its page. All its logic lives in
//! `zemdb-client`; this crate only exports it, so that a Rust application in wasm32 that links
//! the client does not bring the export.
#![cfg(target_arch = "wasm32")]

use js_sys::Array;
use wasm_bindgen::prelude::*;

/// Starts the entry point of the client in the dedicated Worker it is called in, once, with the
/// messages that came before it (`early`), in their order. It throws the error of the client if
/// it does not start: outside a dedicated Worker, or once it started.
#[wasm_bindgen]
pub fn start(early: &Array) -> Result<(), JsError> {
    zemdb_client::dispatch::start_worker(early).map_err(|err| JsError::new(&err.to_string()))
}
