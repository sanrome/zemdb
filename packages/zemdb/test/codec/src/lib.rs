//! The binary codec of the client for the page of the tests of the package (`test/www`), which
//! talks to the Worker of the package as a page does until the package has its own API: the
//! bytes of the commands it sends, and what each message of the Worker says, in JSON.
#![cfg(target_arch = "wasm32")]

use wasm_bindgen::prelude::*;
use zemdb_client::dispatch::{self, Command, DispatchConfig, Request};

/// The bytes of the `Open` of `tab` with the id `id`: a client over `server`, in `directory`,
/// with `share` or without it.
#[wasm_bindgen]
pub fn open_command(tab: u64, id: u64, server: &str, directory: &str, share: bool) -> Vec<u8> {
    let mut config = DispatchConfig::new("package-tests", server, directory);
    config.share = share;
    let request = Request::Open(Box::new(config));
    dispatch::encode_command(&Command { tab, id, request })
}

/// The bytes of the `Shutdown` of `tab` with the id `id`.
#[wasm_bindgen]
pub fn shutdown_command(tab: u64, id: u64) -> Vec<u8> {
    let request = Request::Shutdown;
    dispatch::encode_command(&Command { tab, id, request })
}

/// The message of `bytes`, in JSON, or why it does not decode.
#[wasm_bindgen]
pub fn read_message(bytes: &[u8]) -> Result<String, JsError> {
    let message = dispatch::decode_message(bytes).map_err(|why| JsError::new(&why))?;
    serde_json::to_string(&message).map_err(|err| JsError::new(&err.to_string()))
}
