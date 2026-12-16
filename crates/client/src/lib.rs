//! The ZemDB client: one replica per room, kept with the client's durable metadata
//! ([`MetadataStore`]) and synchronized through an abstract transport ([`TransportClient`]), with
//! the tokens of the application ([`TokenProvider`]).
//!
//! The facade ([`ZemdbClient`], [`RoomHandle`] and [`TableHandle`]) reads the rows of a room by
//! the names of their columns; under it, the core ([`Client`]) is the low-level API. The
//! dispatcher of the runtime of a browser Worker ([`dispatch`]) runs the commands of its pages,
//! as serializable data, on the facade.
//!
//! In WebAssembly the client builds with the feature `wasm`, on the event loop of the browser and
//! the file layer over its Origin Private File System, with the transport over `fetch`
//! (`FetchTransport`) and the `CryptoEngine` over WebCrypto, with a key of the application for
//! each room (`WebCryptoEngine`), and the entry point of a Worker that runs the dispatcher for its
//! page, as one of the tabs of its directory (`dispatch::start_worker` and
//! `dispatch::start_js_worker`); without it, the crate is empty there. The transport over HTTP
//! (`native`) is only outside WebAssembly.
#![cfg(any(not(target_arch = "wasm32"), feature = "wasm"))]
#![forbid(unsafe_code)]
// What does not run in WebAssembly is called only from the runtime of the client (`rt`): the lint
// that refuses it elsewhere holds for all the code of the crate but its unit tests, which run on
// Tokio.
#![cfg_attr(test, allow(clippy::disallowed_methods))]
// In WebAssembly the client runs on the thread of its Worker, and the `Arc`s it shares in native
// between threads hold what is not `Send` there: the transport, the metadata and the token
// provider of the platform, over objects of JavaScript.
#![cfg_attr(target_arch = "wasm32", allow(clippy::arc_with_non_send_sync))]

mod api;
mod client;
mod config;
mod directory_lock;
pub mod dispatch;
mod error;
mod events;
#[cfg(target_arch = "wasm32")]
mod fetch_transport;
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
mod http_transport;
mod metadata;
mod rt;
mod token;
mod transport;
mod watch;
#[cfg(target_arch = "wasm32")]
mod webcrypto;
mod worker;

pub use api::{ChangeStream, Direction, Key, RoomHandle, Row, Scan, TableHandle, ZemdbClient};
pub use client::{Client, RoomStatus};
pub use config::{ClientConfig, Freshness};
pub use error::{ClientError, Rejection, Violation};
#[cfg(target_arch = "wasm32")]
pub use fetch_transport::{FetchTransport, FetchTransportConfig};
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
pub use http_transport::{HttpTransport, HttpTransportConfig};
pub use metadata::{FileMetadata, MemoryMetadata, MetadataStore, RoomMetadata, StoreTaken};
pub use rt::ClientConcurrencyBounds;
pub use token::{TokenError, TokenProvider};
pub use transport::{endpoint, EventBlocks, EventStream, TransportClient, TransportError};
#[cfg(target_arch = "wasm32")]
pub use webcrypto::WebCryptoEngine;
pub use worker::WorkerStatus;
