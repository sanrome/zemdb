//! The harness of the end-to-end tests (`tools/e2e/README.md`): the binary of `zemdb-server`
//! behind Caddy, as the `README.md` of the repository deploys it, and the clients, each a process.
//!
//! Every wait is for a condition, with a long deadline that only cuts a test that hangs.

mod archivist;
mod board;
mod browser;
mod deployment;
mod device;
mod link;
// The reference model of a replica, which shares no code with the storage.
#[allow(dead_code)]
#[path = "../../../crates/storage/tests/common/oracle.rs"]
mod oracle;
mod process;
#[allow(dead_code)]
#[path = "../../../crates/storage/tests/common/rng.rs"]
mod rng;
mod verify;
mod writes;

pub use archivist::{ending, Archivist, Ending};
pub use board::board;
pub use browser::{Browser, FromTab, ToTab};
pub use deployment::{Deployment, ADMIN_SECRET, AUTH_SECRET, ROOM};
pub use device::{Answer, Ask, Device, Ends, Order, Reply, Setup, Tokens};
pub use link::{Link, Rule, Way};
pub use process::{alive, Memory, Process};
pub use verify::{verify, Replica, Tables};
pub use writes::{read_writes, Change, Registry, Write, Written, MARK};

/// The errors of the harness, which say what failed.
pub type Error = Box<dyn std::error::Error + Send + Sync>;

pub type Result<T, E = Error> = std::result::Result<T, E>;
