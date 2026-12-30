//! The harness of the end-to-end tests (`tools/e2e/README.md`): the binary of `zemdb-server`
//! behind Caddy, as the `README.md` of the repository deploys it, and the clients, each a process.
//!
//! Every wait is for a condition, with a long deadline that only cuts a test that hangs.

mod deployment;
mod link;
mod process;

pub use deployment::{Deployment, ADMIN_SECRET};
pub use link::{Link, Rule, Way};
pub use process::{alive, Process};

/// The errors of the harness, which say what failed.
pub type Error = Box<dyn std::error::Error + Send + Sync>;

pub type Result<T, E = Error> = std::result::Result<T, E>;
