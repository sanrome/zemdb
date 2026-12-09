use serde::{Deserialize, Serialize};
use std::io;
use zemdb_core::RoomId;
use zemdb_storage::{RejectReason, StorageError};

/// The error of a call to the client, or to its facade.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
pub enum ClientError {
    /// The configuration cannot work: a person that is empty, holds `#` or does not make a
    /// valid client id, a backoff that starts at zero or whose longest delay is shorter, a
    /// write timeout beyond the clock, a snapshot larger than `max_snapshot_bytes` or that
    /// does not fit in memory, or an HTTP transport whose URL or timeouts cannot work or whose
    /// HTTP client does not start. For the dispatcher of a browser Worker, also a command that
    /// the state of its client does not allow: one that needs the client before it opens, or an
    /// open once it opened, while it opens or once it shut down; and in the browser, the open of
    /// a directory that the file layer over the OPFS refuses.
    #[error("Invalid configuration: {0}")]
    Config(String),

    /// The local storage of the client failed: its metadata or its storage engine could not be
    /// read or written, or another client holds them.
    #[error("Storage error: {0}")]
    Storage(String),

    /// The room is not open in this client, or the client is shut down; or, for a read or a write
    /// of the facade, its replica was discarded since it was planned against it.
    #[error("Room '{0}' is not open")]
    RoomClosed(RoomId),

    /// An error of the network or of the server: no valid reply came, or the server refused
    /// the request.
    #[error("Network error: {0}")]
    Network(String),

    /// The room fails closed: the server's schema for it does not evolve from the replica's, or
    /// the server sent an operation that does not validate against the schema of the room. The
    /// replica stays open, to be read; closing the room and opening it again tries again.
    #[error("Room '{0}' fails closed")]
    FailedClosed(RoomId),

    /// The replica rejected the write: the row would break a constraint of the schema.
    #[error("The write breaks a constraint: {0:?}")]
    ConstraintViolation(Violation),

    /// The replica rejected the write: an update of a row that does not exist.
    #[error("The row to update does not exist")]
    RowMissing,

    /// The write may or may not have been applied: an attempt got no valid reply and no
    /// `CommitAck` came, or the replica never applied its sequence with a report. Its outcome
    /// reaches the replica with the log. With the tabs of a directory, also a write or a discard
    /// that a tab sent its leader and got no reply, once the leader went away or once the tab shut
    /// down: it may have run, or not.
    #[error("The outcome of the write or the discard is unknown")]
    OutcomeUnknown,

    /// The server refused the write for good: the operation is invalid for the schema of the
    /// room, or the token does not grant it.
    #[error("The server refused the write: {0}")]
    Validation(String),

    /// The operation or the read is not valid for the schema of the replica: a table, a column
    /// or a key that is not of it, a value that is not of the type of its column, or a `NULL`
    /// where the column does not take one; in a write, also a column that it lacks and does not
    /// take `NULL`, the owner column, which the client fills (or another owner in the key), an
    /// update without changes or of a column of the key, or an operation that the server would
    /// not take from the client or that is larger than its limit. Nothing was sent. Unlike
    /// `Validation`, the server never saw it. Its message names tables, columns and types, never
    /// values.
    #[error("Invalid operation: {0}")]
    InvalidOperation(String),

    /// A write or a read of the facade touches an encrypted column, and the client has no
    /// `CryptoEngine`, or the `CryptoEngine` failed to encrypt a value of the write. Nothing was
    /// sent, and nothing was read. Its message names tables and columns, never values.
    #[error("Encryption error: {0}")]
    Crypto(String),

    /// A read of the facade gives the value of an encrypted column that does not decrypt with the
    /// `CryptoEngine` and the additional data of its cell (another key, or the ciphertext of
    /// another cell, also of another room), or whose plaintext is not one value of the type of its
    /// column, as a member may write it. The read gives nothing, never a value made up; one that
    /// does not give that column reads the others. Its message names tables, columns and types,
    /// never values. With the tabs of a directory, a subscription that gives it subscribes again
    /// once a tab gives or removes the key of its room, and gives its value then.
    #[error("Decryption error: {0}")]
    Decryption(String),

    /// The precheck of a write of the facade: the replica, in its state, would reject the write
    /// for this reason, so nothing was sent. Unlike `ConstraintViolation` and `RowMissing`, it is
    /// not the decision of the replica on a sequence: the replica may be behind the log, and the
    /// same write may be taken once it catches up. `ClientConfig::precheck` turns it off.
    #[error("The replica would reject the write: {0:?}")]
    PrecheckFailed(Rejection),

    /// A write of the facade in a room whose worker runs and whose last request got no reply:
    /// nothing was sent. The next request of the room that gets a reply (a heartbeat of the
    /// worker, or a sync) lets the writes go again. Reads are never offline, nor is a room that
    /// fails closed, whose writes are `FailedClosed`.
    #[error("Room '{0}' is offline")]
    Offline(RoomId),

    /// The directory of the client is in use: another client holds its metadata, which the open
    /// did not touch (another tab of the browser, or natively another client of this process or of
    /// another); or, in the browser, `client.lock` stayed taken for a few seconds after the open
    /// took the lock of the directory, as by a handle that something else holds without that
    /// lock. With the tabs of a directory (`share`), also an `Open` that no tab served within
    /// 10 s, or whose leader is of another version of the protocol between the tabs, of another
    /// person or over another server, and the commands of its page that waited for it; once its
    /// leader went away, a command of the page that no tab served within 10 s, or that waited
    /// while the tab found a leader of another version, person or server; and a command of the
    /// page past the most that wait for a tab that serves them (1024 commands, or 64 MiB), also a
    /// key, which the engine does not take. None of them ran. Once its leader went away, also a
    /// command but a write or a discard that the tab sent the leader and got no reply, which may
    /// have run; and, as its value, a subscription of the page, once the tab waited 10 s or found a
    /// leader of another version, person or server, which lives on, and as its last value once a
    /// leader serves the tab again. Its message says which.
    #[error("The directory of the client is in use, or no tab serves it: {0}")]
    InUse(String),
}

/// Why the replica would reject a write, as it rejects one on a sequence: the reason of a
/// `PrecheckFailed`, with the same `Violation` as a `ConstraintViolation`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Rejection {
    /// The row would break this constraint of the schema.
    Constraint(Violation),
    /// An update of a row that does not exist.
    RowMissing,
}

/// The constraint that a write rejected by the replica would break.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Violation {
    /// The row would have the same key for this `UNIQUE` constraint as another row.
    Unique { constraint: String },
    /// The row would reference, through this foreign key, a row that does not exist.
    ForeignKey { constraint: String },
    /// A delete of a row that other rows reference through this foreign key.
    Restrict { constraint: String },
    /// An insert into an immutable table of a primary key that already has a row.
    Duplicate,
    /// An operation on an existing row whose owner is not the owner the operation declares.
    NotOwner,
}

impl From<io::Error> for ClientError {
    fn from(err: io::Error) -> Self {
        Self::Storage(err.to_string())
    }
}

impl From<RejectReason> for Rejection {
    fn from(reason: RejectReason) -> Self {
        let violation = match reason {
            RejectReason::MissingRow => return Self::RowMissing,
            RejectReason::Duplicate => Violation::Duplicate,
            RejectReason::NotOwner => Violation::NotOwner,
            RejectReason::Unique { constraint } => Violation::Unique { constraint },
            RejectReason::ForeignKey { constraint } => Violation::ForeignKey { constraint },
            RejectReason::Restrict { constraint } => Violation::Restrict { constraint },
        };
        Self::Constraint(violation)
    }
}

impl From<RejectReason> for ClientError {
    fn from(reason: RejectReason) -> Self {
        match Rejection::from(reason) {
            Rejection::Constraint(violation) => Self::ConstraintViolation(violation),
            Rejection::RowMissing => Self::RowMissing,
        }
    }
}

impl From<StorageError> for ClientError {
    fn from(err: StorageError) -> Self {
        Self::Storage(err.to_string())
    }
}
