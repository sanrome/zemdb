//! What crosses the boundary of the dispatcher: the commands of the pages, and the replies and the
//! notices of the dispatcher, all of them serializable data.

use serde::{Deserialize, Serialize};
use std::time::Duration;
use zemdb_core::{ClientId, RoomId};

use super::{PageKey, PageRow, PageScan};
use crate::{ClientConfig, ClientError, Freshness, Key, RoomStatus, Row};

/// The configuration of the client of a dispatcher, which the page gives in its
/// [`Request::Open`]: what the application chooses of the client, and what the platform opens it
/// over.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DispatchConfig {
    /// The configuration of the client, which the open checks as [`ZemdbClient::open`] does.
    ///
    /// [`ZemdbClient::open`]: crate::ZemdbClient::open
    pub client: ClientConfig,
    /// The URL of the server.
    pub server: String,
    /// The directory of the client: its metadata and its replicas (in the browser, a directory of
    /// the origin private file system).
    pub directory: String,
    /// The longest a request of the transport may go without advancing (60 s).
    pub idle_timeout: Duration,
    /// The most event streams the transport keeps open at once, in the browser (2).
    pub max_streams: u32,
    /// Whether the tab enters the directory with the other tabs (off): it follows the tab that
    /// holds it, through which it uses the client of that tab, and its open waits in the queue of
    /// the lock of the directory for that tab to let it go (`FileMetadata::wait`), instead of
    /// failing at once with `InUse` ([`Tab`](super::Tab)).
    pub share: bool,
}

impl DispatchConfig {
    /// The configuration of a client of `person`, over `server`, in `directory`.
    pub fn new(person: &str, server: &str, directory: &str) -> Self {
        Self {
            client: ClientConfig::new(person),
            server: server.to_string(),
            directory: directory.to_string(),
            idle_timeout: Duration::from_secs(60),
            max_streams: 2,
            share: false,
        }
    }
}

/// A command of a page: its request, with the id of the tab that sends it and its own id, which
/// its [`Reply`] carries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    /// The tab that sends it, which its reply goes to, and the notices of a subscription it
    /// starts.
    pub tab: u64,
    /// Its id, which the tab chooses.
    pub id: u64,
    /// What it asks for.
    pub request: Request,
}

/// What a [`Command`] asks for: each is one call to the facade, or a step of the dispatcher.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    /// Opens the client, once ([`Answer::ClientId`]): the platform opens it over what the
    /// configuration names.
    Open(Box<DispatchConfig>),
    /// The client id ([`Answer::ClientId`]).
    ClientId,
    /// Shuts the client down, as [`ZemdbClient::shutdown`](crate::ZemdbClient::shutdown) does:
    /// every command on a room that comes afterwards is `RoomClosed`.
    Shutdown,
    /// A call on a room, by its id.
    Room(RoomId, RoomCall),
    /// A call on a table of a room, by its name.
    Table(Table, TableCall),
    /// Subscribes the tab to the values of a read of a table of a room that it holds, as
    /// [`TableHandle::watch`](crate::TableHandle::watch) and
    /// [`TableHandle::watch_scan`](crate::TableHandle::watch_scan) read them
    /// ([`Answer::Subscription`], which comes before its first value): each comes as a
    /// [`Notice::Value`], and the next one once the tab confirms it.
    Watch(Table, Watch),
    /// Ends a subscription of the tab: once its reply comes, no notice of it comes.
    Unwatch(u64),
    /// Confirms the value of a subscription of the tab that is in flight: the next one may come.
    Confirm(u64),
    /// The answer of the tab to a [`Notice::Token`], by the id of the request: a token of the
    /// client for the room, or none.
    Token(u64, Option<String>),
    /// The tab left: its subscriptions end, the requests of a token to it go to another tab, and
    /// the rooms that it opened, and no other tab holds, close. The hub of the leader sends it for
    /// a tab that went away or said goodbye ([`Hub`](super::Hub)); from a page, the front of its
    /// tab answers it with `Config`.
    Left,
    /// Gives the room the key that comes next to the message of the command, in place of the one
    /// it had: in the browser, a `CryptoKey` of the page, by structured clone, which the front of
    /// the tab of the Worker gives its engine, in the order of the commands of the page
    /// (`WebCryptoEngine::set_key`, whose error is the reply: `Config` for one that is not a key
    /// of the engine, and the room keeps the key it had), and in a follower, also that of the
    /// leader, which encrypts and decrypts for it ([`Front`](super::Front)). The key is of the
    /// engine of the Worker, not of the client: the command is the same before the open and once
    /// the client shut down. The dispatcher, which has no keys, replies `Config`.
    Key(RoomId),
    /// Takes the key of the room away (`WebCryptoEngine::remove_key`), through the front of the
    /// tab, as [`Request::Key`]: an encryption or a decryption in flight goes on with it.
    RemoveKey(RoomId),
}

/// A call on a room, as the [`RoomHandle`](crate::RoomHandle) of the room makes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RoomCall {
    /// Opens the room, as [`ZemdbClient::room`](crate::ZemdbClient::room) does.
    Open,
    /// Closes the room for the tab: once no other tab holds it, in the client.
    Close,
    /// Discards the local replica of the room, for every tab.
    Discard,
    /// The diagnosis of the room ([`Answer::Status`]).
    Status,
    /// Catches the replica up with the server.
    Sync,
    /// Sets the mode that the tab asks for the room: the room runs in the freshest of those of
    /// the tabs that hold it.
    SetFreshness(Freshness),
}

/// A table of a room, by its name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Table {
    /// The room.
    pub room_id: RoomId,
    /// The name of the table.
    pub name: String,
}

/// A call on a table, as the [`TableHandle`](crate::TableHandle) of the table makes it, with
/// values of the page, which the dispatcher resolves against the schema of the table as it runs
/// the call, before it calls the table ([`PageValue`](super::PageValue)).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TableCall {
    /// The row of a key ([`Answer::Row`]).
    Get(PageKey),
    /// The rows of a scan ([`Answer::Rows`]).
    Scan(PageScan),
    /// Inserts a row ([`Answer::Key`]).
    Insert(PageRow),
    /// Updates the row of a key with some changes.
    Update(PageKey, PageRow),
    /// Deletes the row of a key.
    Delete(PageKey),
}

/// What a subscription reads of its table, with values of the page, which the dispatcher resolves
/// against the schema of the table as it subscribes: from then on, the subscription reads with
/// the values they resolved to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Watch {
    /// The row of a key ([`Answer::Row`]).
    Row(PageKey),
    /// The rows of a scan ([`Answer::Rows`]).
    Rows(PageScan),
}

/// What a command, or a value of a subscription, gives.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Answer {
    /// Done, without a value.
    Done,
    /// The client id.
    ClientId(ClientId),
    /// The diagnosis of a room.
    Status(RoomStatus),
    /// The row of a key, if the replica has one.
    Row(Option<Row>),
    /// The rows of a scan.
    Rows(Vec<Row>),
    /// The key of the row that an insert wrote.
    Key(Key),
    /// The id of a subscription, which its notices carry.
    Subscription(u64),
}

/// What the dispatcher publishes: the replies to the commands, in the order they end, and its
/// notices.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    /// The reply to a command.
    Reply(Reply),
    /// A notice to a tab.
    Notice(Notice),
}

/// The reply to a [`Command`], to its tab.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reply {
    /// The tab of the command.
    pub tab: u64,
    /// The id of the command.
    pub id: u64,
    /// What it gave.
    pub result: Result<Answer, ClientError>,
}

/// A notice of the dispatcher to a tab.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Notice {
    /// A value of a subscription of the tab, or the error of its read: the next one comes once
    /// the tab confirms this one ([`Request::Confirm`]), and is the value of the read then.
    Value {
        tab: u64,
        subscription: u64,
        value: Result<Answer, ClientError>,
    },
    /// A subscription of the tab ended with its stream, once its value in flight, if any, was
    /// confirmed: its room closed or was discarded, the client shut down, or an error took the
    /// room out of the client; for the page of a tab that follows a leader, also once the tab shut
    /// down, once the leader went away with the `close` or the `discard` of its room in flight,
    /// and, after the error as its last value, once its room did not open again with the next
    /// leader, it did not subscribe again there, or the open of the tab failed once the directory
    /// came. No notice of a subscription
    /// comes once the reply to its [`Request::Unwatch`] came, nor once the reply to the
    /// [`Request::Left`] of its tab did.
    Ended { tab: u64, subscription: u64 },
    /// The client asks the tab for a token of `client_id` for `room_id`, which the tab answers
    /// with [`Request::Token`] and the id of the request, without waiting for a command of the
    /// room: the client waits for it as long as for any token provider (60 s), and asks another
    /// tab too if this one does not answer within 5 s. It may come after the reply to the
    /// [`Request::Left`] of the tab, whose answer then changes nothing.
    Token {
        tab: u64,
        request: u64,
        client_id: ClientId,
        room_id: RoomId,
    },
    /// Another tab discarded `room_id`, which the tab held: it holds it no more, and its
    /// subscriptions of the room end. It comes before the reply to the discard, and to any call
    /// that opens, closes or discards the room dispatched after it.
    Released { tab: u64, room_id: RoomId },
}
