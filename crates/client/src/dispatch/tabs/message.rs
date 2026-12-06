//! The messages between the Workers of the tabs of a directory, each in bytes of its own, which
//! open with the same prefix: the mark (the 4 bytes `zmtb`), the number of the format (1 byte, 1),
//! the kind of the message (1 byte) and the id of the tab that sends it (16 bytes, opaque).
//!
//! Those of discovery (a question, an answer and an announcement) are only a fixed header, which
//! never changes, so that a tab of any version reads them: the prefix, a nonce (16 bytes, zeros in
//! an announcement), the version of the protocol of the tab (a `u32`, little-endian), the person
//! and the server, each with its length (a `u16`, little-endian) and its bytes in UTF-8, and
//! nothing more. Those of data (a command, and a message of the dispatcher) follow the prefix
//! with the version of the protocol ([`TABS_PROTOCOL_VERSION`], a `u32`, little-endian) and the
//! bytes of the codec of the dispatcher ([`encode_command`], [`encode_message`]).
//!
//! What a message says reserves nothing before it is checked: [`tab_message_reads`] says how many
//! of its bytes to read, at most its length and the most of its kind, and a length that a message
//! of discovery declares is checked against what is left of it before anything is copied; what
//! the codec reserves for the bytes of a message of data, the codec bounds.

use super::super::{
    decode_command, decode_message, encode_command, encode_message, Command, Message, Undecodable,
    MAX_COMMAND_BYTES, TABS_PROTOCOL_VERSION,
};
use crate::ClientError;

/// The bytes that every message opens with.
const MARK: [u8; 4] = *b"zmtb";

/// The number of the format of the prefix, which never changes.
const FORMAT: u8 = 1;

/// The kinds of the messages.
const QUESTION: u8 = 1;
const ANSWER: u8 = 2;
const ANNOUNCE: u8 = 3;
const COMMAND: u8 = 4;
const MESSAGE: u8 = 5;

/// The bytes of the mark, the format and the kind of a message, before its tab.
const KIND_END: usize = MARK.len() + 2;

/// The bytes of the id of a tab, and of a nonce.
const ID_BYTES: usize = 16;

/// The bytes of the version of the protocol.
const VERSION_BYTES: usize = 4;

/// The bytes of the prefix of a message: its mark, its format, its kind and its tab.
pub const TAB_HEADER_BYTES: usize = KIND_END + ID_BYTES;

/// The bytes of the prefix of a message of data, with its version.
const DATA_BYTES: usize = TAB_HEADER_BYTES + VERSION_BYTES;

/// What suffices of a command too long to be read: its prefix, its version, and the tab and the id
/// of the command (a `u64` each), which its `Config` goes to.
const COMMAND_HEAD_BYTES: usize = DATA_BYTES + 2 * 8;

/// The most bytes of a message of discovery: its prefix, its nonce, its version, and a person and
/// a server of the most bytes that their lengths say.
const MAX_DISCOVERY_BYTES: usize =
    TAB_HEADER_BYTES + ID_BYTES + VERSION_BYTES + 2 * (2 + u16::MAX as usize);

/// A message between the Workers of two tabs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TabMessage {
    /// The id of the tab that sends it.
    pub from: [u8; 16],
    /// What it says.
    pub body: Body,
}

/// What a message between tabs says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Body {
    /// A tab looks for the leader of its directory.
    Question(Discovery),
    /// The leader answers a question, with its nonce.
    Answer(Discovery),
    /// A tab became the leader, with a nonce of zeros.
    Announce(Discovery),
    /// A command of a tab for the leader, with the id that the front of the tab gave it (its tab
    /// is not used: the leader knows whose it is).
    Command(Command),
    /// What the dispatcher of the leader publishes for a tab: a reply, with the id of the
    /// command of the tab, or a notice, with the ids of the leader.
    Message(Message),
}

/// What a message of discovery carries, which a tab of any version reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Discovery {
    /// What pairs an answer with its question: zeros in an announcement.
    pub nonce: [u8; 16],
    /// The version of the protocol of the tab ([`TABS_PROTOCOL_VERSION`]).
    pub version: u32,
    /// The person of the client of the tab, and the server, each of at most 65535 bytes.
    pub person: String,
    pub server: String,
}

/// A message that is not read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotRead {
    /// Not a message of the protocol, or of its version, or one cut: it is ignored, and why.
    Ignored(String),
    /// A command of the version that does not decode, of the tab `from`: it gets `Config` if it
    /// has its id ([`Undecodable::to`]), as one of a page.
    Command {
        from: [u8; 16],
        undecodable: Undecodable,
    },
}

/// The bytes of `message`: `Config` for a person or a server of more than 65535 bytes.
pub fn encode_tab_message(message: &TabMessage) -> Result<Vec<u8>, ClientError> {
    let version = TABS_PROTOCOL_VERSION.to_le_bytes();
    let (kind, version, rest): (u8, &[u8], Vec<u8>) = match &message.body {
        Body::Question(discovery) => (QUESTION, &[], discovery.encode()?),
        Body::Answer(discovery) => (ANSWER, &[], discovery.encode()?),
        Body::Announce(discovery) => (ANNOUNCE, &[], discovery.encode()?),
        Body::Command(command) => (COMMAND, &version, encode_command(command)),
        Body::Message(message) => (MESSAGE, &version, encode_message(message)),
    };
    Ok([&MARK[..], &[FORMAT, kind], &message.from, version, &rest].concat())
}

/// How many of the first bytes of a message of `length` bytes [`decode_tab_message`] reads, from
/// its first [`TAB_HEADER_BYTES`] (`head`, or all of a shorter one): all of them, but for one
/// longer than the most of its kind, of which its prefix suffices (and the version, the tab and
/// the id of a command), and for one that is not of the protocol, of which its prefix suffices.
/// The most of a message of discovery is 131116 bytes (its fixed fields, and a person and a server
/// of 65535 bytes each), and that of a command, its prefix and its version and the most of the
/// codec ([`MAX_COMMAND_BYTES`]); a message of the dispatcher has no most, as what a Worker
/// publishes to its page.
pub fn tab_message_reads(head: &[u8], length: u64) -> u64 {
    let (most, enough) = match kind(head) {
        Some(QUESTION | ANSWER | ANNOUNCE) => (MAX_DISCOVERY_BYTES, TAB_HEADER_BYTES),
        Some(COMMAND) => (DATA_BYTES + MAX_COMMAND_BYTES, COMMAND_HEAD_BYTES),
        Some(_) => return length,
        None => (TAB_HEADER_BYTES, TAB_HEADER_BYTES),
    };
    match length > most as u64 {
        true => enough as u64,
        false => length,
    }
}

/// The message of `length` bytes whose first bytes, as many as [`tab_message_reads`] says, are
/// `bytes`, or why it is not read: also with more bytes or fewer.
pub fn decode_tab_message(bytes: &[u8], length: u64) -> Result<TabMessage, NotRead> {
    let ignored = |why: &str| NotRead::Ignored(why.to_string());
    let Some(kind) = kind(bytes) else {
        return Err(ignored("not a message of the tabs"));
    };
    if bytes.len() as u64 != tab_message_reads(bytes, length) {
        return Err(ignored("not the bytes to read of it"));
    }
    let Some((&from, rest)) = bytes[KIND_END..].split_first_chunk::<ID_BYTES>() else {
        return Err(ignored("cut in its prefix"));
    };
    let body = match kind {
        COMMAND | MESSAGE => {
            let Some((version, data)) = rest.split_first_chunk::<VERSION_BYTES>() else {
                return Err(ignored("cut in its version"));
            };
            let version = u32::from_le_bytes(*version);
            if version != TABS_PROTOCOL_VERSION {
                return Err(NotRead::Ignored(format!("of the version {version}")));
            }
            if kind == COMMAND {
                let command = decode_command(data, length.saturating_sub(DATA_BYTES as u64));
                Body::Command(
                    command.map_err(|undecodable| NotRead::Command { from, undecodable })?,
                )
            } else {
                Body::Message(decode_message(data).map_err(NotRead::Ignored)?)
            }
        }
        _ => {
            let discovery = Discovery::decode(rest);
            let discovery = discovery.ok_or_else(|| ignored("not a message of discovery"))?;
            match kind {
                QUESTION => Body::Question(discovery),
                ANSWER => Body::Answer(discovery),
                _ => Body::Announce(discovery),
            }
        }
    };
    Ok(TabMessage { from, body })
}

/// The kind of the message whose first bytes are `bytes`, if it is of the protocol.
fn kind(bytes: &[u8]) -> Option<u8> {
    match bytes.split_first_chunk::<4>()? {
        (&MARK, [FORMAT, kind @ QUESTION..=MESSAGE, ..]) => Some(*kind),
        _ => None,
    }
}

impl Discovery {
    /// Its bytes, after the prefix.
    fn encode(&self) -> Result<Vec<u8>, ClientError> {
        let mut bytes = [&self.nonce[..], &self.version.to_le_bytes()].concat();
        for (name, text) in [("person", &self.person), ("server", &self.server)] {
            let len = u16::try_from(text.len()).map_err(|_| {
                let too_long = format!("The {name} takes {} bytes, more than 65535", text.len());
                ClientError::Config(too_long)
            })?;
            bytes.extend(len.to_le_bytes());
            bytes.extend(text.as_bytes());
        }
        Ok(bytes)
    }

    /// What `bytes`, after the prefix, carry: none for bytes cut or left over, or a text that is
    /// not UTF-8.
    fn decode(bytes: &[u8]) -> Option<Self> {
        let (&nonce, rest) = bytes.split_first_chunk::<ID_BYTES>()?;
        let (version, mut rest) = rest.split_first_chunk::<VERSION_BYTES>()?;
        let (person, server) = (text(&mut rest)?, text(&mut rest)?);
        rest.is_empty().then(|| Self {
            nonce,
            version: u32::from_le_bytes(*version),
            person,
            server,
        })
    }
}

/// The text that `bytes` open with, its length and its bytes, which it takes from them.
fn text(bytes: &mut &[u8]) -> Option<String> {
    let (len, rest) = bytes.split_first_chunk::<2>()?;
    let (text, rest) = rest.split_at_checked(usize::from(u16::from_le_bytes(*len)))?;
    *bytes = rest;
    Some(std::str::from_utf8(text).ok()?.to_string())
}
