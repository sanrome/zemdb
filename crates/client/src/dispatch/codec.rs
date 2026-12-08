//! The binary codec of the boundary between a page and the entry point of its Worker: a
//! [`Command`] of the page, and a [`Message`] of the dispatcher, each in bytes of its own, which
//! go in an `ArrayBuffer`, exact for every value (a float keeps its bits, a NaN with a payload and
//! `-0.0` too). It does not depend on the browser.
//!
//! A command is its tab and its id, each a `u64` in 8 bytes, little-endian, and then its
//! [`Request`](super::Request) with `bincode` and its default options (integers as varints,
//! little-endian, and no bytes left over), so that one whose request does not decode still gives
//! its tab and its id, which its error goes to. A message is its `Message` with the same options.
//! The bytes depend on the build (the order of the variants and of the fields of what they
//! carry), and nothing versions them between the page and its Worker, of one build; between the
//! Workers of two tabs, [`TABS_PROTOCOL_VERSION`] does.
//!
//! What a command says reserves nothing before it is checked against its limits: its length,
//! against [`MAX_COMMAND_BYTES`], before anything of it is read; the length of a string, against
//! what is left of the command, before it is copied; a sequence (the bytes of a `Value::Bytes`)
//! reserves at most 1 MiB for the length it declares, as in the codec of the protocol, and then
//! grows with what it reads; and a row, a key or the names of the columns of a scan hold at most
//! as many elements as a table has columns. So decoding a command takes, beyond its bytes, at most
//! some 64 MiB for its values, since the bytes of a `Value::Bytes` grow by doubling as they are
//! read and leave the blocks they freed (up to some 4 times the bytes of one just past a power of
//! two), and some 100 bytes for each element of its collections, at most three of 65535: with its
//! copy, at most some 116 MiB.

use bincode::Options;
use zemdb_core::MAX_MESSAGE_SIZE;

use super::{Answer, Command, Message};
use crate::ClientError;

/// The version of the protocol between the Workers of the tabs, whose messages carry the bytes of
/// this codec: it goes up by hand whenever the bytes of any command or message change, so that
/// two tabs of builds whose codecs differ, during a deploy, send each other nothing more than the
/// fixed header that names it. Between a page and its Worker, of one build, it does not go.
pub const TABS_PROTOCOL_VERSION: u32 = 1;

/// The most bytes of a command: twice a message of the protocol, for a row whose values take a
/// whole message, with the names of its columns. A longer one does not decode.
pub const MAX_COMMAND_BYTES: usize = 2 * MAX_MESSAGE_SIZE as usize;

/// A command that does not decode: the tab and the id that it opens with, if it has them, which
/// its error goes to, and why. One without them is not a command, and gets no reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Undecodable {
    /// Its tab and its id.
    pub to: Option<(u64, u64)>,
    /// Why it does not decode.
    pub why: String,
}

/// The options of `bincode`: its default ones.
fn options() -> impl Options {
    bincode::DefaultOptions::new()
}

/// The bytes of `command`.
pub fn encode_command(command: &Command) -> Vec<u8> {
    let mut bytes = [command.tab.to_le_bytes(), command.id.to_le_bytes()].concat();
    // `bincode` fails only for a sequence without a length, or past a limit: neither is here.
    let request = options().serialize(&command.request).unwrap_or_default();
    bytes.extend(request);
    bytes
}

/// The command of a message of `length` bytes from its first `bytes`: all of them, unless it is
/// longer than [`MAX_COMMAND_BYTES`], which does not decode, so that its first 16 bytes, its tab
/// and its id, suffice.
pub fn decode_command(bytes: &[u8], length: u64) -> Result<Command, Undecodable> {
    let head = bytes.split_first_chunk::<8>().and_then(|(tab, rest)| {
        let (id, request) = rest.split_first_chunk::<8>()?;
        Some((u64::from_le_bytes(*tab), u64::from_le_bytes(*id), request))
    });
    let Some((tab, id, request)) = head else {
        let why = format!("{length} bytes, without a tab and an id");
        return Err(Undecodable { to: None, why });
    };
    let undecodable = |why| Undecodable {
        to: Some((tab, id)),
        why,
    };
    if length > MAX_COMMAND_BYTES as u64 {
        let why = format!("{length} bytes, more than {MAX_COMMAND_BYTES}");
        return Err(undecodable(why));
    }
    let request = options().deserialize(request);
    let request = request.map_err(|err| undecodable(err.to_string()))?;
    Ok(Command { tab, id, request })
}

/// The bytes of `message`.
pub fn encode_message(message: &Message) -> Vec<u8> {
    // `bincode` fails only for a sequence without a length, or past a limit: neither is here.
    options().serialize(message).unwrap_or_default()
}

/// The hash of 128 bits of `value`, a value of a subscription or the error of its read: the first
/// 16 bytes of the BLAKE3 of its bytes, which it hashes as it encodes them.
pub(super) fn digest(value: &Result<Answer, ClientError>) -> [u8; 16] {
    let mut hasher = blake3::Hasher::new();
    // `bincode` fails only for a sequence without a length, or past a limit: neither is here.
    drop(options().serialize_into(&mut hasher, value));
    let mut digest = [0; 16];
    hasher.finalize_xof().fill(&mut digest);
    digest
}

/// The message of `bytes`, or why it does not decode.
pub fn decode_message(bytes: &[u8]) -> Result<Message, String> {
    options().deserialize(bytes).map_err(|err| err.to_string())
}
