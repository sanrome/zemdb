//! The search of a tab for the leader of its directory.

use std::time::Duration;

use super::super::TABS_PROTOCOL_VERSION;
use super::{decode_tab_message, encode_tab_message, Body, Channel, Discovery, TabMessage};
use crate::{rt, ClientError};

/// How long a search waits after its first question, which doubles with each, up to the longest.
const FIRST_WAIT: Duration = Duration::from_millis(100);
const LONGEST_WAIT: Duration = Duration::from_secs(2);

/// 128 bits at random: the nonce of a search, and the id of a tab.
pub(super) fn random() -> [u8; 16] {
    // Each bit, at random: those that a random UUID fixes are at random in the other.
    (rt::random_uuid() ^ rt::random_uuid().rotate_left(64)).to_le_bytes()
}

/// A leader that answered a question of a search.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    /// One of the version of the protocol, the person and the server of the tab: the tab follows
    /// it.
    Leader([u8; 16]),
    /// One of another version, person or server, and why: the tab sends it nothing more.
    Incompatible { leader: [u8; 16], why: String },
}

/// The search of a tab for the leader of its directory: it asks on the channel of the directory,
/// at once and then after 100 ms, after twice that each time, up to every 2 s, and at once again
/// with each announcement of a leader, always with the same nonce, at random; and it takes only
/// an answer with that nonce, through the channel of the tab, which a leader gives only once its
/// client is open. A tab sends nothing but its questions to a leader of another version of the
/// protocol, person or server.
pub struct Search {
    /// The question, and what it asks.
    question: Vec<u8>,
    asked: Discovery,
    /// When the next question goes, and how long the search waits after it.
    next: rt::Instant,
    wait: Duration,
}

impl Search {
    /// The search of the tab `tab`, whose client is of `person` over `server`, as the transport
    /// normalizes it: `Config` for a person or a server of more than 65535 bytes.
    pub fn new(tab: [u8; 16], person: &str, server: &str) -> Result<Self, ClientError> {
        let asked = Discovery {
            nonce: random(),
            version: TABS_PROTOCOL_VERSION,
            person: person.to_string(),
            server: server.to_string(),
        };
        let question = TabMessage {
            from: tab,
            body: Body::Question(asked.clone()),
        };
        Ok(Self {
            question: encode_tab_message(&question)?,
            asked,
            next: rt::now(),
            wait: FIRST_WAIT,
        })
    }

    /// The next leader that answers a question of the search, through `own`, the channel of the
    /// tab, as it asks on `directory`, that of the directory: an error once that is closed.
    pub async fn next<B: Default>(
        &mut self,
        own: &impl Channel<B>,
        directory: &impl Channel<B>,
    ) -> Result<Found, ClientError> {
        loop {
            tokio::select! {
                biased;
                received = own.receive() => {
                    if let Some(found) = self.answered(&received.bytes, received.length) {
                        return Ok(found);
                    }
                }
                received = directory.receive() => {
                    let read = decode_tab_message(&received.bytes, received.length);
                    if matches!(read, Ok(TabMessage { body: Body::Announce(_), .. })) {
                        self.next = rt::now();
                    }
                }
                () = rt::sleep_until(self.next) => {
                    directory.send(&self.question, B::default())?;
                    self.next = rt::now() + self.wait;
                    self.wait = (2 * self.wait).min(LONGEST_WAIT);
                }
            }
        }
    }

    /// The leader that the message of `length` bytes whose first ones are `bytes` says, if it is
    /// an answer to the questions of the search.
    fn answered(&self, bytes: &[u8], length: u64) -> Option<Found> {
        let Ok(TabMessage {
            from,
            body: Body::Answer(said),
        }) = decode_tab_message(bytes, length)
        else {
            return None;
        };
        if said.nonce != self.asked.nonce {
            return None;
        }
        let why = if said.version != TABS_PROTOCOL_VERSION {
            let version = said.version;
            format!("it speaks the version {version} of the protocol between the tabs")
        } else if said.person != self.asked.person {
            format!("it is of the person {}", said.person)
        } else if said.server != self.asked.server {
            format!("it is over the server {}", said.server)
        } else {
            return Some(Found::Leader(from));
        };
        let why = format!("The tab that holds the directory is not compatible: {why}");
        Some(Found::Incompatible { leader: from, why })
    }
}
