//! The token provider of a dispatcher, which asks the tabs of the room for each token, one after
//! another.

use async_trait::async_trait;
use futures::stream::{FuturesUnordered, StreamExt};
use std::cmp::Reverse;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::oneshot;
use zemdb_core::{ClientId, RoomId};

use super::{Notice, Shared, State};
use crate::rt;
use crate::{TokenError, TokenProvider};

/// How long a request of a token waits for the answer of a tab before it asks the next one too.
const PER_TAB: Duration = Duration::from_secs(5);

/// The token provider of the client of a [`Dispatcher`](super::Dispatcher), which
/// [`Platform::open`](super::Platform::open) gets: it asks a tab for each token, with a
/// [`Notice::Token`], and waits for its answer, a [`Request::Token`](super::Request::Token) with
/// the id of the request.
///
/// The request goes first to the tab whose open of the room runs in its turn; else to the tab of
/// the open of the client, if it holds the room; else to the other tabs that hold it, the one
/// whose last command came last first. If a tab does not answer within 5 s, the request goes to
/// the next one too, without taking it from the one before, and the first answer is the one: an
/// answer without a token is final too, and one that comes later changes nothing. A tab that
/// leaves, or that a cut cuts, while it is asked counts as one that does not answer, and the
/// request goes to the next one at once. A request never goes to a tab whose notice that it left
/// is in flight, nor to one cut, nor twice to one tab; with no tab to ask, and none asked that may
/// still answer, there is no token. It has no deadline of its own: the client waits 60 s for a
/// token, as for any provider, and then the request leaves the dispatcher. The dispatcher dropped
/// gives no token either, and the client goes on as without a new token.
#[derive(Debug, Clone)]
pub struct PageTokens {
    shared: Weak<Shared>,
}

impl PageTokens {
    pub(super) fn new(shared: &Arc<Shared>) -> Self {
        Self {
            shared: Arc::downgrade(shared),
        }
    }
}

impl State {
    /// The tab that the next ask of a request of a token of `room_id` goes to, of those it did
    /// not ask (`asked`): the one whose open of the room runs in its turn, or else the tab of the
    /// open of the client if it holds the room, or else the one of the other tabs that hold it
    /// whose last command came last; never a tab whose notice that it left is in flight, nor one
    /// cut, and none once the dispatcher was dropped.
    pub(super) fn token_tab(&self, room_id: &RoomId, asked: &[u64]) -> Option<u64> {
        let may =
            |tab: &u64| !asked.contains(tab) && !self.leaving.contains(tab) && !self.is_cut(*tab);
        let held = self.rooms.get(room_id);
        let opening = self.opening.get(room_id).copied().filter(may);
        let leader = (self.leader).filter(|tab| held.is_some_and(|tabs| tabs.contains(tab)));
        let last = |tab: &u64| (self.recent.get(tab).copied(), Reverse(*tab));
        let others = held
            .into_iter()
            .flatten()
            .copied()
            .filter(may)
            .max_by_key(last);
        let tab = opening.or(leader.filter(may)).or(others);
        tab.filter(|_| !self.dropped)
    }
}

/// The asks of a request of a token, each to a tab, which leave the dispatcher once the request
/// ends: answered, or once the client stops waiting for it.
struct Asks {
    shared: Weak<Shared>,
    /// The tabs asked, in their order, and the ids of their asks.
    tabs: Vec<u64>,
    ids: Vec<u64>,
}

impl Asks {
    /// Asks the next tab for a token of `client_id` for `room_id`, and gives the tab and what
    /// gives its answer: no answer once the tab can no longer give one.
    fn next(
        &mut self,
        client_id: &ClientId,
        room_id: &RoomId,
    ) -> Option<(u64, oneshot::Receiver<Option<String>>)> {
        let shared = self.shared.upgrade()?;
        let (answer, answered) = oneshot::channel();
        let (tab, request) = {
            let mut state = shared.state();
            let tab = state.token_tab(room_id, &self.tabs)?;
            let request = state.next_id();
            state.tokens.insert(request, (tab, answer));
            (tab, request)
        };
        self.tabs.push(tab);
        self.ids.push(request);
        shared.notice(Notice::Token {
            tab,
            request,
            client_id: client_id.clone(),
            room_id: room_id.clone(),
        });
        Some((tab, answered))
    }
}

impl Drop for Asks {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.upgrade() {
            let mut state = shared.state();
            for request in &self.ids {
                state.tokens.remove(request);
            }
        }
    }
}

#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
impl TokenProvider for PageTokens {
    async fn token(&self, client_id: &ClientId, room_id: &RoomId) -> Result<String, TokenError> {
        let no_token = || TokenError("The page gave no token".to_string());
        let mut asks = Asks {
            shared: Weak::clone(&self.shared),
            tabs: Vec::new(),
            ids: Vec::new(),
        };
        let mut answers = FuturesUnordered::new();
        // The tab asked last, while it may still answer within its 5 s.
        let mut waiting = None;
        let mut deadline = rt::now();
        loop {
            if waiting.is_none() {
                match asks.next(client_id, room_id) {
                    Some((tab, answered)) => {
                        answers.push(async move { (tab, answered.await) });
                        waiting = Some(tab);
                    }
                    None if answers.is_empty() => return Err(no_token()),
                    // A tab asked before may still answer; another may come to hold the room.
                    None => {}
                }
                deadline = rt::now() + PER_TAB;
            }
            tokio::select! {
                biased;
                Some((tab, answer)) = answers.next() => match answer {
                    Ok(token) => return token.ok_or_else(no_token),
                    Err(_) if waiting == Some(tab) => waiting = None,
                    Err(_) => {}
                },
                () = rt::sleep_until(deadline) => waiting = None,
            }
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "tests/token.rs"]
mod tests;
