//! The reference app, a ranking by votes, against a server that runs elsewhere, in a process of
//! its own: so it has the CA of the tests in its environment (`SSL_CERT_FILE`).
//!
//! ```text
//! ranking URL
//! ```
//!
//! The secrets of the server come in `ZEMDB_AUTH_SECRET` and `ZEMDB_ADMIN_SECRET`.

#[allow(dead_code)]
#[path = "../../../../crates/client/examples/ranking/app.rs"]
mod app;
#[allow(dead_code)]
#[path = "../../../../crates/client/examples/ranking/scenarios.rs"]
mod scenarios;

use app::{create_ranking, Device, Result, Site};
use futures::StreamExt;
use std::time::Duration;
use zemdb_client::{
    ClientConfig, EventStream, Freshness, HttpTransport, HttpTransportConfig, TokenProvider,
    TransportClient,
};
use zemdb_core::RoomId;

/// The devices follow the room with its events, and with few heartbeats: at a random moment within
/// 55 s, so one may still catch a replica up. [`a_write_is_an_event`] does not depend on that.
fn live(config: &mut ClientConfig) {
    config.freshness = Freshness::Live;
    config.heartbeat_interval = Duration::from_secs(55);
}

/// The operations of a write reach an event stream that was open and silent, and that nothing
/// follows: a proxy that holds the response does not deliver them.
async fn a_write_is_an_event(site: &Site) -> Result<()> {
    let room_id = RoomId::new("friends")?;
    let ana = Device::with(site, "ana", |config| config.freshness = Freshness::Manual).await?;
    let room = ana.room(&room_id).await?;
    room.sync().await?;
    let client_id = ana.client().client_id();
    let token = site.backend().token(&client_id, &room_id).await?;
    let transport = HttpTransport::new(HttpTransportConfig::new(site.url()))?;
    let arrives = async {
        let EventStream::Open(mut blocks) = transport.events(&room_id, &token).await? else {
            return Err("The event stream was refused".into());
        };
        create_ranking(&room, "The Sunday match").await?;
        let mut received = String::new();
        while !received.contains("event: ops\n") && !received.contains("event:ops\n") {
            let block = blocks.next().await.ok_or("The event stream ended")??;
            received.push_str(&String::from_utf8_lossy(&block));
        }
        Ok(())
    };
    let arrived = tokio::time::timeout(Duration::from_secs(30), arrives).await;
    arrived.map_err(|_| "Timed out waiting for the event of a write")?
}

#[tokio::main]
async fn main() -> Result<()> {
    let url = std::env::args().nth(1).ok_or("usage: ranking URL")?;
    let secret = |name| std::env::var(name).map_err(|err| format!("{name}: {err}"));
    let (auth, admin) = (secret("ZEMDB_AUTH_SECRET")?, secret("ZEMDB_ADMIN_SECRET")?);
    let site = Site::new(&url, &auth, &admin)?;
    scenarios::same_standings_at(&site, live).await?;
    a_write_is_an_event(&site).await
}
