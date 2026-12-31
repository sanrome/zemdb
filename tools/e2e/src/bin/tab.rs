//! A client of the scenarios in a tab of a browser: it takes the lines that `src/bin/client.rs`
//! does and writes the same ones, and the client is that of a page (`page/page.ts`), which it
//! reaches by the socket of the browser. Killed, its tab closes, as when a person closes it.
//!
//! It also has what the page of an app does not: the registry of the writes, which outlives the
//! page, and the secret of the tokens, in `ZEMDB_AUTH_SECRET`, as the backend of an app.

use std::collections::HashMap;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::unix::OwnedWriteHalf;
use tokio::net::UnixStream;
use zemdb_client::TokenProvider;
use zemdb_core::{ClientId, RoomId};
use zemdb_e2e::{Ask, FromTab, Order, Registry, Reply, Result, Setup, ToTab, Tokens, ROOM};

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("The tab failed: {err}");
        // The return of `main` would wait for the input.
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let mut input = BufReader::new(tokio::io::stdin()).lines();
    let setup = input.next_line().await?.ok_or("No setup")?;
    let setup: Setup = serde_json::from_str(&setup)?;
    let registry = Registry::create(&setup.writes)?;
    let tokens = Tokens(std::env::var("ZEMDB_AUTH_SECRET")?);
    let room = RoomId::new(ROOM)?;
    let socket = setup.browser.as_ref().ok_or("A tab without a browser")?;
    // The path of the socket in full may not fit in its address.
    std::env::set_current_dir(socket.parent().ok_or("A socket without a directory")?)?;
    let name = socket.file_name().ok_or("A socket without a name")?;
    let (page, mut to_page) = UnixStream::connect(name).await?.into_split();
    let mut page = BufReader::new(page).lines();
    tell(&mut to_page, &ToTab::Setup(Box::new(setup))).await?;
    // The marks of the writes in flight, by the ids of their orders.
    let mut writes = HashMap::new();
    let mut stops = false;
    // What does not reach a browser that ended is not an error here: what it said last, or its end,
    // says why.
    loop {
        tokio::select! {
            line = input.next_line(), if !stops => {
                let Some(line) = line? else {
                    stops = true;
                    let _ = tell(&mut to_page, &ToTab::Stop).await;
                    continue;
                };
                let order: Order = serde_json::from_str(&line)?;
                if let Ask::Write(write) = &order.ask {
                    registry.starts(write)?;
                    writes.insert(order.id, write.mark.clone());
                }
                let _ = tell(&mut to_page, &ToTab::Order(order)).await;
            }
            line = page.next_line() => {
                let line = match line {
                    Ok(Some(line)) => line,
                    Ok(None) if stops => return Ok(()),
                    _ => return Err("Its browser ended".into()),
                };
                match serde_json::from_str(&line)? {
                    FromTab::Reply(Reply { id, answer }) => {
                        let end = answer.as_ref().map(drop).map_err(Clone::clone);
                        if let Some(mark) = writes.remove(&id) {
                            registry.ends(&mark, &end)?;
                        }
                        println!("{}", serde_json::to_string(&Reply { id, answer })?);
                    }
                    FromTab::Token(client) => {
                        let token = tokens.token(&ClientId::new(client)?, &room).await?;
                        let _ = tell(&mut to_page, &ToTab::Token(token)).await;
                    }
                    FromTab::Failed(why) => return Err(why.into()),
                }
            }
        }
    }
}

/// Writes `message` to the page, in a line.
async fn tell(page: &mut OwnedWriteHalf, message: &ToTab) -> Result<()> {
    let line = serde_json::to_string(message)? + "\n";
    Ok(page.write_all(line.as_bytes()).await?)
}
