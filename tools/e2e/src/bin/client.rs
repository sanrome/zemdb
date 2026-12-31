//! A client of the scenarios: the facade over a replica on disk and HTTP, in a process that a test
//! can kill. It reads a [`Setup`] in the first line of its standard input and an [`Order`] in each
//! of the others, and writes a [`Reply`] for each in its standard output. It ends well once its
//! input does.
//!
//! The secret of the tokens comes in `ZEMDB_AUTH_SECRET`.

use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::task::JoinSet;
use zemdb_client::{
    ClientError, FileMetadata, HttpTransport, HttpTransportConfig, RoomHandle, Scan, ZemdbClient,
};
use zemdb_core::{RoomId, Schema};
use zemdb_e2e::{
    Answer, Ask, Change, Error, Order, Registry, Replica, Reply, Result, Setup, Tables, Tokens,
    Write, ROOM,
};
use zemdb_storage::{DiskStorageEngine, DiskStorageOptions};

#[tokio::main]
async fn main() -> Result<()> {
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let setup = lines.next_line().await?.ok_or("No setup")?;
    let setup: Setup = serde_json::from_str(&setup)?;
    let registry = Arc::new(Registry::create(&setup.writes)?);
    let storage = DiskStorageEngine::new(DiskStorageOptions::new(setup.dir.join("replica")))?;
    let metadata = FileMetadata::new(setup.dir.join("metadata"));
    let transport = HttpTransport::new(HttpTransportConfig::new(setup.url))?;
    let tokens = Tokens(std::env::var("ZEMDB_AUTH_SECRET")?);
    let room = RoomId::new(ROOM)?;
    let opened = async {
        let config = setup.config;
        let client = ZemdbClient::open(config, storage, metadata, transport, tokens, None).await?;
        let room = client.room(room).await?;
        Ok((client, room))
    };
    let (client, room) = match opened.await {
        Ok(opened) => opened,
        Err(err) => return reply(0, Err(err)),
    };
    reply(0, Ok(Answer::Done))?;
    let schema = Arc::new(setup.schema);
    let mut orders = JoinSet::new();
    loop {
        let line = tokio::select! {
            line = lines.next_line() => line?,
            Some(ended) = orders.join_next() => {
                if let Err(err) = ended.map_err(Error::from).and_then(|ended| ended) {
                    eprintln!("An order failed: {err}");
                    // The return of `main` would wait for the input.
                    std::process::exit(1);
                }
                continue;
            }
        };
        let Some(line) = line else {
            break;
        };
        let Order { id, ask } = serde_json::from_str(&line)?;
        let (room, registry, schema) = (room.clone(), Arc::clone(&registry), Arc::clone(&schema));
        orders.spawn(async move { reply(id, answer(&room, &registry, &schema, ask).await?) });
    }
    client.shutdown().await?;
    while let Some(ended) = orders.join_next().await {
        ended??;
    }
    Ok(())
}

/// A line at a time, whatever answers at once.
fn reply(id: u64, answer: Result<Answer, ClientError>) -> Result<()> {
    println!("{}", serde_json::to_string(&Reply { id, answer })?);
    Ok(())
}

/// What `ask` gives. The outer error is of the harness, and ends the process.
async fn answer(
    room: &RoomHandle,
    registry: &Registry,
    schema: &Schema,
    ask: Ask,
) -> Result<Result<Answer, ClientError>> {
    Ok(match ask {
        Ask::Write(asked) => {
            registry.starts(&asked)?;
            let end = write(room, &asked).await;
            registry.ends(&asked.mark, &end)?;
            end.map(|()| Answer::Done)
        }
        Ask::Sync => room.sync().await.map(|()| Answer::Done),
        Ask::Status => room.status().await.map(Answer::Status),
        Ask::Replica => replica(room, schema).await.map(Answer::Replica),
        Ask::Reload => return Err("A client without a page".into()),
    })
}

async fn write(room: &RoomHandle, asked: &Write) -> Result<(), ClientError> {
    let table = room.table(&asked.table)?;
    match &asked.change {
        Change::Insert { row } => table.insert(row).await.map(drop),
        Change::Update { key, changes } => table.update(key, changes).await,
        Change::Delete { key } => table.delete(key).await,
    }
}

/// Every table, read again if the replica advanced meanwhile.
async fn replica(room: &RoomHandle, schema: &Schema) -> Result<Replica, ClientError> {
    loop {
        let head = room.status().await?.head_seq;
        let mut tables = Tables::new();
        for table in schema.tables() {
            let rows = room.table(table.name())?.scan(&Scan::new()).await?;
            tables.insert(table.name().to_string(), rows);
        }
        if room.status().await?.head_seq == head {
            let (name, head) = (String::new(), head.get());
            return Ok(Replica { name, head, tables });
        }
    }
}
