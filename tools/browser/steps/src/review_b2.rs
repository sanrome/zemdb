//! La suite `review_b2`, de la revisión de cierre de 4.5 (revisor `b`, segunda ronda), fuera de las
//! de fábrica: por qué fallan en Safari `fetch_streams` y `fetch_limits` si `review_b` pasa (Safari
//! cierra la conexión de un `fetch` abortado poco después de abrirlo). Cada caso anota una línea
//! corta (el driver del S2 corta las notas a 300 caracteres), y el paso falla nombrando los casos
//! cuya conexión no se cerró.
//!
//! - `review_b2_streams`: el stream de eventos del router se suelta con una lectura pendiente (como
//!   lo deja el worker, que siempre espera el bloque siguiente): a mano con `abort()`, a mano con
//!   `reader.cancel()` y `abort()`, por `FetchTransport` con un `next()` pendiente, y por el worker
//!   de un `Client` en memoria, en `Live`, que pasa a `Periodic` o cierra la sala después de que el
//!   stream trajo un evento (como en `fetch_streams`). Cada caso, en su sala y su vía: se mide si
//!   la vía deja de contar el stream en 3 s.
//! - `review_b2_limits`: una respuesta de dos frames sin `Content-Length`, de a 64 KiB cada 10 ms
//!   (la de `fetch_limits`), leída hasta pasar un frame y abortada: por `FetchTransport` (un
//!   `POST`, como en `fetch_limits`), y a mano con `POST` y `GET` y con `cancel()` antes. De cada
//!   una se anota cuánto escribió el servidor al abortar, 1, 3 y 6 s después, y si la conexión se
//!   cerró: si lo escrito llega al total sin cerrarse, Safari la siguió leyendo hasta el final
//!   (y la conexión queda libre en el pool); si se queda quieto, la retiene sin leerla.

use crate::client::{insert, note, room_id, schema};
use crate::fetch::{fail, seen, transport, via};
use crate::js::{describe, failed, now, sleep, within};
use crate::server::harness;
use async_trait::async_trait;
use futures::StreamExt;
use serde_json::json;
use std::sync::Arc;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use zemdb_client::{
    Client, ClientConfig, EventStream, Freshness, MemoryMetadata, TokenError, TokenProvider,
    TransportClient,
};
use zemdb_core::{ClientId, ClientMessage, CorrelationId, RoomId, MAX_FRAME_SIZE};
use zemdb_storage::MemoryStorageEngine;

/// Lo más que tarda un paso de la suite.
const LIMIT_MS: i32 = 75_000;

/// La vida de los tokens de la suite, en segundos.
const TTL_SECS: u64 = 20;

/// Lo más que se espera que la vía deje de contar un stream soltado, en milisegundos.
const CLOSE_MS: f64 = 3000.0;

/// El cliente de los tokens de los casos a mano y del transporte.
const CLIENT: &str = "harness#review-b2";

/// Los bytes de la respuesta larga: dos frames, como en `fetch_limits`.
const LONG: usize = 2 * MAX_FRAME_SIZE;

async fn create_room(run: &str, name: &str) -> Result<RoomId, JsError> {
    let id = format!("rb2-{run}-{name}");
    let schema = serde_json::to_value(schema()).map_err(|err| fail(err.to_string()))?;
    let declared = json!({ "schema_id": id, "schema": schema });
    harness("/harness/admin/schemas", declared, 201).await?;
    let room = json!({ "room_id": id, "schema_id": id, "lifecycle": {} });
    harness("/harness/admin/rooms", room, 201).await?;
    room_id(&id)
}

async fn token_for(client_id: &str, room_id: &RoomId) -> Result<String, JsError> {
    let asked =
        json!({ "client_id": client_id, "room_id": room_id.as_str(), "ttl_secs": TTL_SECS });
    harness("/harness/token", asked, 200).await
}

/// Los tokens del `Client` de los casos del worker, que vencen a los [`TTL_SECS`].
#[derive(Debug, Clone, Default)]
struct Short;

#[async_trait(?Send)]
impl TokenProvider for Short {
    async fn token(&self, client_id: &ClientId, room_id: &RoomId) -> Result<String, TokenError> {
        let token = token_for(client_id.as_str(), room_id).await;
        token.map_err(|err| TokenError(describe(&JsValue::from(err))))
    }
}

/// Corre `source`, el cuerpo de una función async de JavaScript con los argumentos `a`, `b` y
/// `c`, y da lo que devuelve, como texto.
async fn js(source: &str, a: &str, b: &str, c: &str) -> Result<String, JsError> {
    let body = format!("return (async () => {{ {source} }})();");
    let function = js_sys::Function::new_with_args("a, b, c", &body);
    let args = js_sys::Array::of3(&a.into(), &b.into(), &c.into());
    let promise: js_sys::Promise = function
        .apply(&JsValue::NULL, &args)
        .map_err(failed("the probe"))?
        .unchecked_into();
    let done = JsFuture::from(promise).await.map_err(failed("the probe"))?;
    Ok(done.as_string().unwrap_or_else(|| format!("{done:?}")))
}

/// Cuántos streams tiene en vuelo la vía `id`.
async fn streams(id: &str) -> Result<u64, JsError> {
    Ok(seen(id).await?["in_flight"]["events"].as_u64().unwrap_or(0))
}

/// Espera a que la vía `id` tenga `count` streams en vuelo, a lo sumo `wait_ms`: cuánto tardó, o
/// `None`.
async fn reaches(id: &str, count: u64, wait_ms: f64) -> Result<Option<f64>, JsError> {
    let started = now()?;
    loop {
        if streams(id).await? == count {
            return Ok(Some(now()? - started));
        }
        if now()? - started > wait_ms {
            return Ok(None);
        }
        sleep(25).await?;
    }
}

/// Anota el caso `case` y lo suma a `open` si la vía no dejó de contar su stream.
async fn settle(id: &str, case: &str, open: &mut Vec<String>) -> Result<(), JsError> {
    match reaches(id, 0, CLOSE_MS).await? {
        Some(took) => note(&format!("review_b2_streams {case}: closed within {took:.0} ms")),
        None => {
            let left = streams(id).await?;
            note(&format!("review_b2_streams {case}: {left} open after {CLOSE_MS} ms"));
            open.push(case.to_string());
        }
    }
    Ok(())
}

/// El stream de eventos, soltado con una lectura pendiente: a mano (`abort` o `cancel-abort`).
const PENDING: &str = r#"
    const controller = new AbortController();
    const response = await fetch(a, {
        headers: { authorization: b }, signal: controller.signal, cache: 'no-store',
        credentials: 'omit',
    });
    const reader = response.body.getReader();
    const first = await reader.read();
    reader.read().catch(() => {});
    await new Promise((done) => setTimeout(done, 50));
    if (c === 'cancel-abort') {
        await Promise.race([
            reader.cancel().catch(() => {}),
            new Promise((done) => setTimeout(done, 1000)),
        ]);
    }
    controller.abort();
    return `${response.status}:${first.value ? first.value.length : -1}`;
"#;

/// INV-K7 (S2, punto 3, `fetch_streams`): un stream que se suelta con una lectura pendiente, a
/// mano, por el transporte y por el worker, deja de contar en el servidor en 3 s.
#[wasm_bindgen]
pub async fn review_b2_streams(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "review_b2_streams", streams_probe(&run)).await
}

async fn streams_probe(run: &str) -> Result<(), JsError> {
    let mut open = Vec::new();

    for how in ["abort", "cancel-abort"] {
        let room_id = create_room(run, &format!("pending-{how}")).await?;
        let bearer = format!("Bearer {}", token_for(CLIENT, &room_id).await?);
        let id = format!("rb2-pending-{how}-{run}");
        let path = via(&id, json!([])).await?;
        let url = format!("{path}/rooms/{room_id}/events");
        let first = js(PENDING, &url, &bearer, how).await?;
        settle(&id, &format!("raw-pending-{how} ({first})"), &mut open).await?;
    }

    // Por el transporte: el primer bloque, y después un `next()` que queda pendiente.
    let room_id = create_room(run, "transport").await?;
    let token = token_for(CLIENT, &room_id).await?;
    let id = format!("rb2-transport-{run}");
    let path = via(&id, json!([])).await?;
    let by = transport(&path, 60_000.0, 2)?;
    let opened = by.events(&room_id, &token).await;
    let Ok(EventStream::Open(mut blocks)) = opened else {
        return Err(fail(format!("the stream gave {opened:?}")));
    };
    let first = within(3000, "the first block", async { Ok(blocks.next().await) }).await?;
    let pending = futures::future::select(
        blocks.next(),
        JsFuture::from(crate::js::timer(100, JsValue::UNDEFINED)?),
    )
    .await;
    let waited = matches!(pending, futures::future::Either::Right(_));
    drop(pending);
    drop(blocks);
    let case = format!(
        "transport-pending-drop (first {}, pending {waited})",
        first.map_or(-1, |block| block.map_or(-2, |block| block.len() as i64))
    );
    settle(&id, &case, &mut open).await?;

    // Por el worker de un `Client` en memoria: `Live`, un evento, y `Periodic` o el cierre.
    for how in ["periodic", "close"] {
        let room_id = create_room(run, &format!("worker-{how}")).await?;
        let id = format!("rb2-worker-{how}-{run}");
        let path = via(&id, json!([])).await?;
        let config = ClientConfig::new("review-b2");
        let (storage, metadata) = (MemoryStorageEngine::new(), MemoryMetadata::default());
        let opened = Client::open(config, storage, metadata, transport(&path, 60_000.0, 2)?, Short);
        let client = Arc::new(opened.await.map_err(|err| fail(format!("open: {err:?}")))?);
        let token = token_for(client.client_id().as_str(), &room_id).await?;
        let room = client.open_room(room_id.clone(), token).await;
        room.map_err(|err| fail(format!("open_room: {err:?}")))?;
        let live = client.set_freshness(room_id.clone(), Freshness::Live).await;
        live.map_err(|err| fail(format!("set_freshness: {err:?}")))?;
        if reaches(&id, 1, 5000.0).await?.is_none() {
            return Err(fail(format!("worker-{how}: the stream did not open")));
        }
        let written = client.write(room_id.clone(), insert(1, "user 1")).await;
        written.map_err(|err| fail(format!("write: {err:?}")))?;
        sleep(300).await?;
        if how == "periodic" {
            let periodic = client.set_freshness(room_id.clone(), Freshness::Periodic).await;
            periodic.map_err(|err| fail(format!("set_freshness: {err:?}")))?;
        } else {
            let closed = client.close_room(room_id.clone()).await;
            closed.map_err(|err| fail(format!("close_room: {err:?}")))?;
        }
        settle(&id, &format!("worker-{how}"), &mut open).await?;
        let _ = client.shutdown().await;
    }

    if !open.is_empty() {
        sleep((TTL_SECS as i32 + 2) * 1000).await?;
        return Err(fail(format!("streams still open: {}", open.join(", "))));
    }
    Ok(())
}

/// Si el worker de `room_id` tiene su stream abierto.
async fn streaming(client: &Client, room_id: &RoomId) -> Result<bool, JsError> {
    let status = client.status(room_id.clone()).await;
    let status = status.map_err(|err| fail(format!("status: {err:?}")))?;
    Ok(status.worker.is_some_and(|worker| worker.stream_open))
}

/// INV-K7 (S2, punto 3, `fetch_streams` tal cual, sin el OPFS): siete salas en `Live` de un
/// `Client` en memoria, con heartbeats cada 300 ms, sobre dos streams; una sala cierra y otra pasa
/// a `Periodic`, y se anota cuántos streams cuenta la vía cada medio segundo hasta 25 s (sus
/// tokens vencen a los 20 s): si baja a 2 pronto, tarde, o recién al vencer los tokens.
#[wasm_bindgen]
pub async fn review_b2_seven(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "review_b2_seven", seven(&run)).await
}

async fn seven(run: &str) -> Result<(), JsError> {
    let id = format!("rb2-seven-{run}");
    let path = via(&id, json!([])).await?;
    let mut rooms = Vec::new();
    for index in 0..7 {
        rooms.push(create_room(run, &format!("seven-{index}")).await?);
    }
    let (storage, metadata) = (MemoryStorageEngine::new(), MemoryMetadata::default());
    let config = crate::fetch::config(Freshness::Live);
    let opened = Client::open(config, storage, metadata, transport(&path, 60_000.0, 2)?, Short);
    let client = Arc::new(opened.await.map_err(|err| fail(format!("open: {err:?}")))?);
    for room_id in &rooms {
        let token = token_for(client.client_id().as_str(), room_id).await?;
        let room = client.open_room(room_id.clone(), token).await;
        room.map_err(|err| fail(format!("open_room: {err:?}")))?;
        let live = client.set_freshness(room_id.clone(), Freshness::Live).await;
        live.map_err(|err| fail(format!("set_freshness: {err:?}")))?;
    }
    let started = now()?;
    let mut open = Vec::new();
    while open.len() < 2 {
        open.clear();
        for (index, room_id) in rooms.iter().enumerate() {
            if streaming(&client, room_id).await? {
                open.push(index);
            }
        }
        if now()? - started > 5000.0 {
            return Err(fail(format!("seven: the streams open are {open:?}")));
        }
        sleep(50).await?;
    }
    for (key, room_id) in (1..).zip(&rooms) {
        let written = client.write(room_id.clone(), insert(key, "user")).await;
        written.map_err(|err| fail(format!("write: {err:?}")))?;
    }
    sleep(300).await?;
    let before = streams(&id).await?;
    let closed = client.close_room(rooms[open[0]].clone()).await;
    closed.map_err(|err| fail(format!("close_room: {err:?}")))?;
    let periodic = client.set_freshness(rooms[open[1]].clone(), Freshness::Periodic).await;
    periodic.map_err(|err| fail(format!("set_freshness: {err:?}")))?;
    let switched = now()?;
    // Como en `fetch_streams`: dos de las otras cinco salas abren sus streams.
    let others: Vec<&RoomId> = (0..7)
        .filter(|index| *index != open[0] && *index != open[1])
        .map(|index| &rooms[index])
        .collect();
    loop {
        let mut streaming_now = 0;
        for room_id in &others {
            if streaming(&client, room_id).await? {
                streaming_now += 1;
            }
        }
        if streaming_now == 2 {
            break;
        }
        if now()? - switched > 5000.0 {
            return Err(fail(format!("seven: {streaming_now} other rooms opened their streams")));
        }
        sleep(50).await?;
    }
    let reopened = now()? - switched;
    let switched = now()?;
    let mut trace = Vec::new();
    let mut last = u64::MAX;
    let mut two_at = None;
    while now()? - switched < 25_000.0 {
        let count = streams(&id).await?;
        let at = (now()? - switched) / 1000.0;
        if count != last {
            trace.push(format!("{at:.1}s:{count}"));
            last = count;
        }
        if count == 2 && two_at.is_none() {
            two_at = Some(at);
        }
        if count == 2 && at > 3.0 {
            break;
        }
        sleep(500).await?;
    }
    let saw = seen(&id).await?;
    let opens = saw["requests"]
        .as_array()
        .map_or(0, |all| all.iter().filter(|r| r["endpoint"] == "events").count());
    note(&format!(
        "review_b2_seven: streams {before} before; two others open {reopened:.0} ms after the \
         switch, then {}; {opens} opens, gone {}",
        trace.join(" "),
        saw["gone"]
    ));
    let _ = client.shutdown().await;
    match two_at {
        Some(at) if at <= 1.0 => Ok(()),
        _ => Err(fail(format!("seven: {}", trace.join(" ")))),
    }
}

/// La respuesta larga, leída a mano hasta pasar `b` bytes y abortada (`c`: `abort` o
/// `cancel-abort`), por `POST` si `a` termina en `#post`.
const LONG_READ: &str = r#"
    const [url, method] = a.split('#');
    const controller = new AbortController();
    const init = { method, signal: controller.signal, cache: 'no-store', credentials: 'omit' };
    if (method === 'POST') {
        init.body = new Uint8Array(46);
    }
    const response = await fetch(url, init);
    const reader = response.body.getReader();
    const limit = Number(b);
    let read = 0;
    while (read <= limit) {
        const { done, value } = await reader.read();
        if (done) {
            break;
        }
        read += value.length;
    }
    if (c === 'cancel-abort') {
        await Promise.race([
            reader.cancel().catch(() => {}),
            new Promise((done) => setTimeout(done, 1000)),
        ]);
    }
    controller.abort();
    return String(read);
"#;

/// Lo que escribió el servidor de la respuesta larga de la vía `id`, al abortar y 1, 3 y 6 s
/// después: el texto de la nota, y si se cerró dentro del primer segundo.
async fn follow(id: &str) -> Result<(String, bool), JsError> {
    let started = now()?;
    let mut parts = Vec::new();
    let mut soon = false;
    for at in [0.0, 1000.0, 3000.0, 6000.0] {
        let wait = started + at - now()?;
        if wait > 0.0 {
            sleep(wait as i32).await?;
        }
        let saw = seen(id).await?;
        let request = &saw["requests"][0];
        let written = request["written"].as_u64().unwrap_or(0) >> 10;
        let closed = request["closed"] == true;
        parts.push(format!("+{}s {written}K{}", at / 1000.0, if closed { " closed" } else { "" }));
        if closed {
            soon = at <= 1000.0;
            break;
        }
    }
    Ok((parts.join(", "), soon))
}

/// INV-K7, INV-K15 (S2, punto 3, `fetch_limits`): una respuesta de dos frames sin
/// `Content-Length`, abortada después de leer un frame, por el transporte y a mano, cierra su
/// conexión en 1 s; la nota de cada caso dice qué escribió el servidor después.
#[wasm_bindgen]
pub async fn review_b2_limits(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "review_b2_limits", limits_probe(&run)).await
}

async fn limits_probe(run: &str) -> Result<(), JsError> {
    let mut open = Vec::new();
    let long = |endpoint: &str| {
        json!([{ "endpoint": endpoint, "times": 1, "fault": { "long": {
            "len": LONG, "announce": false, "pace_ms": 10 } } }])
    };

    // Por el transporte, como en `fetch_limits`.
    let id = format!("rb2-lt-{run}");
    let path = via(&id, long("heartbeat")).await?;
    let transport = transport(&path, 60_000.0, 2)?;
    let room_id = room_id("rb2-none")?;
    let beat = ClientMessage::Heartbeat {
        correlation_id: CorrelationId::new(1),
        room_id,
        client_id: ClientId::new(CLIENT).map_err(|err| fail(err.to_string()))?,
    };
    let started = now()?;
    let reply = transport.send(&beat, "none").await;
    let took = now()? - started;
    let (timeline, soon) = follow(&id).await?;
    let reply = reply.map(|reply| reply.len()).map_err(|err| err.0.chars().take(40).collect::<String>());
    note(&format!("review_b2_limits transport: {reply:?} after {took:.0} ms; {timeline}"));
    if !soon {
        open.push("transport".to_string());
    }

    for (method, how) in [("POST", "abort"), ("GET", "abort"), ("POST", "cancel-abort")] {
        let case = format!("{method}-{how}");
        let id = format!("rb2-l-{case}-{run}");
        let path = via(&id, long("heartbeat")).await?;
        let url = format!("{path}/rooms/rb2-none/heartbeat#{method}");
        let started = now()?;
        let read = js(LONG_READ, &url, &MAX_FRAME_SIZE.to_string(), how).await?;
        let took = now()? - started;
        let (timeline, soon) = follow(&id).await?;
        note(&format!("review_b2_limits {case}: read {read} in {took:.0} ms; {timeline}"));
        if !soon {
            open.push(case);
        }
    }

    if !open.is_empty() {
        return Err(fail(format!("not closed within 1 s: {}", open.join(", "))));
    }
    Ok(())
}
