//! La suite `b3_request`, de la revisión de cierre de 4.5 (revisor `b`, tercera ronda), fuera de las
//! de fábrica. En Safari y WebKit, el `abort()` de `FetchTransport` no llega a su `fetch` en
//! `b2_limits` (la respuesta se baja entera) ni en `b2_seven` (los streams soltados siguen hasta que
//! vencen sus tokens), y el de un `fetch` a mano sí. El transporte pide con `fetch(new Request(url,
//! init))` y suelta el `Request` en el acto, y de un stream retiene solo el lector, no el
//! `Response`; a mano se pide con `fetch(url, init)` y el `Response` sigue vivo. La hipótesis: WebKit
//! deja de oír el aborto una vez que un recolector se lleva el `Request` (la señal del `Request`
//! sigue a la del controlador por una referencia débil) o el `Response`.
//!
//! Cada caso pide a mano, con el mismo `init` que el transporte (`authorization`, `content-type`,
//! `redirect: "manual"`, `credentials: "omit"`, `cache: "no-store"`, un cuerpo de 46 bytes en un
//! `POST`), lee un poco, fuerza al recolector (asigna y suelta 384 MiB) y aborta:
//! - de una respuesta de dos frames sin `Content-Length`, a 64 KiB cada 10 ms: `url-init`
//!   (`fetch(url, init)`), `request-dropped` (`fetch(new Request(url, init))`, sin retener el
//!   `Request`) y `request-kept` (reteniéndolo); se anota lo que escribió el servidor al abortar y
//!   1, 3 y 6 s después;
//! - de un stream de eventos del router: `stream-request-dropped` (sin retener el `Request`) y
//!   `stream-response-dropped` (`fetch(url, init)`, reteniendo solo el lector); se anota en cuánto
//!   deja de contar la vía, hasta 25 s (sus tokens vencen a los 20 s).

use crate::client::{insert, note, room_id, schema};
use crate::fetch::{fail, seen, transport, via};
use crate::js::{describe, failed, now, sleep, within};
use crate::server::harness;
use async_trait::async_trait;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use zemdb_client::{Client, Freshness, MemoryMetadata, TokenError, TokenProvider};
use zemdb_core::{ClientId, RoomId, MAX_FRAME_SIZE};
use zemdb_storage::MemoryStorageEngine;

const LIMIT_MS: i32 = 150_000;
const TTL_SECS: u64 = 20;
const CLIENT: &str = "harness#review-b3";

async fn create_room(run: &str, name: &str) -> Result<RoomId, JsError> {
    let id = format!("rb3-{run}-{name}");
    let schema = serde_json::to_value(schema()).map_err(|err| fail(err.to_string()))?;
    let declared = json!({ "schema_id": id, "schema": schema });
    harness("/harness/admin/schemas", declared, 201).await?;
    let room = json!({ "room_id": id, "schema_id": id, "lifecycle": {} });
    harness("/harness/admin/rooms", room, 201).await?;
    room_id(&id)
}

/// El pedido a mano: `a` es la URL, `b` el token (vacío para la respuesta larga) y `c` el caso.
const PROBE: &str = r#"
    const controller = new AbortController();
    const post = b === '';
    const headers = { authorization: `Bearer ${b || 'none'}` };
    headers[post ? 'content-type' : 'accept'] =
        post ? 'application/octet-stream' : 'text/event-stream';
    const init = {
        method: post ? 'POST' : 'GET', headers, credentials: 'omit', cache: 'no-store',
        redirect: 'manual', signal: controller.signal,
    };
    if (post) {
        init.body = new Uint8Array(46);
    }
    const kept = [];
    const start = () => {
        if (c === 'url-init' || c === 'stream-response-dropped') {
            return fetch(a, init);
        }
        const request = new Request(a, init);
        if (c === 'request-kept') {
            kept.push(request);
        }
        return fetch(request);
    };
    const reader = await (async () => {
        const response = await start();
        if (c !== 'stream-response-dropped') {
            kept.push(response);
        }
        return response.body.getReader();
    })();
    let read = 0;
    const limit = post ? 4 << 20 : 1;
    while (read < limit) {
        const { done, value } = await reader.read();
        if (done) {
            break;
        }
        read += value.length;
    }
    for (let i = 0; i < 48; i++) {
        new ArrayBuffer(8 << 20);
        await new Promise((done) => setTimeout(done, 5));
    }
    controller.abort();
    return `${read} read, ${kept.length} kept`;
"#;

async fn probe(url: &str, token: &str, case: &str) -> Result<String, JsError> {
    let body = format!("return (async () => {{ {PROBE} }})();");
    let function = js_sys::Function::new_with_args("a, b, c", &body);
    let args = js_sys::Array::of3(&url.into(), &token.into(), &case.into());
    let promise: js_sys::Promise = function
        .apply(&JsValue::NULL, &args)
        .map_err(failed("the probe"))?
        .unchecked_into();
    let done = JsFuture::from(promise).await.map_err(failed("the probe"))?;
    Ok(done.as_string().unwrap_or_default())
}

/// INV-K7 (S2, punto 3): por qué el aborto del transporte no llega a su `fetch` en WebKit, y el de
/// un pedido a mano sí. Falla nombrando los casos cuya conexión no se cerró pronto.
#[wasm_bindgen]
pub async fn review_b3_request(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "review_b3_request", request_probe(&run)).await
}

async fn request_probe(run: &str) -> Result<(), JsError> {
    let mut open = Vec::new();
    let long = json!([{ "endpoint": "heartbeat", "times": 1, "fault": { "long": {
        "len": 2 * MAX_FRAME_SIZE, "announce": false, "pace_ms": 10 } } }]);
    for case in ["url-init", "request-dropped", "request-kept"] {
        let id = format!("rb3-{case}-{run}");
        let path = via(&id, long.clone()).await?;
        let did = probe(&format!("{path}/rooms/rb3-none/heartbeat"), "", case).await?;
        let started = now()?;
        let mut parts = Vec::new();
        let mut soon = false;
        for at in [0.0, 1000.0, 3000.0, 6000.0] {
            let wait = started + at - now()?;
            if wait > 0.0 {
                sleep(wait as i32).await?;
            }
            let request = &seen(&id).await?["requests"][0];
            let written = request["written"].as_u64().unwrap_or(0) >> 10;
            let closed = request["closed"] == true;
            parts.push(format!("+{}s {written}K{}", at / 1000.0, if closed { " closed" } else { "" }));
            if closed {
                soon = at <= 1000.0;
                break;
            }
        }
        note(&format!("review_b3 {case} ({did}): {}", parts.join(", ")));
        if !soon {
            open.push(case.to_string());
        }
    }
    for case in ["stream-request-dropped", "stream-response-dropped"] {
        let room_id = create_room(run, case).await?;
        let asked = json!({ "client_id": CLIENT, "room_id": room_id.as_str(), "ttl_secs": TTL_SECS });
        let token = harness("/harness/token", asked, 200).await?;
        let id = format!("rb3-{case}-{run}");
        let path = via(&id, json!([])).await?;
        let did = probe(&format!("{path}/rooms/{room_id}/events"), &token, case).await?;
        let started = now()?;
        let took = loop {
            let saw = seen(&id).await?;
            if saw["in_flight"]["events"].as_u64().unwrap_or(0) == 0 {
                break Some(now()? - started);
            }
            if now()? - started > 25_000.0 {
                break None;
            }
            sleep(100).await?;
        };
        let said = took.map_or("open after 25 s".to_string(), |took| format!("closed within {took:.0} ms"));
        note(&format!("review_b3 {case} ({did}): {said}"));
        if !took.is_some_and(|took| took < 3000.0) {
            open.push(case.to_string());
        }
    }
    if !open.is_empty() {
        return Err(fail(format!("not closed soon: {}", open.join(", "))));
    }
    Ok(())
}

/// Los tokens del `Client` de `review_b3_starve`, que vencen a los [`TTL_SECS`].
#[derive(Debug, Clone, Default)]
struct Short;

#[async_trait(?Send)]
impl TokenProvider for Short {
    async fn token(&self, client_id: &ClientId, room_id: &RoomId) -> Result<String, TokenError> {
        let asked = json!({
            "client_id": client_id.as_str(), "room_id": room_id.as_str(), "ttl_secs": TTL_SECS,
        });
        let token = harness("/harness/token", asked, 200).await;
        token.map_err(|err| TokenError(describe(&JsValue::from(err))))
    }
}

/// Lo que hace una aplicación que asigna memoria: 384 MiB que se asignan y se sueltan, para que
/// pase el recolector.
async fn churn() -> Result<(), JsError> {
    let body = "return (async () => { for (let i = 0; i < 48; i++) { new ArrayBuffer(8 << 20); \
                await new Promise((done) => setTimeout(done, 5)); } })();";
    let promise: js_sys::Promise = js_sys::Function::new_no_args(body)
        .call0(&JsValue::NULL)
        .map_err(failed("churn"))?
        .unchecked_into();
    JsFuture::from(promise).await.map_err(failed("churn"))?;
    Ok(())
}

/// Las salas de `rooms` cuyo worker tiene el stream abierto, una vez que son dos, dentro de 5 s.
async fn two_streaming(client: &Client, rooms: &[RoomId]) -> Result<Option<Vec<usize>>, JsError> {
    let started = now()?;
    loop {
        let mut open = Vec::new();
        for (index, room_id) in rooms.iter().enumerate() {
            let status = client.status(room_id.clone()).await;
            let status = status.map_err(|err| fail(format!("status: {err:?}")))?;
            if status.worker.is_some_and(|worker| worker.stream_open) {
                open.push(index);
            }
        }
        if open.len() == 2 {
            return Ok(Some(open));
        }
        if now()? - started > 5000.0 {
            return Ok(None);
        }
        sleep(50).await?;
    }
}

/// INV-K7 e INV-K2 en el navegador (S2, punto 3, con carga): cuatro salas de un `Client` en
/// memoria, con heartbeats cada 300 ms, sobre dos streams; cuatro veces, las dos que tienen stream
/// pasan a `Periodic` (después de que la aplicación asigna memoria) y las otras dos a `Live`, como
/// una aplicación que muestra de a dos salas. Después, una escritura (plazo de 4 s) se confirma
/// en menos de 2 s. Si el navegador no oye el aborto de los streams soltados, quedan abiertos
/// hasta que vencen sus tokens (20 s): con dos por sala (el servidor termina el tercero), ocho, más
/// que las seis conexiones HTTP/1.1 del origen, y la escritura no sale.
#[wasm_bindgen]
pub async fn review_b3_starve(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "review_b3_starve", starve(&run)).await
}

async fn starve(run: &str) -> Result<(), JsError> {
    let id = format!("rb3-starve-{run}");
    let path = via(&id, json!([])).await?;
    let mut rooms = Vec::new();
    for index in 0..4 {
        rooms.push(create_room(run, &format!("starve-{index}")).await?);
    }
    let mut config = crate::fetch::config(Freshness::Live);
    config.write_timeout = Duration::from_secs(4);
    let (storage, metadata) = (MemoryStorageEngine::new(), MemoryMetadata::default());
    let opened = Client::open(config, storage, metadata, transport(&path, 60_000.0, 2)?, Short);
    let client = Arc::new(opened.await.map_err(|err| fail(format!("open: {err:?}")))?);
    for room_id in &rooms {
        let token = Short.token(&client.client_id(), room_id).await;
        let token = token.map_err(|err| fail(err.0))?;
        let room = client.open_room(room_id.clone(), token).await;
        room.map_err(|err| fail(format!("open_room: {err:?}")))?;
        let live = client.set_freshness(room_id.clone(), Freshness::Live).await;
        live.map_err(|err| fail(format!("set_freshness: {err:?}")))?;
    }
    let mut rounds = 0;
    for _ in 0..4 {
        let Some(open) = two_streaming(&client, &rooms).await? else {
            break;
        };
        rounds += 1;
        churn().await?;
        for (index, room_id) in rooms.iter().enumerate() {
            let freshness = if open.contains(&index) { Freshness::Periodic } else { Freshness::Live };
            let set = client.set_freshness(room_id.clone(), freshness).await;
            set.map_err(|err| fail(format!("set_freshness: {err:?}")))?;
        }
        sleep(200).await?;
    }
    let started = now()?;
    let written = client.write(rooms[0].clone(), insert(1, "user 1")).await;
    let took = now()? - started;
    let saw = seen(&id).await;
    let streams = saw.as_ref().map_or(-1, |saw| saw["in_flight"]["events"].as_i64().unwrap_or(0));
    let most = saw.as_ref().map_or(-1, |saw| saw["max_in_flight"]["events"].as_i64().unwrap_or(0));
    let said = format!(
        "review_b3_starve: {rounds} rounds; a write gave {written:?} after {took:.0} ms; the via \
         has {streams} streams in flight, {most} at most"
    );
    note(&said);
    if written.is_err() || took > 2000.0 {
        sleep((TTL_SECS as i32 + 2) * 1000).await?;
        let _ = client.shutdown().await;
        return Err(fail(said));
    }
    let _ = client.shutdown().await;
    Ok(())
}
