//! La suite `review_b`, de la revisión de cierre de 4.5 (revisor `b`), fuera de las de fábrica:
//! S2, punto 3 (en Safari y WebKit, abortar un `fetch` con su respuesta en curso no cierra su
//! conexión HTTP/1.1). `FetchTransport` (DC40) supone que sí: un stream de eventos que el worker
//! suelta aborta su pedido, y con eso su conexión, así que con a lo sumo `max_streams` (2) streams
//! abiertos a sus pedidos les quedan conexiones del origen (INV-K7, INV-K2, INV-K17).
//!
//! - `review_b_abort_probe` mide, con `fetch` a mano por una vía del servidor de prueba, si una
//!   conexión se cierra después de abortar su pedido con la respuesta en curso, de tres maneras
//!   (solo `abort()`, que es lo que hace el transporte; `reader.cancel()` y después `abort()`; y
//!   solo `reader.cancel()`), en un stream de eventos del router y en una respuesta larga y finita
//!   sin `Content-Length`. Falla nombrando cada manera que deja la conexión abierta, y anota, de la
//!   respuesta finita, cuánto escribió el servidor (si el navegador la siguió leyendo para reusar
//!   la conexión o la retuvo).
//! - `review_b_zombies`: el transporte abre y suelta, de a uno, los streams de seis salas (nunca
//!   más de uno a la vez, dentro de `max_streams`), y después un heartbeat tiene que responderse
//!   enseguida. Si el navegador deja abierta la conexión de cada stream soltado, las seis
//!   conexiones HTTP/1.1 del origen quedan tomadas y el heartbeat espera hasta que el servidor
//!   termina esos streams, al vencer sus tokens.
//!
//! Los tokens de esta suite vencen a los [`TTL_SECS`]: un stream que queda abierto lo termina el
//! servidor entonces, y un paso que falla espera eso antes de terminar, para no dejarle al
//! siguiente las conexiones tomadas.

use crate::client::{note, room_id, schema};
use crate::fetch::{fail, seen, transport, via};
use crate::files::check;
use crate::js::{failed, now, sleep, within};
use crate::server::harness;
use futures::StreamExt;
use serde_json::json;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use zemdb_client::{EventStream, TransportClient};
use zemdb_core::{decode_message, ClientId, ClientMessage, CorrelationId, RoomId, ServerMessage};

/// Lo más que tarda un paso de la suite.
const LIMIT_MS: i32 = 45_000;

/// La vida de los tokens de la suite, en segundos.
const TTL_SECS: u64 = 12;

/// Lo más que se espera que una conexión abortada se cierre, en milisegundos.
const CLOSE_MS: f64 = 3000.0;

/// El cliente de los tokens de la suite.
const CLIENT: &str = "harness#review-b";

/// La sala `name` de la corrida, creada por el Control Plane con el esquema de la suite `client`.
async fn create_room(run: &str, name: &str) -> Result<RoomId, JsError> {
    let id = format!("rb-{run}-{name}");
    let schema = serde_json::to_value(schema()).map_err(|err| fail(err.to_string()))?;
    let declared = json!({ "schema_id": id, "schema": schema });
    harness("/harness/admin/schemas", declared, 201).await?;
    let room = json!({ "room_id": id, "schema_id": id, "lifecycle": {} });
    harness("/harness/admin/rooms", room, 201).await?;
    room_id(&id)
}

/// Un token del servidor de prueba para el cliente de la suite en `room_id`, que vence a los
/// [`TTL_SECS`].
async fn token(room_id: &RoomId) -> Result<String, JsError> {
    let asked = json!({ "client_id": CLIENT, "room_id": room_id.as_str(), "ttl_secs": TTL_SECS });
    harness("/harness/token", asked, 200).await
}

/// Espera a que venzan los tokens de la suite, con un margen, para que el servidor termine los
/// streams que el navegador dejó abiertos.
async fn outlive_tokens() -> Result<(), JsError> {
    sleep((TTL_SECS as i32 + 2) * 1000).await
}

/// Pide `url` con `fetch` a mano, con el header `authorization` si lo hay, lee su primer bloque y
/// lo suelta de la manera `how`: `abort` (solo `abort()`, como el transporte), `cancel-abort`
/// (`reader.cancel()` y después `abort()`) o `cancel` (solo `reader.cancel()`). Da el status y el
/// largo del primer bloque.
async fn probe(url: &str, authorization: &str, how: &str) -> Result<String, JsError> {
    let body = r#"
        return (async () => {
            const controller = new AbortController();
            const headers = authorization ? { authorization } : {};
            const response = await fetch(url, {
                headers, signal: controller.signal, cache: 'no-store', credentials: 'omit',
            });
            const reader = response.body.getReader();
            const first = await reader.read();
            const cancel = () => Promise.race([
                reader.cancel().catch(() => {}),
                new Promise((done) => setTimeout(done, 1000)),
            ]);
            if (how === 'abort') {
                controller.abort();
            } else if (how === 'cancel-abort') {
                await cancel();
                controller.abort();
            } else if (how === 'cancel') {
                await cancel();
            }
            return `${response.status}:${first.value ? first.value.length : -1}`;
        })();
    "#;
    let probe = js_sys::Function::new_with_args("url, authorization, how", body);
    let args = js_sys::Array::of3(
        &JsValue::from_str(url),
        &JsValue::from_str(authorization),
        &JsValue::from_str(how),
    );
    let promise: js_sys::Promise = probe
        .apply(&JsValue::NULL, &args)
        .map_err(failed("the probe"))?
        .unchecked_into();
    let done = JsFuture::from(promise).await.map_err(failed("the probe"))?;
    Ok(done.as_string().unwrap_or_default())
}

/// Las maneras de soltar un pedido con la respuesta en curso que mide `review_b_abort_probe`.
const HOWS: [&str; 3] = ["abort", "cancel-abort", "cancel"];

/// INV-K7, INV-K2 e INV-K17 en el navegador (S2, punto 3): una conexión HTTP/1.1 cuyo pedido se
/// suelta con la respuesta en curso se cierra, de cada una de tres maneras, en un stream de
/// eventos del router y en una respuesta larga y finita sin `Content-Length`. En Chromium pasa; en
/// Safari y WebKit, S2 midió que solo `abort()` no la cierra: este paso dice si
/// `reader.cancel()` antes la cierra, que sería el arreglo del transporte.
#[wasm_bindgen]
pub async fn review_b_abort_probe(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "review_b_abort_probe", abort_probe(&run)).await
}

async fn abort_probe(run: &str) -> Result<(), JsError> {
    let mut open = Vec::new();
    let mut notes = Vec::new();

    // Una respuesta finita, sin `Content-Length`, de 160 pedazos de 64 KiB cada 25 ms (4 s): una
    // conexión abierta la sigue escribiendo hasta el final.
    let len = 160 * 65536;
    for how in HOWS {
        let id = format!("rb-probe-long-{how}-{run}");
        let fault = json!([{ "endpoint": "events", "times": 1, "fault": { "long": {
            "len": len, "announce": false, "pace_ms": 25 } } }]);
        let path = via(&id, fault).await?;
        let first = probe(&format!("{path}/rooms/rb-none/events"), "", how).await?;
        let started = now()?;
        let (closed, written) = loop {
            let saw = seen(&id).await?;
            let request = &saw["requests"][0];
            let written = request["written"].as_u64().unwrap_or(0);
            if request["closed"] == true {
                break (true, written);
            }
            if now()? - started > CLOSE_MS {
                break (false, written);
            }
            sleep(50).await?;
        };
        if closed {
            notes.push(format!("long/{how}: closed, {written} of {len} written ({first})"));
        } else {
            // Si sigue abierta: si el navegador la sigue leyendo, termina de escribirse.
            sleep(4500).await?;
            let saw = seen(&id).await?;
            let later = saw["requests"][0]["written"].as_u64().unwrap_or(0);
            let ended = saw["requests"][0]["closed"].clone();
            notes.push(format!(
                "long/{how}: open {CLOSE_MS} ms after, {written} of {len} written; 4.5 s later \
                 {later} written, closed: {ended} ({first})"
            ));
            open.push(format!("long/{how}"));
        }
    }

    // El stream de eventos del router, en una sala por manera (dos streams del mismo cliente en la
    // misma sala harían que el servidor termine el más viejo al abrir el tercero).
    for how in HOWS {
        let room_id = create_room(run, &format!("probe-{how}")).await?;
        let bearer = format!("Bearer {}", token(&room_id).await?);
        let id = format!("rb-probe-events-{how}-{run}");
        let path = via(&id, json!([])).await?;
        let first = probe(&format!("{path}/rooms/{room_id}/events"), &bearer, how).await?;
        let started = now()?;
        let closed = loop {
            let saw = seen(&id).await?;
            if saw["in_flight"]["events"].as_u64().unwrap_or(0) == 0 {
                break true;
            }
            if now()? - started > CLOSE_MS {
                break false;
            }
            sleep(50).await?;
        };
        let took = now()? - started;
        if closed {
            notes.push(format!("events/{how}: closed within {took:.0} ms ({first})"));
        } else {
            notes.push(format!("events/{how}: open {took:.0} ms after ({first})"));
            open.push(format!("events/{how}"));
        }
    }
    note(&format!("review_b_abort_probe: {}", notes.join("; ")));
    if !open.is_empty() {
        outlive_tokens().await?;
        return Err(fail(format!(
            "these ways leave the connection open: {}; {}",
            open.join(", "),
            notes.join("; ")
        )));
    }
    Ok(())
}

/// INV-K7 e INV-K2 en el navegador (S2, punto 3): el transporte abre y suelta, de a uno, los
/// streams de seis salas, nunca más de uno a la vez (dentro de `max_streams`), y después un
/// heartbeat de la primera sala se responde enseguida, y la vía no tiene streams en vuelo: el
/// límite de streams del transporte le deja conexiones a sus pedidos. Si el navegador no cierra la
/// conexión de un stream que el transporte aborta (Safari y WebKit con HTTP/1.1, según S2), las
/// seis conexiones del origen quedan tomadas, y el heartbeat espera a que el servidor termine esos
/// streams al vencer sus tokens: con el plazo de inactividad del transporte (3 s acá) es un
/// `TransportError`, y una escritura de la fachada terminaría incierta en su plazo.
#[wasm_bindgen]
pub async fn review_b_zombies(run: String) -> Result<(), JsError> {
    within(LIMIT_MS, "review_b_zombies", zombies(&run)).await
}

async fn zombies(run: &str) -> Result<(), JsError> {
    // Todo lo que pide al servidor de prueba, antes: con las conexiones tomadas, esperaría también.
    let mut rooms = Vec::new();
    for index in 0..6 {
        let room_id = create_room(run, &format!("zombie-{index}")).await?;
        let token = token(&room_id).await?;
        rooms.push((room_id, token));
    }
    let id = format!("rb-zombies-{run}");
    let path = via(&id, json!([])).await?;
    let transport = transport(&path, 3000.0, 2)?;

    for (room_id, token) in &rooms {
        let opened = transport.events(room_id, token).await;
        let Ok(EventStream::Open(mut blocks)) = opened else {
            return Err(fail(format!("the stream of {room_id} gave {opened:?}")));
        };
        let first = within(3000, "the first block of a stream", async {
            Ok(blocks.next().await)
        })
        .await?;
        check(matches!(first, Some(Ok(_))), || {
            format!("the stream of {room_id} gave {first:?}")
        })?;
        drop(blocks);
    }

    let (room_id, token) = &rooms[0];
    let beat = ClientMessage::Heartbeat {
        correlation_id: CorrelationId::new(1),
        room_id: room_id.clone(),
        client_id: ClientId::new(CLIENT).map_err(|err| fail(err.to_string()))?,
    };
    let started = now()?;
    let reply = transport.send(&beat, token).await;
    let took = now()? - started;
    let answered = reply
        .as_ref()
        .ok()
        .and_then(|reply| decode_message::<ServerMessage>(reply).ok());
    // Un cliente que no se registró recibe la negativa del servidor: igual es una respuesta.
    if answered.is_none() || took > 2000.0 {
        let reply = reply.map(|reply| reply.len()).map_err(|err| err.to_string());
        outlive_tokens().await?;
        return Err(fail(format!(
            "after six streams opened and dropped one at a time, a heartbeat gave {reply:?} \
             after {took:.0} ms"
        )));
    }

    let started = now()?;
    loop {
        let saw = seen(&id).await?;
        let in_flight = saw["in_flight"]["events"].as_u64().unwrap_or(0);
        if in_flight == 0 {
            break;
        }
        if now()? - started > CLOSE_MS {
            outlive_tokens().await?;
            return Err(fail(format!(
                "{in_flight} dropped streams are still open {CLOSE_MS} ms after the heartbeat"
            )));
        }
        sleep(50).await?;
    }
    note(&format!("review_b_zombies: the heartbeat answered in {took:.0} ms"));
    Ok(())
}
