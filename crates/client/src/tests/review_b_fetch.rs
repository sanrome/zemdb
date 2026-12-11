//! Tests de la revisión de cierre de 4.5 (revisor `b`), unitarios en wasm32, en un Worker
//! dedicado: lo que el navegador entrega distinto de una respuesta bien formada, y que el
//! transporte del navegador (`FetchTransport`) tiene que tomar sin un pánico (INV-K12), sin
//! aceptar como un frame lo que no lo es (INV-K1), y liberando lo que retiene (INV-K15, INV-K17):
//! un cuerpo que el navegador corta a mitad (un error de red en medio del cuerpo), un bloque que no
//! son bytes, un bloque vacío, un `Content-Length` que no es un número o que miente por arriba, y
//! un stream que falla después de un bloque.

use super::*;
use futures::StreamExt;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};
use web_sys::ResponseInit;
use zemdb_core::decode_message;

wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn transport() -> FetchTransport {
    FetchTransport::new(FetchTransportConfig::new("/")).unwrap()
}

/// Un `ReadableStream` armado con el cuerpo de `source`, JavaScript que recibe su controlador
/// `c` en `start` (por ejemplo, `c.enqueue(new Uint8Array([1])); c.close()`). Un error tiene que
/// llegar después (con `setTimeout`): `c.error` en `start` descarta lo encolado antes.
fn stream_of(source: &str) -> ReadableStream {
    let make = js_sys::Function::new_no_args(&format!(
        "return new ReadableStream({{ start(c) {{ {source} }} }});"
    ));
    make.call0(&JsValue::NULL).unwrap().unchecked_into()
}

/// Una respuesta armada en el Worker con el cuerpo de `source` y, si lo tiene, el
/// `Content-Length` `length`.
fn response_of(source: &str, length: Option<&str>) -> Response {
    let init = ResponseInit::new();
    if let Some(length) = length {
        let headers = Headers::new().unwrap();
        headers.set("content-length", length).unwrap();
        init.set_headers(&headers);
    }
    Response::new_with_opt_readable_stream_and_init(Some(&stream_of(source)), &init).unwrap()
}

/// Los bloques de un stream abierto sobre `response`, y la señal de su pedido, como los arma
/// `events` (el lugar, tomado del transporte).
fn open(transport: &FetchTransport, response: &Response) -> (EventBlocks, web_sys::AbortSignal) {
    let controller = AbortController::new().unwrap();
    let signal = controller.signal();
    let stream = Open {
        reader: reader(&response.body().unwrap()),
        rest: None,
        url: "el stream del test".to_string(),
        _aborting: Aborting(controller, Vec::new()),
        _slot: Slot::take(&transport.streams),
    };
    (blocks(stream), signal)
}

/// INV-K12 e INV-K1: un cuerpo que el navegador corta a mitad (un error de red después de unos
/// bytes) es un `TransportError` de la respuesta, sin un pánico, y no da los bytes que llegaron
/// como si fueran la respuesta entera.
#[wasm_bindgen_test]
async fn review_b_a_body_cut_midway_is_a_transport_error_and_not_a_frame() {
    let transport = transport();
    let response = response_of(
        "c.enqueue(new Uint8Array([0x5a, 0x44, 1, 0, 7])); \
         setTimeout(() => c.error(new TypeError('network error')), 50);",
        None,
    );
    let read = transport.read_frame(&response, "cut").await;
    let Err(TransportError(err)) = read else {
        panic!("un cuerpo cortado dio {read:?}");
    };
    assert!(
        err.contains("failed") && err.contains("TypeError"),
        "un cuerpo cortado dio el error {err}"
    );
}

/// INV-K12: un bloque del cuerpo que no son bytes (que `fetch` nunca da, pero que un navegador o
/// un polyfill podría) es un error, sin un pánico, en una respuesta y en un stream; el stream
/// suelta su lugar y aborta su pedido.
#[wasm_bindgen_test]
async fn review_b_a_chunk_that_is_not_bytes_is_an_error_without_a_panic() {
    let transport = transport();
    let response = response_of("c.enqueue('no son bytes'); c.close();", None);
    let read = transport.read_frame(&response, "text").await;
    assert!(read.is_err(), "un bloque de texto dio {read:?}");

    let response = response_of("c.enqueue({ length: 5 }); c.close();", None);
    let (mut blocks, signal) = open(&transport, &response);
    assert_eq!(transport.streams.get(), 1);
    let first = blocks.next().await;
    assert!(
        matches!(first, Some(Err(_))),
        "un bloque que no son bytes dio {first:?}"
    );
    assert!(blocks.next().await.is_none());
    assert_eq!(transport.streams.get(), 0, "el lugar del stream sigue tomado");
    assert!(signal.aborted(), "el pedido del stream que falló no se abortó");
}

/// INV-K12 e INV-K15: un bloque vacío no termina ni rompe la lectura: la respuesta sigue con los
/// bloques siguientes, y el stream da un bloque vacío y sigue.
#[wasm_bindgen_test]
async fn review_b_an_empty_chunk_is_read_and_the_body_goes_on() {
    let transport = transport();
    let source = "c.enqueue(new Uint8Array(0)); c.enqueue(new Uint8Array([1, 2])); \
                  c.enqueue(new Uint8Array(0)); c.close();";
    let read = transport.read_frame(&response_of(source, None), "empty").await;
    assert_eq!(read, Ok(vec![1, 2]));

    let (blocks, _signal) = open(&transport, &response_of(source, None));
    let blocks: Vec<Bytes> = blocks.map(Result::unwrap).collect().await;
    assert_eq!(blocks.concat(), vec![1, 2]);
    assert_eq!(transport.streams.get(), 0);
}

/// INV-K12: un `Content-Length` que no es un número, negativo, con espacios, en notación
/// científica o repetido (dos headers que el navegador junta con una coma) no se toma como un
/// largo, y la respuesta se lee igual con el tope de un frame; uno de más de un frame, aunque
/// tenga espacios, falla sin leer el cuerpo.
#[wasm_bindgen_test]
async fn review_b_a_content_length_that_is_not_a_length_is_not_trusted() {
    let transport = transport();
    let ten = "c.enqueue(new Uint8Array(10)); c.close();";
    for length in ["abc", "-1", "1e3", "10, 10", "0x10", ""] {
        let read = transport.read_frame(&response_of(ten, Some(length)), length).await;
        assert_eq!(
            read.map(|read| read.len()),
            Ok(10),
            "con un Content-Length de {length:?}"
        );
    }
    // Con espacios alrededor se toma: uno de más de un frame falla sin leer nada.
    let announced = format!(" {} ", MAX_FRAME_SIZE + 1);
    let silent = "/* nunca trae nada */";
    let read = transport.read_frame(&response_of(silent, Some(&announced)), "spaces").await;
    assert!(
        read.as_ref().is_err_and(|err| err.0.contains("longer than a frame")),
        "un Content-Length de {announced:?} dio {:?}",
        read.map(|read| read.len())
    );
}

/// INV-K1: un cuerpo más corto que su `Content-Length` (un navegador que da por terminado un
/// cuerpo cortado) da lo que llegó, y lo que llegó, un prefijo propio de un frame, no decodifica:
/// no se aplica nada de él.
#[wasm_bindgen_test]
async fn review_b_a_body_shorter_than_its_length_gives_what_came_which_does_not_decode() {
    let transport = transport();
    let frame = encode_message(&ServerMessage::HeartbeatAck {
        correlation_id: zemdb_core::CorrelationId::new(1),
        room_id: RoomId::new("room-a").unwrap(),
        current_head_seq: zemdb_core::SequenceNumber::new(7),
        snapshot_wanted: false,
        active_snapshot_seq: None,
        schema_version: 1,
        schema_id: zemdb_core::SchemaId::new("schema-a").unwrap(),
    })
    .unwrap();
    let cut = &frame[..frame.len() - 1];
    let bytes = cut
        .iter()
        .map(u8::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let source = format!("c.enqueue(new Uint8Array([{bytes}])); c.close();");
    let length = frame.len().to_string();
    let read = transport.read_frame(&response_of(&source, Some(&length)), "short").await;
    assert_eq!(read.as_deref(), Ok(cut));
    let decoded = decode_message::<ServerMessage>(cut);
    assert!(decoded.is_err(), "un frame cortado decodificó: {decoded:?}");
}

/// INV-K15 e INV-K17: un stream que falla después de un bloque da el bloque, después el error, y
/// después termina; su lugar queda libre y su pedido abortado, así que el worker puede abrir otro.
#[wasm_bindgen_test]
async fn review_b_a_stream_that_fails_after_a_block_frees_its_place_and_aborts() {
    let transport = transport();
    let response = response_of(
        "c.enqueue(new TextEncoder().encode(': open\\n\\n')); \
         setTimeout(() => c.error(new TypeError('network error')), 50);",
        None,
    );
    let (mut blocks, signal) = open(&transport, &response);
    let first = blocks.next().await;
    assert!(matches!(&first, Some(Ok(block)) if &block[..] == b": open\n\n"), "{first:?}");
    let second = blocks.next().await;
    assert!(
        matches!(&second, Some(Err(TransportError(err))) if err.contains("failed")),
        "{second:?}"
    );
    assert!(blocks.next().await.is_none());
    assert_eq!(transport.streams.get(), 0);
    assert!(signal.aborted());
}
