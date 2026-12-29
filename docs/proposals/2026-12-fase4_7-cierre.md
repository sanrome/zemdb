# Cierre de la Fase 4 — Plan de la sub-fase 4.7

**Fecha:** 20 de Diciembre de 2026
**Tipo:** Plan de sub-fase (`docs/METODOLOGIA.md` §1). Documento vivo: lotes y seguimiento.
**Estado:** Cerrada el 28 de Diciembre de 2026, con el Lote 3, que cierra la Fase 4. En curso desde el 20 de Diciembre de 2026: el Lote 0 (este plan), escrito. El paso S1, hecho el 28 de Diciembre de 2026 (§1.2): INV-K7 se sostiene en macOS y Windows, sin Lote 1. El Lote 2, la revisión de cierre de la fase, hecho el mismo día: en verde. Sus decisiones, DC55 a DC57 (§1), las adoptó el dueño del proyecto el 28 de Diciembre de 2026, sin cambios.
**Plan de la fase:** [`2026-10-fase4-plan.md`](2026-10-fase4-plan.md), §4.7. **Metodología:** [`docs/METODOLOGIA.md`](../METODOLOGIA.md).
**Contrato:** [`docs/INVARIANTES.md`](../INVARIANTES.md) y [`ARCHITECTURE.md`](../../ARCHITECTURE.md). Reglas de código: [`GEMINI.md`](../../GEMINI.md).
**Parte de:** las sub-fases 4.1 a 4.6, todas cerradas: la última, 4.6, el 20 de Diciembre de 2026 (`3e1f9e9`), con su Lote 8b.

---

## 0. Resumen

- **Qué.** El cierre de la Fase 4, con lo que su plan le pide a 4.7 (§4.7):
  - **la revisión de cierre del delta completo de la fase** contra todas las invariantes que tocó (DC56), que no es otra auditoría amplia (DC3): mira lo que ninguna revisión de cierre de una sub-fase pudo ver entero, las cadenas que cruzan varias sub-fases;
  - **lo que la revisión de cierre de 4.3 dejó indeterminado para INV-K7:** en macOS y Windows, el sistema verifica el certificado dentro del handshake, con una revisión de la revocación que puede ir a la red y bloquea un hilo del runtime, y el plazo de conexión no la corta. Se corre en esos sistemas, contra un certificado cuya URL de OCSP o de CRL no responde: el paso S1 (DC55), y, si hace falta, un lote que lo arregla;
  - **los documentos** (DC57): la sección del cliente en `ARCHITECTURE.md` (§11, con un mapa de sus capas), `INVARIANTES.md` con el estado final de cada invariante del SDK, `ROADMAP.md` y `README.md`;
  - **el traspaso a la Fase 5** (DC57): lo que la app de referencia y los arneses dejan listo para las pruebas E2E, y lo que queda abierto.
- **Dónde.** Casi todo en documentos. El código solo cambia si el paso S1 lo pide (Lote 1) o si la revisión de cierre encuentra rupturas (Lotes 2b en adelante). El paso S1 corre en los runners de macOS y Windows de la CI, con un workflow y un test propios en la rama de la sesión, que no se mergean (`docs/METODOLOGIA.md` §3), como el paso S2 de 4.6.
- **El modelo de amenaza.** No cambia. No hay invariantes nuevas ni ajustadas: por eso este Lote 0 no lleva revisión cruzada (`docs/METODOLOGIA.md` §2 la pide para el contrato que agrega garantías). Lo que el paso S1 encuentre cambia, a lo sumo, el estado de INV-K7, o suma un riesgo aceptado en §4 de `INVARIANTES.md`, con la decisión del dueño del proyecto.
- **Qué no.**
  - Otra auditoría amplia del SDK (DC3: ya la hubo al cerrar 4.2, y cada sub-fase tuvo su revisión de cierre).
  - Arreglar lo que está en el backlog (`ROADMAP.md` §3, puntos 17, 19 y 20) salvo que la revisión de cierre lo encuentre roto en un nivel que bloquea (`INVARIANTES.md` §1.4).
  - El plan de la Fase 5: se escribe al terminar la Fase 4 (`ROADMAP.md` §2); 4.7 deja su traspaso, no su plan.
  - Publicar el paquete en npm (DC47).
- **Decisiones nuevas:** DC55 a DC57 (§1), adoptadas el 28 de Diciembre de 2026.
- **Cómo cierra:** con la revisión de cierre de la fase en verde (o con sus rupturas arregladas en lotes nuevos de 4.7), el estado de INV-K7 en macOS y Windows determinado, los documentos al día y la CI de `main` en verde en las tres plataformas. Con eso cierra la Fase 4.

---

## 1. Decisiones

Las de la fase que implementa esta sub-fase: DC3 (la revisión de cierre del delta, no otra auditoría amplia) y DC4 (la app de referencia, base de las pruebas E2E de la Fase 5). Agrega las siguientes:

| ID | Decisión | Lotes | Estado |
|---|---|---|---|
| **DC55** | La verificación del certificado en macOS y Windows (INV-K7): el paso S1, en los runners, y la salida según lo que mida | S1, 1 | Adoptada (28 de Diciembre de 2026) |
| **DC56** | La revisión de cierre de la fase: su delta, sus revisores y sus corridas | 2 | Adoptada (28 de Diciembre de 2026) |
| **DC57** | Los documentos del cierre y el traspaso a la Fase 5 | 3 | Adoptada (28 de Diciembre de 2026) |

### DC55 · La verificación del certificado en macOS y Windows (INV-K7)

- **El problema** (la nota del Lote 11 del [plan de 4.3](2026-11-fase4_3-transporte-worker.md), *Indeterminada, para K7*). El transporte HTTP nativo (`HttpTransport`, sobre `reqwest` con `rustls` y `rustls-platform-verifier` 0.7.1) verifica el certificado del servidor con el verificador del sistema:
  - **en macOS**, `SecTrustEvaluateWithError`, síncrono, con la política SSL por defecto, que puede ir a la red a buscar la revocación sin un tope que el crate fije;
  - **en Windows**, `CertGetCertificateChain` con `CERT_CHAIN_REVOCATION_CHECK_END_CERT` y `CERT_CHAIN_REVOCATION_ACCUMULATIVE_TIMEOUT`, y un plazo por URL de 10 s, que se acumula entre las descargas de la cadena;
  - **en Linux**, `webpki` con los certificados de la plataforma, sin revocación en línea: no va a la red.

  En macOS y Windows esa llamada corre dentro del `poll` del handshake, así que bloquea un hilo del runtime mientras dura, y `connect_timeout` (10 s por defecto) no la corta: un temporizador no interrumpe una llamada síncrona. Si el sistema no recuerda que la URL no responde, cada conexión nueva paga lo mismo, y con un plazo de conexión más corto que la verificación, ninguna conexión llegaría a abrirse.
- **La pregunta del paso S1,** escrita de antemano: *en los runners de macOS y Windows de la CI, contra un servidor TLS local cuyo certificado (de una CA local instalada en el almacén del sistema) tiene una URL de OCSP y un punto de distribución de CRL que no responden, ¿cuánto tarda en abrirse una conexión del `HttpTransport`, la corta `connect_timeout`, cuánto bloquea el hilo del runtime, y pasa lo mismo en la segunda y la tercera conexión?*
- **El montaje** (en la rama de la sesión, no se mergea):
  - **una CA local** y un certificado hoja para `localhost` y `127.0.0.1`, con la extensión AIA (OCSP) y CRL DP hacia una URL que no responde, en dos variantes: un listener de `127.0.0.1` que acepta y nunca contesta, y una dirección que descarta los SYN (`192.0.2.1`, TEST-NET-1);
  - **la CA, en el almacén del sistema** del runner: en macOS, `security add-trusted-cert -d -r trustRoot -k /Library/Keychains/System.keychain`; en Windows, `certutil -addstore -f Root`;
  - **un servidor TLS local** que contesta los pedidos del protocolo (el servidor de la suite detrás de un terminador TLS de prueba, o un servidor `rustls` mínimo que da una respuesta válida), con TLS 1.3 y con TLS 1.2;
  - **un test con `#[ignore]`**, que corre un workflow propio (`workflow_dispatch` y `push` de la rama del spike) en `macos-latest` y `windows-latest`, y en `ubuntu-latest` como control. Mide, con un runtime `current_thread` y con uno multihilo: el tiempo hasta la respuesta de tres pedidos seguidos, cada uno con un cliente nuevo y con el mismo cliente (el pool reusa la conexión); el atraso de un temporizador de 50 ms de otra tarea mientras dura el handshake (cuánto bloquea el hilo); y lo mismo con `connect_timeout` de 2 s y de 10 s;
  - **un control:** el mismo certificado sin AIA ni CRL DP, para separar lo que cuesta la revocación de lo que cuesta el resto del handshake.
- **Lo que se anota** en §1.2: la versión del sistema y de la imagen del runner, cada medición con su variante, y si el sistema recordó la URL caída entre conexiones.
- **La salida, según lo que mida** (el dueño del proyecto elige con la medición, antes del Lote 1):
  - **(a) Se sostiene:** la verificación termina antes del plazo de conexión, o el sistema no va a la red sin un OCSP o una CRL en caché, o recuerda la URL caída y la siguiente conexión no la paga. INV-K7 pasa a ✅ en macOS y Windows, con la medición; no hay Lote 1. Lo que bloquea el hilo queda documentado en `ARCHITECTURE.md` §11 (*Timeouts that do not cut a request that advances*).
  - **(b) Se rompe:** la verificación pasa del plazo en cada conexión, o bloquea el hilo más que el plazo. Opciones para el Lote 1, que se proponen con la medición:
    1. **el mismo verificador en las tres plataformas:** `webpki` con los certificados de la plataforma (`rustls-native-certs`), sin revocación en línea, como ya es en Linux. Iguala el comportamiento y saca la red del handshake; pierde la revocación del sistema y su política (los certificados de una CA que el sistema distrusta por política, más allá de su almacén);
    2. **la verificación fuera del runtime:** un `ServerCertVerifier` propio no puede: rustls lo llama síncrono, dentro del `poll`. Tendría que abrirse la conexión TLS en el pool bloqueante, fuera de `reqwest`, con un conector propio: más código de transporte para un caso raro;
    3. **un riesgo aceptado** en `INVARIANTES.md` §4: K7 se sostiene salvo con un OCSP o una CRL que no responde en macOS o Windows, y la aplicación lo ve como pedidos que no avanzan (`Offline` en una escritura, el worker que reintenta).

    La recomendación, si se rompe, es la 1: es lo que ya corre en Linux, no suma código propio de transporte, y un SDK que habla con un servidor de su aplicación no depende de la revocación en línea para su seguridad (el servidor se identifica también por el token, INV-A1).
- **Alternativas descartadas:** correrlo en una máquina local de macOS o Windows en lugar de los runners (no hay una en este flujo, y los runners son los de la CI de cada lote); simular el verificador en Linux (no mide lo que la pregunta pregunta).

### DC56 · La revisión de cierre de la fase

- **El delta.** Lo que la Fase 4 cambió desde su contrato: `9b90d1d..<punta de main al empezar el Lote 2>`, menos los commits de la Fase 3.12, que corrió en paralelo y cerró con su propia revisión (su plan, Lote 8c). Lo de 3.12 que el SDK usa (el evento `ops`, el SSE que se apaga, los plazos del servidor) entra como mecanismo con el que el delta interactúa, no como delta. Hoy son unas 122.000 líneas agregadas en `crates/`, `packages/` y `tools/`, la mayor parte tests y resultados de mediciones.
- **Lo que mira, que ninguna revisión de sub-fase vio entero:**
  - **las cadenas que cruzan sub-fases**, de punta a punta: una escritura desde la página (el paquete de 4.6) por el codec de objetos y la pestaña (4.5 y 4.6), el despachador y la fachada (4.4), el núcleo con su worker (4.2 y 4.3), hasta el servidor (4.1); un `watch`, del aplicador a la página; un descarte y una sala recreada; un relevo de la líder con escrituras en vuelo;
  - **lo de 4.1 en el servidor y el storage**, después de la Fase 3.12, que llegó encima: `delete_room`, la encarnación en los chunks del relay, `reload_schema`, el `schema_id` en las respuestas y los plazos con el reloj de Tokio, contra INV-D, Y, R, L, E y S;
  - **la coherencia del estado de cada invariante** en `INVARIANTES.md` con el código y sus tests (un ✅ que nombra un test que ya no existe, o un lote que no lo trajo, es un Bajo de documentos);
  - **los Bajos del backlog del SDK** (`ROADMAP.md` §3, puntos 17 y 20): si alguno es una ruptura más alta de lo que dice.
- **Los revisores:** tres, en paralelo, de contexto fresco y solo lectura (`docs/METODOLOGIA.md` §6), cada uno con sus corridas en una copia propia y sus tests como parches:
  1. **la réplica y el servidor:** INV-K1 ★, K2 ★, K3 ★, K4 ★, K5, K6 ★, K12 ★, K16 y K17, con INV-S7, S8, C1 ★, C3, E1 ★, E3, R6, Y4 a Y7 y W1 ★ en lo que tocó 4.1; el código de 4.1 y 4.2 y lo del núcleo que cambiaron 4.3 a 4.5;
  2. **el worker, el transporte y la fachada:** INV-K7 (con lo que midió el paso S1), K8, K9, K10, K11, K15 y K18, y K2 ★ y K17 en el worker y la fachada; el código de 4.3 y 4.4;
  3. **el navegador y el paquete:** INV-K13, K14, y K2 ★, K9, K10, K11 y K15 en el navegador; INV-S1 a S8 y L7 sobre el OPFS; el código de 4.5 y 4.6 (el Rust del navegador y el TypeScript del paquete), con las pruebas de `tools/browser` y de `packages/zemdb`.
- **Lo que recibe cada uno:** `INVARIANTES.md`, `ARCHITECTURE.md`, `METODOLOGIA.md` §6, este plan y el de la fase, los planes de las sub-fases que le tocan (sus notas **Hecho** y sus revisiones de cierre, para no repetir lo ya probado, sino buscar lo que cae entre dos), `GEMINI.md` y el código con sus pruebas.
- **El origen (a)** es un commit de la Fase 4; el (b), uno anterior que la fase expuso; el (c), un mecanismo que la fase no tocó (`INVARIANTES.md` §1.3).
- **Las corridas** antes de la revisión, en la punta de `main`: los chequeos de §4 de `METODOLOGIA.md`; las versiones largas de `zemdb-client`, `zemdb-storage` y `zemdb-server` (`cargo test -p <crate> --release -- --ignored`); y la CI con los jobs del navegador y del paquete en Chromium y Firefox.
- **El criterio:** las tres condiciones de `INVARIANTES.md` §1.4. Si no sale en verde, sus rupturas se arreglan en lotes nuevos de 4.7 (2b, 2c…), cada uno con su revisión de delta, antes del Lote 3.
- **Alternativas descartadas:** una auditoría amplia por grupos (DC3 la descartó para 4.7); un solo revisor (el delta es demasiado grande para un contexto); un revisor por sub-fase (repetiría las revisiones de cierre de cada una y no miraría lo que cruza).

### DC57 · Los documentos del cierre y el traspaso a la Fase 5

- **`ARCHITECTURE.md`:**
  - **§11, un mapa al principio:** las capas del cliente, de abajo arriba (el núcleo con su réplica por sala y el aplicador, el worker, el transporte nativo y el del navegador, la fachada, el despachador, las pestañas con su líder, el punto de entrada del Worker y el paquete), qué garantiza cada una y dónde vive, con un enlace a su apartado. §11 describe hoy cada mecanismo con detalle, pero no dice cómo se arman;
  - **§9.2, el workspace:** `packages/zemdb` y `tools/` (`browser`, `perf`), que hoy no están;
  - lo que la revisión de cierre encuentre desactualizado.
- **`INVARIANTES.md`:** el estado final de cada invariante del SDK (K1 a K18) en el resumen de §3: ✅, ✅ con un límite aceptado (en §4) o ❌ con su backlog, con la versión y la nota de la revisión de cierre de la fase. La columna de estado se compacta a lo que vale al cerrar la fase: el detalle por lote ya está en los planes de las sub-fases.
- **`ROADMAP.md`:** la Fase 4 como completada, con el enlace a cada plan y a la revisión de cierre; el punto 20 del backlog, actualizado; y §2, la Fase 5, con lo que deja el traspaso.
- **`README.md`:** el estado de la Fase 4 (hoy dice *Planned*), el workspace con `packages/` y `tools/`, y cómo empezar con el SDK: el ejemplo nativo (`crates/client/examples/ranking/`) y el paquete de JavaScript (`packages/zemdb/README.md`).
- **El traspaso a la Fase 5,** en una sección nueva del plan de la fase (§9), que el plan de la Fase 5 toma como punto de partida:
  - **lo que hay:** la app de referencia nativa, con sus ocho escenarios por la fachada y el transporte HTTP contra un servidor local, en la suite; la app de referencia en TypeScript con Vite, con sus escenarios en el navegador (Chromium y Firefox en la CI, Safari con el paso S2 de 4.6); el arnés de simulación del cliente contra el servidor en proceso, con sus fallas; el arnés del navegador (`tools/browser`) y su servidor de pruebas; y el generador de carga de `tools/perf`;
  - **lo que la Fase 5 agrega encima,** según `ROADMAP.md` §2: el servidor en otro proceso, por la red real, con particiones (un proxy que corta y demora), varios procesos de clientes nativos y navegadores a la vez, y estrés con frames al límite de 16 MB;
  - **lo que queda abierto:** el backlog del SDK (`ROADMAP.md` §3, puntos 17 y 20), lo que el paso S1 deje como riesgo aceptado, y los riesgos aceptados del cliente en `INVARIANTES.md` §4.
- **El plan de la fase:** la fila de 4.7 a ✅, su §8 y su *Estado*, como *Completada*.

### 1.1. Lo que hereda

- **De 4.3:** la nota de su revisión de cierre sobre el verificador de la plataforma (su Lote 11, *Indeterminada, para K7*), y el test del plazo de conexión en loopback (`a_tls_handshake_that_the_server_never_answers_is_cut_by_the_connect_timeout`, en `crates/client/tests/http_transport_tests.rs`, del Lote 11c), que es el control del paso S1 en Linux.
- **De 4.6:** el workflow del paso S2 en los runners (`5c7e50d`, no mergeado), como modelo del workflow del paso S1.
- **Del backlog:** el punto 20 de `ROADMAP.md` §3 (los tests intermitentes del SDK), que la revisión de cierre mira (DC56).

### 1.2. El paso S1

**Hecho** el 28 de Diciembre de 2026, en la CI, el run [52391640364](https://github.com/sanrome/zemdb/actions/runs/52391640364), sobre el commit del spike en la rama de la sesión (`spikes/fase4_7-s1/` y `.github/workflows/spike-4-7-s1.yml`, que salen de la rama con el commit de estas respuestas).

**El entorno:**
- **macOS:** 26.7.3 (25G342), imagen `macos26` 20261215.0569.1;
- **Windows:** Windows Server 2025 (10.0.26100.34034), imagen `win25-vs2026` 20261213.340.1;
- **Linux (control):** Ubuntu 26.04, imagen `ubuntu26` 20261214.36.1, kernel 7.0.0.

**El montaje,** el de DC55, con estas precisiones:
- la CA y los certificados, con `rcgen` 0.14, generados en el runner antes de instalar la CA: un certificado por escenario, cada uno con sus propias URLs (`http://<host>/ocsp/<escenario>` y `http://<host>/crl/<escenario>.crl`), para que lo que el sistema recuerde de un escenario no cuente en otro;
- el servidor TLS, `tokio-rustls` con `aws-lc-rs`, en un runtime y un hilo propios (un cliente bloqueado no lo bloquea), contesta cada pedido con un `200` vacío y cuenta los handshakes que terminaron;
- cada escenario corre tres pedidos, cada uno con un `HttpTransport` nuevo, y después tres con el mismo; el `HttpTransport` se arma antes de medir, y un temporizador de 50 ms de otra tarea del mismo runtime mide su mayor atraso durante cada pedido;
- once escenarios: sin OCSP ni CRL (el control); OCSP y CRL en el listener local que no contesta; los dos, solo el OCSP y solo la CRL, en `192.0.2.1`; y, con los dos en el listener y en `192.0.2.1`, TLS 1.2, un `connect_timeout` de 2 s y un runtime multihilo. Todo dos veces, en dos procesos seguidos.

**Las respuestas:**
- **Windows va a la red, una vez por proceso y por certificado.** El primer handshake con un certificado cuyo OCSP o CRL no responde tarda 5,0 s con una URL (solo el OCSP o solo la CRL) y 7,5 s con las dos, en el listener local y en `192.0.2.1` por igual, con TLS 1.3 y con TLS 1.2. Los siguientes, con un transporte nuevo o con el mismo, tardan de 3 a 23 ms, como el control: el sistema recuerda la cadena verificada en el proceso. El segundo proceso paga lo mismo que el primero: lo que recuerda no pasa de un proceso a otro.
- **Bloquea el hilo, y el plazo no lo corta, pero la conexión abre.** En un runtime `current_thread`, el temporizador de la otra tarea se atrasa de 7,46 a 7,51 s (de 4,96 a 5,00 s con una URL): el cliente entero se detiene. En uno multihilo, el atraso es de 14 a 16 ms: se detiene un worker. Con un `connect_timeout` de 2 s, el handshake tarda 7,5 s igual y termina con la conexión abierta y el pedido respondido: el temporizador no se consulta mientras la llamada bloquea, y cuando vuelve, el handshake termina en el mismo `poll`.
- **macOS no va a la red.** Con un certificado de una raíz agregada al almacén del sistema, todos los handshakes tardan de 2 a 12 ms, como el control, en todos los escenarios. No mide lo que macOS hace con un certificado de una CA pública, cuya revocación consulta en un servicio de Apple, no en las URLs del certificado; una CA pública no se puede simular en el runner.
- **Linux,** el control: no va a la red, como se esperaba (`webpki`, sin revocación en línea).

**La salida: (a), se sostiene.** La verificación termina siempre, antes del plazo de conexión por defecto (10 s), y el sistema no la repite en el mismo proceso, así que un cliente atrasado termina al día (INV-K7): a lo sumo paga 7,5 s una vez por proceso y por servidor. No hay Lote 1. Lo que bloquea el hilo queda documentado en `ARCHITECTURE.md` §11 (*Timeouts that do not cut a request that advances*) y en el rustdoc de `HttpTransportConfig::connect_timeout`, y el estado de INV-K7, en `INVARIANTES.md` (versión 86). Una aplicación que corre el cliente en un runtime `current_thread` en Windows ve el cliente detenido esos segundos: no cambia ningún resultado, y un `watch` o una escritura en vuelo siguen después.

---

## 2. Lotes

| Lote | Qué | Depende de | Estado |
|---|---|---|---|
| 0 | Este plan, con DC55 a DC57 | — | ✅ Hecho; DC55 a DC57 adoptadas |
| S1 | La verificación del certificado en macOS y Windows, en los runners (DC55) | DC55 adoptada | ✅ Hecho (28 de Diciembre de 2026): se sostiene |
| 1 | Lo que pida el paso S1, si se rompe (DC55, salida b) | S1 y la elección del dueño | — No hace falta: la salida del paso S1 es la (a) |
| 2 | La revisión de cierre de la fase (DC56) | S1, y el Lote 1 si lo hay | ✅ Hecho (28 de Diciembre de 2026): en verde |
| 2b | Los tests de la revisión, en la suite, y el test intermitente del backlog | 2 | ✅ Hecho (28 de Diciembre de 2026) |
| 3 | Los documentos y el traspaso a la Fase 5 (DC57); la fase cierra | 2 y sus arreglos | ✅ Hecho (28 de Diciembre de 2026) |

**Orden.** El paso S1 va primero, porque su resultado es parte de lo que la revisión de cierre juzga para INV-K7. Si su salida es (a), el Lote 2 sigue enseguida; si es (b), el Lote 1 va antes del 2, para que la revisión vea el código que cierra la fase. El Lote 3 va al final, porque los documentos dicen el estado que deja la revisión.

### Lote 0 · El plan · ✅ Hecho (20 de Diciembre de 2026; decisiones adoptadas el 28)
**Objetivo:** este plan y sus decisiones. Solo documentos.

**Qué se hace:** este documento; en el plan de la fase, la fila de 4.7 en curso, con el enlace a este plan, y su §8; en `ROADMAP.md`, el estado de la fase.

**Sin revisión cruzada:** 4.7 no agrega ni ajusta invariantes, así que no hay contrato que contrastar con el código (`docs/METODOLOGIA.md` §2). Las decisiones se confirman con el dueño del proyecto.

**Entrega:** `docs: plan Fase 4.7, the close of the phase, with its decisions DC55 to DC57 (Fase 4.7, Lote 0)`.

### Paso S1 · La verificación del certificado en macOS y Windows · ✅ Hecho (28 de Diciembre de 2026)
**Objetivo:** responder la pregunta de DC55 en los runners.

**Qué se hace:** el montaje de DC55 en la rama de la sesión (el test con `#[ignore]`, la CA y los certificados generados en el workflow, el servidor TLS de prueba y el workflow propio), corrido en `macos-latest`, `windows-latest` y `ubuntu-latest`. El código no se mergea: lo que queda es la respuesta, en §1.2, con su run de la CI.

**Entrega:** `spike: the step S1 of Fase 4.7, on runners (not to be merged)` y, en `main`, `docs: the step S1 of Fase 4.7, the verification of the certificate on macOS and Windows (Fase 4.7)`.

### Lote 1 · Lo que pida el paso S1 · No hace falta (la salida del paso S1 es la (a), §1.2)
**Objetivo:** si el paso S1 rompe INV-K7, la opción que elija el dueño del proyecto (DC55, salida b).

**Tests exigidos** (con la opción 1): el test del paso S1, ahora en la suite, en un job de la CI de macOS y Windows con la CA instalada, que falla con el verificador del sistema y pasa con el nuevo; en Linux, que nada cambia (los tests de `http_transport_tests.rs`); un certificado de otra CA o vencido sigue fallando con su error de hoy (`Config` o el error de transporte que dé).

**Interacciones a revisar:** el armado del cliente HTTP en el pool bloqueante (lee los certificados de la plataforma, ahora en las tres plataformas); el cliente HTTP nuevo después de un pedido que no avanza; el cliente de los streams, sobre HTTP/1.1; el proxy de las variables de entorno.

### Lote 2 · La revisión de cierre de la fase · ✅ Hecho (28 de Diciembre de 2026; en verde)
**Objetivo:** la revisión de DC56, con sus tres revisores, y sus corridas.

**Qué se hace:** las corridas de DC56 en la punta de `main`; los tres revisores en paralelo; sus resultados en la nota **Hecho** y en `docs/audits/2026-12-fase4-cierre/` (un `README.md` con el resultado y los parches de los revisores, tal cual); los Bajos de documentos que encuentren, corregidos en el mismo lote; y sus tests, con otros nombres, en la suite, si el dueño del proyecto lo elige (como en 4.6).

**Entrega:** `docs: the closing review of Fase 4, <resultado>, with its tests (Fase 4.7, Lote 2)`.

**Hecho** (28 de Diciembre de 2026).
- **Qué entró.** Ningún cambio de producción: en el código, solo el rustdoc de `HttpTransportConfig::connect_timeout`.
  - **Los documentos:** este plan; `INVARIANTES.md`, versión 87; `ARCHITECTURE.md` §11; `ROADMAP.md` (los puntos 20 y 21 del backlog); el plan de la fase; y [`docs/audits/2026-12-fase4-cierre/`](../audits/2026-12-fase4-cierre/README.md), nuevo, con su `README.md` y los tres parches de los revisores, tal cual.
  - **Los tests de la revisión** no entraron a la suite en este lote: los nueve pasan en `f4c139b` y documentan lo que hace el código. El dueño del proyecto eligió traerlos, y los trajo el Lote 2b.
- **Las corridas de DC56,** sobre `3e1f9e9`, que tiene el mismo código que `f4c139b` salvo un comentario de rustdoc: la CI entera en el run 50635638789, en las tres plataformas, con los jobs `Browser` y `Package` en Chromium y Firefox; y las versiones largas de todo el workspace (`cargo test --workspace --release -- --ignored`) en los runs 50813491624 y 52320548035 de `randomized.yml`. No se repitieron.
- **La revisión de cierre** (§3), sobre `f4c139b`, con el delta `9b90d1d..f4c139b` sin los 18 commits de la Fase 3.12, con tres revisores en paralelo, de contexto fresco y solo lectura, cada uno con sus corridas en una copia propia:
  - **Los revisores:**
    1. la réplica y el servidor: INV-K1 ★, K2 ★, K3 ★, K4 ★, K5, K6 ★, K12 ★, K16 y K17, y en lo que tocó 4.1, S7, S8, C1 ★, C3, E1 ★, E3, R6, Y4 a Y7 y W1 ★;
    2. el worker, el transporte y la fachada: INV-K7 (con el paso S1), K8, K9, K10, K11, K15 y K18, y K2 ★ y K17 en el worker y la fachada;
    3. el navegador y el paquete: INV-K13, K14, y K2 ★, K9, K10, K11 y K15 en el navegador; S1 a S8 y L7 sobre el OPFS.
  - **Lo que recibió cada uno:** lo de DC56.
  - **El resultado: en verde** en los tres alcances. Ninguna ★ rota, ninguna ruptura Alta ni Media, ningún Bajo de código.
- **Lo que se sostiene,** por revisor, con su evidencia:
  - **La réplica y el servidor:** todas sus invariantes. R6 sigue ❌ Bajo por DEF-188, como estaba, y se sostiene en lo de 4.2.
    - **Lo que cruza las sub-fases:** una escritura cuya respuesta se pierde, cuya secuencia rechazada aplica el evento `ops` de 3.12 y cuyo reintento deduplica el servidor termina una vez, con el rechazo de la réplica, sin nada retenido (K2, de 3.12, 4.3 y 4.2). Con el grupo de commits de 3.12, `commit_group` valida con el esquema actual, una recarga corta el grupo y cada respuesta anuncia un esquema bajo el que sus operaciones validan, y su versión no retrocede (C1, E1 y E3, sobre lo de 4.1).
    - **Sus corridas,** con sus tests: en `zemdb-client`, `discard_tests` 17, `facade_write_tests` 10, `live_tests` 54, `metadata_tests` 29, `precheck_tests` 9, `room_tests` 21, `schema_tests` 18, `simulation_tests` 4 (2 ignorados), `snapshot_tests` 28, `sync_tests` 21 y `write_tests` 34; en `zemdb-storage`, `check_operation_tests` 8, `replica_convergence_tests` 2, `schema_evolution_tests` 1 y los de `delete` 9; en `zemdb-server`, `snapshot_relay_tests` 13, `commit_semantics_tests` 4 y `owner_commit_tests` 10. Todos pasan. El test de E3, 30 de 30.
  - **El worker, el transporte y la fachada:** todas sus invariantes.
    - **K7:** con el paso S1, y también con un `idle_timeout` menor que el bloqueo de Windows: ese pedido se corta como trabado, el transporte arma otro cliente y el siguiente handshake usa la caché del proceso.
    - **Lo que cruza las sub-fases:** un `watch` que terminó por un cierre o un descarte, y que la aplicación sigue reteniendo, no cuenta para el modo de la sala reabierta (K18, K10 y K11, entre 4.3 y 4.4).
    - **Sus corridas,** con sus tests: `worker_tests` 56, `live_tests` 53, `facade_worker_tests` 17, `facade_tests` 9, `facade_write_tests` 10, `watch_tests` 21 (2 ignorados), `token_tests` 22, `http_transport_tests` 37, `events_tests` 2 y `ranking_app_tests` 9. Todos pasan.
  - **El navegador y el paquete:** todas sus invariantes.
    - **Lo que cruza las sub-fases:** una sala que otra pestaña descarta durante la restauración de la página termina su `watch` y no se restaura otra vez, antes y después de que se suscriban sus `watch` (K10, entre 4.5 y 4.6); una página oculta más del plazo de 180 s durante una restauración restaura otra vez y manda una sola vez la escritura que esperaba (K2).
    - **Las corridas de la CI que nombran sus filas** existen, son del commit del lote que dicen y salieron bien: 46076025984, 46164591630, 46492135492, 46586819438, 46784794187 y 50635638789. La 48584964550 salió `failure` en total por un job de macOS cancelado sin runner, con el job del navegador en verde, como ya dice el plan de 4.5.
    - **Sus corridas:** los tests de Node del paquete, 76 de 76 con los suyos, y `cargo test -p zemdb-client --lib dispatch`, 48. **No corrió nada en wasm32 ni en un navegador:** en este entorno faltan el target y el CLI de `wasm-bindgen`. Lo del OPFS y del navegador lo sostiene con la lectura del código y con esas corridas de la CI.
- **La verificación del coordinador:** los cinco tests nativos de la revisión pasan en `f4c139b`, con cada parche aplicado por separado.
- **Los Bajos de documentos, tres, corregidos en este lote:**
  - **INV-K7, en el resumen:** decía que en macOS la verificación no va a la red; se midió con una raíz agregada al almacén del sistema, no con una CA pública, cuya revocación macOS consulta en un servicio de Apple. Corregido también en `ARCHITECTURE.md` §11 y en el rustdoc de `connect_timeout` (del revisor del worker).
  - **INV-K2, en su *Automatizable*:** la escritura planeada antes de un descarte por `RoomReset` no se manda a la sala recreada solo con la réplica sin registrar; si el worker ya la registró en la sala vieja, su commit llega a la sala recreada, que lo rechaza (`ClientNotRegistered`), y la escritura termina sin efecto (del revisor de la réplica).
  - **`ROADMAP.md` §3, punto 20:** decía que faltaba ver qué otro mensaje salía a veces. Ahora dice la causa (del revisor del worker).
- **El punto 20 del backlog, con su causa** (los revisores de la réplica y del worker, por separado). El primer heartbeat del worker cae en un momento al azar del intervalo, y registra la réplica antes de mandarse; el test cuelga los `Heartbeat`, pero no ese registro. Según dónde caiga, la escritura sale a la sala recreada y termina sin efecto con `[Commit, Register, Register]`, o sale un solo registro después de la foto de los mensajes. En ningún caso se aplica nada: es un Bajo de tests, de origen (a) (el Lote 6b de 4.6), y no toca INV-K2 ni K3. Lo muestran `review_a_the_first_heartbeat_of_the_worker_registers_the_replica_before_the_room_is_created_again` (intervalo de 1 ms) y `review_b_a_write_whose_worker_registered_before_the_room_was_created_again_is_refused_there` (20 ms). El test de la suite pasó 390 y 60 veces seguidas, con una carrera de alrededor del 0,3 %. El arreglo es del test.
- **El punto 17 del backlog** no es más grave de lo que dice: la ventana es solo el pedido que ya está en el transporte, que se revisa antes de cada envío (del revisor de la réplica).
- **Las observaciones, sin un test que falle,** al punto 21 del backlog: un `removeKey` o un `setKey` en vuelo cuando la página se va, que la restauración deshace (paquete, del Lote 6a de 4.6); la cola de la restauración del paquete, con tope de llamadas y no de bytes; y el último `Ack` que se manda dos veces con un `Unauthorized`, dentro de sus 5 s.
- **Desvíos respecto de lo planeado:** las corridas de DC56 no se repitieron en la sesión: las cubren la CI y las versiones largas sobre `3e1f9e9`, con el mismo código. El revisor del navegador no corrió nada en un navegador (arriba).

### Lote 2b · Los tests de la revisión, en la suite, y el test intermitente · ✅ Hecho (28 de Diciembre de 2026)
**Objetivo:** lo que eligió el dueño del proyecto después del Lote 2 (28 de Diciembre de 2026): traer a la suite los tests de la revisión de cierre, y arreglar el test intermitente del punto 20 del backlog. La revisión no tuvo rupturas, así que no hay lotes de arreglos.

**Entrega:** `test(client, package): the tests of the closing review of Fase 4 in the suite, and the intermittent test of the backlog (Fase 4.7, Lote 2b)`.

**Hecho** (28 de Diciembre de 2026).
- **Qué entró.** Ningún cambio de producción: solo tests y documentos.
  - **Los tests de la revisión, con otros nombres** (sin el prefijo `review_`), en la suite:
    - `crates/client/tests/live_tests.rs`: `a_write_whose_reply_is_lost_and_whose_sequence_an_event_rejects_ends_with_the_rejection_after_its_retry` (INV-K2, entre 3.12, 4.3 y 4.2);
    - `crates/client/tests/schema_tests.rs`: `the_replies_of_grouped_commits_announce_a_schema_that_their_operations_validate_under`, con sus ayudas `send` y `versions` (INV-E3, que pasa de 🆕 a ✅: la auditó la revisión y su test entra a la suite; cubre el grupo de commits con recargas sucesivas en una sala, no las evoluciones concurrentes sobre varias salas de DEF-186, ni el respawn ni la reapertura);
    - `crates/client/tests/facade_write_tests.rs`: `the_first_heartbeat_of_the_worker_registers_the_replica_before_the_room_is_created_again` (el caso raro del test intermitente, cierto con un intervalo de 1 ms);
    - `crates/client/tests/facade_worker_tests.rs`: `a_stream_ended_by_a_discard_or_a_close_and_held_leaves_the_room_opened_again_periodic` (INV-K18, K10 y K11, entre 4.3 y 4.4);
    - `packages/zemdb/test/restore.test.mjs`, nuevo: tres de los cuatro tests del revisor del paquete, con nombres en palabras, como los demás de Node (INV-K10 y K2, entre 4.5 y 4.6).
  - **Lo que no entró:**
    - el test del revisor del worker sobre el mismo caso raro (`review_b_a_write_whose_worker_registered_before_the_room_was_created_again_is_refused_there`), que repite el del revisor de la réplica con otro intervalo;
    - el del `removeKey` en vuelo (`review_c_a_remove_key_in_flight_...`): documenta la observación del punto 21 del backlog, y en la suite fijaría ese comportamiento como el esperado.
  - **El test intermitente** (`a_write_planned_before_a_discard_is_not_sent_to_the_room_created_again`): corre con el reloj de Tokio pausado (`#[tokio::test(start_paused = true)]`), con sus controles estrictos de siempre (`RoomClosed`, dos registros y el estado entero). Con el reloj pausado, el primer heartbeat del worker no llega mientras el test corre, así que la réplica sigue sin registrar hasta la escritura. El camino raro, el commit que la sala recreada rechaza, lo prueba el test nuevo del caso raro, con un intervalo de 1 ms.
    - **La primera versión del arreglo** aceptaba los dos caminos que había explicado el Lote 2 (`RoomClosed` o `Network`), porque el intervalo del heartbeat tiene que ser menor que 60 s y no se puede esquivar el primero. La revisión de delta mostró que seguía con carrera: el registro del heartbeat también puede caer mientras se borra la sala (el test cede por primera vez dentro de `delete_room`), recibe `RoomNotFound`, y la escritura termina `RoomClosed` sin mensajes, o la réplica queda con ese error en su estado. Con intervalos de 20 a 30 ms, falló 113 de 400 veces; con 30 s, del orden de 2 de cada 10.000. Es un tercer camino, más frecuente que el del commit rechazado, y también sin efecto. La explicación del Lote 2 estaba incompleta: `ROADMAP.md` §3, punto 20, la completa.
  - **Un lint:** `clippy::cloned_ref_to_slice_refs`, en el test de INV-E3 (`std::slice::from_ref`).
  - **Los documentos:** este plan; `INVARIANTES.md`, versión 88 (INV-E3 a ✅); `ROADMAP.md` (el punto 20, arreglado); y el README de [`docs/audits/2026-12-fase4-cierre/`](../audits/2026-12-fase4-cierre/README.md), con la lista *En la suite*.
- **Las corridas:**
  - `cargo fmt --all -- --check` y `cargo clippy --workspace --all-targets -- -D warnings`, limpios;
  - los cuatro archivos de tests tocados: `facade_worker_tests` 17, `facade_write_tests` 10, `live_tests` 54 y `schema_tests` 18, todos pasan; el test intermitente, con el reloj pausado, 30 de 30 seguidas (en la primera ronda de la revisión de delta, que probó el arreglo que propuso, 40 de 40, y 200 de 200 con intervalos de 1 a 59 s; en la segunda, 300 de 300, de a 16 en paralelo, con el reloj de Tokio sin avanzar en ninguna: 0 ns);
  - `cargo test -p zemdb-client`, entero: todos sus binarios de tests pasan, sin fallas;
  - el paquete, armado en la sesión con `npm run build` (el target wasm32 y `wasm-bindgen-cli` 0.2.129 instalados, la versión de los locks): los tests de Node, 77 de 77, con los tres nuevos; y la suite del navegador (`node test/run.mjs --browser chromium`), 26 de 26 casos. Es la corrida en un navegador que el revisor del paquete no pudo hacer en el Lote 2.
- **La mutación inversa** no aplica: los tests prueban comportamiento que ya existía, y todos pasaban en `f4c139b`. El reloj pausado del test intermitente se verificó en la revisión de delta: sin él, con intervalos cortos, el test falla por el camino de `RoomNotFound`; con él, 200 de 200 con intervalos de 1 a 59 s.
- **La revisión de delta,** de contexto fresco y solo lectura: no salió en verde en su primera ronda. Un bloqueante (la carrera de `RoomNotFound`, arriba, arreglada con el reloj pausado), tres ajustes (la fila de INV-E3 decía que su test era el de DEF-186, con recargas concurrentes; su *Sostenida por* decía que el test no estaba en la suite; el índice de git tenía los parches con los nombres de la revisión) y menores (el intervalo es "menor que 60 s", no "a lo sumo"; una línea vieja en el punto 20; "lista" por "columna"; una ayuda y un import sin uso en `restore.test.mjs`), corregidos. Confirmó que los tests importados son los de los parches, salvo los nombres, el formato y el lint. La segunda ronda, sobre las correcciones, salió en verde: con el reloj pausado, toda la E/S del test pasa por `spawn_blocking` o es async en el proceso, así que Tokio nunca adelanta la hora, y ni el primer heartbeat ni los plazos de la escritura pueden vencer durante el test.
- **Desvíos respecto de lo planeado:** ninguno; el plan dejaba la elección de los tests al dueño del proyecto.

### Lote 3 · Los documentos y el traspaso a la Fase 5 · ✅ Hecho (28 de Diciembre de 2026)
**Objetivo:** lo de DC57, y el cierre de la fase.

**Qué se hace:** `ARCHITECTURE.md` (§11 con su mapa, §9.2); `INVARIANTES.md` (el estado final del SDK, una versión nueva y §1.4 con el cierre de la fase); `ROADMAP.md`; `README.md`; el plan de la fase (§9, el traspaso; §4, la fila de 4.7; su *Estado* y §8); este plan, como cerrado.

**La revisión de delta** de un lote de documentos mira si cada enunciado nuevo es verdad en el código (el mapa de §11, el estado de cada invariante, lo que dice el README de cómo empezar).

**Entrega:** `docs: the documents of the close of Fase 4 and the handoff to Fase 5; Fase 4 closes (Fase 4.7, Lote 3)`.

**Hecho** (28 de Diciembre de 2026).
- **Qué entró.** Solo documentos.
  - **`ARCHITECTURE.md`:** en §11, después de su introducción (que ahora nombra 4.6 y 4.7), *The layers, bottom up*: las ocho capas del cliente (el storage, el núcleo, el transporte, el worker, la fachada, el despachador, el runtime del navegador y el paquete), qué hace cada una, dónde vive y en qué apartado de §11 está su detalle, y cuáles usa una aplicación nativa y cuáles una página. En §9.2, `packages/zemdb` y `tools/` (`browser` y `perf`).
  - **`INVARIANTES.md`, versión 89:** la fila de cada invariante del cliente (INV-K1 a K18) en el resumen de §3, compactada a su estado al cerrar la fase (✅ en todas), con lo que la sostiene por sub-fase y sus límites (los *Límite aceptado* de K2 y K5, con el punto 17 del backlog; los riesgos aceptados de §4 para K12, K13 y K15; lo medido de K7 en macOS y Windows). El detalle por lote y las corridas de la CI quedan en los planes de las sub-fases y en la versión 88. La introducción del resumen suma el cierre de la fase.
  - **`ROADMAP.md`:** la Fase 4 como completada, con el enlace a la revisión de cierre; *Lo que sigue*, la Fase 5; y §2, con el traspaso.
  - **`README.md`:** la fila de la Fase 4 (decía *Planned*), el workspace con `packages/` y `tools/`, y *Using the Client SDK*: la fachada y el ejemplo nativo, el paquete de JavaScript y los tokens.
  - **El plan de la fase:** §9, *Traspaso a la Fase 5* (lo que hay, lo que la Fase 5 agrega encima y lo que queda abierto); la fila de 4.7 a ✅; su *Estado*, como completada; y su §8.
  - **Este plan,** como cerrado.
- **La revisión de delta,** de contexto fresco y solo lectura, que contrastó cada enunciado nuevo con el código: no salió en verde en su primera ronda, con dos ajustes y menores, todos corregidos:
  - **Ajustes:** el mapa de §11 decía que cada capa usa solo las de abajo, y no es así (el núcleo arranca el worker, que usa partes internas del núcleo; el runtime del cliente, `rt`, es de todas las capas, y lo del navegador es `rt::browser`; el lock del directorio lo toma `metadata.rs`): ahora dice que el orden es el que ve una aplicación, no uno estricto de dependencias. La introducción de §3.11 de `INVARIANTES.md` todavía decía que lo de 4.6 seguía 🆕.
  - **Menores:** en el resumen de `INVARIANTES.md`, K4 atribuía a 4.5 una app de referencia en el navegador (era la suite `converge`); K6 perdía el evento `ops` y el navegador; K8, las pestañas; K12, el texto descifrado (4.4); K18 sumaba la restauración del paquete, que ninguna revisión de cierre auditó para K18, y se sacó. En el README, el paquete no explica cómo usarlo con Vite (lo muestra su app de referencia), y Safari no corre en la CI. La fecha del `ROADMAP.md`. Y `ranking-back`, solo en Chromium, en §9 del plan de la fase.
  - Lo demás lo verificó contra el repo: los tipos, módulos y apartados del mapa; los límites de cada fila de las K; el ejemplo, `generate_client_token`, los requisitos del armado del paquete y el ancla del README; y cada artefacto de §9 del plan de la fase.
  - **La segunda ronda,** sobre las correcciones, salió en verde.

---

## 3. Revisión de cierre

La de DC56: tres revisores de contexto fresco y solo lectura (la réplica y el servidor; el worker, el transporte y la fachada; el navegador y el paquete), contra las tres condiciones de `INVARIANTES.md` §1.4, sobre el delta completo de la fase. Si no sale en verde, sus rupturas se arreglan en lotes nuevos de 4.7.

**El resultado** (Lote 2, sobre `f4c139b`): en verde. Ninguna ★ rota, ninguna ruptura Alta ni Media y ningún Bajo de código, con tres Bajos de documentos, corregidos en el Lote 2, la causa del test intermitente del punto 20 del backlog y observaciones al punto 21. El detalle, en la nota del Lote 2, y los tests de la revisión, en [`docs/audits/2026-12-fase4-cierre/`](../audits/2026-12-fase4-cierre/README.md).

---

## 4. Seguimiento

**Avance:** el Lote 0 (este plan), escrito el 20 de Diciembre de 2026. DC55 a DC57, adoptadas por el dueño del proyecto el 28 de Diciembre de 2026, sin cambios. El paso S1, hecho el 28 de Diciembre de 2026 (§1.2): en Windows, el primer handshake de un proceso con cada certificado cuyo OCSP y CRL no responden bloquea su hilo de 5 a 7,5 s, sin que lo corte el plazo de conexión, y abre la conexión; macOS no va a la red. INV-K7 se sostiene (salida (a) de DC55): no hay Lote 1. El Lote 2, la revisión de cierre de la fase, hecho el 28 de Diciembre de 2026: en verde, con tres revisores, sin rupturas ni Bajos de código, y tres Bajos de documentos, corregidos. El Lote 2b, hecho el mismo día: los tests de la revisión, en la suite (INV-E3 pasa a ✅), y el test intermitente del backlog, arreglado. El Lote 3, hecho el mismo día: los documentos del cierre y el traspaso a la Fase 5; con él cierran 4.7 y la Fase 4.

**Backlog abierto por 4.7:** el punto 21 de `ROADMAP.md` §3 (las observaciones de la revisión de cierre). El punto 20, que estaba abierto, lo cerró el Lote 2b.
