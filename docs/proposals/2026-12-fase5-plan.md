# Pruebas de extremo a extremo — Plan de la Fase 5

**Fecha:** 29 de Diciembre de 2026
**Tipo:** Plan de fase que baja directamente a lotes, sin sub-fases, como el de la Fase 3.12 (DE1). Documento vivo: decisiones, lotes y seguimiento.
**Estado:** En curso desde el 29 de Diciembre de 2026: el Lote 0 (este plan), cerrado. Sus decisiones, DE1 a DE9 (§3), las adoptó el dueño del proyecto el mismo día. El paso S1, hecho el mismo día (§4): DE3 queda como está, con Caddy.
**Parte de:** el traspaso de la Fase 4 (§9 de su [plan](2026-10-fase4-plan.md)) y lo que espera de esta fase `ROADMAP.md` §2.
**Contrato:** [`docs/INVARIANTES.md`](../INVARIANTES.md) y [`ARCHITECTURE.md`](../../ARCHITECTURE.md). Reglas de código: [`GEMINI.md`](../../GEMINI.md). **Metodología:** [`docs/METODOLOGIA.md`](../METODOLOGIA.md).

---

## 0. Resumen

- **Qué.** Probar ZemDB como se despliega: el binario de `zemdb-server` detrás de un proxy TLS, con clientes nativos y navegadores en procesos distintos, en las mismas salas, por sockets que se cortan y se demoran, con procesos que mueren sin aviso, y en los límites de tamaño y de carga.
- **Por qué.** Las garantías ya están probadas pieza por pieza, casi siempre con el servidor en el mismo proceso que los clientes (§1). Lo que nadie ejercitó es el conjunto: el binario con sus límites HTTP, el proxy que el `README.md` recomienda, los plazos con el reloj real y un `kill -9`.
- **Dónde.** Un workspace nuevo, `tools/e2e/`, con su job en la CI (DE2). El código de producción cambia solo si una prueba encuentra un defecto (DE9).
- **Qué no.** Funciones nuevas del SDK o del servidor, medir rendimiento (es de `tools/perf`) ni otra auditoría amplia (§2.2).
- **El modelo de amenaza** no cambia, y no hay invariantes nuevas ni ajustadas: la fase busca romper las que hay. Por eso el Lote 0 no lleva revisión cruzada, como el de la [sub-fase 4.7](2026-12-fase4_7-cierre.md).
- **Cómo cierra:** con los escenarios de §4 en verde en la CI, las versiones largas en `randomized.yml`, y la revisión de cierre de la fase en verde (`INVARIANTES.md` §1.4).

---

## 1. Punto de partida

Lo que ya prueba cada arnés, contrastado con el código de `a603018`, y lo que deja afuera:

| Arnés | Servidor | Red | Lo que no ejercita |
|---|---|---|---|
| Simulación del cliente (`crates/client/tests/simulation_tests.rs`) | En proceso, sin sockets, con reinicios | Un transporte de prueba que pierde, demora, corta y repite, con el reloj pausado | HTTP, los plazos reales, otro proceso |
| App de referencia nativa (`crates/client/examples/ranking/`) | En proceso, con `serve_until_shutdown`, en un socket local | Un frente TCP por dispositivo que solo corta (`Network`) | TLS, demoras, un corte mudo, otro proceso |
| Navegador (`tools/browser`) y paquete (`packages/zemdb`) | El router en proceso, con un bucle propio **sin** lo que agrega `serve_until_shutdown`: los límites de conexiones, los plazos de headers y de respuesta trabada, h2c | Las *vias*, fallas por pedido | Los límites del borde HTTP con un navegador, TLS, HTTP/2. Los clientes nativos corren dentro del mismo servidor, sin red |
| Binario del servidor (`crates/server/tests/server_binary_tests.rs`) | El binario | Local, directa | Una sola prueba, del lock de `data_dir` en un apagado ordenado (`SIGTERM`). Ningún `SIGKILL`, ningún cliente del SDK |
| Generador de carga (`tools/perf`) | El binario | Local, directa | Habla el protocolo a mano, no usa el SDK, y no verifica convergencia. No corre en la CI |

**Dos precisiones al traspaso de la Fase 4:**
- **«Reordenar conexiones».** Un proxy TCP no puede reordenar los bytes de una conexión sin romperla. Lo que sí reordena es el orden en que llegan pedidos que van por conexiones distintas, demorando unas y otras no. Es lo que hace DE4.
- **La página y el servidor van en el mismo origen.** El servidor no manda headers de CORS, así que el proxy sirve la página y el servidor bajo un mismo origen `https://`.

---

## 2. Alcance

### 2.1. Entra
Lo de `ROADMAP.md` §2, sobre el despliegue real:
- **Suite cliente-servidor:** varios procesos de clientes contra el binario, con la app de referencia como carga.
- **Particiones y modo offline:** lectura sin red, `ClientError::Offline`, reconexión y recepción de lo acumulado.
- **Caídas:** `SIGKILL` del servidor y de los clientes, y reapertura sobre el mismo directorio.
- **Estrés y límites:** frames en el borde de `MAX_FRAME_SIZE` (16 MiB más el header), bytes hostiles, deltas masivos con paginación y retención bajo saturación.

### 2.2. No entra
- **Los puntos 17 y 21 del backlog** (`ROADMAP.md` §3), salvo que una prueba los muestre más graves de lo que dicen.
- **Cortes de energía.** `SIGKILL` no pierde lo que ya está en el page cache: no prueba el `fsync`. Eso lo cubren las imágenes de crash del servidor y del storage.
- **Medir rendimiento.** Una prueba falla porque algo se rompe o no termina, nunca porque tarda.
- **Safari.** Playwright no trae Safari, y su WebKit no reemplaza las aceptaciones a mano de 4.5 y 4.6, que siguen valiendo.
- **Redes entre máquinas.** Todo corre en una, con sockets locales y procesos separados.

---

## 3. Decisiones

Prefijo **DE**.

| ID | Decisión | Lotes | Estado |
|---|---|---|---|
| **DE1** | Un solo plan que baja a lotes, sin sub-fases | — | Adoptada |
| **DE2** | El arnés, en un workspace propio: `tools/e2e/` | 1 | Adoptada |
| **DE3** | El proxy TLS es Caddy, con la configuración del `README.md` | S1, 1 | Adoptada; el paso S1 la confirma |
| **DE4** | Las particiones, con un proxy TCP propio a los dos lados del TLS | 2 | Adoptada |
| **DE5** | Cada cliente nativo es un proceso, y se mata con `SIGKILL` | 3 | Adoptada |
| **DE6** | Qué se verifica: el registro de cada escritura, el oráculo sobre el log y la convergencia | 3 | Adoptada |
| **DE7** | Reloj real, sin esperas fijas y sin reintentar pruebas | 1 | Adoptada |
| **DE8** | Qué corre en cada push y qué corre cada semana | 1, 7 | Adoptada |
| **DE9** | Qué se hace con un defecto encontrado | todos | Adoptada |

### DE1 · Un solo plan, sin sub-fases
La fase casi no toca producción y sus partes comparten el arnés. Un plan por sub-fase repetiría el contrato seis veces. Es lo que hizo la Fase 3.12. **Alternativa:** plan maestro y sub-fases, como la Fase 4; conviene si se quiere sumar trabajo de producción a la fase.

### DE2 · El arnés, en `tools/e2e/`
Un workspace fuera del de la raíz (`exclude`), con su `Cargo.lock`, como `tools/browser` y `tools/perf`. Usa el binario ya compilado de `zemdb-server` y `zemdb-client` por ruta. Así sus dependencias (TLS de prueba, certificados) no entran al lock de la raíz, y `cargo test --workspace` no necesita Caddy ni navegadores.
**Alternativa descartada:** un crate `crates/e2e` en la raíz, que obligaría a cada desarrollador y a las tres plataformas a tener el proxy instalado.

### DE3 · El proxy TLS es Caddy
- **Por qué.** Es el que documenta el `README.md`, así que las pruebas verifican también esa receta: que el evento SSE no quede retenido en un buffer, que `keepalive 5s` evite los 502, y que una respuesta de 16 MiB pase.
- **Cómo.** Un binario de versión fija y con su hash verificado en la CI, un `Caddyfile` del arnés con una CA de prueba, y un solo origen para la página y el servidor (§1).
- **Alternativa descartada:** un terminador propio con `tokio-rustls`. No necesita instalar nada, pero prueba nuestro proxy y no el que va a usar alguien. Era el plan B si el paso S1 fallaba, y no hizo falta.

### DE4 · Las particiones, con un proxy TCP propio
Una pieza chica en Rust, sin conocer el protocolo, que reenvía bytes y recibe órdenes del test. Va en dos lugares: entre cada cliente y Caddy (cae la red de un dispositivo) y entre Caddy y el servidor (el proxy sigue vivo y contesta 502). Fallas:
- **cortar:** cierra las conexiones y rechaza las nuevas;
- **enmudecer:** las conexiones siguen abiertas y no pasa ningún byte, en un sentido o en los dos. Es el caso que `Network` no tiene, y el que ejercita los plazos del cliente. Si se traga solo las respuestas, deja escrituras inciertas (INV-K2);
- **demorar y limitar** el ritmo, por conexión, lo que cambia el orden de llegada entre conexiones;
- **cortar a mitad:** cierra después de *n* bytes, para partir un frame.

**Alternativas descartadas:** `tc netem` o `iptables` (piden root y no distinguen clientes) y Toxiproxy (otra dependencia para unas doscientas líneas).

### DE5 · Cada cliente nativo es un proceso
Un binario del arnés abre la fachada sobre un `DiskStorageEngine` y un `HttpTransport`, lee órdenes por la entrada estándar y contesta por la salida, una línea JSON por mensaje. Permite matarlo con `SIGKILL` en cualquier momento y reabrirlo sobre el mismo directorio, y darle a cada uno su entorno (la CA de prueba).

### DE6 · Qué se verifica
- **El registro de escrituras.** Cada cliente anota cada escritura antes de mandarla y su resultado al terminar, en un archivo que sobrevive a su muerte. Al final:
  - una confirmada está en el log exactamente una vez (INV-D1, INV-K2);
  - una rechazada por la réplica también está en el log, y sin efecto;
  - una que terminó sin mandar nada (`Offline`, `PrecheckFailed`) no está;
  - una incierta, o cortada por la muerte del proceso, está a lo sumo una vez.
- **El oráculo.** Un archivista, fuera de las particiones, recibe el log entero antes de que se pode, como en la simulación (§5.3 del plan de la Fase 4). El modelo de referencia del storage (`crates/storage/tests/common/oracle.rs`), aplicado a ese log, da el estado y las decisiones esperadas.
- **La convergencia.** Curada la red, toda réplica llega al head y tiene las mismas filas que el oráculo (INV-K4, INV-K7).
- **El servidor,** por fuera: `head_seq` y `tail_seq` de `GET /admin/rooms/{id}`, su código de salida, y ningún pánico en su log.

### DE7 · Reloj real, sin esperas fijas
Un proceso externo no se puede pausar, así que los plazos se acortan por configuración. Toda espera es por una condición, con un plazo largo que solo corta una prueba colgada. La semilla se imprime siempre y se puede fijar; repite la carga y las fallas elegidas, no el entrelazado de los procesos. Una prueba que falla no se reintenta en la CI: se guardan los registros, los logs y los `data_dir` como artefacto del job.

### DE8 · Qué corre y cuándo
| | En cada push | Cada semana y al cerrar un lote |
|---|---|---|
| **Linux** | Todos los escenarios, con Caddy, Chromium y Firefox; carga corta | Las versiones largas, con más semillas |
| **macOS y Windows** | Nada nuevo | Los escenarios nativos, sin TLS (la CA de prueba tendría que entrar al almacén del sistema) |

Meta: el job de cada push, por debajo de 10 minutos, menos que el más largo de hoy. En Windows, matar un proceso es `TerminateProcess`, sin señales.
**Alternativa:** las tres plataformas en cada push. Más cobertura, a cambio de una CI más lenta.

### DE9 · Un defecto encontrado
Se clasifica con las severidades y los orígenes de `INVARIANTES.md` §1:
- **una ★ rota o una ruptura Alta** se arregla en un lote propio de esta fase, antes de seguir con el siguiente;
- **una Media o una Baja** va al backlog, o a un lote si el arreglo es chico, a elección del dueño del proyecto;
- en los dos casos, el arreglo trae un test en la suite de su crate que falla sin él (`GEMINI.md`, principio 6): la prueba E2E lo encuentra, pero no es la que lo fija.

---

## 4. Lotes

| Lote | Qué | Depende de | Estado |
|---|---|---|---|
| 0 | Este plan, con DE1 a DE9 | — | ✅ |
| S1 | Spike: Caddy con el SSE, los dos navegadores y la CA de prueba | DE3 | ✅ |
| 1 | El arnés: procesos, Caddy, backend y el primer escenario; el job de la CI | S1, DE2, DE7, DE8 | ✅ |
| 2 | El proxy de las particiones | 1, DE4 | ✅ |
| 3a | El registro de escrituras, el oráculo y el verificador | 1, DE6 | ✅ |
| 3b | El cliente como proceso | 3a, DE5 | ✅ |
| 3c | El archivista y la verificación del final | 3b, DE6 | ✅ |
| 4 | Particiones, modo offline y caídas, con clientes nativos | 2, 3 | ✅ |
| 5 | Navegadores y nativos a la vez, en las mismas salas | 4 | ✅ |
| 6 | Los límites: 16 MiB y bytes hostiles | 2, 3 | ✅ |
| 6b | El cierre avisado de un pedido rechazado sin leer su cuerpo: los 502 que encontró el Lote 6 | 6, DE9 | ✅ |
| 7 | Saturación: deltas masivos y retención; las versiones largas | 4 | ✅ |
| 8 | La revisión de cierre y los documentos; la fase cierra | todos | ⏳ |

Los Lotes 5, 6 y 7 no dependen entre sí.

### Paso S1 · El proxy, los navegadores y la CA
El código no se mergea (`docs/METODOLOGIA.md` §3). Preguntas, en Linux:
1. Con la receta del `README.md`, ¿un evento `ops` llega al cliente apenas sale del servidor, por HTTP/1.1 y por HTTP/2, o el proxy lo retiene?
2. ¿Qué ve el cliente cuando el servidor muere detrás del proxy: un 502, un corte, un stream que sigue abierto y mudo?
3. ¿Alcanza `SSL_CERT_FILE` en el entorno del proceso para que el `HttpTransport` acepte la CA de prueba, sin tocar el almacén del sistema?
4. Con `ignoreHTTPSErrors` de Playwright, ¿funcionan en Chromium y en Firefox el `fetch` desde el Worker del SDK, el OPFS y los Web Locks bajo ese origen? Si no, ¿se puede instalar la CA en el perfil?
5. ¿Pasa por el proxy un frame de `MAX_FRAME_SIZE` exacto, de ida y de vuelta?

**Salida:** DE3 queda como está o pasa al plan B.

**Hecho** (29 de Diciembre de 2026). **DE3 queda como está:** las cinco respuestas son favorables.

*Entorno:* Linux x86_64 (Ubuntu 24.04, 4 núcleos), Rust 1.100.1, el binario de `zemdb-server` de `7ec7a7e` en debug, Caddy 2.11.9 (el binario de su release, tomado de la imagen oficial de Docker), y el Chromium 159 y el Firefox 155 de Playwright 1.63.0. El bloque del sitio es el del `README.md`, con otro nombre y otro puerto, y la CA es la interna de Caddy. Todo en una máquina, por sockets locales.

1. **El SSE no queda retenido.** Un commit por vez, y el siguiente recién cuando el evento anterior llegó a los tres streams, así que nada empuja a un evento retenido. Del commit al evento, en ms:

   | Evento | n | Directo, HTTP/1.1 | Caddy, HTTP/1.1 | Caddy, HTTP/2 |
   |---|---|---|---|---|
   | `ops`, texto de 100 B: p50 / máx. | 300 | 2,00 / 4,56 | 2,12 / 34,85 | 2,15 / 4,40 |
   | `ops`, texto de 3 KiB: p50 / máx. | 100 | 2,33 / 3,43 | 2,43 / 4,10 | 2,50 / 3,78 |
   | `head_advanced`, texto de 40 KiB: p50 / máx. | 50 | 2,48 / 4,18 | 2,55 / 4,31 | 2,61 / 4,12 |
   | `ops`, después de 17 s de silencio: máx. | 2 | 5,73 | 5,85 | 5,69 |

   El `: open` del comienzo llega con los headers. El máximo de 34,85 ms es un solo caso en 300 (el p99 es 4,09) y no se investigó.
2. **Lo que ve el cliente depende de cómo muere el servidor.** Los streams ven lo mismo por HTTP/1.1 y por HTTP/2:
   - **`SIGKILL`:** cada stream termina con un error a los 2 o 3 ms, no con un fin limpio. El commit en vuelo recibe un **502 con el cuerpo vacío**, y también todo pedido mientras el servidor no está. Una respuesta de 12 MiB cortada a la mitad da un error: nunca parece completa.
   - **`SIGTERM`:** cada stream termina limpio, en unos 4 ms.
   - **Congelado (`SIGSTOP`):** el stream sigue abierto y mudo (20 s medidos), y el pedido espera hasta que lo corta `idle_timeout`.
   - **De vuelta:** en 30 muertes y arranques seguidos, el primer registro y el primer commit después de cada uno salieron bien, sin un 502. Una escritura del SDK hecha con el servidor caído salió bien al volver, y otro cliente en `live` la tuvo a los 503 ms.
3. **`SSL_CERT_FILE` alcanza,** para los pedidos y para el stream, sin tocar el almacén del sistema. Los controles fallan como tienen que fallar: sin la variable, o con otra CA, `UnknownIssuer`; con un archivo que no existe, el transporte no arranca (`Config`). `SSL_CERT_DIR` también sirve.
4. **`ignoreHTTPSErrors` alcanza en los dos navegadores,** en `localhost` y en otro nombre (`app.zemdb.test`): contexto seguro, y en un Worker dedicado, `fetch` por HTTP/2, OPFS con acceso síncrono, Web Locks, WebCrypto y WebAssembly. Sin la opción, los dos rechazan la página. Con el paquete real y el binario detrás de Caddy pasan los casos `open`, `api`, `watch` y `react`; y con el router de `tools/browser` detrás de Caddy, los escenarios de la app con clientes nativos (`standings`, `watch` y `snapshot`). No hace falta instalar la CA en el perfil.
5. **Pasa un frame de `MAX_FRAME_SIZE` exacto.** De ida, por HTTP/1.1 y HTTP/2, con `Content-Length` y sin él, el servidor lo lee y lo decodifica (lo rechaza después, porque su registro no entra en el log), y uno con un byte más recibe 413 con su frame de error. De vuelta, la respuesta real más grande que se logró, de 194 bytes menos, llega igual a la directa; el tamaño exacto se midió con un servidor de prueba detrás de la misma receta, y el `HttpTransport` lo acepta y rechaza el de un byte más.

*Para los lotes que siguen:*
- **Lote 1:** Caddy escucha entre 16 y 28 ms antes de tener su certificado, y mientras tanto el handshake falla: se lo espera con un pedido, no con una conexión TCP. Su CA interna (`local_certs`, `skip_install_trust` y un `storage` propio) evita generar certificados. Los procesos y los navegadores no tienen que heredar el proxy del entorno. El sha512 de `caddy_2.11.9_linux_amd64.tar.gz`, el que verifica la imagen oficial, es `0e85544340290a16ce4bfb76fe7d65e9de1bf3a6e67f5ccfff30b30d27ea4c73e078077b7bf3e58ae60b6b12e44327705287059c775bca5782e8ee85ea7edd75`.
- **Lote 4:** un cliente que se registró justo antes de un `SIGKILL` puede tener que registrarse otra vez (`ZEMDB_ROSTER_PERSIST_SECS`, ya documentado); el SDK lo hace solo.
- **Lotes 4 y 5:** cortar la red entre Caddy y el servidor no deja a un cliente `Offline`; para eso hay que cortarla entre el cliente y Caddy. Por eso, detrás de Caddy, `offline` y `reload` de la app en TypeScript no pasaron con el corte de `tools/browser` (corridos en Firefox).

*Una observación, para decidir (DE9).* Con el servidor caído y Caddy vivo, el SDK toma el 502 vacío como una respuesta: `WorkerStatus::connected` queda en `Some(true)`, y una escritura no termina `Offline` en el momento, sino después de `write_timeout` (30 s por defecto), como `OutcomeUnknown` si llegó a mandarse. Con Caddy caído, la misma escritura terminó `Offline` en 0,15 ms. No rompe INV-K2 (el 502 cuenta como un intento incierto) ni INV-K17 (el worker sigue y se recupera). `ARCHITECTURE.md` §11, *Offline*, habla de un pedido que «got no reply» y no dice qué pasa con una respuesta que no es un frame. Severidad propuesta: Baja, preexistente. La ejercita el escenario 6 del Lote 4.

### Lote 1 · El arnés
**Qué se hace:** compilar y arrancar el binario en un puerto libre, esperarlo, apagarlo, matarlo y arrancarlo otra vez sobre el mismo `data_dir`; Caddy igual; el backend que crea esquemas y salas por el Control Plane y emite tokens; el job `E2E` con sus artefactos.
**Escenario:** el de *mismas posiciones* de la app de referencia, a través de Caddy.
**La app de referencia:** hoy su `Server` corre en proceso y lee del estado interno del servidor. Necesita poder apuntar a uno externo sin perder su forma actual, que la suite del cliente usa.
**Tests exigidos:** un servidor que no arranca o que sale con error hace fallar la prueba y lo dice; ningún proceso queda vivo después de una prueba que falla.

**Hecho** (29 de Diciembre de 2026).

*Qué hay.* `tools/e2e/`, con su `README.md`: `Process` (un proceso con su registro en un archivo, que muere con la prueba) y `Deployment` (el binario y Caddy, en puertos y un directorio propios, que se matan, se apagan y se vuelven a arrancar sobre los mismos datos). La app de referencia corre en un proceso propio (`src/bin/ranking.rs`), con la CA de Caddy en `SSL_CERT_FILE`. En la app, `Site` es dónde está el servidor y con qué secretos: `Server` tiene uno, y todo lo que no lee el estado interno lo recibe a él. El backend es el de la app, sin cambios. El job `E2E` corre fmt, clippy y los tests, con Caddy 2.11.9 y su sha512, y sube los registros y los `data_dir` si algo falla.

*Tests agregados:* 8 de `Process`, 8 de `Deployment` y 2 del escenario. Los primeros 15 se vieron fallar contra un esqueleto que arranca los procesos y no comprueba nada (14 de 15; el escenario mismo pasa, porque el sistema anda); los que agregó la revisión, con su mutación.

*Mutaciones:* 20 del arnés y del escenario, una por vez, cada una detectada, con un control sin mutar en verde. Y dos del sistema: un servidor que no entrega los eventos de la sala, y Caddy reteniendo las respuestas (`response_buffers`).

*Lo que encontró la mutación del sistema.* Con la configuración de la app, el escenario **pasaba** con las dos roturas: sus dispositivos se ponen al día con un heartbeat cada 200 ms y no abren el stream de eventos. En `tools/e2e` corren en `Live`, y además una escritura tiene que llegar a un stream de eventos crudo, donde ningún heartbeat la suple. Con esa comprobación las dos roturas fallan siempre, también con el heartbeat de 200 ms. **Para los Lotes 3 a 7:** un heartbeat esconde un evento perdido o retenido, y alargarlo no alcanza, porque el primero sale en un momento al azar entre cero y el intervalo.

*La revisión de delta* no encontró nada Alto. Encontró que alargar el heartbeat, el primer arreglo de lo anterior, solo detectaba las roturas a veces. También que el plazo no cortaba una condición colgada, que los procesos heredaban los `ZEMDB_*` del entorno, y que la CI no subía los artefactos de un job cortado por tiempo. Todo corregido.

*Interacciones revisadas:*
- **La suite de la app en proceso** (`ranking_app_tests.rs`) y el ejemplo: sin cambios en sus tests ni en su configuración, en verde.
- **`Network`, el frente que corta,** ahora conserva el nombre de la URL y solo cambia el puerto: el TLS lo atraviesa. El nombre tiene que ser de esta máquina, como `localhost`. Lo ejercita el escenario; el corte, `offline`, en proceso.
- **`server.lock`:** un servidor que se mata y se arranca otra vez sobre su `data_dir` lo toma; arrancar uno mientras el otro corre es un error del arnés.
- **El apagado ordenado:** `finish` exige que Caddy y el servidor sigan vivos y terminen con éxito y sin un pánico en su registro.
- **El entorno:** los procesos arrancan sin él, salvo `PATH`, `TMPDIR` y `RUST_BACKTRACE`.
- **La CA por plataforma:** `SSL_CERT_FILE` solo sirve en Linux; en macOS y Windows van sin TLS, como dice DE8.
- **El workspace de la raíz:** `tools/e2e` está en su `exclude`; sus chequeos son los del job `E2E`.

*Desvíos:*
- El arnés no compila el servidor: usa el binario ya compilado, como dice DE2, y la CI lo compila antes.
- Los puertos salen de un rango fuera del que el sistema da a las conexiones salientes, y no del puerto 0: así ninguna conexión ocupa el de un servidor mientras está caído.
- No hay semilla que imprimir: nada de este lote es al azar.

### Lote 2 · El proxy de las particiones
**Tests exigidos:** uno por cada falla de DE4, contra un servidor de eco; curar la red después de cada una; una conexión enmudecida no retiene memoria sin tope en el proxy.

**Hecho** (30 de Diciembre de 2026).

*Qué hay.* `Link` (`tools/e2e/src/link.rs`), una red delante de un puerto. `cut` cierra las conexiones y rechaza las nuevas; `set` y `each` le dan a cada conexión, por su número, una regla en cada sentido (`Pass`, `Mute`, `Delay`, `Rate`, `CutAfter`); `heal` la cura. Va en los dos lugares: `Deployment::link` pone una entre un cliente y Caddy, y `Deployment::start_apart` otra entre Caddy y el servidor. Un cambio vale desde que vuelve: ningún byte pasa después bajo la regla anterior. Lo que se le manda a una conexión enmudecida no se pierde: llega al curar, como lo reenviaría TCP.

*Tests agregados:* 14 de la red y 2 de los dos lugares, con el binario y Caddy (`tests/link.rs`). Que algo no pasa se comprueba sin esperar un rato: otra conexión de la misma red, que anda, va y vuelve 50 veces mientras tanto. De los 11 primeros, 9 se vieron fallar contra un esqueleto que solo reenvía; pasaban el de la red sana y el de la memoria, que se reforzó. Los otros 5 son de las mutaciones y de la revisión.

*Mutaciones:* 32, una por vez, cada una detectada, con un control sin mutar en verde.
- La de escribir bajo la regla anterior sobrevivía: es una carrera entre hilos, y las otras pruebas corren en uno solo. La detecta un test que cambia la red 2.000 veces, en momentos distintos de su trabajo; mutado, falló siempre antes del cambio 232.
- Sin test, por no tener un efecto que se pueda comprobar sin medir tiempos: `set_nodelay`, y contar la demora desde la lectura y no desde el cambio de regla.

*La revisión de delta* no encontró nada Alto. Tres Medios, corregidos, con su test:
- **Una respuesta perdida:** si el servidor contestaba y cerraba sin leer todo el pedido, la escritura que fallaba cortaba también la vuelta. Le tocaba de lleno al 413 del Lote 6.
- **Megabytes en camino:** el sistema retenía hasta 4 MB ya pasados, que le llegaban a un lector lento con la red ya muda. Ahora el buffer de envío es chico.
- **El corte de un sentido** cerraba bien la conexión entera, pero ningún test lo comprobaba.

De las Bajas se corrigió, entre otras, que una conexión nueva con la red muda llegaba hasta el servidor, o se cerraba si estaba caído.

*Interacciones revisadas:*
- **El TLS y el nombre:** el cliente detrás de una red usa `localhost` con otro puerto, y Caddy lo atiende igual.
- **El keepalive de Caddy:** cortar la red entre Caddy y el servidor da 502, y el primer pedido después de curarla, 200 o el que corresponda. También matar y volver a arrancar el servidor detrás de ella.
- **`finish`** con la red muda y sin pedidos en vuelo termina enseguida (56 ms, medido en la revisión). Con un pedido en vuelo detrás de una red muda, Caddy podría esperarlo (no se probó): conviene curarla antes de terminar.
- **`Network`, la de la app de referencia:** sigue igual. Corta dentro del proceso del cliente, y no conoce las demás fallas.

*Desvíos y límites:*
- Quien se conecta encuentra el puerto abierto aunque la red esté cortada o muda: la conexión se cierra enseguida, o queda en silencio. Una máquina apagada no contestaría.
- `cut` y `heal` seguidos no cierran una conexión que la red todavía no había tomado.
- `CutAfter` es exacto si quien recibe lee; si no lee y lo que manda tampoco pasa, puede perder los últimos bytes.

*Para los lotes que siguen:*
- **Lote 3:** `client_process` siempre recibe la URL de Caddy; un cliente detrás de una red necesita la de `url_through`.
- **Lote 5:** Caddy anuncia HTTP/3 en su propio puerto (`alt-svc`). Un navegador que lo use saltea la red, que es TCP: conviene `protocols h1 h2` en el `Caddyfile`. No se probó con navegadores.
- **Lote 6:** también sin la red, Caddy a veces da un 502 en vez del 401 que el servidor contestó sin leer un cuerpo grande (entre 2 y 5 de 30 pedidos, según la corrida, con 2 y 30 MB). Va a pasar lo mismo con el 413.

### Lote 3 · El cliente como proceso y las verificaciones
**Tests exigidos** (el verificador, contra registros fabricados): detecta una confirmada que falta, una duplicada, una rechazada que tuvo efecto, una sin mandar que aparece y dos réplicas distintas. Un verificador que nunca falló no prueba nada.

**Partido en tres** por su tamaño: **3a**, el registro de escrituras, el oráculo y el verificador, con los tests exigidos; **3b**, el cliente como proceso; **3c**, el archivista que baja el log y la verificación del final de un escenario.

**3a, hecho** (30 de Diciembre de 2026).

*Qué hay,* en `tools/e2e/src/`:
- `writes.rs`: `Registry`, el archivo donde un cliente anota cada escritura antes de hacerla, y su final. Lo anotado sobrevive a un `SIGKILL`. Cada escritura lleva una marca propia en la columna `write` de su fila, y con ella se la encuentra en el log sin mirar adentro del cliente. Un delete no tiene columnas y se reconoce por su clave: a lo sumo uno de los de una clave puede haber salido.
- `verify.rs`: `verify` aplica el log entero al modelo de referencia del storage y dice todo lo que no se cumple, una línea por problema. Además de lo que pide DE6, cada operación del log tiene que ser lo que pidió una escritura, con sus valores y su dueño, y el motivo de cada rechazo, el del modelo.
- `board.rs`: el esquema de los escenarios, con todas las reglas que rechazan una escritura.

*Tests agregados:* 19 (`tests/verify.rs`), contra registros y logs fabricados. De los 14 primeros, 13 se vieron fallar contra un esqueleto que acepta todo; el otro es el del caso correcto. De los 5 que salieron de la revisión, o que ella amplió, también se vio fallar lo que corregía código.

*Mutaciones:* 42, una por vez, cada una detectada, con un control sin mutar en verde. Cinco sobrevivían al principio: cuatro motivos de rechazo y la tabla de la operación. Sin test, porque no se puede provocar a voluntad: que cada línea del registro salga en una sola llamada al sistema.

*La revisión de delta* no encontró nada Alto. Una Media, corregida con su test: un `SIGKILL` que cortaba el registro en medio de un carácter como la `ñ` lo dejaba ilegible entero (medido con procesos reales). De las Bajas se corrigió:
- que el dueño de una operación no se comprobaba;
- que un delete que terminó `Offline` y se repetía contaba como dos de la misma clave;
- que se ignoraba una tabla que no es del esquema.

*Interacciones revisadas:*
- **El final de una escritura:** la clasificación es la de `Client::write_in`. Después de un intento incierto todo error sale como `OutcomeUnknown`, y los demás errores salen solo sin efecto. La revisión leyó todas sus salidas y no encontró una que lo contradiga.
- **El modelo de referencia** se incluye por ruta, sin copiarlo ni cambiarlo.
- **Filas cortas:** una columna que falta y un nulo son lo mismo, en el modelo y en la réplica.

*Para los lotes que siguen:*
- **Lote 4 en adelante:** si todas las escrituras terminan inciertas, `verify` pasa sin probar casi nada: cada escenario tiene que exigir sus confirmadas.
- **Lote 7:** el modelo recorre la tabla entera por cada `UNIQUE`; 8.000 inserts en `teams` tardaron 26 s en debug, y en `players`, 0,14 s. Y un reintento fuera de la ventana de deduplicación se secuencia dos veces, un límite aceptado de INV-K2: si el escenario junta saturación con respuestas perdidas, tiene que dimensionarla.
- **El registro es JSON,** que no conserva todos los `Float`: el esquema no tiene ninguno.

**3b, hecho** (30 de Diciembre de 2026).

*Qué hay,* en `tools/e2e/src/`:
- `bin/client.rs`: la fachada sobre un `DiskStorageEngine` y un `HttpTransport`. La primera línea de la entrada estándar es su configuración; las demás, órdenes, que atiende a la vez: escribir, `sync`, el estado o las filas de la réplica. Contesta una línea JSON por orden. Anota cada escritura antes de hacerla, y su final antes de contestar.
- `device.rs`: el `Device` del test. Da órdenes sin esperar la respuesta anterior, mata el proceso con `SIGKILL` y lo reabre sobre el mismo directorio, con un registro nuevo por corrida. Recibe su URL, que puede ser la de una red propia (`Deployment::url_through`).
- `Deployment::{create_room, device}`: la sala con el esquema de los escenarios, y un cliente en ella.

*Tests agregados:* 8 (`tests/clients.rs`). Se vieron fallar contra un esqueleto que no abre nada, o contra el código anterior a cada arreglo, salvo el de las órdenes a la vez y el del cierre, que se probaron con mutaciones.

*Tamaño:* unas 450 líneas, por encima de las 300. El proceso y quien le habla no se prueban por separado.

*Interacciones revisadas:*
- **La muerte del proceso:** toda orden sin contestar es un error, con el log del cliente. Una respuesta a medias no cuenta. La revisión mató 50 veces a un cliente con 60 escrituras y 20 lecturas en vuelo, sin un cuelgue.
- **Una orden que falla o entra en pánico dentro del cliente** termina el proceso y dice por qué. Antes nadie se enteraba y el test esperaba para siempre: lo encontró la revisión, y es justo lo que los lotes que siguen buscan. Un cliente que no contesta falla a los 60 s, más que `write_timeout`.
- **Una reapertura que falla** no impide la siguiente.

**3c, hecho** (30 de Diciembre de 2026).

*Qué hay,* en `tools/e2e/src/archivist.rs`: el `Archivist`, un cliente en el proceso del test que no escribe, va directo al servidor y anota cada operación de los `SyncBatch` que recibe; y `ending`, que espera a que cada réplica llegue por sus medios al head del servidor y junta el log, los registros y las réplicas para `verify`. Dos operaciones en una misma secuencia, o una que no llegó, son un error.

*Tests agregados:* 6. Tres del log (`src/tests/archivist.rs`) y tres escenarios con procesos (`tests/endings.rs`): tres clientes que escriben las mismas filas a la vez; un `SIGKILL` con una escritura secuenciada y sin confirmar, que queda una sola vez en el log; y un archivista que llega después de las escrituras. En los dos primeros, el mismo resultado alterado tiene que fallar.

*Mutaciones de 3b y 3c:* 26, una por vez, cada una detectada, con un control sin mutar en verde. Encontraron cinco tests flojos y una espera sin tope en `ending`, que habría colgado el test si el servidor perdiera operaciones, que es lo que busca el Lote 4.

*La revisión de delta de los dos* no encontró nada Alto. La Media es la de la orden que falla, en 3b. De las Bajas se corrigió la reapertura; el sondeo sin tope de un test; que `ending` no decía qué réplica se atrasó; y que su comentario no pedía haber esperado los finales de las escrituras: con alguna en vuelo, da una falla que no es tal.

*Interacciones revisadas:*
- **Una escritura que llega tarde,** después de la muerte de su cliente: las réplicas pasan del head leído, y `ending` vuelve a empezar con el nuevo. Si no lo alcanzan, o si el servidor queda detrás de ellas, falla a los 60 s y dice dónde está cada uno.
- **La poda y la caída del servidor,** probadas por la revisión: con el log podado hasta la secuencia 7.081 de 7.140, el archivista tenía las 7.140; con el servidor muerto y reabierto, 85 rondas sin una falla.

*Para los lotes que siguen:*
- **Lote 4 en adelante:** `ending` se llama con las redes curadas y con el final de cada escritura en la mano, o con su cliente muerto.
- **Lote 7:** `Deployment` da el `head_seq`, y no el `tail_seq`, que hace falta para comprobar que hubo poda.

### Lote 4 · Particiones, offline y caídas
1. **Un dispositivo sin red** lee su tabla de posiciones, su voto termina `Offline` sin mandar nada, y al volver recibe en orden lo que votaron los demás.
2. **Una sala partida:** la mitad de los clientes sigue escribiendo; al curar, todas las réplicas son iguales.
3. **Las respuestas que se tragan:** la escritura que se secuenció y cuya confirmación se perdió termina confirmada, si la red vuelve dentro de `write_timeout`, o incierta; nunca dos veces.
4. **`SIGKILL` del servidor** con escrituras en vuelo: al reabrir, nada confirmado falta, y los clientes siguen solos.
5. **`SIGKILL` de un cliente** mientras escribe, y mientras instala un snapshot: reabre sobre su directorio y converge.
6. **El servidor caído y Caddy vivo:** los 502 se tratan como fallas de red, no como una respuesta del servidor (INV-K17).

**Hecho** (30 de Diciembre de 2026).

*Qué hay:* los seis escenarios, en `tools/e2e/tests/faults.rs`, con clientes como procesos. Cada uno termina en `converge` (`tests/common/mod.rs`): toda réplica llega por sus medios al head, se verifica el log entero, y todo proceso termina bien. Al arnés le faltaba solo `Deployment::tail`.

*Tests agregados:* 7; el escenario 5 son dos. Cada uno exige sus escrituras confirmadas, y no solo que el final verifique:
- **La sala partida:** se confirman todas las de la mitad que siguió, y ninguna escritura queda incierta. Las que iban en camino al cortar terminan confirmadas u `Offline`, según cómo encontraron la red.
- **La respuesta perdida,** de tres formas: tarde, con la red muda; perdida con su conexión, y pedida otra vez; y fuera de `write_timeout`.
- **Las muertes:** una cuenta solo si encontró algo a medias (escrituras en vuelo, o el snapshot sin su nombre final), y el test sigue hasta juntar cuatro. Suponer que siempre quedaba algo en vuelo hizo fallar una repetición.
- **Los eventos:** un cliente de la sala partida y uno de la caída del servidor siguen la sala por el stream, con el heartbeat más largo que admite la configuración. Si el stream no vuelve, se nota antes de que el heartbeat lo tape.

*Mutaciones:* 12, once del servidor, el cliente y el storage y una del arnés, cada una detectada, con un control sin mutar en verde. Entre ellas: confirmar sin escribir en el log, olvidar la deduplicación al reiniciar, instalar el snapshot sin un archivo aparte, y no reabrir el stream. Una encontró que nadie comprobaba `tail`.

*La revisión de delta* no encontró nada Alto ni un defecto del producto. La Media: un bucle sin tope en el escenario 1, que con un cliente que no se recupera colgaba el test; también lo mostró una mutación. De las Bajas, se corrigieron las tres: el orden se comprobaba casi solo al final, ningún escenario usaba los eventos, y un comentario no era cierto.

*Interacciones revisadas:*
- **La caída del servidor:** en 47 de las 48 caídas que midió la revisión había escrituras secuenciadas y sin confirmar; ninguna se perdió ni se repitió.
- **Un `SIGKILL` no prueba el `fsync`:** el sistema operativo conserva lo escrito.
- **El 502 de Caddy:** no detiene al worker ni cambia la réplica. Queda a la vista que cuenta como conexión: con el servidor caído, la escritura termina `OutcomeUnknown` y no `Offline`. No rompe ninguna invariante; el test admite los dos finales hasta que se decida.

*Para los lotes que siguen:*
- **Lote 7:** el atraso del escenario 1 entra en un solo lote, así que la puesta al día por páginas queda sin probar.

### Lote 5 · Navegadores y nativos a la vez
Páginas de Chromium y de Firefox, con la app de referencia en TypeScript, y procesos nativos, en una misma sala. Votan todos a la vez; una página se recarga; una pestaña líder se cierra con escrituras de otra en vuelo; un nativo sube el snapshot que instala un navegador, y al revés. Las filas se comparan entre lenguajes.
**Interacción a revisar:** los scripts de hoy de la app en TypeScript usan las rutas `/harness/...` de `tools/browser`; acá las contesta el arnés, detrás del mismo origen.

**Hecho** (31 de Diciembre de 2026), en dos partes por su tamaño: **5a**, la pestaña como cliente, la votación de todos a la vez y la CI; **5b**, los demás escenarios.

*Qué hay,* en `tools/e2e/`:

5a:
- `page/page.ts`: la app de referencia en TypeScript como cliente de los escenarios, compilada con Vite sobre el paquete. Caddy la sirve en `/page/`, bajo el origen del servidor.
- `page/browser.mjs` y `src/browser.rs`: un navegador con Playwright; sus pestañas comparten el almacenamiento.
- `src/bin/tab.rs`: el proceso de una pestaña. Habla como `client.rs`, así que es un `Device`, y `ending` y `verify` no la distinguen. Lleva el registro, que sobrevive a la página, y emite los tokens.
- `Deployment::{create_room_of, browser, tab}` y `Device::reload`. El esquema de la sala se registra como `scenario`, sea el de `board` o el de la app.
- El job `e2e` de la CI compila el paquete y la página, e instala Chromium y Firefox.

5b:
- Los cinco escenarios que faltaban, cada uno en los dos navegadores, y `Archivist::away`.

*Tests agregados:* 13 (`tests/browsers.rs`): 3 en 5a y 10 en 5b. La sala usa el esquema de la app, con la columna de las marcas y las notas en claro. El de la votación se vio fallar contra una página que no escribe; los demás, con mutaciones.

*Mutaciones:* 20, una por vez, cada una detectada, con un control sin mutar en verde. Una es del sistema: un paquete que repite una escritura incierta. Se corrieron antes de llevar el lote sobre los Lotes 4 y 6; después se repitieron los tests de `tools/e2e`, no las mutaciones.

*La revisión de delta* no encontró nada Alto. Tres Medios, corregidos:
- el escenario de la líder pasaba sin que la líder se cerrara, porque `write_timeout` también termina en `OutcomeUnknown`: ahora las pestañas esperan más que el test;
- una pestaña podía conectarse antes de que el navegador escuchara (reproducido con la CPU saturada);
- si el navegador terminaba, su motivo a veces se perdía.

*Interacciones revisadas:*
- **Las rutas `/harness/...`** no hacen falta: la página usa `app.ts`, no los scripts de los escenarios.
- **HTTP/3:** `protocols h1 h2`; Caddy ya no lo anuncia.
- **La página y la red:** enmudecer la red entre Caddy y el servidor deja las escrituras en vuelo, y la página carga igual.
- **El archivista** puede ser el designado para subir el snapshot; `away` lo aparta.

*Desvíos y límites:*
- 5a pasa de las 300 líneas de producción (unas 500): la página, el proceso de la pestaña y la CI no se prueban por separado.
- Se agregó una pestaña sin red, que queda `Offline`.
- Matar una pestaña la cierra como lo hace una persona, con su `pagehide`; no es una caída del navegador.
- Firefox no se probó en el entorno del lote, que bloquea su descarga: corrió por primera vez en la CI de la rama, donde los 13 tests pasaron con los dos navegadores y el job tardó 5 min 30 s.

*Para los lotes que siguen:* una pestaña necesita el esquema de la app, no el de `board`; y mientras se recarga, solo puede tener escrituras en vuelo.

*Un test intermitente, preexistente, que apareció en la CI de este lote en `main`:* `the_wait_for_the_handles_counts_from_the_lock` (`crates/client/src/tests/metadata.rs`, en Chrome) exigía que abrir el store tardara menos de 300 ms, y la máquina tardó 374. El código contaba bien. Ahora el test compara con el tiempo que pasó de verdad, y el margen de los demás tests del archivo pasa de 400 ms a 2,5 s, debajo de los 5 s que esperan los reintentos. Con una apertura demorada 600 ms a propósito, caen 3 de los tests de antes y ninguno de los de ahora; contar la espera desde antes del lock, o reintentar un error que no se reintenta, los sigue haciendo caer.

### Lote 6 · Los límites y los bytes hostiles
- **El borde:** un frame de exactamente `MAX_FRAME_SIZE` pasa y uno con un byte más recibe 413, por HTTP/1.1 y HTTP/2, directo y a través de Caddy.
- **Largos mentirosos:** un `Content-Length` mayor o menor que el cuerpo, un header de frame que declara más de lo que trae, cuerpos cortados y goteados.
- **Fuzzing** de cada ruta del Data Plane con un token válido y sin él, y de la ruta del SSE.
- **Mientras tanto,** los clientes honestos de otra sala siguen escribiendo y convergen (INV-A3, INV-B5, INV-W1 ★). Al final, el servidor responde, no entró en pánico, y su memoria volvió a una cota escrita de antemano, a partir de los presupuestos de `ARCHITECTURE.md` §7.3.

**Hecho** (31 de Diciembre de 2026).

*Qué hay:* `tools/e2e/tests/limits/`: un miembro hostil de otra sala, y quien no tiene token, contra el servidor, por HTTP/1.1 y HTTP/2, directo y a través de Caddy, mientras los clientes de la sala de siempre escriben sin pausa y cada escritura se confirma. Un escenario prueba el borde exacto del frame, el de `/register` y los largos mentirosos; el otro, 300 pedidos al azar por vía con semilla fija, y un asedio que retiene cuerpos, respuestas y streams. Los dos juntos tardan entre 7 y 14 s. En el arnés, `Process::memory` y `until_memory`, y `Deployment::create_another_room`.

*Las cotas de memoria,* escritas de antemano:
- **En reposo, 43 MiB:** los eventos (1), el log en RAM de las dos salas (10) y 32 para el resto. Es la del final, y dos cuerpos de 16 MiB perdidos la pasan.
- **Mientras se pide, 75 MiB:** la anterior más el presupuesto de respuestas (32). El asedio la pasa a propósito.
- **Reservada, 256 MiB,** para los cuerpos que mienten: la memoria que se reserva y no se toca no aparece en la residente.

*Tests agregados:* 3 de la memoria, vistos fallar contra un esqueleto, y los 2 escenarios, vistos fallar con mutaciones del servidor (en una copia) y del arnés, con el control en verde. La versión final pasó 20 veces seguidas y 24 con carga de CPU.

*La revisión de delta* no encontró nada Alto. Encontró variantes del servidor que pasaban (cuerpos perdidos, 400 MiB reservados por mensaje, la reserva de una respuesta cortada que no vuelve, `/register` sin su tope), y ahora caen. Quitar solo `MAX_MESSAGE_VALUES` no hace caer nada: un mensaje de cliente lleva una sola operación, y `MAX_COLUMNS` corta antes; al quitar los dos, cae.

*Un defecto encontrado, para decidir (DE9).* El servidor que rechaza un pedido sin haber leído todo su cuerpo cierra la conexión sin avisarlo con `connection: close`. Caddy la reusa y contesta 502, también a pedidos de otros: entre el 4 y el 7 % en las reproducciones, contra ninguno sin el ataque. Alcanza con cuerpos de 50 bytes y no hace falta un token válido. El SDK reintenta, y no se perdió ninguna escritura. Severidad propuesta: Media, preexistente; la revisión lo confirmó, y un prototipo que avisa el cierre lo llevó a cero. Mientras tanto, el pedido que recibe ese 502 se repite directo al servidor, y se juzga esa respuesta (`Wire::send`). **Lo arregla el Lote 6b,** que saca esa repetición, y el 502 que se le aceptaba al proxy en los cuerpos que llegan tarde.

*Dos observaciones, para decidir:*
- **Los cuerpos en vuelo no tienen presupuesto global,** ni está escrito como aceptado. Los acotan su tamaño, sus plazos y `max_connections`: 32 pedidos por conexión HTTP/2 son hasta 512 MiB por conexión. Hace falta un token.
- **Con la configuración de fábrica del asignador, la memoria del servidor no vuelve:** queda en unos 350 MiB después de oleadas de 12 a 24 cuerpos, contra unos 20 con `MALLOC_MMAP_THRESHOLD_`, medido por la revisión. No crece. El escenario del asedio usa la variable, así que mide lo que el servidor retiene.

*Interacciones revisadas:*
- **El presupuesto de respuestas:** cada `snapshot/chunk` reserva un frame entero, así que el fuzzing los pide de a uno; varios a la vez reciben un 503 legítimo.
- **Los snapshots enteros:** una sala toma dos a la vez, así que las vías prueban el borde una después de la otra.
- **El asedio:** con la parte de un cliente llena, el resto alcanza para que otro entre, sincronice y abra su stream. Al soltarla, vuelve a ser suya.

*Desvíos y límites:*
- Por HTTP/1.1, Caddy entrega la respuesta temprana del servidor cuando termina de llegar el cuerpo, o al minuto: ahí no se prueba el cuerpo que queda mudo.
- Un solo cuerpo perdido no pasa la cota.
- Las respuestas y los streams retenidos van solo directo, por HTTP/1.1.
- No se prueban HTTP/3 ni un token vencido con firma válida.

*Para los lotes que siguen:*
- **Lote 7:** `send_at_random` recibe la semilla y la cantidad de casos.

### Lote 6b · El cierre avisado de un pedido rechazado
El arreglo del defecto que encontró el Lote 6 (DE9: Media, preexistente; el dueño del proyecto eligió arreglarlo en un lote propio).

**Hecho** (31 de Diciembre de 2026).

*Qué hay:* `crates/server/src/api/unread_body.rs`. En HTTP/1.1, si alguien contesta un pedido sin leer su cuerpo hasta el final:
- **la respuesta avisa** con `Connection: close` que la conexión se cierra, así que el proxy no manda ahí el pedido siguiente;
- **el servidor descarta el resto del cuerpo,** hasta `MAX_FRAME_SIZE` y por 5 s, así que quien todavía lo está mandando llega a leer su respuesta. No espera nada de un cuerpo cortado por tiempo (408), ni de quien mandó `Expect: 100-continue` y no recibió el permiso.

*Medido con Caddy:* con cuerpos de 50 bytes que llegan 1 ms después de los headers, los 502 a pedidos ajenos pasan de 180 de 4000 a ninguno. Con cuerpos de 2 MiB, los del propio pedido rechazado pasan de 48 de 60 a ninguno.

*Tests agregados:* 8 en `http_edge_tests`; 5 se vieron fallar sin el arreglo, y los otros 3 fijan lo que no tiene que cambiar. En `tools/e2e`, un escenario que falla siempre con el servidor anterior (5 de 5). Las tolerancias del Lote 6 salieron: `Wire::send` y el 502 en los cuerpos que llegan tarde. Sigue aceptado solo cuando el propio cliente corta su cuerpo.

*Mutación inversa:* 10 mutaciones del arreglo, cada una con al menos un test que cae, y el control en verde. El escenario de `tools/e2e` no ve que falte solo el aviso, porque el descarte ya achica la ventana; eso lo fijan los tests del servidor.

*La revisión de delta* no encontró nada Alto. Encontró, y se arreglaron acá:
- **Media:** un pedido con `Expect: 100-continue` que ya había recibido el permiso y pasaba su límite seguía recibiendo 502 (52 de 60 a través de Caddy).
- **Bajas:** un cuerpo mal formado cerraba sin avisar; el tope de tamaño y la exclusión de HTTP/2 no tenían un test que los fijara; y los documentos decían que el largo declarado alcanza para rechazar.

*Aceptado:* un pedido rechazado cuyo cuerpo ya había llegado entero también cierra su conexión, que antes podía seguir. Cuesta una conexión nueva por rechazo.

### Lote 7 · Saturación
- **Deltas masivos:** un cliente vuelve con decenas de miles de operaciones de atraso y se pone al día por páginas (`has_more`), sin hueco ni repetición, mientras otros siguen escribiendo.
- **Retención bajo saturación:** una cuota de disco chica y escritores sin pausa podan lo que un cliente atrasado necesita: recibe `BehindCompaction`, baja el snapshot de otro miembro y converge (INV-R4, INV-Y3 ★).
- **Los topes:** más streams que `max_sse_streams` y más conexiones que `max_connections`. Lo que se rechaza es reintentable, y termina al soltar la carga.
- **Las versiones largas** de los Lotes 4 a 7, con semillas al azar, en `randomized.yml`.

**Hecho** (31 de Diciembre de 2026).

*Qué hay:* `tools/e2e/tests/saturation.rs`, con cuatro escenarios que terminan con la verificación contra el log. No hizo falta cambiar producción.
- **Muy atrasado:** un cliente se pone al día con 20.000 operaciones, por páginas, mientras los demás escriben.
- **Detrás de la cuota:** la cuota chica poda lo que a un cliente le falta. Recibe `BehindCompaction`, sigue desde el snapshot que sube otro miembro y converge.
- **Sin lugar para el stream:** con `max_sse_streams` lleno, el cliente recibe `RateLimited`, sigue al día sin eventos y abre el stream cuando hay lugar.
- **Sin conexión:** con `max_connections` lleno, el cliente espera y termina bien al soltar la carga.

Las versiones largas corren en el job `e2e` de `randomized.yml`, con tres semillas cada una (de 20.000 a 80.000 operaciones la primera). La semilla se imprime siempre.

*Tests agregados:* 4 cortos y 4 largos. Pasaron a la primera, así que se vieron fallar con las mutaciones. Las largas pasaron 4 de 4 en release también sobre los Lotes 4 a 6b, en 342 s.

*Mutaciones:* 16, cada una detectada, con controles sin mutar en verde.
- **Servidor (12):** la cuota que no poda; la poda que ignora a los atrasados; `has_more` siempre falso; una página con un hueco y una con una repetición; «estás al día» en vez de `BehindCompaction`; no designar quién sube el snapshot; streams sin tope; un lugar que no se libera; el tope contestado como `EventsDisabled`; conexiones sin tope; un permiso de conexión que no vuelve.
- **Cliente (4):** no volver a pedir el stream; dejar de paginar; no bajar el snapshot; perder el contenido de páginas.
- La de dejar de paginar sobrevivía, porque los latidos seguidos la tapaban. Ahora el atrasado se pone al día en un solo `sync`.

*La revisión de delta* no encontró nada Alto. Un Medio, corregido: el atrasado podía perder páginas enteras sin que se viera, porque las filas se reescribían. Ahora una escritura de cada 50 tiene una fila propia. También se corrigieron cinco Bajas.

*Interacciones revisadas:*
- **La cuota** se aplica cada 30 s, y antes de podar comprime hasta 4 segmentos por pasada. Por eso la espera de la poda llega a 180 s, y no a los 60 s del resto del arnés.
- **La poda** la retiene un cliente conectado y atrasado, hasta que vence su lease de 90 s.
- **El snapshot:** la demanda, la designación y la subida por otro miembro.
- **Los streams:** los reintentos tras el 429, y el tope de 2 por cliente y sala.
- **Las conexiones:** las que no entran esperan en el backlog de TCP, también los pedidos que Caddy o el cliente ya abandonaron.
- **La CI:** el job `e2e` de cada push suma entre 35 y 50 s.

*Desvíos y límites:*
- Con el servidor lleno, también puede esperar un cliente que ya tenía una conexión abierta, si su cliente HTTP marca otra. No es un defecto.
- Las corridas semanales en macOS y Windows, sin TLS, quedan pendientes: el arnés es solo para Linux.
- Las versiones largas de los Lotes 4, 5 y 6, que este lote también tenía que traer, no están hechas.
- El job nuevo de `randomized.yml` no se corrió en GitHub.

*Para los lotes que siguen:* el job semanal corre todo lo marcado `#[ignore]` en `tools/e2e`. Las versiones largas de los Lotes 4, 5 y 6 se van a enganchar solas con esa marca y `common::seeds`. Si alguna necesita algo más que Caddy, como un navegador, hay que instalarlo en el job.

### Lote 8 · La revisión de cierre y los documentos
- **La revisión** (`docs/METODOLOGIA.md` §6), de contexto fresco y solo lectura, sobre el delta de la fase. Además del criterio de `INVARIANTES.md` §1.4, responde si cada escenario falla cuando se rompe a propósito lo que dice probar.
- **Los documentos:** la receta de despliegue del `README.md`, con lo que mostraron las pruebas; `ARCHITECTURE.md` §9.2 con `tools/e2e`; `ROADMAP.md`; y qué falta para publicar la v0.1.

---

## 5. Cómo se audita y cómo se prueba

- **Por lote:** el procedimiento de `docs/METODOLOGIA.md` §5, con su revisión de delta.
- **Los chequeos** son los de su §4, más `cargo fmt`, `clippy` y los tests del workspace `tools/e2e`, que los comandos de la raíz no cubren.
- **La mutación inversa, adaptada.** En esta fase el código nuevo es el que prueba. Cada escenario se corre una vez contra un sistema roto a propósito (un verificador que recibe un registro alterado, un cliente que repite un commit con otro id, una red que no se cura) y tiene que fallar. Queda anotado en la nota **Hecho** del lote.

---

## 6. Riesgos

| Riesgo | Qué se hace |
|---|---|
| Pruebas intermitentes, por el reloj real y varios procesos | DE7: condiciones y no esperas, semilla impresa, artefactos. Una intermitente se investiga como un defecto; no se reintenta ni se ignora |
| La CI se alarga | DE8: un job aparte y en paralelo, con su meta de tiempo |
| Los navegadores no aceptan la CA de prueba dentro del Worker | Lo responde el paso S1 antes de construir encima |
| Un corredor de la CI con poca memoria en el Lote 6 | Los presupuestos del servidor se achican por configuración; la cota se escribe para ellos |

---

## 7. Seguimiento

**Avance:** el Lote 0 (este plan) cerró el 29 de Diciembre de 2026, con DE1 a DE9 adoptadas. El paso S1, hecho el mismo día, confirma DE3. El Lote 1, el arnés, el Lote 2, el proxy de las particiones, y el Lote 3, los clientes y las verificaciones, están hechos. El Lote 4, las particiones y las caídas, y el Lote 6, los límites, también, y el Lote 6b arregló los 502 que encontró el 6. El Lote 5, los navegadores y los nativos a la vez, también está hecho. El Lote 7, la saturación, también. Los Lotes 5, 6 y 7 se hicieron en paralelo a pedido del dueño del proyecto (30 de Diciembre de 2026); cada uno conservó su revisión, su visto bueno y su commit. **Lo que sigue:** el Lote 8, la revisión de cierre, y las versiones largas de los Lotes 4, 5 y 6, que faltan.
