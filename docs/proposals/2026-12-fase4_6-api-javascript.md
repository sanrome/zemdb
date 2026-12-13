# API de JavaScript — Plan de la sub-fase 4.6

**Fecha:** 12 de Diciembre de 2026
**Tipo:** Plan de sub-fase (`docs/METODOLOGIA.md` §1). Documento vivo: lotes y seguimiento.
**Estado:** En curso desde el 12 de Diciembre de 2026: el Lote 0 (el contrato), con su revisión cruzada en verde en su sexta ronda (§2, Lote 0). El dueño del proyecto adoptó DC47 a DC54 (§1) el 13 de Diciembre de 2026, una por una y sin cambios: en DC50, la salida de Safari con la líder en segundo plano (terminar el Worker de una página oculta a los ~180 s, o nada) se fija con el paso S1, y DC52 se confirma con él. El paso S1 (los spikes), hecho el 13 de Diciembre de 2026 en Chromium, Firefox y Safari (§1.2.1): fija la opción 1 de DC50 en Safari (terminar el Worker de una página oculta 180 s) y precisa DC52 (sin `optimizeDeps.exclude`; `server.fs.allow` por ruta; el Worker sin *top-level await*). El Lote 1 (el paquete y sus pruebas), hecho el 13 de Diciembre de 2026. Sigue el Lote 2.
**Plan de la fase:** [`2026-10-fase4-plan.md`](2026-10-fase4-plan.md), §4.6. **Metodología:** [`docs/METODOLOGIA.md`](../METODOLOGIA.md).
**Contrato:** [`docs/INVARIANTES.md`](../INVARIANTES.md) y [`ARCHITECTURE.md`](../../ARCHITECTURE.md). Reglas de código: [`GEMINI.md`](../../GEMINI.md).
**Parte de:** el SDK en el navegador de 4.5 ([plan](2026-11-fase4_5-navegador.md)): el despachador y su punto de entrada en el Worker (DC42), las claves en el Worker (DC43), la pestaña líder y su protocolo (DC41, DC46); y la fachada de 4.4 ([plan](2026-11-fase4_4-api-rust.md)). 4.5 cerró el 12 de Diciembre de 2026 (`690a9ff`): ningún lote de 4.6 la espera.

---

## 0. Resumen

- **Qué.** La API del SDK para una página del navegador, en TypeScript:
  - un paquete con tipos de TypeScript que abre el cliente en un Worker dedicado y le habla por mensajes: el cliente, las salas, las tablas, el CRUD, los escaneos y `watch`, con las representaciones de DC14 y errores con un código (DC49);
  - el codec de objetos de JavaScript del punto de entrada del Worker, que reemplaza al binario de 4.5 entre la página y su Worker (DC42), y los valores de la página, que la líder resuelve contra el esquema (DC48, INV-K14);
  - lo que la página hace por el SDK: pedir `persist()` al abrir, esperar a que una página prerenderizada se active, darle al Worker los tokens y las claves, terminarlo en `pagehide`, en `freeze` y ante su `error`, y abrirlo otra vez cuando la página vuelve del *back/forward cache* (DC50, DC51);
  - Safari con la pestaña de la líder en segundo plano más de 240 s, con la salida del paquete (DC50: terminar el Worker de una página oculta 180 s, por el paso S1);
  - la carga del Worker y del wasm con un bundler común, Vite (DC52);
  - las pruebas del paquete en navegadores headless, con su paso en la CI, y la aceptación: la app de referencia en TypeScript corre sus escenarios en el navegador, y su réplica sobrevive a recargar la página (DC53).
- **Dónde.** El paquete, en `packages/zemdb/` (TypeScript, y un crate chico que exporta el punto de entrada del Worker con `wasm-bindgen`, DC47). Lo que es Rust de producción (los valores de la página en el despachador y el codec de objetos de JavaScript) vive en `zemdb-client`, en el alcance auditado. El TypeScript del paquete también es producción: cada lote que lo toca tiene su revisión de delta, y cuenta para las ~300 líneas de la regla 1 de `docs/METODOLOGIA.md` §4. El servidor, el storage y el núcleo no cambian.
- **El modelo de amenaza.** No cambia de forma: el paquete corre en la página, que ya es la aplicación (§2 de `INVARIANTES.md`, DC11), y lo que cruza el límite del Worker ya estaba en DC14 y DC42. §2 precisa que el paquete es parte de la aplicación, y lo que la página le pide al navegador (`persist()`, el prerender y los eventos del ciclo de vida de la página). No pide una auditoría amplia (§1.4): INV-K14, que es nueva en el código, se audita en la revisión de cierre (§3), con las demás que toca 4.6.
- **Qué no.** Los tipos de TypeScript generados desde el esquema y los bindings para apps móviles (fuera de la v0.1, §A.12 del plan de la fase); publicar el paquete en npm (DC47); un `SharedWorker` o un Service Worker; un *ping* entre pestañas (DC46, *No hay ping en la v0.1*); otros bundlers que Vite más allá de la opción de dar el Worker (DC52); un hook de React propio (`watch` se usa con `useSyncExternalStore`, sin depender de React).
- **Decisiones nuevas:** DC47 a DC54 (§1), adoptadas el 13 de Diciembre de 2026. Precisan decisiones de la fase y de 4.5:
  - DC14 (las representaciones, con los valores que la líder resuelve contra el esquema, el modo `int64` por página y los códigos de error, DC48 y DC49);
  - DC42 (el codec de objetos de JavaScript y su punto de entrada, DC48);
  - DC46 (los valores de la página entre las pestañas, con otra versión del protocolo, DC48; la salida de una líder que no corre, DC50);
  - DC41 (la página que termina el Worker también en `freeze`, y lo abre otra vez al volver, DC50);
  - DC8 (`persist()` desde la página, DC50);
  - DC30 y DC43 (el token y las claves desde la página, DC51);
  - DC32 (el error de un valor de la página, `InvalidOperation`, DC48).
- **Spikes:** el paso S1 de 4.6 (§1.2), antes de los lotes que dependen de él: Vite con el Worker y el wasm del paquete (DC52), y Safari con la pestaña de la líder en segundo plano (DC50). El prerender en Chromium ya lo midió S5 (6) de 4.5; Firefox no prerenderiza, y Safari 27.2 dice tener las reglas de especulación pero no prerenderizó la página del paso S2 de 4.5 (§1.2.2 de su plan): el diseño no depende de eso (DC50: la página espera a activarse donde `document.prerendering` existe), y el paso S2 de 4.6 lo intenta otra vez.
- **Cómo cierra:** con una revisión de cierre (`docs/METODOLOGIA.md` §6), con dos revisores (§3), con las pruebas del paquete en verde en Chromium y Firefox en la CI, y la página de aceptación del paquete corrida en Safari en el paso S2.

---

## 1. Decisiones

Las de la fase que implementa esta sub-fase: DC8 (`persist()`), DC14 (la API de JavaScript sobre un Worker, con sus representaciones) y DC4 (la app de referencia, como criterio de aceptación); y de 4.5, DC41, DC42, DC43 y DC46, sobre las que se arma el paquete. Esta sub-fase agrega las siguientes:

| ID | Decisión | Lotes | Estado |
|---|---|---|---|
| **DC47** | El paquete: dónde vive, cómo se arma y cómo se distribuye | 1 | Adoptada (13 de Diciembre de 2026) |
| **DC48** | Los valores de la página: el codec de objetos de JavaScript en el Worker, y la líder que los resuelve contra el esquema (INV-K14) | 2, 3 | Adoptada (13 de Diciembre de 2026) |
| **DC49** | La forma de la API de TypeScript, sus errores y `watch` | 4, 5 | Adoptada (13 de Diciembre de 2026) |
| **DC50** | El ciclo de vida de la página: `persist()`, el prerender, `pagehide`, `freeze`, el `error` del Worker, la vuelta del bfcache y la líder en segundo plano | 4, 6 | Adoptada (13 de Diciembre de 2026); la salida de Safari, la opción 1, por el paso S1 |
| **DC51** | El token y las claves, desde la página | 4 | Adoptada (13 de Diciembre de 2026) |
| **DC52** | La carga del Worker y del wasm con Vite | 1, 7 | Adoptada (13 de Diciembre de 2026); precisada por el paso S1 |
| **DC53** | Las pruebas del paquete y la aceptación | 1, 3, 5, 6, 7 | Adoptada (13 de Diciembre de 2026) |
| **DC54** | El paquete nunca repite una escritura ni un `discard` | 4, 6 | Adoptada (13 de Diciembre de 2026) |

### DC47 · El paquete
- **Dónde:** `packages/zemdb/`, un paquete de npm (`zemdb`, con `"private": true` en la v0.1), con:
  - `src/`: el TypeScript de la página (la API, DC49) y el script del Worker (`src/worker.ts`), que guarda los mensajes desde su primera línea, carga el wasm y llama al punto de entrada (DC42, *Precisado en el Lote 12*: los mensajes que llegan antes);
  - `crate/`: `zemdb-js`, un crate `cdylib` de una sola función `#[wasm_bindgen]`, que llama al punto de entrada del codec de objetos de JavaScript de `zemdb-client` (DC48); hasta el Lote 3, al de hoy, con el codec binario (`start_worker`). Es su propio workspace de Cargo, como `tools/browser`, con su `Cargo.lock` y la versión de `wasm-bindgen` igual a la del de la raíz: el export vive fuera del cliente para que una aplicación de Rust en wasm32 que enlaza `zemdb-client` no lo traiga (DC42, *Precisado en el Lote 12*). Toda la lógica de Rust vive en `zemdb-client`, en el alcance auditado;
  - `test/`: sus pruebas (DC53).
- **Cómo se arma:** `npm run build` corre `build.sh`, que verifica que la versión de `wasm-bindgen` es la misma en los dos locks y en el CLI (como el del arnés), compila el crate en release para `wasm32-unknown-unknown`, lo enlaza con `wasm-bindgen --target web` y compila el TypeScript con `tsc` a `dist/` (ESM, con sus `.d.ts`). Sin `wasm-pack`: es otra herramienta encima del mismo CLI que el arnés ya usa y fija.
- **La distribución:** en la v0.1 no se publica en npm. La app real lo usa por ruta mientras se desarrollan juntos, o por el `.tgz` de `npm pack` de un commit (§6 del plan de la fase: fijada a un commit). Un `prepare` que compile Rust al instalar desde git pediría el toolchain a quien instala: no se hace.
- **Alternativas descartadas:** el paquete en `crates/` (es un paquete de npm, no un crate); el export en `zemdb-client` (DC42 ya lo descartó); `wasm-pack`.

### DC48 · Los valores de la página (INV-K14; precisa DC14, DC42 y DC46)
- **El problema.** La fachada exige un valor del tipo de cada columna (DC32), y un valor de JavaScript no siempre dice cuál: un `number` puede ir a una columna `Int` o `Float`, y un `string`, a una `String` o `Uuid`. El tipo de la columna lo sabe el esquema, que tiene el cliente, y el cliente está en la líder: el Worker de un seguidor no lo tiene (DC46).
- **La decisión: la líder los resuelve contra el esquema.** El despachador suma un valor de la página (`PageValue`), con un caso por lo que llega de JavaScript (`null`, `boolean`, `number` como `f64`, `bigint` dentro de i64, `string`, `Uint8Array` y `Date` como sus milisegundos) y un caso con un `Value` ya tipado (el que usan el codec binario y las pruebas). Las filas, las claves, los cambios de un `update` y los límites de un `scan` de los comandos de las tablas y de `watch` llevan valores de la página, y el despachador los resuelve con el esquema de la tabla en el momento de la llamada (un acceso `pub(crate)` de la fachada a las columnas de la tabla), antes de llamarla; para un `watch`, el momento de la llamada es el de la suscripción, o el de su restauración en un relevo o en la vuelta del bfcache, y desde ahí la suscripción lleva valores tipados (la fachada vuelve a planear su lectura en cada cambio, DC35). Cada `Value` se construye por los mismos caminos que la API de Rust (un `Float`, con `Value::from(f64)`, que canonicaliza `-0`):
  - `Int`: un `number` que es un entero seguro (`Number.isSafeInteger`, también `-0`, que es `0`) o un `bigint` dentro de i64;
  - `Float`: un `number` (`-0` queda `0`, porque `zemdb-core` lo canonicaliza; un `NaN` en una columna de la clave se rechaza);
  - `Timestamp`: un `Date` válido (uno inválido se rechaza);
  - `Uuid`: un `string` de lo que acepta `Value::parse_uuid` (36 caracteres `8-4-4-4-12`, o 32 dígitos sin guiones), en hexadecimal y en cualquier caso, sin llaves ni prefijo `urn:`;
  - `String`, `Bytes` y `Bool`: un `string`, un `Uint8Array` y un `boolean`; `Null`: `null`.

  Cualquier otra combinación es `InvalidOperation` (DC32: un error local, antes de mandar nada), con un mensaje que nombra la tabla y la columna, sin el valor. La resolución no hace nada que la fachada no haga después: la fachada sigue validando la fila resuelta como hoy. Una llamada cuya resolución cruza un descarte o una encarnación nueva de la sala puede dar el `InvalidOperation` de la fachada (con otro tipo en la columna) en lugar de `RoomClosed`: no cambia ningún valor, y se acepta.
- **El codec de objetos de JavaScript,** en el Worker de cada pestaña (`zemdb-client`, con la feature `wasm`): el segundo codec de DC42, sobre el mismo despachador y la misma pestaña (`Tab`). Un punto de entrada propio (`start_js_worker`), al lado de `start_worker`, que comparte con él todo menos la lectura de un mensaje y su publicación (DC42, *intercambiable*: el segundo codec es el que pide el trait). Lo que hace:
  - **de la página al Worker:** un mensaje es un objeto plano por *structured clone*, con su id, su comando y sus argumentos, y la clave de una sala en un campo propio (un `CryptoKey`, como en DC43). Lo convierte en un `Command` con valores de la página:
    - **un valor que no se puede representar** (un `string` con surrogates sueltos, que no se reemplazan; un `bigint` fuera de i64) es `InvalidOperation`, con la tabla y la columna;
    - **un mensaje con id cuya forma no convierte** (un campo que falta o es de otro tipo, un nombre de tabla o de columna, un id de sala o un nombre de las columnas de un escaneo con surrogates sueltos, que leídos con `as_string()` se reemplazarían por U+FFFD y nombrarían otra cosa) es `Config`, como en el binario; lo que no es un mensaje del codec se ignora;
    - **`undefined`:** una propiedad cuyo valor es `undefined` cuenta como ausente (como en `JSON.stringify`), en una fila, una clave, los cambios de un `update` y los campos opcionales de un mensaje (por ejemplo, `{ limit: undefined }` en un escaneo): en una fila, una columna nullable ausente vale `null` y una obligatoria es un error (DC14); en los cambios, no cambia la columna. Un `undefined` en un campo obligatorio del mensaje es `Config`;
    - **los topes de DC42:** antes de copiar nada a la memoria del módulo, suma los bytes UTF-8 exactos de sus strings (también los nombres de las columnas y de la tabla, medidos en la misma pasada que verifica los surrogates) y los de sus `Uint8Array` contra `MAX_COMMAND_BYTES`, y cuenta cada fila, clave y lista de columnas contra `MAX_COLUMNS`; lo que se pasa es `Config`, como en el binario. Son a lo sumo los topes del binario: el de un seguidor cuenta además los largos y los encabezados de `bincode` (unos bytes por valor), así que un comando justo debajo del tope puede pasar desde la página de la líder y no desde un seguidor, donde da `Config`, sin efecto;
  - **del Worker a la página:** cada respuesta y aviso, como un objeto. Una fila, como un objeto con sus columnas (la fachada ya da todas las del esquema, o las que nombra el escaneo, DC32); `Int` como `number` o `bigint`, según el modo `int64` de la página, que va en su `Open` y es de la pestaña, no del cliente (no entra en la compatibilidad de la búsqueda de la líder, DC46); `Timestamp` como `Date`; `Uuid` en minúsculas y con guiones; `Bytes` como `Uint8Array`. En el modo `number`, un `Int` fuera de ±(2⁵³−1) hace fallar la lectura con `OutOfRange`; un `Timestamp` fuera del rango de `Date` (±8,64·10¹⁵ ms), en los dos modos. Nombra la tabla y la columna, nunca da un valor redondeado, y es un código del paquete, no una variante de `ClientError` (DC49). Para nombrar la tabla, el codec retiene, por comando de una tabla en vuelo, su tabla (hasta su respuesta) y, por suscripción, la suya (hasta su `Ended`, la respuesta a su `Unwatch`, el `Released` de su sala o el `Shutdown` de la página): INV-K15;
  - **los valores que no son de una columna:** las propiedades que cruzan a JavaScript, en las dos direcciones, van en camelCase: las de los objetos que arma el codec (`headSeq`, `lastError`, `streamOpen`), las claves de `details` y las opciones de `open` (`writeTimeout`, `heartbeatInterval`); en un `RoomStatus`, `headSeq` y `epoch` (`u64`) van como `bigint`, siempre; los conteos (`usize`, de 32 bits en wasm32) como `number`; los `bool`, como `boolean`; el estado de su worker (`null` sin worker), como un objeto con sus dos modos, `freshness` y `effective`, como strings (`'periodic'`, `'live'` o `'manual'`), `streamOpen` y `running` como `boolean`, `connected` como `boolean | null` y su `lastError` con el mismo mapeo de los errores (o `null`). El `limit` de un escaneo es un `number` entero, no negativo y a lo sumo `u32::MAX` (el `usize` de wasm32), o `Config`: nunca se trunca;
  - **los errores:** cada variante de `ClientError`, con un `match` sin comodín (también sobre `Rejection` y `Violation`), a su código y sus `details` (DC49);
  - **lo que no cambia:** las claves al lado del comando, el *panic hook*, los mensajes que llegan antes, la pestaña y su protocolo (DC42, DC46).
- **Entre las pestañas,** los comandos de un seguidor llevan sus valores de la página con el codec binario, así que los resuelve la líder; los bytes de los mensajes cambian, y sube `TABS_PROTOCOL_VERSION` (DC46, *La versión del protocolo*): una líder de otro build contesta y el seguidor recibe `InUse`. Lo que la líder resuelve y le devuelve a un seguidor son `Value`s tipados, que el Worker del seguidor convierte con el modo de su página.
- **Alternativas descartadas:**
  - **resolver en la página** con el esquema: cada pestaña necesitaría el esquema, que un seguidor tendría que pedirle a la líder, y su copia correría detrás de un cambio de esquema (una columna se agrega en cualquier momento, `ARCHITECTURE.md` §3.1);
  - **un codec en TypeScript sobre el binario:** reimplementar `bincode` en TypeScript, con bytes que dependen del build (DC42);
  - **que la fachada acepte un `Float` en una columna `Int`:** cambia DC32 en Rust por algo que pide solo JavaScript.

### DC49 · La forma de la API de TypeScript (precisa DC14)
- **Abrir:** `open(options): Promise<ZemdbClient>`, con `server`, `person` (la persona, DC15), `directory`, `share` (DC46), `int64` (`'number'` por defecto, o `'bigint'`), `token` (DC51), `freshness` y las demás opciones de `ClientConfig` que elige la aplicación, y `worker` (DC52). Valida las opciones en la página (los tipos), y el Worker, como hoy (`Config`).
- **`ZemdbClient`:** `clientId`, `persisted` (DC50), `room(roomId): Promise<Room>`, `shutdown(): Promise<void>`, y `onTerminated(callback)` (DC50).
- **`Room`:** `roomId`, `table(name): Table` (sin ir al Worker: el nombre lo valida la primera llamada), `setKey(key: CryptoKey)` y `removeKey()` (DC51), `status()`, `sync()`, `setFreshness(mode)`, `close()` y `discard()`.
- **`Table`:** `get(key)`, `scan(scan?)`, `insert(row)`, que devuelve la clave, `update(key, changes)`, `delete(key)`, `watch(key)` y `watchScan(scan?)`. El escaneo es un objeto (`{ from?, to?, backward?, limit?, columns? }`, con límites inclusivos o exclusivos, como `Scan`). Las filas y las claves son objetos con nombres de columna (DC14); el tipo de una fila lo puede dar la aplicación (`room.table<Vote>('votes')`), sin verificarlo: los tipos generados desde el esquema son de después de la v0.1.
- **Los errores:** `ZemdbError extends Error`, con `code` y `details`. Un `code` por variante de `ClientError` (`Config`, `Storage`, `RoomClosed`, `Network`, `FailedClosed`, `ConstraintViolation`, `RowMissing`, `OutcomeUnknown`, `Validation`, `InvalidOperation`, `Crypto`, `Decryption`, `PrecheckFailed`, `Offline` e `InUse`), con lo que lleva cada una en `details` (la sala; la restricción y su tipo, de `ConstraintViolation` y de `PrecheckFailed`, también su `RowMissing`); y dos del paquete: `OutOfRange` (DC48) y `Terminated` (el Worker de la página ya no corre, DC50). El paquete arma además, sin el codec, el `InUse` de una llamada que no cabe en la espera de una restauración (DC50), que documenta su tipo de TypeScript (el SDK de Rust no lo produce). El código y los `details` los arma el codec en Rust, con un `match` sin comodín (Lote 3), así que una variante nueva de `ClientError` no compila sin su código. El codec tiene además la lista de los códigos como una constante, que un test del Lote 3 compara con el `match` y que `zemdb-js` exporta; un test del Lote 4 la compara con el tipo de TypeScript.
- **`watch`:** devuelve un `Watch<T>` con `subscribe(callback): () => void`, `getSnapshot(): WatchSnapshot<T>` y `close()` (el `unwatch`), para `useSyncExternalStore` (DC14). Su valor: `{ status: 'pending' }` hasta el primero; `{ status: 'ready', value }`; `{ status: 'error', error, value? }` con el último valor, si hubo; y `{ status: 'ended', value? }`. Cada estado es un objeto nuevo y congelado (`Object.freeze`, también las filas y los arrays; un `Uint8Array` y un `Date` no se pueden congelar: no se modifican por contrato), que cambia de referencia solo cuando llega un valor, un error o el fin: el despachador ya no publica un valor igual al último (DC35, DC46). El paquete confirma cada valor apenas lo guarda (`Confirm`), así que a lo sumo uno está en vuelo, y retiene solo el último (INV-K15).
- **Concurrencia:** como la API de Rust, dos llamadas en vuelo no tienen orden entre sí (DC42); cada una es una promesa que se resuelve con la respuesta de su id.

### DC50 · El ciclo de vida de la página (precisa DC8, DC41 y DC46)
- **`persist()`:** `open` llama a `navigator.storage.persist()` en la página (en un Worker no existe), después de la activación de una página prerenderizada (abajo) y antes de crear el Worker, sin esperar a nadie más que al navegador; su resultado queda en `persisted`, y un rechazo o un `false` no hacen fallar la apertura (S1 de DC8: sin interacción, suele dar `false`).
- **El prerender:** en una página prerenderizada (`document.prerendering`), `open` espera a `prerenderingchange` antes de crear el Worker. S5 (6) midió que en Chromium los Web Locks de una página prerenderizada llegan recién cuando se muestra; esperar evita además que una página que nadie vio busque, siga o tome el directorio, o pida un token.
- **`pagehide`:** la página termina su Worker (DC41). Sus llamadas en vuelo terminan: una escritura o un `discard`, con `OutcomeUnknown` (INV-K2, DC54); las demás, con `Terminated`. Sus `watch` no terminan: esperan a la vuelta.
- **La vuelta del bfcache** (`pageshow` con `persisted`, en Chromium y Safari): el paquete crea otro Worker, lo abre con las mismas opciones y restaura lo de la página en el orden del relevo de DC46 (sus claves, sus salas, sus modos y sus `watch`, que siguen con su último valor hasta el primero nuevo). Lo que precisa:
  - **un valor que no cambió no se publica:** en DC46 lo cuida el frente del Worker, pero el Worker nuevo publica siempre su primer valor, así que lo compara el paquete con el último, por igualdad estructural (cada `number` con `Object.is`, para `-0` y `NaN`; un `bigint` con `===`; un `Date` por `getTime()`; un `Uint8Array` byte a byte; las filas columna a columna); y un error igual al último (el mismo código y los mismos `details`) tampoco, como en DC46 (Lote 6);
  - **una sala con su `close` o su `discard` en vuelo** al terminar el Worker no se restaura, y sus `watch` terminan (`ended`), como en el relevo de DC46;
  - **el Worker viejo no llega más:** al terminarlo, la página saca su listener antes, así que una respuesta o un valor que ya estaba en la cola de la página no se aplica (ni resuelve dos veces una promesa, ni hace retroceder un `watch`);
  - **lo que la aplicación llama mientras tanto espera** a que termine la restauración, sin un plazo propio: su `Open` y sus llamadas terminan como las de cualquier pestaña (el `Open` con `share`, a lo sumo 10 s sin líder; una sala, con el plazo de su token, 60 s, DC30). Con `share` y una líder que no corre, dos casos (sin `share`, la página no sigue a ninguna: su `Open` da `InUse` enseguida si otra tiene el directorio, DC41): si no corre antes de contestar la búsqueda, para el `Open` es una pestaña sin líder, así que vence a los 10 s con `InUse`, la restauración falla y el cliente queda `Terminated` (en Safari, con la opción 2 de DC50, es lo que pasa al volver del bfcache con la líder suspendida); si deja de correr después de contestar la búsqueda, el `Open` y las llamadas esperan con ella, el límite que DC46 ya acepta (*Una pestaña que no corre*). Los acotan el `freeze` en Chromium y, en Safari, la opción 1 (abajo). Esperan a lo sumo 1024 llamadas, como en el seguidor de DC46; una más falla con `InUse`, que arma el paquete con la forma del codec (un mensaje que nombra la restauración, sin sala en `details`): no corrió, y se puede repetir. No cuentan `shutdown()` ni el `close()` de un `Watch`, que no esperan en esa cola. `shutdown()` corta la restauración: con su `Open` en vuelo, el `Shutdown` lo contesta como su apertura; con el `Open` ya contestado, si sigue a una líder, es la despedida de un seguidor, que espera su respuesta, y con una líder que no corre espera con ella (DC46, *Una pestaña que no corre*); si lidera, o no tiene líder, se apaga sin esperar a otra pestaña. Las llamadas que esperaban fallan con `Terminated`. Un `Watch` cerrado durante la restauración pasa a `ended` en el acto y no se restaura. La página no copia sus argumentos (ya son de la aplicación), así que no cuenta bytes. Si la restauración falla, las que esperan fallan con `Terminated` (INV-K15). Nunca se manda otra vez una escritura ni un `discard` (DC54). Una restauración que falla (por ejemplo, `InUse`) termina cada `watch` con su error y deja el cliente `Terminated`. Firefox no guarda en el bfcache una página con Web Locks (§1.2.2 del plan de 4.5): vuelve cargada, con una apertura nueva de la aplicación.
- **`freeze` y `resume`** (Chromium): igual que `pagehide` y la vuelta: una página congelada no corre sus Workers, y una líder congelada deja esperando a las demás (DC46, *Una pestaña que no corre*).
- **El `error` del Worker** (un pánico o una reserva que falla, DC42): la página lo termina, sus llamadas en vuelo terminan como en `pagehide`, sus `watch` terminan con `Terminated`, y el cliente queda `Terminated`: toda llamada da `Terminated` y se llama a `onTerminated`. No se reabre solo: un pánico que se repite volvería a empezar.
- **La líder en segundo plano en Safari,** donde no hay `freeze` y el Worker se suspende a los ~240 s con su lock tomado (S5 (5) y (6) de 4.5): **la opción 1, por el paso S1** (§1.2.1). Las opciones de DC46:
  1. **terminar el Worker de una página que lleva oculta un rato** (`visibilitychange`, con un plazo menor que los 240 s, por ejemplo 180 s) y abrirlo otra vez al volver a mostrarse, como en la vuelta del bfcache: cuesta un relevo (y en una sola pestaña, una reapertura) cada vez que una página se oculta más que el plazo;
  2. **no hacer nada:** las demás esperan a que vuelva, como hoy.

  La propuesta es la 1, solo donde no hay `freeze`, si el paso S1 confirma que los timers de una página oculta de Safari se disparan antes de los 240 s; si no, la 2, con el límite en `ARCHITECTURE.md` y en §4 de `INVARIANTES.md`.

  *Precisado en el paso S1* (§1.2.1, 2): en Safari 27.2, un `setTimeout` de 180 s armado al ocultarse la página se dispara a tiempo (de 3 a 97 ms tarde), aunque Safari agrupe desde los ~100 s los timers de una cadena, y el Worker se suspende a los 236 a 241 s: **va la opción 1.** Lo que precisa:
  - **el plazo es un solo `setTimeout` de 180 s,** armado en el `visibilitychange` que oculta la página y cancelado en el que la muestra; no una cadena de timers, que Safari demora hasta 30 s;
  - **solo donde no hay `freeze`** (`'onfreeze' in document` es falso): Safari y Firefox. Firefox no suspende el Worker (S5 (5) de 4.5: 6,5 minutos sin suspenderlo), así que ahí cuesta un relevo sin que haga falta; se acepta, como el costo de no distinguir los navegadores por su nombre;
  - **al volver a mostrarse,** la página abre otro Worker y restaura lo suyo como en la vuelta del bfcache (arriba, con la misma espera de las llamadas y los mismos casos). La otra pestaña lidera de 0 a 100 ms después de que termina el Worker (§1.2.1, 2.3).

### DC51 · El token y las claves, desde la página (precisa DC30 y DC43)
- **El token:** la opción `token: (request: { clientId, roomId }) => Promise<string | null>`. El paquete contesta cada `Notice::Token` con lo que da (`null`, o una excepción, es "sin token"); el plazo es el del Worker (DC30: 60 s, y 5 s antes de pedírselo a otra pestaña, DC46). Sin la opción, contesta `null`: la sala abre sin red si tiene metadatos (DC36).
- **Las claves:** `room.setKey(key)` manda el `CryptoKey` al lado del comando (DC43), y `removeKey()` lo saca; la página las recuerda para restaurarlas (DC50). Una clave que no es AES-GCM de 256 bits que cifra y descifra es `Config`, como hoy. El paquete no crea ni guarda claves: son de la aplicación (§2).

### DC52 · La carga con Vite
- **El Worker:** el paquete lo crea con `new Worker(new URL('./worker.js', import.meta.url), { type: 'module' })`, la forma que Vite (y webpack 5) reconocen para emitir el Worker como un archivo propio; el wasm, desde el Worker, con `new URL('./zemdb_bg.wasm', import.meta.url)`. La opción `worker: () => Worker` reemplaza la creación para otro bundler o una CSP propia.
- **El script del Worker no usa *top-level await*:** `vite build` empaqueta un Worker como `iife` por defecto (`worker.format`), que no lo admite, y el build fallaría (paso S1, §1.2.1, 1.3); la carga del wasm va dentro de una función `async`, después de guardar los mensajes que llegan antes.
- **En desarrollo** (*Precisado en el paso S1*, §1.2.1, 1): Vite 8.4 preempaqueta la entrada del paquete, pero la URL del Worker sigue apuntando al paquete instalado, así que **no hace falta `optimizeDeps.exclude`** (se propuso antes de medirlo). Por ruta (un symlink, mientras la app real y el paquete se desarrollan juntos, DC47), `vite dev` no sirve el wasm (403, fuera de `server.fs.allow`): la guía del paquete pide sumar el directorio del paquete a `server.fs.allow`. Desde el `.tgz` de `npm pack`, nada. No se probó otra versión de Vite.
- **Sin cabeceras especiales:** el SDK no usa `SharedArrayBuffer`, así que no pide aislamiento entre orígenes.

### DC53 · Las pruebas del paquete y la aceptación
- **Unitarias del TypeScript,** en Node (`node:test`, sin dependencias), con un Worker falso: los ids y las promesas, los errores, el almacén de `watch` y la restauración.
- **En el navegador,** con Playwright (el del arnés), en Chromium y Firefox en la CI: un job nuevo, `package`, que arma el paquete, arranca el servidor de pruebas del arnés (`tools/browser/server`) y corre `packages/zemdb/test/`.
- **INV-K14:** ida y vuelta de cada tipo de valor en las dos direcciones, en los dos modos de `int64`, con generadores al azar con semilla (la semilla se imprime al fallar), más los casos de *Cómo intentar romperla*; también a través de una líder (un seguidor escribe y lee).
- **Los unitarios en wasm32** del codec de objetos de JavaScript, como los del cliente (`wasm-bindgen-test`); y en nativo, la resolución del despachador.
- **La aceptación** (el criterio de §4.6 del plan de la fase): la app de referencia (§6 del plan de la fase) en TypeScript, en `packages/zemdb/example/`, armada con `vite build`, corre sus escenarios en el navegador contra el servidor de pruebas, con un cliente nativo del arnés para los de varios miembros, y su réplica sobrevive a recargar la página; y la página que vuelve del bfcache, en el Chromium propio del par `pagehide` de 4.5.
- **El paso S2,** como el de 4.5: la página de aceptación del paquete en Safari, en un runner de macOS, con otro intento de prerenderizarla (reglas de especulación).

### DC54 · El paquete nunca repite una escritura ni un `discard` (INV-K2)
- Cada escritura y cada `discard` de la aplicación es un solo comando, que el paquete no manda otra vez: ni después de un `pagehide`, ni de un `freeze`, ni al restaurar (DC50). Si su respuesta no llegó, es `OutcomeUnknown`, como una escritura cuyo resultado no se conoce (INV-K2). Restaurar manda solo lo que se puede repetir: las claves, las salas, sus modos y sus `watch`.

### 1.1. Lo que hereda
- **De 4.5:** el despachador, la pestaña y su protocolo, las claves, el punto de entrada y su codec binario (DC42, DC43, DC46); el arnés del navegador (DC44), su servidor de pruebas y el Chromium propio del par `pagehide`.
- **De §4.6 del plan de la fase:** el prerender y Safari con la líder en segundo plano más de 240 s, que el paso S2 de 4.5 no pudo medir (§1.2.2 de su plan).
- **Del backlog de 4.5** que toca el navegador (DEF-208, DEF-210): no entran en 4.6 salvo que un lote los toque; si uno lo hace, lo dice su nota.

### 1.2. Spikes (el paso S1)
Preguntas escritas antes de correrlo (`docs/METODOLOGIA.md` §3). El código del spike no se mergea.
1. **Vite** (DC52): con un proyecto mínimo que usa el paquete por ruta, ¿`vite dev` y `vite build` emiten y cargan el Worker y el wasm con las formas de DC52? ¿Hace falta `optimizeDeps.exclude`? ¿Cuánto pesa el wasm en release, sin comprimir y con gzip?
2. **Safari con la líder en segundo plano** (DC50), en un runner de `macos-latest` con un driver, como el paso S2 de 4.5:
   1. con dos pestañas y la de la líder oculta más de 240 s, ¿una escritura de la otra espera hasta que la líder vuelve, y cuánto tarda en correr después?
   2. ¿un `setTimeout` de la página oculta (no del Worker) se dispara antes de los 240 s, y con qué demora?
   3. con la opción 1 de DC50 (terminar el Worker a los 180 s oculta), ¿la otra pestaña lidera, y la página que vuelve restaura sus salas y sus `watch`?
3. **Lo que cruza el límite** (DC48), en Chromium, Firefox y Safari: ¿el *structured clone* entre la página y su Worker conserva `-0`, `NaN`, un `bigint` de 64 bits, un `Date` inválido y un `Uint8Array` vacío? ¿`JsString::is_valid_utf16` detecta un surrogate suelto en los tres?

### 1.2.1. Las respuestas del paso S1

Se corrieron el 13 de Diciembre de 2026, en tres navegadores:
- **Chromium 158** (el de Playwright, sin ventana), en el entorno de la sesión, y en un runner de `ubuntu-latest`.
- **Firefox 162** (el de Playwright, sin ventana), en un runner de `ubuntu-latest`.
- **Safari 27.2**, en `macos-latest` (macOS 26.7.3, un M1 virtual): las preguntas 1 y 3 y una corrida de la 2 con `open -a Safari`, y otra corrida de la 2 con `safaridriver`, que puede traer al frente una pestaña (AppleScript no pudo: el runner no le da permiso de *Automation*, y sus pedidos vencen con `-1712`). La 2 no usa el OPFS, así que el almacenamiento propio de `safaridriver` (§1.2.1 del plan de 4.5) no la toca.

El código del spike estuvo en la rama de trabajo de la sesión (`spikes/fase4_6-s1/`, con su workflow, los commits `ee04807` y `3a94682`), con dos corridas en los runners; se sacó antes de mergear.

1. **Vite** (DC52), 8.4.2 (sobre `rolldown`), con un paquete mínimo que crea su Worker y carga su wasm con las formas de DC52 y una app que lo usa: cada caso en Chromium y Firefox, y en Safari los del `.tgz` (dev, con y sin `exclude`, y build) y el de ruta con `server.fs.allow`, con los mismos resultados:
   1. **Instalado desde el `.tgz` de `npm pack`:** `vite dev` y `vite build` (con `vite preview`) emiten y cargan el Worker y el wasm, **sin `optimizeDeps.exclude`**: en desarrollo, Vite preempaqueta la entrada del paquete, y la URL del Worker sigue apuntando a `node_modules/zemdb/dist/worker.js`. Con el `exclude`, también. En el build, el Worker sale como un archivo propio (18 KB, con el pegamento de `wasm-bindgen`) y el wasm como un asset con hash.
   2. **Por ruta** (`"zemdb": "file:../pkg"`, que `npm` instala como un symlink: como la usa la app real mientras se desarrollan juntos, DC47): `vite build` anda; `vite dev` sirve los módulos de JavaScript, que están en el grafo, pero no el wasm, que se pide por su URL: **403**, fuera de `server.fs.allow`. Con el directorio del paquete en `server.fs.allow`, anda.
   3. **`vite build` empaqueta un Worker como `iife` por defecto** (`worker.format`), también uno de `type: 'module'`, y un `iife` no admite *top-level await*: un script del Worker que espera la carga del wasm en su nivel superior **hace fallar el build** (`INVALID_TLA_FORMAT`). Sin el *top-level await* (la carga dentro de una función `async`), anda con el formato por defecto y con `worker.format: 'es'`.
   4. **El peso del wasm**, con el punto de entrada real (`start_worker`), después de `wasm-bindgen`: 2,51 MB sin comprimir y 768 KB con `gzip -9`, en release con `opt-level = 3`, LTO y una unidad de código; con `opt-level = "z"`, 2,00 MB y 575 KB.
2. **Safari con la líder en segundo plano** (DC50), con dos pestañas en una ventana: la de la líder, con un Worker que toma un Web Lock y contesta por un `BroadcastChannel`, y la del seguidor, al frente, que le manda un *ping* cada 5 s (la escritura de un seguidor); cuatro corridas, dos con cada opción de DC50, de 420 s con la líder oculta:
   1. **Con la opción 2 (nada):** la líder contesta en menos de 15 ms (una vez, 662 ms) hasta los 236 a 241 s de ocultarse; su Worker se suspende ahí, con el lock tomado, y los *pings* del seguidor esperan. Al volver al frente (con `safaridriver`, a los 420 s), contesta los 35 que esperaban (el más viejo, de 175 s) en menos de 0,1 s, en orden de llegada, y sigue contestando en menos de 5 ms.
   2. **Los timers de la página oculta:** los de una cadena de `setTimeout` de 10 s corren a tiempo hasta unos 100 s; desde ahí Safari los agrupa cada ~40 s (hasta 30 s tarde), y pasados los ~220 a 235 s no se disparan más hasta que la página vuelve. **Un `setTimeout` de 180 s armado al ocultarse se disparó a tiempo,** de 3 a 97 ms tarde, en las dos corridas.
   3. **Con la opción 1** (terminar el Worker a los 180 s oculta): la otra pestaña toma el lock de 0 a 100 ms después y lidera; la página que vuelve crea otro Worker, que espera el lock y sigue a la nueva líder (sus *pings* vuelven en menos de 5 ms). Que la página que vuelve restaure sus salas y sus `watch` no se pudo medir: es la restauración del Lote 6, que lo prueba (en Chromium, y en Safari en el paso S2).
3. **Lo que cruza el límite** (DC48), en los tres: el *structured clone* entre la página y su Worker conserva `-0` (`Object.is`), `NaN`, los `bigint` de 64 bits (el mínimo y el máximo de i64), un `Date` inválido (`getTime()` da `NaN`), uno de 8,64·10¹⁵ ms y un `Uint8Array` vacío (de un `ArrayBuffer` vacío). `JsString::is_valid_utf16` da `false` con un surrogate alto o bajo suelto, invertidos o al final, y `true` con un par; `as_string()` reemplaza cada surrogate suelto por U+FFFD, como DC48 supone.

**Lo que revisan:** DC50 (la opción 1 para Safari, por su regla), DC52 (sin `optimizeDeps.exclude`; `server.fs.allow` por ruta; el Worker sin *top-level await*) y el Lote 1 (el perfil de release del crate). DC48 no cambia.

---

## 2. Lotes

| Orden | Lote | Dónde | Decisiones | Invariantes | Progreso |
|---|---|---|---|---|---|
| 0 | Contrato | Documentos | DC47 a DC54 | K14, y ajustes en §2, K2, K9 a K13 y K15 | ✅ Hecho (13 de Diciembre de 2026) |
| S1 | Spikes: Vite, Safari con la líder en segundo plano, lo que cruza el límite | Fuera del repo | DC48, DC50, DC52 | — | ✅ Hecho (13 de Diciembre de 2026) |
| 1 | El paquete y sus pruebas: el esqueleto, el crate del export, el armado y la CI | `packages/zemdb` y CI | DC47, DC52, DC53 | — | ✅ Hecho (13 de Diciembre de 2026) |
| 2 | Los valores de la página en el despachador | client | DC48 | K14, K2, K15 | ⬜ |
| 3 | El codec de objetos de JavaScript en el Worker | client | DC48, DC42 | K14, K2, K9, K12, K15 | ⬜ |
| 4 | El paquete: el cliente, las salas, las tablas, los errores, el token y las claves | `packages/zemdb` | DC49, DC50, DC51, DC54 | K2, K9, K14, K15 | ⬜ |
| 5 | El paquete: `watch` | `packages/zemdb` | DC49 | K9, K10, K14, K15 | ⬜ |
| 6 | El ciclo de vida de la página | `packages/zemdb` | DC50, DC54 | K2, K10, K11, K13, K15 | ⬜ |
| 7 | La aceptación: la app de referencia en TypeScript, con Vite | `packages/zemdb` (pruebas) | DC52, DC53 | K14 (y prueba K1, K4, K9 y K11 por el paquete, sin cambiarlas) | ⬜ |
| S2 | Safari: la página de aceptación del paquete | Fuera del repo | DC53 | — | ⬜ |
| 8 | Revisión de cierre y cierre | Documentos (y lo que pida la revisión) | Todas | Las de §3.11 que toca 4.6 | ⬜ |

**Orden.**
- El Lote 0 va primero: solo documentos, con su revisión cruzada. Las *Propuestas* se confirman antes del Lote 1.
- El paso S1 va antes del 1 (la pregunta 1), del 2 (la pregunta 3: qué variantes tiene `PageValue`) y del 6 (la pregunta 2).
- El 1 antes de todos (las pruebas); el 2 antes del 3 (el codec arma comandos con valores de la página); el 3 antes del 4; el 4 antes del 5 y del 6; el 5 antes del 6 (la restauración de los `watch`); el 7 después del 6; el paso S2 después del 7; el 8 al final.

**Tamaño estimado** (líneas de producción, Rust y TypeScript): 1, unas 80 (el crate del export y el script del Worker; lo demás es armado y pruebas); 2, unas 220; 3, unas 280; 4, unas 300; 5, unas 150; 6, unas 250; 7, sin producción. Un lote que se pasa de 300 se parte.

**Chequeos de cierre de cada lote:** los de `docs/METODOLOGIA.md` §4 (regla 4), con el de wasm32 del cliente con `--features wasm`; los del arnés del navegador en los lotes que tocan el cliente en wasm32; desde el Lote 1, los del paquete: `npm run build`, `tsc --noEmit`, sus tests de Node y su suite de Playwright en Chromium (Firefox, en la CI); las mutaciones inversas; y la revisión de delta.

**Checklist propio.** Además del de 4.5 (§2 de su plan), en lo que toque:
- Ningún valor cambia al cruzar el límite, salvo las excepciones de INV-K14; un valor que no se puede representar es un error tipado que nombra la tabla y la columna, nunca un valor redondeado ni reemplazado.
- Ninguna escritura ni `discard` se manda dos veces desde la página (DC54).
- Lo que retiene la página por cada `watch` es su último valor (INV-K15); por cada llamada, su promesa hasta su respuesta.
- El claro de una columna cifrada llega a la aplicación y a ningún otro lado: el paquete no lo guarda fuera del último valor de un `watch` ni lo registra (INV-K9).
- Un mensaje de la página que no es del codec no hace entrar en pánico al Worker (DC42).

### Lote 0 · Contrato · ✅ Hecho (13 de Diciembre de 2026)
**Objetivo:** el contrato contra el que se revisa cada lote de 4.6. Solo documentos.

**Qué se hace:**
- **Este plan,** con DC47 a DC54 (*Propuestas* al escribirlo; adoptadas el 13 de Diciembre de 2026), los spikes (§1.2) y la revisión de cierre (§3).
- **`INVARIANTES.md`, versión 73:**
  - **§2:** el paquete de JavaScript, en la página, es parte de la aplicación; lo que la página le pide al navegador (`persist()`, que su prerender difiera los Web Locks y los eventos `pagehide`, `freeze` y `pageshow`).
  - **INV-K14:** el enunciado con la resolución contra el esquema en la líder (DC48), los errores (`InvalidOperation` al escribir, `OutOfRange` al leer), `Uuid` en cualquier caso al escribir, el `Date` inválido y el modo `int64` por página; *Sostenida por*, con los lotes de 4.6.
  - **El resumen:** las partes de 4.6 en K2 (los errores sin mandar nada, y el paquete que no repite, DC54), K9 (la clave y el claro en el codec y en la página), K10 (`watch` por el paquete y su restauración), K11 (`freeze` y el `error` del Worker), K12 (los mensajes del codec de objetos), K13 (la vuelta con otro Worker), K14 y K15 (los topes del codec y lo que retiene la página), 🆕 con su lote.
  - **§1.6:** las decisiones hasta DC54.
- **El plan de la fase:** DC47 a DC54 en la tabla de decisiones (*Propuestas* al escribirlo); la nota en DC14 (los valores que resuelve la líder, el modo `int64` por página y los códigos del paquete); 4.6 en curso, con el enlace a este plan (encabezado, §4, §4.6 y §8).
- **`ROADMAP.md`:** 4.6 en curso, con el enlace a este plan.
- `ARCHITECTURE.md` no cambia: describe comportamiento implementado. Cada lote suma lo suyo en §11.

**Entrega:** `docs: plan Fase 4.6 with its batches and the decisions of the JavaScript API, and adjust the client contract for it (Fase 4.6, Lote 0)`.

**Avance de la revisión cruzada.**
1. **Primera ronda: 1 bloqueante, 13 ajustes y 8 menores, corregidos.**
   - **El bloqueante:** un `Timestamp` fuera del rango de `Date` no tenía regla en el modo `bigint` (DC48 decía "en el modo `number`", e INV-K14 se leía en los dos): ahora es `OutOfRange` en los dos modos, y solo el `Int` depende del modo.
   - **Los ajustes:** los topes de DC42 en el codec de objetos, antes de copiar, para que un comando de la página de la líder tenga los mismos que uno de un seguidor; lo que el codec retiene para nombrar la tabla de un `OutOfRange`, y cuándo lo suelta; los valores que no son de una columna (las secuencias de `RoomStatus`, como `bigint`, y el `limit`); `-0` solo por `Value::from(f64)`; los strings que no son valores (nombres e ids), con surrogates sueltos, `Config`; `undefined`, como ausente; un `watch`, resuelto al suscribir y al restaurar, y el error de una resolución que cruza un descarte; la vuelta del bfcache frente al relevo (la comparación del último valor en el paquete, las salas con su `close` o su `discard` en vuelo, el listener del Worker viejo y el tope de lo que espera); el mapeo de los errores, en Rust con un `match` sin comodín, en el Lote 3, y los `details` de `PrecheckFailed`; las invariantes de la tabla de lotes y del resumen, alineadas (K12 suma 4.6); el test del `Uuid` del Lote 2, que no podía ver las minúsculas, y las formas que se aceptan; el prerender en Safari, que no se vio, sin que el diseño dependa de eso, con otro intento en el paso S2; y la pregunta 3 del paso S1, antes del Lote 2.
   - **Los menores:** `pageshow` llega al volver; "un `Date` válido" alcanza; las columnas de un escaneo con `columns`; qué exporta el crate en el Lote 1; los archivos del Lote 4; `persist()` después de la activación; `Config` frente a `InvalidOperation` en el codec; la lista de lo que conserva el *structured clone* en §2.
2. **Segunda ronda, acotada a las correcciones de la primera: sin bloqueantes, 4 ajustes y 7 menores, corregidos.**
   - **Los ajustes:** el `Uuid` acepta lo que acepta `Value::parse_uuid` (también 32 dígitos sin guiones); el `limit` de un escaneo, a lo sumo `u32::MAX` en wasm32, sin truncar; los topes del codec de objetos, en bytes UTF-8 exactos, que son a lo sumo los del binario; y lo que espera una restauración, sin el plazo de 10 s del seguidor (que era el de su `Open`), con su tope de 1024 llamadas e `InUse` como en el seguidor, sin contar bytes.
   - **Los menores:** el `Left`, que el codec de una página no ve; un error igual al último, que tampoco se publica al volver; `undefined` en los campos opcionales; el resto de `RoomStatus`; de dónde sale la lista de códigos que cruza el test del Lote 4; el Lote 7, que prueba K1, K4, K9 y K11 sin cambiarlas; y dónde vive `TABS_PROTOCOL_VERSION`.
3. **Tercera ronda, acotada a las correcciones de la segunda: sin bloqueantes, 2 ajustes y 2 menores, corregidos.**
   - **Los ajustes:** la restauración no termina sola con una líder que no corre: espera con ella, el límite que DC46 ya acepta, que acotan `freeze` y la salida de Safari; y el `InUse` de la llamada 1025, que arma el paquete, con su forma, la doc de la variante, y sin contar `shutdown()` ni el `close()` de un `Watch`.
   - **Los menores:** el `limit`, en el punto de lo que se escribe de INV-K14; los dos modos del worker, `connected` y el worker que falta, en `RoomStatus`.
4. **Cuarta ronda, acotada a las correcciones de la tercera: sin bloqueantes, 3 ajustes y 4 menores, corregidos.**
   - **Los ajustes:** con una líder que no corre antes de contestar, el `Open` de la restauración vence a los 10 s con `InUse` (no espera con ella), y las llamadas esperan con ella solo si deja de correr después; `shutdown()` durante una restauración, en sus dos casos (el `Open` en vuelo, o la despedida, que puede esperar a una líder que no corre), y lo que reciben las llamadas en cola (`Terminated`); y el orden de las notas de las rondas 2 y 3.
   - **Los menores:** el `limit`, que convierte el Worker de la página, con `Config` sin columna; el `InUse` del paquete, documentado en su tipo de TypeScript y no en `ClientError`; el `Watch` cerrado durante la restauración; y los nombres de las propiedades, en camelCase.
5. **Quinta ronda, acotada a las correcciones de la cuarta: sin bloqueantes, 2 ajustes y 3 menores, corregidos.**
   - **Los ajustes:** `lastError`, que quedaba en snake_case en dos lugares; y `shutdown()` con el `Open` contestado, que solo se despide si sigue a una líder (si lidera, o no tiene líder, se apaga sin esperar).
   - **Los menores:** una líder que deja de correr después de contestar la búsqueda deja esperando también al `Open`; los dos casos valen con `share`; y camelCase en las dos direcciones, también en las opciones de `open` y en `details`.
6. **Sexta ronda, acotada a las correcciones de la quinta: sin bloqueantes ni ajustes, y 1 menor (la nota de la cuarta ronda, que había tomado una corrección de la quinta), corregido. Verde.**

### Lote 1 · El paquete y sus pruebas · ✅ Hecho (13 de Diciembre de 2026)
**Objetivo:** el esqueleto del paquete, que arma y carga el Worker del SDK con el codec binario de hoy, y su paso en la CI. Sin la API de DC49.
**Archivos:** `packages/zemdb/` (`package.json`, `tsconfig.json`, `build.sh`, `src/worker.ts`, `crate/`), `packages/zemdb/test/`, `.github/workflows/ci.yml`.
**Tests exigidos:** el Worker del paquete carga y contesta el `ClientId` de un `Open` en Chromium y Firefox; un mensaje antes de que cargue el wasm no se pierde; `build.sh` falla con versiones distintas de `wasm-bindgen`.
**Interacciones a revisar:** el `build.sh` del arnés (la misma verificación de versiones), el job `browser` (el servidor de pruebas compartido), el cache de Playwright de la CI, el script del Worker sin *top-level await* (DC52), y el perfil de release del crate (el paso S1 midió 2,51 MB y 768 KB con gzip con `opt-level = 3`, y 2,00 MB y 575 KB con `"z"`: el lote elige uno y anota el peso).

**Hecho** (13 de Diciembre de 2026).
- **Qué entró.**
  - **El paquete** `packages/zemdb/` (`zemdb`, `"private": true`, `"files": ["dist"]`): `package.json` (TypeScript 6.0.2 y Playwright 1.63.0, el del arnés, con su lock), `tsconfig.json` (ESM con sus `.d.ts`; `lib` del Worker por ahora: la página, con el DOM, en el Lote 4), `build.sh` y un `README.md`.
  - **`src/worker.ts`**, unas 30 líneas: guarda los mensajes desde su primera línea, carga el wasm con `new URL('./zemdb_bg.wasm', import.meta.url)` dentro de una función (sin *top-level await*, DC52), y arranca el punto de entrada con esos mensajes primero, en su orden, entregándole la lista (no se queda con ninguno: un mensaje puede traer un buffer grande). Un error de la carga o del arranque se lanza en una tarea propia, para que llegue a la página como el `error` del Worker (un rechazo de una promesa queda en la consola del Worker): es el `error` de DC50, que el Lote 6 maneja.
  - **El crate `zemdb-js`** (`crate/`), unas 15 líneas: un solo export, `start`, sobre `zemdb_client::dispatch::start_worker`, que lanza el error del cliente si no arranca.
  - **El perfil de release:** `opt-level = 3`, LTO y una unidad de código. El wasm pesa 2.531.972 bytes, y 768.390 con `gzip -9` (lo que midió el paso S1). Se eligió antes que `"z"` (2,00 MB y 575 KB) porque el trabajo del Worker es de CPU (decodificar y aplicar snapshots y lotes, y sus hashes); los 190 KB comprimidos de diferencia se bajan una vez y quedan en el caché.
  - **`build.sh`** (`npm run build`), como DC47: la verificación de versiones del arnés (el mismo `awk` y las mismas tres comparaciones), el crate en release para `wasm32-unknown-unknown`, `wasm-bindgen --target web --out-name zemdb` y `tsc` a `dist/`.
  - **El job `package` de la CI:** instala el CLI de la versión del lock del paquete; `cargo fmt`, `clippy` y `doc` del workspace del paquete en wasm32; arma el servidor de pruebas del arnés; `npm ci`, `npm run build`, `npm run check` (`tsc --noEmit`), los tests de Node, y los del navegador en Chromium y Firefox.
- **Desvíos.**
  - **La forma del workspace:** su raíz es `packages/zemdb/Cargo.toml`, con los miembros `crate` y `test/codec`, y no `crate/` solo, como dice DC47. Es la forma de `tools/browser`, que DC47 da de modelo, y con un solo lock los bytes del codec binario son los mismos en la página de prueba y en el Worker. El workspace raíz lo excluye (`exclude`).
  - **Un crate solo de pruebas,** `zemdb-js-test-codec` (`test/codec/`), que DC53 no nombra: la página de prueba arma los comandos y lee los mensajes del codec binario con él (sobre `encode_command` y `decode_message` del cliente, sin lógica propia), hasta que el Lote 3 cambie el codec por objetos de JavaScript y el Lote 4 traiga la API. No se envía en el paquete (`build.sh` arma solo `-p zemdb-js`).
- **Tests agregados.**
  - **En el navegador** (`test/run.mjs`, sobre el servidor de pruebas del arnés con `--www` en un directorio temporal: la página, `dist/` como `/dist/`, y el paquete sin su wasm como `/broken/`; cada caso en un contexto propio):
    - `open`: un `Open` mandado en la misma tarea que crea el Worker, antes de que cargue su módulo, recibe el `ClientId`, y después un `Shutdown` recibe `Done`, sin errores en la consola. En Chromium, en la sesión y en la CI; en Firefox, en la CI.
    - `broken`: un Worker cuyo wasm no carga (404) da el `error` del Worker, y no contesta nada.
  - **En Node** (`node --test 'test/*.test.mjs'`):
    - `build.test.mjs`: una copia de `build.sh` en un árbol propio, con locks y CLI falsos: la misma versión sigue a `cargo`, y otra en el CLI, en el lock del paquete o en el de la raíz falla antes (4 tests).
    - `early.test.mjs`: `dist/worker.js` con un módulo falso del cliente: tres mensajes antes de la carga llegan al punto de entrada, todos y en su orden; después no queda ningún listener, y ningún mensaje retenido (un `WeakRef` y el `gc` de V8).
    - `worker.test.mjs`: `dist/worker.js` no tiene *top-level await* (con el parser de TypeScript), con un test del buscador.
- **Mutaciones verificadas** (cada una hizo fallar un test, y se restauró):
  - `start([])` en lugar de los mensajes guardados, y sin el listener desde la primera línea: `open` (sin respuesta en 20 s) y `early.test.mjs`;
  - guardar solo el último mensaje, darlos en orden inverso, no sacar el listener, y pasarle al punto de entrada la lista del módulo (que la retiene): `early.test.mjs`;
  - no lanzar el error de la carga en una tarea (`void load()`): `broken` (sin `error` en 20 s), en Chromium;
  - en `build.sh`, no comparar el lock de la raíz, no comparar el CLI, y no salir ante una diferencia: el test de cada caso;
  - un `await load()` en el nivel superior de `dist/worker.js`: `worker.test.mjs`.
- **Interacciones revisadas.**
  - **El `build.sh` del arnés:** la misma verificación; `build.test.mjs`.
  - **El servidor de pruebas compartido y el job `browser`:** el job `package` arma el servidor él mismo y lo usa con `--www`; las rutas de la página (`/index.html`, `/page.js`, `/codec/`, `/dist/`, `/broken/`) no chocan con las del router (`/rooms/`, `/admin`) ni con `/harness/`, y el servidor da el wasm como `application/wasm`. Lo ejercitan `open` y `broken`.
  - **El cache de Playwright de la CI:** una clave propia, con el hash del lock del paquete; la misma versión 1.63.0 que el arnés.
  - **El script del Worker sin *top-level await* (DC52):** `worker.test.mjs`.
  - **El paso de los mensajes tempranos al punto de entrada:** sacar el listener y llamar a `start` van en la misma tarea, así que ningún mensaje cae entre los dos; `start_worker` toma los guardados y después fija su `onmessage`, también en esa tarea. `early.test.mjs` y `open`.
  - **La memoria de lo guardado:** los mensajes antes de la carga (cada uno, hasta un comando entero) no quedan en el Worker después del arranque; `early.test.mjs`.
  - **El `error` del Worker (DC50):** un wasm que no carga llega a él; `broken`. Que un rechazo sin manejar no llegue se vio en Chromium; en Firefox corre solo el caso positivo.
  - **El workspace raíz:** `packages/zemdb` en su `exclude`; los comandos de cargo de la raíz no lo arman, y su `Cargo.lock` no cambia.
  - **Las versiones del lock del paquete:** salen del de la raíz (el lock se armó copiándolo, y cargo sacó lo que no usa), así que el módulo se compila con las mismas que prueba la raíz; `build.sh` compara solo `wasm-bindgen`, como el arnés, y la CI no usa `--locked`, como el arnés.
  - **`.cargo/config.toml` de la raíz** (el runner de wasm32) rige en el paquete: no tiene tests en wasm32, así que no cambia nada.
  - **`rust-version`:** el job `msrv` es de la raíz; el workspace del paquete declara 1.85 sin un job que lo verifique, como el arnés.
- **Revisión de delta:** un agente aparte, de contexto fresco y solo lectura. Sin bloqueantes; 2 ajustes y 7 menores.
  - **Los ajustes, corregidos:** el caso `open` mandaba un solo mensaje temprano, así que "todos" y "en su orden" no tenían test; y sacar el listener no tenía test, y el script retenía la lista de los mensajes tempranos toda la vida del Worker. Los dos, con `early.test.mjs` y la lista entregada al punto de entrada.
  - **Los menores:** la forma del workspace y el crate de pruebas (anotados arriba, en *Desvíos*); las versiones del lock y `rust-version` (anotadas en las interacciones); `cargo doc` del workspace del paquete, sumado al job; en qué navegador se verificó la mutación del `error` (anotado); un comentario sobre por qué el `Open` de `open` llega antes de la carga; el directorio temporal del runner, que quedaba si el armado fallaba a medias (corregido); y `npm run check`, que necesita el paquete armado (está en el README, y la CI respeta el orden).

### Lote 2 · Los valores de la página en el despachador · ⬜
**Objetivo:** `PageValue` en los comandos de las tablas y de `watch`, y su resolución contra el esquema en el despachador (DC48), con la versión del protocolo entre pestañas.
**Archivos:** `crates/client/src/dispatch/` (`command.rs`, `mod.rs`, un módulo nuevo para la resolución), `crates/client/src/api/table.rs` (el acceso a las columnas), `dispatch/codec.rs` (`TABS_PROTOCOL_VERSION`).
**Tests exigidos:** cada tipo de columna con cada valor de la página, aceptado o `InvalidOperation` con la tabla y la columna; un `NaN` en la clave; un `number` no seguro en `Int`; un `Date` inválido; un `Uuid` en mayúsculas, en minúsculas y en 32 dígitos sin guiones que dan el mismo `Value::Uuid`, y uno con llaves o `urn:`, `InvalidOperation`; un `-0` en un `Float` que se guarda como `0` (una mutación que construye `Value::Float` directo lo hace fallar); un `watch` resuelto al suscribir, que sigue con su valor tipado; una columna agregada entre dos escrituras, resuelta con el esquema nuevo; un seguidor cuyos valores resuelve la líder; los bytes del codec, con su test que fija los bytes y la versión subida.
**Interacciones a revisar:** la validación de la fachada (DC32), el pre-chequeo, el cifrado de una columna (se resuelve antes de cifrar), los cambios de esquema en vuelo, la restauración del relevo (que manda otra vez `watch` con valores de la página, y los resuelve otra vez), el tope de un comando con los valores de la página en el binario (DC42), un descarte o una encarnación nueva entre la resolución y la fachada.

### Lote 3 · El codec de objetos de JavaScript en el Worker · ⬜
**Objetivo:** `start_js_worker`, con la lectura de un mensaje de objetos y su publicación (DC48), sobre la misma pestaña.
**Archivos:** `crates/client/src/dispatch/worker.rs` y un módulo nuevo para el codec, sus tests unitarios en wasm32. `zemdb-js` pasa a llamar a `start_js_worker`.
**Tests exigidos:** ida y vuelta de cada tipo en los dos modos; un `Uuid` que se lee en minúsculas; `OutOfRange` en una respuesta y en un valor de `watch`, con la tabla y la columna, para un `Int` en el modo `number` y para un `Timestamp` en los dos modos; un surrogate suelto en un valor (`InvalidOperation`) y en un nombre de tabla o de columna (`Config`); un `bigint` fuera de i64; `undefined` en una fila, en los cambios y fuera de ellos; los topes de bytes y de columnas, antes de copiar; un mensaje que no es del codec, sin pánico ni respuesta; uno con id que no convierte, `Config`; la clave al lado del comando; un `RoomStatus` con sus `bigint`, sin worker (`null`) y con él (sus dos modos, `connected` en `null` y el `lastError`); un `limit` mayor que `u32::MAX`, `Config`; `{ limit: undefined }`, ausente; los topes medidos en bytes UTF-8, con un string de caracteres de 3 bytes; cada variante de `ClientError`, `Rejection` y `Violation` con su código y sus `details`; lo retenido para nombrar la tabla, que se suelta en cada caso de DC48.
**Interacciones a revisar:** el *panic hook* y la marca, los mensajes que llegan antes, `names` y el `Open`, las claves y la resuscripción de los `watch` de la sala (DC46), lo que retiene el punto de entrada (INV-K15).

### Lote 4 · El paquete: el cliente, las salas y las tablas · ⬜
**Objetivo:** `open`, `ZemdbClient`, `Room` y `Table` sin `watch`, con los errores, el token, las claves, `persist()` y el prerender (DC49 a DC51, DC54).
**Archivos:** `packages/zemdb/src/` (la API, los errores y las opciones), sus tests de Node y de Playwright.
**Tests exigidos:** cada llamada, contra el servidor de pruebas; el tipo de los códigos de error contra la lista del codec (Lote 3); dos llamadas en vuelo que terminan en otro orden; el token pedido y contestado, con una excepción como `null`; una clave que no es AES-GCM; `persisted`; la apertura de una página prerenderizada, que espera a su activación (con un doble de `document.prerendering` en Node).
**Interacciones a revisar:** el `Open` con `share` y la búsqueda de la líder (`InUse`), `Offline`, `RoomClosed` después del `shutdown`, los pedidos de token a varias pestañas (DC46).

### Lote 5 · El paquete: `watch` · ⬜
**Objetivo:** `Watch<T>` con `subscribe`, `getSnapshot` y `close`, y la confirmación de cada valor (DC49).
**Tests exigidos:** la referencia que no cambia sin un valor nuevo; el estado `error` con el último valor; el fin al cerrar o descartar la sala; `close` sin avisos después; un `watch` de React con `useSyncExternalStore` en una página de prueba; el valor en vuelo de a uno.
**Interacciones a revisar:** el modo `live` de la sala mientras hay un `watch` (INV-K18), el relevo de la líder, una clave que llega tarde.

### Lote 6 · El ciclo de vida de la página · ⬜
**Objetivo:** `pagehide`, `freeze`, la vuelta del bfcache con la restauración, el `error` del Worker y la salida de Safari, la opción 1 por el paso S1 (DC50, DC54).
**Tests exigidos:** una escritura en vuelo en `pagehide` da `OutcomeUnknown` y el servidor la ve a lo sumo una vez; la vuelta restaura las salas, las claves y los `watch`, sin repetir un valor igual (también `-0`, `NaN` y `Uint8Array`); una sala con su `close` en vuelo no se restaura; un mensaje del Worker viejo en la cola no se aplica; una llamada durante la restauración espera, y la que pasa las 1024 da `InUse`, mientras un `shutdown()` con la cola llena corta la restauración y responde, y las que esperaban dan `Terminated`; un `Watch` cerrado durante la restauración no se restaura; en Safari, la opción 1 (en el paso S2: la página que vuelve después de 180 s oculta restaura lo suyo y sigue a la nueva líder); con una líder congelada (en Chromium, por CDP), la restauración espera y termina cuando el Worker de ella termina en `freeze`; un error igual al último no se publica otra vez; `freeze` en el Chromium propio; un pánico del Worker deja el cliente `Terminated`; con la opción 1 de DC50, una página oculta más que el plazo suelta el directorio y otra lidera (donde no hay `freeze`; en la CI, con la visibilidad simulada y un plazo corto), y una que se muestra antes del plazo no lo suelta.
**Interacciones a revisar:** el relevo de DC46 (la página de la líder que se va), el par `pagehide` de 4.5, el `shutdown` de la aplicación durante una restauración, una líder que no corre durante una restauración (DC46, *Una pestaña que no corre*).

### Lote 7 · La aceptación · ⬜
**Objetivo:** el criterio de §4.6 del plan de la fase (DC53), sin producción.
**Qué se hace:** la app de referencia en TypeScript con Vite, sus escenarios de §6 del plan de la fase (los de varios miembros con el cliente nativo del arnés), la recarga, `notes` que no viaja en claro, y la ida y vuelta de INV-K14 al azar; la página de aceptación para el paso S2.

### Lote 8 · Revisión de cierre y cierre · ⬜
**Objetivo:** la revisión de cierre (§3) y los documentos.

---

## 3. Revisión de cierre

Con dos revisores de contexto fresco y solo lectura (`docs/METODOLOGIA.md` §6): **el codec y el despachador** (INV-K14, K2, K9, K12, K15, con el código de Rust de los Lotes 2 y 3) y **el paquete** (INV-K2, K9, K10, K11, K13, K14, K15, con el TypeScript de los Lotes 4 a 6 y las pruebas del 7). Cada uno contra las tres condiciones de `INVARIANTES.md` §1.4. Si no sale en verde, sus rupturas se arreglan en lotes nuevos de 4.6.

---

## 4. Seguimiento

**Avance:** DC47 a DC54, adoptadas por el dueño del proyecto el 13 de Diciembre de 2026, sin cambios. El paso S1, hecho el 13 de Diciembre de 2026 (§1.2.1): la opción 1 de DC50 en Safari, y DC52 precisada. El Lote 1, hecho el 13 de Diciembre de 2026: el paquete, su Worker y sus pruebas, con el job `package` de la CI. Sigue el Lote 2. El Lote 0 escrito el 12 de Diciembre de 2026, con su revisión cruzada en verde en su sexta ronda (1 bloqueante, 13 ajustes y 8 menores en la primera; 4 ajustes y 7 menores en la segunda; 2 ajustes y 2 menores en la tercera; 3 ajustes y 4 menores en la cuarta; 2 ajustes y 3 menores en la quinta; y 1 menor en la sexta, corregidos).

**Backlog abierto por 4.6:** ninguno todavía.
