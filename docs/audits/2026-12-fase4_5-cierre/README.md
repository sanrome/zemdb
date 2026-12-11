# Tests de la revisión de cierre de 4.5

Son los tests que cada revisor de la revisión de cierre de la sub-fase 4.5 (el Lote 16 del [plan de 4.5](../../proposals/2026-11-fase4_5-navegador.md)) escribió en su copia del repo. Se guardaron como parches contra `1d893ec`, porque las copias vivían en un directorio temporal.

**El resultado:** la revisión no salió en verde. Rompió INV-K7 en Safari y en WebKit: el aborto de un pedido de `FetchTransport` no le llega a su `fetch`, y con HTTP/1.1 los pedidos de un cliente se quedan sin conexión.
- **El test de la ruptura es `review_b3_starve`** (`cliente.patch`): en `1d893ec`, en Safari 27.2, una escritura termina `OutcomeUnknown` a los 4026 ms, con 6 streams en la vía (el run 48811159433). En Chromium pasa. Con él fallan, en Safari y en WebKit, `review_b2_seven` y el caso del transporte de `review_b2_limits`.
- **Los demás tests pasan en `1d893ec`,** y son la evidencia de lo que se sostiene, o de un Bajo. `review_b3_request` es una sonda del navegador, no de ZemDB: muestra la causa en Safari y WebKit; con el arreglo no se corrió, y fallaría igual, porque pide a mano, sin el transporte.

El veredicto por invariante, las corridas y los Bajos están en la nota **Hecho** del Lote 16.

**Ya están en la suite** los tests del motor y de las pestañas: el Lote 16 los trajo con otros nombres, formateados y sin códigos de decisión ni de invariante (`GEMINI.md`). Los del cliente los trae el Lote 16b, con el arreglo de la ruptura.

`cliente.patch` trae, además de los tests, **el arreglo que propuso la revisión**, marcado en `fetch_transport.rs` como propuesto: el guard del aborto retiene el `Request` y el `Response` de su `fetch`. Con él, en Safari, pasan `review_b3_starve`, `review_b2_seven`, `review_b2_limits` y la suite `fetch` entera (el run 48811220986). Para ver la falla de `1d893ec`, se sacan las dos líneas `aborting.1.push(…)` de `FetchTransport::request`, que son el arreglo (el `mut` de `aborting` queda de más).

Para usarlos, en una copia en `1d893ec`:

```bash
git apply docs/audits/2026-12-fase4_5-cierre/<parche>.patch
```

Los pasos del arnés de `cliente.patch` corren en sus suites (`review_b`, `b2_streams`, `b2_seven`, `b2_limits`, `b3_request` y `b3_starve`), fuera de las de fábrica, después de `sh tools/browser/build.sh`: en Chromium con `node run.mjs --suites <suite>` (en `tools/browser`), y en Safari con el driver del paso S2 (§1.2.2 del plan).

`pestanas-bc.mjs` no es un parche: es el experimento del revisor de las pestañas para su Bajo 2 (DEF-208, en el plan). Se corre desde la raíz del repo, después de `npm ci` en `tools/browser`, con `node docs/audits/2026-12-fase4_5-cierre/pestanas-bc.mjs [chromium|firefox|webkit] [ejecutable]`: sirve su página en el puerto 9831 e imprime el navegador, su versión y los mensajes que le llegaron a la página. En Safari, que Playwright no trae, se sirven a mano la página del script (`page`) en `/` y su Worker (`worker`) en `/w.js`, y se lee `window.got` en la consola de la página, un par de segundos después de cargarla.

Antes de traer un test al repo:
- tiene que salir del formato de la revisión: usa sus nombres (`review_a_*`, `review_b_*`, `review_c_*`), docstrings en castellano con códigos de invariantes, y no siempre sigue el de `cargo fmt`;
- hay que renombrarlo, formatearlo y sacarle cualquier código de decisión o de invariante (`GEMINI.md`).

| Parche | Revisor | Test de la revisión | En la suite |
|---|---|---|---|
| `motor.patch` | El motor del navegador (S1 a S8, L7, W1, W2 y K16, sobre el OPFS) | `review_a_con_la_semantica_de_safari_ningun_camino_mueve_un_archivo_abierto` (`crates/storage/src/disk/tests/opfs_like.rs`, nativo): con un modo de la capa de prueba que mueve como Safari un archivo que otro handle tiene abierto, ningún camino del motor mueve uno, y la apertura con un handle de otra instancia sobre un archivo de la sala da `FileTaken` sin cambiar nada, y abre con todas las filas una vez soltado. Pasa; lo mata la mutación que renombra la copia de la absorción con su handle abierto | `the_engine_moves_no_open_file_also_with_a_layer_that_moves_it_as_safari_does`, con el modo de la capa (`moves_as_safari`) |
| | | `review_a_otro_handle_sobre_un_archivo_de_la_sala_hace_fallar_la_apertura_sin_tocar_nada` (`crates/storage/src/disk/tests/wasm32.rs`, wasm32): lo mismo sobre la capa del OPFS. Pasa; es el único test del storage en wasm32 que mata la mutación que vacía la lista de los errores de `removeEntry` | `a_file_of_the_room_that_another_handle_has_open_fails_its_opening_and_changes_nothing` |
| `cliente.patch` | El cliente en wasm32 (K1 a K8, K11, K12, K15 y K17), en tres rondas, con corridas en Safari y WebKit | Seis unitarios en wasm32 (`crates/client/src/tests/review_b_fetch.rs`): un cuerpo cortado a mitad, un bloque que no son bytes, un bloque vacío, un `Content-Length` que no es un largo, un cuerpo más corto que su largo, y un stream que falla después de un bloque. Pasan en Chromium | Con el Lote 16b |
| | | `review_b_abort_probe` y `review_b_zombies` (`tools/browser/steps/src/review_b.rs`, suite `review_b`): un pedido soltado con la respuesta en curso cierra su conexión, de tres maneras, y seis streams soltados de a uno no dejan sin conexión a un heartbeat. Pasan en Chromium, en Safari y en WebKit (2 de 2 cada uno) | Con el Lote 16b |
| | | `review_b2_streams` (`review_b2.rs`): cinco maneras de soltar un stream, a mano, por el transporte y por el worker. Una sonda: pasa en Chromium, en Safari y en WebKit, en `1d893ec` | Con el Lote 16b |
| | | `review_b2_seven`: siete salas en `Live` sobre dos streams. Pasa en Chromium; **falla solo en Safari** (`0.0s:4 18.8s:1 19.3s:2`) **y en WebKit** (1 de 2), en `1d893ec`; con el arreglo, pasa en los dos | Con el Lote 16b |
| | | `review_b2_limits`: una respuesta demasiado larga, cortada por el transporte y a mano. Pasa en Chromium; **el caso del transporte falla solo en Safari y en WebKit** (la respuesta se baja entera), en `1d893ec`, y los de a mano pasan; con el arreglo, pasa en los dos | Con el Lote 16b |
| | | `review_b3_request` (`review_b3.rs`): la causa. Un `fetch` de un `Request` que nadie retiene no oye su aborto después de que pasa el recolector. Una sonda del navegador, que no pasa por el transporte: pasa en Chromium; en Safari (1 de 1) y en WebKit (2 de 2) falla, y es lo que muestra la causa | Con el Lote 16b |
| | | `review_b3_starve`: cuatro salas que pasan de a dos de `Live` a `Periodic`, y una escritura que se confirma en menos de 2 s. Pasa en Chromium; **falla en Safari** (`OutcomeUnknown` a los 4026 ms), en `1d893ec` (en WebKit no se alcanzó): es el test de la ruptura; con el arreglo, pasa en Safari y en WebKit | Con el Lote 16b |
| `pestanas.patch` | El Worker y las pestañas (K2, K8 a K11, K13, K15 a K18) | `review_c_a_write_of_a_follower_cut_by_the_shutdown_of_the_leader_ends_once_and_is_one_mutation_id` (`crates/client/tests/tabs_tests.rs`): una escritura de un seguidor que la líder empezó, con su commit sin respuesta, y el `shutdown` de la página de la líder; termina una vez, `OutcomeUnknown`, con un solo id de mutación, y nadie la reintenta. Pasa; lo mata la mutación que devuelve esa escritura como `Again` | `a_write_of_a_follower_cut_by_the_shutdown_of_the_leader_ends_once_unknown_of_one_mutation_id` |
| | | `review_c_a_write_of_a_follower_cut_by_the_shutdown_of_the_leader_ends_once_also_with_threads`: lo mismo con 4 hilos | `a_write_of_a_follower_cut_by_the_shutdown_of_the_leader_ends_once_also_with_threads` |
| `pestanas-bc.mjs` (fuera de los parches) | El Worker y las pestañas, para su Bajo 2 | Un Worker que publica por un `BroadcastChannel` antes y después de `close()`, en la misma tarea, en una microtarea, con `queueMicrotask` y en un timer, con el `postMessage` a la página de control. En el Chromium 153 y 157 de Playwright, como dice la especificación: el Worker que llamó a `close()` sigue publicando a la página, y nada por el `BroadcastChannel` (en el Lote 16, en el 157: `ready`, `bc before close`, `page after close (same task)` y `page after close (microtask)`). En el Firefox y el WebKit de Playwright no se corrió | No: es una sonda del navegador (DEF-208) |
