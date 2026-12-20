# Tests de la revisión de cierre de 4.6

Son los tests que cada revisor de la revisión de cierre de la sub-fase 4.6 escribió en su copia del repo. Esa revisión es el Lote 8 del [plan de 4.6](../../proposals/2026-12-fase4_6-api-javascript.md). Los tests se guardaron como parches contra `99e15e3`, porque las copias vivían en un directorio temporal.

**El resultado:** la revisión salió en verde. No rompió ninguna invariante y no tuvo rupturas Altas ni Medias.
- **Los Bajos de código, cuatro, todos del paquete y de origen (a):** cada uno con un test que falla en `99e15e3`. Los arregla el Lote 8b.
- **Los Bajos de documentos:** los corrigió el Lote 8.

El veredicto por invariante y los Bajos están en la nota **Hecho** del Lote 8; los arreglos, en la del Lote 8b.

**Ya están en la suite:**
- **Los tests del codec y el despachador:** el Lote 8 los trajo con otros nombres, sin el prefijo `review_a_`.
- **Los del paquete:** los trajo el Lote 8b, con sus arreglos (la columna *En la suite*, abajo).

Para usarlos, en una copia en `99e15e3`:

```bash
git apply docs/audits/2026-12-fase4_6-cierre/<parche>.patch
```

Los tests de `codec.patch` corren así:
- los nativos, con `cargo test -p zemdb-client`;
- los de wasm32, con `cargo test --target wasm32-unknown-unknown -p zemdb-client --no-default-features --features wasm --lib`, con `CHROMEDRIVER` y `WASM_BINDGEN_TEST_TIMEOUT=180` (`tools/browser/README.md`).

Los de `paquete.patch` corren en `packages/zemdb`, después de `npm run build`:
- los de Node, con `node --test 'test/*.test.mjs'`;
- los casos del navegador, con `node test/run.mjs --case <caso>`.

Antes de traer un test al repo:
- tiene que salir del formato de la revisión: usa sus nombres (`review_a_*`, `review_b_*`) y comentarios que nombran la revisión;
- hay que renombrarlo y sacarle cualquier código de decisión o de invariante (`GEMINI.md`).

| Parche | Revisor | Test de la revisión | En `99e15e3` | En la suite |
|---|---|---|---|---|
| `codec.patch` | El codec y el despachador (K14, K2, K9, K12 y K15) | `review_a_a_uuid_of_the_length_of_one_whose_bytes_are_not_ascii_is_refused_without_a_panic` (`dispatch/tests/page.rs`, nativo): strings de 32 y 36 bytes que no son ASCII dan `InvalidOperation`, sin el valor y sin pánico | Pasa | `a_uuid_of_the_length_of_one_whose_bytes_are_not_ascii_is_refused_without_a_panic` |
| | | `review_a_a_nan_in_a_column_of_the_key_is_refused_also_in_the_changes_of_an_update`: un `NaN` con tres payloads se rechaza en una columna de la clave dentro de los cambios, y fuera de ella se toma | Pasa | `a_nan_in_a_column_of_the_key_is_refused_also_in_the_changes_of_an_update` |
| | | `review_a_a_date_of_minus_zero_and_at_the_edges_is_its_timestamp`: un `Date(-0)` da 0, y los bordes de ±8,64·10¹⁵ entran; fuera de ellos, se rechazan | Pasa | `a_date_of_minus_zero_and_at_the_edges_is_its_timestamp` |
| | | `review_a_an_insert_whose_key_is_past_2_53_is_applied_and_its_reply_is_its_key` (`tests/dispatch_tests.rs`, nativo): el `insert` con una clave `bigint` de 2⁶⁰+1 se aplica y responde su clave, que la página recibe en el modo `number` como `OutOfRange`; repetirlo escribe otra vez. Es el escenario del Bajo de documentos de K2 | Pasa | `an_insert_whose_key_is_past_2_53_is_applied_and_its_reply_is_its_key` |
| | | `review_a_a_boxed_primitive_is_a_value_of_no_column` (`dispatch/tests/objects.rs`, wasm32): `new Number`, `new String`, `new Boolean`, `Object(1n)` y un `Uint8ClampedArray` dan `InvalidOperation` con la tabla y la columna | Pasa | `a_boxed_primitive_is_a_value_of_no_column` |
| | | `review_a_a_column_named_proto_reads_its_own_value`: una propiedad propia `__proto__` es una columna, en una fila y en una clave | Pasa | `a_column_named_proto_reads_its_own_value` |
| | | `review_a_a_limit_of_minus_zero_is_zero_and_one_of_a_fraction_is_config`: `limit: -0` da 0; `0.5`, `-1`, `NaN`, `Infinity`, `1n` y `'1'` dan `Config` | Pasa | `a_limit_of_minus_zero_is_zero_and_one_of_a_fraction_is_config` |
| `paquete.patch` | El paquete (K2, K9, K10, K11, K13, K14 y K15) | `review_b_session.test.mjs` (Node), sus cinco tests: `pagehide` y `freeze` con un `shutdown` en vuelo terminan el Worker (B2); una restauración cuyo Worker no se puede crear deja el cliente `Terminated` (B3); una sala cuyo `close` responde antes que su `room` no se restaura (el Bajo de tests); una opción `constructor` da `Config` (B4) | **Fallan los cinco**, cada uno por su hallazgo | En `test/session.test.mjs`: `the page that goes away with a shutdown in flight terminates its Worker, and the shutdown is Terminated` (los dos primeros, con los 180 s oculta), `a restoration whose Worker cannot be created ends the client, Terminated` y `a room whose close answers before its room is not restored`; y el quinto, en la lista de `options of another type, or unknown, are Config, without a Worker` (`test/api.test.mjs`) |
| | | `review_b_released` (`test/www/review_b.js`, Chromium): un cliente cuya sala liberó el descarte de otro cliente de la página no la reabre al volver la página (B1) | **Falla**: la sala se reabre | `released` (`test/www/restored.js`), y en Node `a room that another client released is not restored, and its watches end` |
| | | `review_b_quick`: 20 veces seguidas `freeze` y `resume`, sin `share`, sin un `InUse` ni un `Terminated` | Pasa, 2 de 2 | `rounds` (`test/www/restored.js`) |
