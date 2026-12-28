# Tests de la revisión de cierre de la Fase 4

Son los tests que cada revisor de la revisión de cierre de la Fase 4 escribió en su copia del repo. Esa revisión es el Lote 2 del [plan de 4.7](../../proposals/2026-12-fase4_7-cierre.md) (DC56). Los tests se guardaron como parches contra `f4c139b`, porque las copias vivían en un directorio temporal.

**El resultado:** la revisión salió en verde en los tres alcances. No rompió ninguna invariante y no tuvo rupturas Altas ni Medias, ni Bajos de código. Tuvo tres Bajos de documentos, que corrigió el Lote 2, y tres observaciones sin test que falle. El veredicto por invariante está en la nota **Hecho** del Lote 2.

**El delta:** `9b90d1d..f4c139b`, sin los commits de la Fase 3.12. `f4c139b` tiene el mismo código que `3e1f9e9`, salvo un comentario de rustdoc. Sobre `3e1f9e9` pasaron la CI entera, en el run 50635638789 (las tres plataformas, con los jobs del navegador y del paquete en Chromium y Firefox), y las versiones largas, en los runs 52320548035 y 50813491624.

**Todos los tests pasan en `f4c139b`:** documentan lo que el código hace, no una falla.

**En la suite, desde el Lote 2b de 4.7, con otros nombres** (sin el prefijo de la revisión):
- los tres de `replica.patch`, con el mismo nombre sin `review_a_`;
- de `worker.patch`, el del `watch` retenido (`a_stream_ended_by_a_discard_or_a_close_and_held_leaves_the_room_opened_again_periodic`); el otro repite el caso raro del de la réplica, y no entró;
- de `navegador.patch`, tres de los cuatro, en `packages/zemdb/test/restore.test.mjs`, con nombres en palabras; el del `removeKey` en vuelo documenta una observación del backlog (`ROADMAP.md` §3, punto 21), y no entró.

Para usarlos, en una copia en `f4c139b`, de a un parche (`replica.patch` y `worker.patch` tocan los dos `facade_write_tests.rs`):

```bash
git apply docs/audits/2026-12-fase4-cierre/<parche>.patch
```

- Los de `replica.patch` y `worker.patch` corren con `cargo test -p zemdb-client --test <archivo> review_`.
- Los de `navegador.patch` corren en `packages/zemdb`, después de `npm run build`, con `node --test test/review_c.test.mjs`.

Antes de traer un test al repo:
- tiene que salir del formato de la revisión: usa sus nombres (`review_a_*`, `review_b_*`, `review_c_*`) y comentarios que nombran la revisión;
- hay que renombrarlo y sacarle cualquier código de decisión o de invariante (`GEMINI.md`).

| Parche | Revisor | Test de la revisión | En `f4c139b` |
|---|---|---|---|
| `replica.patch` | La réplica y el servidor (K1 a K6, K12, K16 y K17; S7, S8, C1, C3, E1, E3, R6, Y4 a Y7 y W1 en lo de 4.1) | `review_a_a_write_whose_reply_is_lost_and_whose_sequence_an_event_rejects_ends_with_the_rejection_after_its_retry` (`live_tests.rs`): una cadena entre 3.12, 4.3 y 4.2. Se pierde la respuesta del commit, el evento `ops` aplica su secuencia rechazada, y el reintento deduplicado termina con el rechazo de la réplica (`RowMissing`), sin nada retenido | Pasa |
| | | `review_a_the_replies_of_grouped_commits_announce_a_schema_that_their_operations_validate_under` (`schema_tests.rs`): con el grupo de commits de 3.12, cuatro escritores y seis recargas del esquema, cada `CommitAck` y el `SyncBatch` desde 0 traen operaciones válidas bajo el esquema que anuncian, y la versión que ve cada escritor no retrocede. Es el test que pedía INV-E3 (DEF-186) | Pasa, 30 de 30 |
| | | `review_a_the_first_heartbeat_of_the_worker_registers_the_replica_before_the_room_is_created_again` (`facade_write_tests.rs`): la causa del test intermitente del punto 20 del backlog | Pasa |
| `worker.patch` | El worker, el transporte y la fachada (K7 a K11, K15 y K18; K2 y K17 en el worker y la fachada) | `review_b_a_write_whose_worker_registered_before_the_room_was_created_again_is_refused_there` (`facade_write_tests.rs`): el mismo caso, con un intervalo de 20 ms. El commit llega a la sala recreada, que lo rechaza (`ClientNotRegistered`), y la escritura termina sin efecto (`Network`) | Pasa, 10 de 10 |
| | | `review_b_a_stream_ended_by_a_discard_or_a_close_and_held_leaves_the_room_opened_again_periodic` (`facade_worker_tests.rs`): un `watch` que terminó por un cierre o un descarte, y que la aplicación sigue reteniendo, no cuenta para el modo de la sala reabierta | Pasa |
| `navegador.patch` | El navegador y el paquete (K13, K14; K2, K9, K10, K11 y K15 en el navegador; S1 a S8 y L7 sobre el OPFS) | `review_c_a_room_that_another_tab_discards_during_the_restoration_ends_its_watch_and_is_not_restored_again` (Node) | Pasa |
| | | `review_c_a_discard_by_another_tab_after_the_watches_went_ends_the_watch_once` | Pasa |
| | | `review_c_a_remove_key_in_flight_as_the_page_goes_away_is_terminated_and_the_restoration_gives_the_key_back`: la observación 1 del revisor | Pasa |
| | | `review_c_a_page_with_no_freeze_hidden_past_the_deadline_during_a_restoration_restores_again_and_sends_a_waiting_write_once` | Pasa |

**Las corridas del coordinador:** los cinco tests nativos pasan en `f4c139b`, cada parche aplicado por separado. Los de Node los corrió su revisor, 76 de 76 con los suyos, con un `dist/zemdb.d.ts` de mentira porque no había wasm.
