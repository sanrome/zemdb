# Escrituras del servidor — resumen visual

La versión corta del [análisis de las escrituras](2026-11-analisis-escrituras-servidor.md). Tiempos en microsegundos (µs): 1.000 µs = 1 ms. Datos crudos en [`tools/perf/results/escrituras/`](../../tools/perf/results/escrituras/).

## 1. Los cuatro casos

Una sala, un commit a la vez.

| Caso | Un commit | Commits/s |
|---|---|---|
| **1. Ideal** (un hilo, sin disco, red ni concurrencia) | 1,4 µs | 702.000 |
| **2. Disco, sin `fsync`** (graba el SO cuando quiere) | 131 µs | 7.600 |
| **3. Archivos en memoria** | 120 µs | 8.300 |
| **4. Disco con `fsync`** (como está hoy) | 542 µs | 1.840 |

## 2. Dónde se va el tiempo

Cada `█` son unos 10 µs.

```text
Caso 3 · memoria (120 µs)
  Fuera del servidor    ████                               35 µs  29%
  HTTP                  ████                               39 µs  32%
  Traspasos de hilo     ████                               38 µs  32%
  El commit en sí       █                                   8 µs   6%

Caso 4 · disco con fsync (542 µs)
  Fuera del servidor    ██████                             57 µs  11%
  HTTP                  ██████                             58 µs  11%
  Traspasos de hilo     ████████                           82 µs  15%
  El commit en sí       █                                  14 µs   3%
  fsync                 █████████████████████████████████ 332 µs  61%
```

- **Con disco, el 61% es esperar al `fsync`.**
- **Sin `fsync`, el commit en sí es el 6%.** El resto es llegar hasta la sala y volver: HTTP y pasar el pedido de un hilo a otro.

## 3. El commit como pseudocódigo

Disco con `fsync`; entre paréntesis, con los archivos en memoria.

```text
commit()                         542 µs   (120)
├─ fuera_del_servidor()           55      (33)   red local, kernel, cliente
└─ servidor()                    487      (87)
   ├─ recibir()                   26      (19)   leer socket, HTTP, rutear, autenticar, decodificar
   ├─ pasar_al_actor()            15      (12)   salto de hilo
   ├─ chequear()                   2,5    (1,9)  cursor, duplicados, esquema, dueño
   ├─ escribir()                 400      (26)
   │  ├─ pasar_al_pool_de_E/S()    7,7    (9,2)  salto de hilo
   │  ├─ registro + write()        4,1    (2,2)
   │  ├─ fsync()                 332      (0,3)
   │  ├─ escribir_en_memoria()     1,1    (1,0)
   │  └─ volver_al_actor()        52      (13)   salto de hilo
   ├─ publicar_y_responder()       3,3    (2,1)
   ├─ volver_al_handler()          6,6    (3,5)
   └─ mandar_confirmacion()       32      (20)   codificar, HTTP, escribir socket
```

## 4. Commits por segundo, según cuántos llegan a la vez

Una sala, el servidor con 2 núcleos.

| Caso | 1 en vuelo | 8 en vuelo | 64 en vuelo |
|---|---|---|---|
| 2. Disco, sin `fsync` | 7.600 | 25.700 | 28.400 |
| 3. Archivos en memoria | 8.300 | 27.500 | 31.500 |
| 4. Disco con `fsync` | 1.840 | 6.900 | 20.800 |

- **Con disco, la concurrencia multiplica por 11:** los commits que esperan se graban con un solo `fsync` (*group commit*).
- **Sin `fsync` el techo es la CPU:** unos 15.000 commits/s por núcleo.
- **El servidor entero con varias salas** (2 núcleos): 23.000–28.000 en memoria, 15.000–22.000 con `fsync`.

## 5. La escalera

| Escalón | Un commit | Commits/s (1 en vuelo) |
|---|---|---|
| Ideal | 1,4 µs | 702.000 |
| El actor de la sala, solo | 12 µs | 78.000 |
| + archivo en memoria y pool de E/S | 51 µs | 19.200 |
| + HTTP (caso 3) | 120 µs | 8.300 |
| + disco sin `fsync` (caso 2) | 131 µs | 7.600 |
| + `fsync` (caso 4) | 542 µs | 1.840 |

## 6. Contra Postgres, en la misma máquina

PostgreSQL 16 con `pgbench`: un `INSERT` de una fila equivalente por transacción, con sentencias preparadas por TCP local, el mismo disco y los mismos 2 núcleos. ZemDB se volvió a medir en la misma sesión (28 de Noviembre de 2026). Commits por segundo:

| | 1 en vuelo | 8 en vuelo | 64 en vuelo |
|---|---|---|---|
| **Disco con `fsync`** · ZemDB | 1.830 | 7.400 | 20.100 |
| **Disco con `fsync`** · Postgres | 3.650 | 14.000 | 20.600 |
| **Sin `fsync`** · Postgres (`synchronous_commit=off`) | 14.700 | 41.200 | 35.100 |
| **Archivos en memoria** · ZemDB | 6.500 | 21.100 | 26.200 |
| **Archivos en memoria** · Postgres | 16.800 | 43.100 | 33.200 |

- **Con un commit a la vez, Postgres hace el doble** (2 veces con disco, 2,6 en memoria). Con carga y disco quedan iguales: manda el disco.
- **La diferencia está en el camino, no en la base de datos.** Un proceso de Postgres lee, escribe y responde sin cambiar de hilo y sin HTTP; en ZemDB eso es el 60–90% del commit.
- **El `fsync` de Postgres no es más rápido: lo llama más seguido.** Este disco responde más lento cuanto más espaciados llegan los `fsync`; Postgres tarda 95 µs entre uno y otro y ZemDB 210 µs, así que a Postgres le cuesta 179 µs y a ZemDB 332 µs.
- **ZemDB hace 16 llamadas al sistema por commit y Postgres 4,5.** Las 5 útiles son las mismas; las otras 11 son despertar y dormir hilos. El detalle está en [por qué Postgres hace el doble](2026-11-escrituras-contra-postgres.md).
- **No es la misma tarea:** Postgres mantiene un índice y MVCC, y ZemDB secuencia y reparte. Es una referencia de orden de magnitud. Los datos de Postgres son una corrida de 12 s por punto.

## 7. Llevado a AWS (estimaciones)

Nada de esto se midió en AWS: son los modelos del análisis con valores típicos de cada disco e instancia.

**Según el disco**, con `fsync`. ZemDB: commits/s ≈ 1.000.000 / (210 + `fsync` en µs); Postgres: 1.000.000 / (155 + `fsync`).

| Disco | `fsync` típico | ZemDB, 1 commit a la vez por sala | Postgres, 1 cliente | Tope del disco para todo el servidor |
|---|---|---|---|---|
| EBS gp3 de fábrica (3.000 IOPS) | 1–2 ms | 450–830 /s | 460–870 /s | ~1.000 `fsync`/s: el límite real con muchas salas |
| EBS gp3 con IOPS pagas (hasta 80.000) | 1–2 ms | 450–830 /s | 460–870 /s | miles de `fsync`/s: mejora el total, no cada sala |
| EBS io2 Block Express | 0,25–0,5 ms | 1.400–2.200 /s | 1.500–2.500 /s | no es el límite |
| NVMe local de la instancia (i4i, c6id, m6id) | 30–100 µs | 3.200–4.200 /s | 3.900–5.400 /s | no es el límite; se borra al detener la instancia |
| La VM de esta medición | 332 µs | 1.840 /s (medido) | 3.650 /s (medido) | — |

**Según la instancia**, el techo de CPU sin esperar al disco:

| Instancia | vCPU | ZemDB, commits/s del servidor entero |
|---|---|---|
| t3.small / t3.medium | 2, a ráfagas | 3.000–6.000 sostenido; ~25.000 mientras tenga créditos |
| c6i.large / m6i.large | 2 | 25.000–30.000 (lo más parecido a lo medido) |
| c7i.xlarge / c7g.xlarge | 4 | 50.000–70.000 |
| c7i.2xlarge / c7g.2xlarge | 8 | 100.000–140.000 |

- **En gp3 de fábrica manda el disco, no la instancia:** con muchas salas donde escribe una persona a la vez, el servidor entero queda cerca de 1.000 commits/s. Supone unas 3 operaciones de disco por `fsync` (el dato y el journal de ext4).
- **Las filas de 4 y 8 vCPU suponen que escala parejo entre salas;** no se midió con más de 2 núcleos. Una sala sola tiene su techo en unos 30.000.
- **Los tiempos de `fsync` de EBS** son valores típicos publicados, no mediciones propias. AWS documenta latencia de milisegundos de un dígito para gp3 y menos de 500 µs en promedio para io2 Block Express.
- **En producción** hay red real y un proxy TLS delante, que no están en estos números.
