# Por qué Postgres hace el doble con un commit a la vez

**Fecha:** 28 de Noviembre de 2026 · Sigue al [análisis de las escrituras](2026-11-analisis-escrituras-servidor.md) y a su [resumen](2026-11-escrituras-resumen.md) · **Datos crudos:** [`tools/perf/results/escrituras/`](../../tools/perf/results/escrituras/) (`fsync-gap.jsonl`, `floors.jsonl`, `syscalls.txt`, `postgres.jsonl`)

Dos preguntas que dejó la comparación con PostgreSQL 16 en la misma VM: por qué su `fsync` es más rápido, y por qué en memoria hace el doble. Las dos tienen la misma respuesta: **ZemDB hace el mismo trabajo de disco y poco trabajo propio, pero reparte cada commit entre tres hilos, y Postgres lo hace entero en uno.**

## 1. El `fsync` no es más rápido en Postgres: lo llama más seguido

- **El disco de esta VM responde más lento cuanto más espaciados llegan los `fsync`.** Un programa mínimo que escribe 254 bytes y llama a `fdatasync`, con una pausa entre llamadas (mediana de 1.500 llamadas, promedio de 2 pasadas):

  | Pausa entre `fsync` | Agregando al archivo (como ZemDB) | Sobre espacio ya reservado (como Postgres) |
  |---|---|---|
  | 0 µs | 200 µs | 125 µs |
  | 100 µs | 249 µs | 210 µs |
  | 200 µs | 302 µs | 280 µs |
  | 500 µs | 374 µs | 367 µs |
  | 1.000 µs | 449 µs | 425 µs |

- **Los dos servidores caen sobre esa curva.** Con un commit a la vez:

  | | Un commit | Su `fsync` | Lo demás (la pausa) | Lo que predice la curva |
  |---|---|---|---|---|
  | Postgres | 274 µs | 179 µs (`pg_stat_wal`) | 95 µs | ~210 µs |
  | ZemDB | 542 µs | 332 µs (las sondas) | 210 µs | ~300 µs |

- **Los 118 µs de `pg_test_fsync` son el punto de pausa cero** de la curva, no lo que Postgres obtiene trabajando.
- **Con 64 en vuelo el `fsync` de los dos tarda lo mismo:** 655 µs Postgres, 639 µs ZemDB. Por eso ahí empatan en 20.000 commits/s.
- **Reservar el archivo de antemano ayuda poco:** entre 20 y 75 µs con pausas cortas, y nada a partir de 200 µs.

Es un círculo: ZemDB tarda 210 µs en todo lo que no es `fsync`, entonces cada `fsync` encuentra el disco más frío y tarda 150 µs más. Si lo demás bajara a los 95 µs de Postgres, la curva da un `fsync` de unos 230 µs y un commit de unos 325 µs: cerca de 3.000 commits/s en lugar de 1.840. Es una estimación.

**Lo que no sé:** por qué el disco se comporta así. Reemplazar la pausa por un lazo que mantiene el núcleo ocupado baja el `fsync` de 432 a 285 µs, así que una parte es el núcleo virtual que se duerme mientras espera. El tamaño del efecto es probablemente propio de esta VM; en un disco de red como EBS, donde el `fsync` tarda 1 ms o más, pesa mucho menos.

## 2. En memoria: el trabajo de más es coordinar hilos

Tres pedidos distintos a ZemDB y dos a Postgres, con los archivos en memoria y uno a la vez. Cada fila agrega una capa a la anterior:

| | Ida y vuelta | CPU del servidor | Cambios de contexto |
|---|---|---|---|
| **Postgres** · `SELECT 1` (solo el transporte) | 42 µs | 22 µs | 1,0 |
| **Postgres** · `INSERT` con su commit | 59 µs | 39 µs | 1,0 |
| **ZemDB** · una ruta que no existe (solo HTTP) | 58 µs | 44 µs | 2,0 |
| **ZemDB** · heartbeat (HTTP + autenticar + ir a la sala y volver) | 92 µs | 80 µs | 2,9 |
| **ZemDB** · commit | 147 µs | 139 µs | 5,7 |

(La VM estuvo un 20% más lenta este día que en el análisis original: el commit dio 147 µs y no 120. Las cinco filas son de la misma sesión.)

Los 88 µs de diferencia entre los dos commits se reparten así:

| Tramo | Postgres | ZemDB | Diferencia | Qué es |
|---|---|---|---|---|
| **El transporte** | 42 µs | 58 µs | +16 µs | HTTP/1.1 con hyper y axum contra un protocolo binario leído por un proceso dedicado. |
| **Llegar a la sala y volver** | — | 34 µs | +34 µs | Autenticar el token en cada pedido, decodificar, y pasar el pedido a la tarea de la sala y esperar su respuesta. Postgres autentica una vez por conexión y no le pasa el pedido a nadie. |
| **El commit** | 17 µs | 55 µs | +38 µs | Postgres inserta la fila, actualiza el índice y escribe el WAL en 17 µs. En ZemDB el trabajo propio son unos 8 µs; el resto son los dos saltos al pool de E/S. |

Las llamadas al sistema por commit lo muestran directo:

```text
Postgres    4,5   recvfrom 1,2 · pwrite64 1 · fdatasync 1 · sendto 1 · epoll_wait 0,2
ZemDB      16,1   recvfrom 1 · lseek 1 · write 1 · fdatasync 1 · writev 1
                  + futex 5,5 · write 2,4 · epoll_wait 3,2      <- despertar hilos
```

- **Las cinco llamadas "útiles" son las mismas en los dos:** leer el pedido, escribir el WAL, sincronizarlo, responder.
- **Las otras 11 de ZemDB son coordinación:** `futex` para despertar hilos, `epoll_wait` para dormirse, y unas `write` de más que casi seguro son avisos al runtime (no lo verifiqué una por una). Postgres casi no tiene.
- **La CPU lo confirma:** ZemDB gasta 139 µs de CPU en un commit que dura 147 µs, repartidos en dos núcleos. Postgres gasta 39 µs.

### Por qué cada uno es así

- **Postgres** usa un proceso por conexión. Ese proceso lee el pedido, ejecuta, escribe el WAL, hace el `fsync` y responde, todo seguido. El orden entre transacciones lo dan *locks* sobre memoria compartida, que sin contención cuestan nanosegundos.
- **ZemDB** tiene tres actores por commit: la tarea de la conexión (HTTP), la tarea de la sala (que da el orden total de la sala) y un hilo del pool de E/S (para que un `fsync` no frene a las demás salas). Cada frontera entre ellos es dormir a uno y despertar a otro: 12 + 9 + 13 + 4 µs en el análisis por etapas.

No es un error de diseño: el actor por sala es lo que hace simple el secuenciador, y el pool de E/S fue lo que permitió 1.000 salas con 37 hilos en la Fase 3.12. Pero con un commit a la vez se paga entero.

## 3. Qué se podría cambiar

Ordenado por cuánto recupera según las mediciones. Nada de esto está hecho ni decidido.

| Cambio | Recupera (1 en vuelo) | De dónde sale el número | Costo |
|---|---|---|---|
| **Escribir el WAL sin pasar por el pool** cuando el disco es rápido o no hay `fsync` | ~19 µs en memoria; más con disco, porque el `fsync` llega antes | Variante `tmpfs+inline`: de 120 a 101 µs | Un `fsync` lento vuelve a frenar al hilo que lo hace; habría que decidirlo por configuración o midiendo el disco. |
| **Hacer el commit en la tarea de la conexión**, con un *lock* por sala en lugar de un mensaje al actor | hasta ~16 µs (ida y vuelta al actor) | Etapas `pasar_al_actor` + `volver_al_handler` | Cambia el modelo de concurrencia de la sala; es el cambio grande. |
| **Autenticar una vez por conexión** en lugar de en cada pedido | ~3 µs | Etapa `autenticar` | Chico, pero hay que atar la identidad a la conexión. |
| **Un transporte más liviano que HTTP/1.1 por pedido** | hasta ~16 µs | `SELECT 1` contra la ruta inexistente | Rompe la compatibilidad con proxies y navegadores; no parece valer la pena. |
| **Reservar `active.wal` de antemano** | 20–75 µs del `fsync`, solo si lo demás ya es rápido | La curva de §1 | Chico; cambia la recuperación, que hoy trunca por el largo del archivo. |

Con mucha concurrencia casi nada de esto importa: los saltos de hilo se reparten entre los commits de cada grupo y el disco iguala a los dos.

## 4. Límites

- **Una sola VM, y más lenta este día.** Las comparaciones valen dentro de cada sesión.
- **Postgres no hace la misma tarea** (índice, MVCC, SQL), así que su "commit de 17 µs" es más trabajo que el de ZemDB, no menos.
- **`strace` frena mucho a los dos servidores;** se usó solo para contar llamadas, no para medir tiempos.
- **La causa de la curva del `fsync`** queda sin determinar.
