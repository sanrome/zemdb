# ZemDB ⚡🦀

**ZemDB** is a high-performance, low-overhead **Local-First** distributed database engine written 100% in idiomatic Rust under a strict `#![forbid(unsafe_code)]` policy.

It is designed for small-to-medium collaborative groups (2 to 50 clients per room) with 100% primary storage local to each node and an ultra-lightweight coordination server acting as a **monotonic total-order sequencer** and ephemeral mutation buffer.

---

## 📌 Project Status

| Phase | Status | Key Capabilities |
| :--- | :---: | :--- |
| **Phase 1: Domain & Core** | ✅ **Completed** | Pure Zero I/O domain models, Newtypes, positional `CompactRow` tuples, 24-byte `Value`, 40-byte `PrimaryKey`, schema validations, and size-bounded binary protocol. |
| **Phase 2: Storage Engine** | ✅ **Completed** | Asynchronous `StorageEngine` contract, multi-threaded in-memory room isolation, native on-disk Dual-File format (`.snap` + `.wal`), CRC32 checksums, and Zstandard-compressed snapshots. |
| **Phase 2.5 & 2.8: Hardening & Core/Storage Contracts** | ✅ **Completed** | Linear $O(M+N)$ column delta merge, POSIX directory sync (`sync_dir`), physical batch framing in core (`0xBA7C`), Dual-File architecture with in-place WAL truncation, atomic flock pre-rename, non-blocking chunked cursor scans, 1-RTT Commit & Catch-Up protocol, external integration test suites (60 tests passing). |
| **Phase 3: Coordination Server** | ✅ **Completed** | Tokio room actor model (`RoomActor` with bounded channels), single atomic WAL with Exactly-Once idempotency, 4-tier immutable log (Hot RAM -> Warm Disk -> Cold Disk), and Axum binary HTTP endpoints (HTTP/1.1 and HTTP/2 without TLS, behind a TLS-terminating reverse proxy) with an SSE stream that carries the operations of each commit. |
| **Phase 3.5: Hardening, Resiliencia y Contratos** | ✅ **Completed** | Framing de wire protocol (`ZM`, ver `0x01`), snapshots universales `ZMSN` con CRC32, concurrencia CoW sin bloqueos, Snapshot Isolation, relay multipart con BLAKE3, consultas directas `get_by_id`/`scan_by_id`, validación en almacenamiento, LWW estricto, encapsulación de modelos centrales y desregistro binario `DeregisterAck`. |
| **Phase 3.11: Integrity Constraints** | ✅ **Completed** | `UNIQUE` constraints, foreign keys with `ON DELETE RESTRICT`, row owners and immutable tables declared in the schema, with no state on the server: it checks only the declared owner and immutability at commit, and every replica decides the rest while applying the log, in sequence order, rejecting the same operations with the same reason (`ApplyReport`). In-memory constraint indexes, snapshots checked before they are installed or opened, and a reference model that checks both engines without sharing code with them. |
| **Phase 4: Client SDK & 1-RTT Sync** | ✅ **Completed** | A full local replica of each room, with server-authoritative writes that end once (the decision of the replica at its sequence, or an explicit uncertain outcome), local reads without network, snapshots downloaded and uploaded by the designated client, and a worker per room that keeps it fresh (`Periodic`, `Live` over the SSE `ops` event, or `Manual`). A Rust facade (`ZemdbClient` -> `RoomHandle` -> `TableHandle`) with the row owner filled in, a local precheck, end-to-end encrypted columns and live queries (`watch`), over HTTP (`reqwest` with `rustls`). In the browser, the same SDK in WebAssembly in a dedicated Worker over the Origin Private File System, with one tab of each directory leading the others, and a JavaScript package with TypeScript types. No outbox: offline writes are deferred to post-v0.1, so a client without network is read-only. |
| **Phase 5: E2E Verification & Universality** | 🚧 **In progress** | End-to-end integration test suites with network partition simulation and stress testing. Core, storage and client already build for WebAssembly (`wasm32-unknown-unknown`) in CI. |

---

## 🏗️ Workspace Layout

The repository is organized as a Cargo workspace with clean boundary separation and zero circular dependencies:

```text
zemdb/
├── crates/
│   ├── core/           # [zemdb-core] Pure algebraic domain, schemas, types, squashing, and protocol (Zero I/O, WASM)
│   ├── storage/        # [zemdb-storage] Tabular storage engine, ZEM1 on-disk format, WAL, and Zstd snapshots
│   ├── server/         # [zemdb-server] Coordination server, Tokio room actors, tiered room log, and HTTP API (Phase 3)
│   └── client/         # [zemdb-client] Local-First client SDK: replica per room, worker, native and browser transports, facade (Phase 4)
│
├── packages/
│   └── zemdb/          # The JavaScript package: TypeScript API over the client in a dedicated Worker (Phase 4)
├── tools/
│   ├── browser/        # Harness of the tests in a browser (Chromium and Firefox in CI; Safari by hand)
│   └── perf/           # Load generator and measurements of the server
│
├── ARCHITECTURE.md     # Living architectural specification: topology, models, protocol, and ADRs
├── ROADMAP.md          # Phase index (linking each phase plan) and post-v0.1 backlog
├── README.md           # Project entry point and navigation guide
│
└── docs/               # Historical archives and deep technical proposals
    ├── audits/         # Multidisciplinary specialist audit reports (e.g. 2026-09-fase2-audit.md)
    └── proposals/      # Detailed architectural proposals and RFCs (e.g. 2026-09-fase2_5-hardening-proposal.md)
```

---

## 🚀 Quickstart & Verification

### Prerequisites
* Rust 1.85+ to build (2021 Edition); 1.88+ to run the tests, whose dev-dependencies need it (CI checks both)
* Cargo

### Running the Server
The server requires two private secrets of at least 32 bytes each, different from each other. It refuses to start without them:
```bash
export ZEMDB_AUTH_SECRET="$(openssl rand -hex 32)"
export ZEMDB_ADMIN_SECRET="$(openssl rand -hex 32)"
cargo run -p zemdb-server
```
They can also be set in a TOML file passed as the first argument (`auth_secret`, `admin_secret`).

The server defaults of the room lifecycle policy (log retention, client lease timeouts, shutdown of inactive rooms) come from `ZEMDB_*` environment variables or the same TOML file; see [`ARCHITECTURE.md` §5.3](ARCHITECTURE.md#53-configurable-lifecycle-policy-roomlifecyclepolicy) for the variables and their accepted ranges. The snapshot relay is configured the same way: how long a staged snapshot is kept (`ZEMDB_SNAPSHOT_TTL_SECS`), its largest size (`ZEMDB_MAX_SNAPSHOT_BYTES`) and the longest a chunked upload may take (`ZEMDB_SNAPSHOT_UPLOAD_MAX_SECS`); see [`ARCHITECTURE.md` §6](ARCHITECTURE.md#snapshot-relay-storage-acceptance-and-limits). Numeric `ZEMDB_*` variables are parsed strictly: a value that is not a valid number for the setting, or is out of its range, makes the server refuse to start with an error naming the variable (an empty value counts as unset).

### Deploying the Server
The server speaks HTTP/1.1 and HTTP/2 in clear text (h2c) and does not terminate TLS: put it behind a reverse proxy that does. **Without a TLS proxy in front, client tokens and the admin secret travel in clear text.** A minimal [Caddy](https://caddyserver.com) configuration, with automatic TLS certificates and HTTP/2 towards the clients:
```text
db.example.com {
    reverse_proxy 127.0.0.1:8080 {
        transport http {
            keepalive 5s
        }
    }
}
```
The proxy's idle timeout for the connections it reuses (`keepalive`) must be shorter than the server's header timeout (`ZEMDB_HEADER_READ_TIMEOUT_SECS`, 10 s): otherwise the proxy can send a request on a connection the server is closing and answer 502. Keep the server bound to `127.0.0.1` (the default `ZEMDB_HOST`) or to a private network, so that it is reachable only through the proxy. Registration (`/register`) needs no `Authorization` header, so limit connections or requests per client IP at the proxy (for example with a rate-limiting module) or the firewall.

The HTTP edge limits apply to every connection (see [`ARCHITECTURE.md` §7.3](ARCHITECTURE.md#73-http-edge-transport-and-limits)):

| Variable | Default | Accepted | |
|---|---|---|---|
| `ZEMDB_HEADER_READ_TIMEOUT_SECS` | 10 | 1 – 300 | Time to deliver the headers of each request; slower or idle connections are closed. |
| `ZEMDB_BODY_READ_TIMEOUT_SECS` | 60 | 1 – 3,600 | Base time for a request body to arrive in full, extended as data arrives; otherwise HTTP 408 (`RequestTimeout`, retryable). |
| `ZEMDB_BODY_MIN_RATE_BYTES_PER_SEC` | 32,768 | 1,024 – 1,073,741,824 | Minimum body rate: every this many bytes received extend the body's deadline by one second, so a body that keeps at least this rate is never cut (a 16 MiB body may take up to 60 s + 512 s with the defaults), while a trickle is cut close to the base time. |
| `ZEMDB_MAX_CONNECTIONS` | 10,000 | 1 – 1,000,000 | Connections served at once; at the limit new connections wait until one closes. An HTTP/2 connection carries at most 32 requests at once. |
| `ZEMDB_RESPONSE_STALL_TIMEOUT_SECS` | 60 | 5 – 3,600 | Longest a response may wait for the client to take its next 64 KiB frame, or a socket write for the client to accept bytes; then the connection is closed. An SSE stream without events is not waiting, so it is never cut. |
| `ZEMDB_MAX_INFLIGHT_RESPONSE_BYTES` | 268,435,456 | 16,777,220 – 68,719,476,736 | Bytes of sync, commit, snapshot chunk, registration and schema responses held at once until their clients take them; each reserves 16 MiB while it is built. Over it, a sync, chunk, registration or schema request gets HTTP 503 (`Unavailable`, retryable) and a commit is acknowledged without its catch-up. |
| `ZEMDB_MAX_INFLIGHT_RESPONSE_BYTES_PER_CLIENT` | 33,554,440 | 16,777,220 – `ZEMDB_MAX_INFLIGHT_RESPONSE_BYTES` | Part of that budget one client of a room may hold, so a client that does not read its responses cannot leave the other rooms without it. |
| `ZEMDB_MAX_SSE_STREAMS` | half of `ZEMDB_MAX_CONNECTIONS` | 0 – `ZEMDB_MAX_CONNECTIONS` | SSE streams open at once; over it, HTTP 429 (`RateLimited`). A client keeps at most 2 per room: a third ends its oldest. With 0 the event stream is off, and opening one gets HTTP 404 (`EventsDisabled`). |
| `ZEMDB_MAX_SSE_OPS_BYTES` | 67,108,864 | 0 – 68,719,476,736 | Bytes of `ops` events (the operations of each commit, in base64, plus 128 bytes each) that the event streams of all rooms retain at once; an event that does not fit goes out as `head_advanced`, and the client syncs. With 0, every commit goes out as `head_advanced`. |

Request bodies are limited to 16 MiB, and registration (`/register`, unauthenticated) to 64 KiB; a larger body is answered with HTTP 413.

The rooms' file I/O (every commit ends in an `fsync`) runs off the async workers, at most `ZEMDB_IO_THREADS` operations at once (default 16, accepted 1 – 512); the rest wait their turn, so the server's threads do not grow with the rooms (see [`ARCHITECTURE.md` §5.2](ARCHITECTURE.md#52-four-tier-storage-architecture--mutation-lifecycle), *Blocking I/O in the Actor*).

A room whose clients' cursors change writes its client roster at most once every `ZEMDB_ROSTER_PERSIST_SECS` seconds (default 10, accepted 1 – 300), with two `fsync`; a crash loses at most about that much of its changes, which only makes the room keep more of its log, a client register again, or a client need a snapshot it would not have needed (see [`ARCHITECTURE.md` §5.2](ARCHITECTURE.md#52-four-tier-storage-architecture--mutation-lifecycle), *Client Roster Persistence*). On a disk with a limit of operations per second, a longer period leaves more of them for the commits.

Each connection takes a file descriptor. Raise the open files limit of the server process above `ZEMDB_MAX_CONNECTIONS` (it is often 1,024 by default on Linux), for example with `ulimit -n 65536` or `LimitNOFILE=65536` in a systemd unit.

### Using the Client SDK
* **From Rust:** the facade of `zemdb-client` (`ZemdbClient::open`, then `room`, `table`, reads, writes and `watch`; see [`ARCHITECTURE.md` §11](ARCHITECTURE.md#11-client-sdk-core-zemdb-client)). The reference app, a ranking by votes, runs its scenarios against a server in process:
  ```bash
  cargo run -p zemdb-client --example ranking
  ```
* **From a web page:** the package in [`packages/zemdb`](packages/zemdb/README.md), with its API, how to build it (`npm run build`, which needs the `wasm32-unknown-unknown` target and the `wasm-bindgen` CLI of the version in its lock) and its reference app built with Vite (`packages/zemdb/example`). It is not published on npm in the v0.1.
* **Tokens:** the application's backend issues a token per device and room (`generate_client_token`, with the server's `ZEMDB_AUTH_SECRET`), and creates schemas and rooms through the Control Plane (`/admin/...`, Section 7.1 of `ARCHITECTURE.md`).

### Building and Testing
```bash
# Build entire workspace
cargo build --workspace

# Run all unit, integration, and contract tests
cargo test --workspace

# Verify clippy lints with zero warnings allowed
cargo clippy --workspace --all-targets -- -D warnings
```

---

## 📚 Documentation Map

Quick navigation depending on your goal:

* **System Design & Architectural Decisions:**  
  👉 See **[`ARCHITECTURE.md`](ARCHITECTURE.md)** for room topology, server total-order authority, on-disk file formats, and Architectural Decision Records (ADRs).

* **Current Implementation Progress & Checklists:**  
  👉 See **[`ROADMAP.md`](ROADMAP.md)** for the phase index, with a link to each phase plan (Phase 5: [`docs/proposals/2026-12-fase5-plan.md`](docs/proposals/2026-12-fase5-plan.md)), and the post-v0.1 backlog. How phases are planned, reviewed and audited: [`docs/METODOLOGIA.md`](docs/METODOLOGIA.md).

* **Technical Audits & In-Depth Proposals:**  
  👉 Explore the **[`docs/`](docs/)** directory:
  - Multidisciplinary Specialist Audit: [`docs/audits/2026-09-fase2-audit.md`](docs/audits/2026-09-fase2-audit.md)
  - Unified Technical Hardening Proposal: [`docs/proposals/2026-09-fase2_5-hardening-proposal.md`](docs/proposals/2026-09-fase2_5-hardening-proposal.md)
