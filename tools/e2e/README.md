# The end-to-end tests

The tests of ZemDB as it is deployed ([plan of Fase 5](../../docs/proposals/2026-12-fase5-plan.md)): the binary of `zemdb-server` behind [Caddy](https://caddyserver.com), with the configuration of the [`README.md`](../../README.md#deploying-the-server) of the repository, and the clients in processes of their own, over TLS. It is a Cargo workspace of its own, outside the workspace of the root (its `exclude`), with its own `Cargo.lock`. The `e2e` job of the CI runs it, on Linux.

## Running them

They need Linux, where the clients read the CA of the tests from `SSL_CERT_FILE`, and Caddy 2.11.9, in the `PATH` or in `CADDY_BIN`. From the root of the repository:

```bash
cargo build -p zemdb-server
```

```bash
cd tools/e2e && cargo test
```

The binary of the server is the one of `target/debug` of the root, or that of `ZEMDB_SERVER_BIN`: the tests do not build it, so build it again after a change of the server.

## What there is

- `src/process.rs`: a process with its log in a file, which does not outlive its test: it is killed when it is dropped, unless the process of the tests is itself killed. It does not inherit the environment, but for the `PATH` and little else. One that ends by itself, with an error or with a panic in its log fails the test, with the end of its log.
- `src/deployment.rs`: a `Deployment`, a server and its proxy on ports and in a directory of their own, `target/e2e/<name>-<pid>-<n>`, which can be killed, stopped and started again on the same data. Caddy makes a CA in that directory, and the clients get it in `SSL_CERT_FILE`: the store of the system is not touched.
- `src/link.rs`: a `Link`, a network in front of a port, which a test breaks and heals: it closes the connections (`cut`), or gives each one a `Rule`, which in each direction mutes it, delays it, limits its rate or closes it after some bytes (`Way`). It does not know what goes through it. `Deployment::link` puts one between a client and the proxy, as a device that loses its network, and `Deployment::start_apart` one between the proxy and the server, where the proxy still answers, with a 502. What a muted connection was sent is not lost: it arrives once the network heals, as TCP would send it again.
- `src/bin/ranking.rs`: the reference app of the native SDK (`crates/client/examples/ranking`) as a client in a process of its own. Its devices follow the room with the events, and then a write has to reach a raw event stream: a heartbeat may hide from a replica an event that the proxy holds, and there it cannot.
- `tests/harness.rs`, the harness itself, `tests/link.rs`, the network, in front of an echo server and in a deployment, and `tests/ranking.rs`, the scenarios of the app.

## Rules

- **No fixed waits:** a test waits for a condition, with a long deadline (60 s) that only cuts one that hangs. No test is retried: one that fails at times is looked into as a defect.
- **`finish` ends a test that passes.** It checks that the server and the proxy still ran and that they stop well, and deletes the directory. A test that fails leaves it, with the logs and the data of the server; the CI uploads it.
