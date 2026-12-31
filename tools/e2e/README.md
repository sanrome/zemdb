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

The tests of the browsers also need Node 22, the Chromium and the Firefox of Playwright, and the page of the tabs, built over the package (`packages/zemdb/README.md`). Build it again after a change of the package, of the app or of the page: the tests only check that it is there. From the root of the repository:

```bash
cd packages/zemdb && npm ci && npm run build && npx playwright install chromium firefox
```

```bash
cd packages/zemdb/example && npm ci && npx tsc -p ../../../tools/e2e/page && npx vite build ../../../tools/e2e/page
```

`E2E_BROWSERS` gives the two browsers, `chromium firefox` by default. A machine without Firefox runs them with `E2E_BROWSERS="chromium chromium"`.

The long tests are ignored, and run every week (`randomized.yml`). They take their choices from a seed, which they print: `E2E_SEED` sets the first one, and `E2E_SEEDS` how many.

```bash
cargo test --release -- --ignored --nocapture --test-threads=1
```

## What there is

- `src/process.rs`: a process with its log in a file, which does not outlive its test: it is killed when it is dropped, unless the process of the tests is itself killed. It does not inherit the environment, but for the `PATH` and little else. One that ends by itself, with an error or with a panic in its log fails the test, with the end of its log. It also tells the memory of the process: what it has now, its peak, and the most that it reserved.
- `src/deployment.rs`: a `Deployment`, a server and its proxy on ports and in a directory of their own, `target/e2e/<name>-<pid>-<n>`, which can be killed, stopped and started again on the same data. Caddy makes a CA in that directory, and the clients get it in `SSL_CERT_FILE`: the store of the system is not touched.
- `src/link.rs`: a `Link`, a network in front of a port, which a test breaks and heals: it closes the connections (`cut`), or gives each one a `Rule`, which in each direction mutes it, delays it, limits its rate or closes it after some bytes (`Way`). It does not know what goes through it. `Deployment::link` puts one between a client and the proxy, as a device that loses its network, and `Deployment::start_apart` one between the proxy and the server, where the proxy still answers, with a 502. What a muted connection was sent is not lost: it arrives once the network heals, as TCP would send it again.
- `src/writes.rs`: the `Registry` where a client writes down each write before it makes it, and its end, in a file that outlives a `SIGKILL`. Each write has a mark of its own in the column `write` of its row, by which it is found in the log, without looking into the client; a delete is found by its key, so at most one of those of a key may have been sent.
- `src/verify.rs`: what has to hold at the end of a scenario. `verify` applies the whole log of the room to the reference model of the storage (`crates/storage/tests/common/oracle.rs`), and checks each write and each replica against it: one that was confirmed or rejected is in the log once, with that decision; one that sent nothing is not there; one of unknown end, or of a client that died, is there at most once.
- `src/board.rs`: the schema of the scenarios, with every rule that rejects a write.
- `src/archivist.rs`: the `Archivist`, a client in the process of the test that writes nothing and receives the whole log of the room, straight from the server, whatever happens to the other networks; and `ending`, which waits until every replica is by itself at the head of the server, and gives what `verify` checks.
- `src/bin/client.rs` and `src/device.rs`: a client of a scenario, the facade over a replica on disk, in a process of its own, and the `Device` that gives it orders from the test, by its standard input, as many at once as the test wants. It can be killed and opened again on its directory, and its URL may be that of a network of its own (`Deployment::url_through`). One that fails in an order, or that never answers it, fails the test, with its log.
- `src/bin/ranking.rs`: the reference app of the native SDK (`crates/client/examples/ranking`) as a client in a process of its own. Its devices follow the room with the events, and then a write has to reach a raw event stream: a heartbeat may hide from a replica an event that the proxy holds, and there it cannot.
- `page/page.ts`: the reference app in TypeScript as a client of the scenarios, in a page that Caddy serves under the origin of the server. Its room has the schema of the app, with the marks.
- `page/browser.mjs` and `src/browser.rs`: a `Browser`, driven with Playwright, whose tabs share their storage.
- `src/bin/tab.rs`: the process of a tab, which takes the orders of a `Device` and passes them to its page. It keeps the registry of the writes, which outlives the page. Killed, its tab closes, as when a person closes it.
- `tests/browsers.rs`: browsers and native clients in the same room.
- `tests/saturation.rs`: a client far behind, one behind what the quota prunes, and more streams and more connections than the server takes, each with a long version.
- `tests/harness.rs`, the harness itself, `tests/link.rs`, the network, in front of an echo server and in a deployment, `tests/clients.rs`, the clients, `tests/endings.rs`, their endings, verified against the log, `tests/faults.rs`, the scenarios where the network, the server or a client fails, `tests/verify.rs`, the verification, against logs and registries made up, and `tests/ranking.rs`, the scenarios of the app.
- `tests/limits/`: the limits of the server, against a hostile member of a second room (`Deployment::create_another_room`) and whoever has no token, in HTTP/1.1 and HTTP/2, straight and through the proxy: the largest frame and the largest registration, and one byte more, bodies that lie about their length or never arrive, requests at random to every route, and bodies, responses and streams held on purpose. Meanwhile the clients of the other room write, and at the end they converge and the memory of the server (`Process::until_memory`) is under a bound that follows from its budgets. The seed is fixed, and a failure says it with the case and the request. A third test sends requests without a token whose bodies come after their heads, through the proxy, beside the requests of a member: every one gets its own answer, and none a 502 of the proxy.

## Rules

- **No fixed waits:** a test waits for a condition, with a long deadline (60 s) that only cuts one that hangs. The wait for the quota to prune is the exception, with 180 s: the server applies it every 30 s. No test is retried: one that fails at times is looked into as a defect.
- **`finish` ends a test that passes.** It checks that the server and the proxy still ran and that they stop well, and deletes the directory. A test that fails leaves it, with the logs and the data of the server; the CI uploads it.
