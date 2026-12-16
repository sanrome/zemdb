# zemdb, the JavaScript package

The SDK of ZemDB for a web page (the [plan of Fase 4.6](../../docs/proposals/2026-12-fase4_6-api-javascript.md)): the client runs in a dedicated Worker, over the Origin Private File System, and the page talks to it. It is not published on npm in the v0.1: an application uses it by path, or by the `.tgz` of `npm pack` of a commit.

Today it has the API of the page without `watch` (which comes with Lote 5) and without the life cycle of the page (`pagehide`, `freeze`, the return from the *back/forward cache*, the `error` event of the Worker and `onTerminated`, with Lote 6), and the Worker: its script and the module of the client, which take each command of the page as an object of JavaScript, with the codec of objects of JavaScript of the client.

## The API

```ts
import { open, ZemdbError } from 'zemdb';

const client = await open({ server, person, directory, token: ({ clientId, roomId }) => fetchToken(clientId, roomId) });
const room = await client.room('room-1');
const notes = room.table<Note>('notes');
const key = await notes.insert({ id: 1, text: 'a note' });
const note = await notes.get(key); // or null
await client.shutdown();
```

- **`open(options)`** checks the types of its options in the page (an option that is not one, or of another type, is `Config`, before anything else), waits until a prerendered page is shown (`document.prerendering` and `prerenderingchange`), asks the browser to persist the storage of the origin (`navigator.storage.persist()`: its answer is `client.persisted`, and a refusal does not make the open fail), creates the Worker (`new Worker(new URL('./worker.js', import.meta.url), { type: 'module' })`, or the option `worker`) and opens the client in it. Its options: `server`, `person` and `directory`; `share` and `precheck`; `int64`, `'number'` (by default: an `Int` past ±(2⁵³−1) is `OutOfRange` when it is read) or `'bigint'`; `freshness`; the durations, in milliseconds (`writeTimeout`, `backoffBase`, `backoffMax`, `heartbeatInterval`, `retryBase`, `retryMax`, `eventsRetry`, `idleTimeout`); `maxSnapshotBytes` and `maxStreams`; `token`; and `worker`. The Worker checks their values. An open that fails terminates its Worker.
- **`ZemdbClient`:** `clientId`, `persisted`, `room(roomId)` and `shutdown()`, which terminates the Worker once it replies, also if it fails: a later call is `Terminated`, and a call still in flight then fails, a write or a discard with `OutcomeUnknown` and the rest with `Terminated`.
- **`Room`:** `roomId`, `table(name)` (which goes nowhere: the first call checks the name), `setKey(key)` and `removeKey()` (an AES-GCM `CryptoKey` of 256 bits, which goes next to its command; the package neither creates nor keeps keys), `status()` (with `headSeq` and `epoch` as `bigint`, and the `lastError` of its worker as a `ZemdbError`), `sync()`, `setFreshness(mode)`, `close()` and `discard()`.
- **`Table`:** `get(key)`, `scan(scan?)` (`{ from?, to?, backward?, limit?, columns? }`, each bound `{ key, exclusive? }`), `insert(row)`, which gives the key, `update(key, changes)` and `delete(key)`. Rows and keys are objects with their columns by name; the type of a row may be given (`room.table<Note>('notes')`), unchecked.
- **The values:** an `Int` is a `number` or a `bigint`, a `Float` a `number`, a `Timestamp` a `Date`, a `Uuid` a `string` (in lowercase, with hyphens, when it is read), a `Bytes` a `Uint8Array`, a `Bool` a `boolean`, and `null` is `null`; the Worker resolves each against the schema of its table.
- **The errors:** each call that fails rejects with a `ZemdbError` (an `Error`), with its `code`, one of `ERROR_CODES` (the type `ErrorCode`), and its `details`: the room (`roomId`), the constraint and its kind (`violation` and `constraint`), or the table and the column of an `OutOfRange`. A value that does not clone (a function, say) is `InvalidOperation`, and nothing is sent.
- **The token:** the Worker asks the page for the token of a room when it needs one; the page answers with what `token({ clientId, roomId })` gives, and with `null` (no token: a room opens without the network if it has its metadata) without the option, for an exception, or for anything that is not a string.
- **Each call is a message,** which the reply to its id settles: two calls in flight have no order between them. The page keeps each call until its reply, and nothing else; it sends each one once, and never a write or a discard again.

## The pieces

- **`src/index.ts`**, the API (above); **`src/channel.ts`**, the messages between the page and its Worker (each call with an id of its own, until its reply, and the answers to the requests of tokens); **`src/errors.ts`**, `ZemdbError` and the codes. `tsconfig.json` compiles them with the types of the DOM; `package.json` exports `dist/index.js`, with its declarations.
- **`src/worker.ts`**, the script of the Worker, which the page creates as a module. It keeps the messages of the page from its first line, since a message without a listener is lost, loads the module of the client (`zemdb_bg.wasm`, next to it) and starts its entry point with those messages first, in their order, handing the list over: it keeps none of them afterwards. The load waits inside a function, not at the top level: `vite build` emits a Worker as a classic script (an `iife`) by default, and a top-level `await` fails its build. If the module does not load, or the entry point does not start, the error is thrown in a task of its own, so that the page gets the `error` event of the Worker (a rejected promise would only reach the console of the Worker).
- **`crate/`**, the crate `zemdb-js`: two `#[wasm_bindgen]` exports, `start`, over the entry point of the client in a Worker with the codec of objects of JavaScript (`zemdb_client::dispatch::start_js_worker`), and `errorCodes`, the codes of the errors that reach the page (`zemdb_client::dispatch::ERROR_CODES`). It lives outside the client, so that a Rust application in wasm32 that links the client does not bring the exports; all its logic lives in `zemdb-client`.
- **`Cargo.toml`**, a Cargo workspace of its own, outside the workspace of the root (its `exclude`), as the browser harness, with its own `Cargo.lock`: the crate. Its release profile, with which the package ships the module: `opt-level = 3`, LTO and one codegen unit, some 2.5 MB, and some 770 KB with gzip.
- **`build.sh`** (`npm run build`), the build into `dist/`: it checks that the version of `wasm-bindgen` is the same in the lock of the package, in the one of the root and in the CLI, and fails before building anything otherwise; it builds the crate in release for `wasm32-unknown-unknown`, binds it with `wasm-bindgen --target web` (`zemdb.js` and `zemdb_bg.wasm`) and compiles the TypeScript with `tsc` (ESM, with its `.d.ts`). `npm run check` is `tsc --noEmit`, once built: the declarations of `zemdb.js` are in `dist/`, which `rootDirs` joins to `src/`.

## The tests

- **In Node** (`node --test 'test/*.test.mjs'`, without a browser):
  - `test/build.test.mjs`: the check of `build.sh`, on a copy of it in a tree of its own with fake locks and a fake CLI: the same version goes on to `cargo`, and another one in the CLI, in the lock of the package or in that of the root fails before it;
  - `test/early.test.mjs`: the script of the Worker in `dist/`, with a fake module of the client: every message that comes before the module loads goes to the entry point, in its order; once it started, the script listens no more and keeps no message (by a `WeakRef` and the collector of V8);
  - `test/worker.test.mjs`: the script of the Worker in `dist/` has no top-level `await` (by the parser of TypeScript);
  - `test/api.test.mjs`: the API in `dist/`, with a fake Worker and doubles of `document` and `navigator.storage`: the options that are `Config`, without a Worker; a prerendered page that waits for its activation before `persist()` and the Worker; `persisted`; the message of each call, posted once, and the reply to its id, also in another order; the errors and their details; a value that does not clone; the key next to `setKey`; the tokens; the shutdown, with the calls in flight, and the Worker that the page no longer listens to; and a call that got its reply, which is not kept (by a `WeakRef` and the collector of V8);
  - `test/codes.test.mjs`: the codes of the type of TypeScript against the list of the codec, which the module of the Worker exports (`errorCodes`), loaded in Node from its bytes.
- **In a browser** (`node test/run.mjs [--browser chromium|firefox]`, with Playwright): it serves, with the test server of the browser harness (`tools/browser/server`, built with `cargo build -p zemdb-browser-server` there), the page of `test/www`, the package of `dist/` as `/dist/`, and the package without its wasm as `/broken/`, and runs each case of the page in a context of its own:
  - `open`: an `open`, posted as soon as the Worker is created, before its module loads, gets the client id, and then a `shutdown` gets a reply without a value, without errors on the console;
  - `refused`: what is not a message gets nothing, and a message whose command does not read, of no command, or that the client does not take before it opens, gets the error `Config`, with its message and its details;
  - `broken`: a Worker whose module does not load has its `error` event, and replies nothing;
  - `api`: each call of the API against the test server, with a room of a table with a column of each type and a unique column, created through its Control Plane, and the tokens of the test server: the values and their types, a read past 2⁵³ (`OutOfRange`), two calls in flight, the scans, a unique column broken, an update of no row, a value of another type and a table that does not exist, the status, the keys (one that is not AES-GCM is `Config`), a closed room (`RoomClosed`), a second open of the directory (`InUse`), a call after the shutdown (`Terminated`), and the mode `bigint`.

  The first three talk to the Worker by its messages, with the codec of objects of JavaScript of the client, as the API does (`crates/client/src/dispatch/objects.rs` and `posted.rs` say their shape).

`npm test` runs both, once `npm run build` ran. The `package` job of the CI runs all of it, in the Chromium and the Firefox of Playwright.
