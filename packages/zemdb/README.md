# zemdb, the JavaScript package

The SDK of ZemDB for a web page (the [plan of Fase 4.6](../../docs/proposals/2026-12-fase4_6-api-javascript.md)): the client runs in a dedicated Worker, over the Origin Private File System, and the page talks to it. It is not published on npm in the v0.1: an application uses it by path, or by the `.tgz` of `npm pack` of a commit.

Today it has the Worker only: its script and the module of the client, which take each command of the page as an object of JavaScript, with the codec of objects of JavaScript of the client. The API of the page comes later in the plan.

## The pieces

- **`src/worker.ts`**, the script of the Worker, which the page creates as a module. It keeps the messages of the page from its first line, since a message without a listener is lost, loads the module of the client (`zemdb_bg.wasm`, next to it) and starts its entry point with those messages first, in their order, handing the list over: it keeps none of them afterwards. The load waits inside a function, not at the top level: `vite build` emits a Worker as a classic script (an `iife`) by default, and a top-level `await` fails its build. If the module does not load, or the entry point does not start, the error is thrown in a task of its own, so that the page gets the `error` event of the Worker (a rejected promise would only reach the console of the Worker).
- **`crate/`**, the crate `zemdb-js`: two `#[wasm_bindgen]` exports, `start`, over the entry point of the client in a Worker with the codec of objects of JavaScript (`zemdb_client::dispatch::start_js_worker`), and `errorCodes`, the codes of the errors that reach the page (`zemdb_client::dispatch::ERROR_CODES`). It lives outside the client, so that a Rust application in wasm32 that links the client does not bring the exports; all its logic lives in `zemdb-client`.
- **`Cargo.toml`**, a Cargo workspace of its own, outside the workspace of the root (its `exclude`), as the browser harness, with its own `Cargo.lock`: the crate. Its release profile, with which the package ships the module: `opt-level = 3`, LTO and one codegen unit, some 2.5 MB, and some 770 KB with gzip.
- **`build.sh`** (`npm run build`), the build into `dist/`: it checks that the version of `wasm-bindgen` is the same in the lock of the package, in the one of the root and in the CLI, and fails before building anything otherwise; it builds the crate in release for `wasm32-unknown-unknown`, binds it with `wasm-bindgen --target web` (`zemdb.js` and `zemdb_bg.wasm`) and compiles the TypeScript with `tsc` (ESM, with its `.d.ts`). `npm run check` is `tsc --noEmit`, once built: the declarations of `zemdb.js` are in `dist/`, which `rootDirs` joins to `src/`.

## The tests

- **In Node** (`node --test 'test/*.test.mjs'`, without a browser):
  - `test/build.test.mjs`: the check of `build.sh`, on a copy of it in a tree of its own with fake locks and a fake CLI: the same version goes on to `cargo`, and another one in the CLI, in the lock of the package or in that of the root fails before it;
  - `test/early.test.mjs`: the script of the Worker in `dist/`, with a fake module of the client: every message that comes before the module loads goes to the entry point, in its order; once it started, the script listens no more and keeps no message (by a `WeakRef` and the collector of V8);
  - `test/worker.test.mjs`: the script of the Worker in `dist/` has no top-level `await` (by the parser of TypeScript).
- **In a browser** (`node test/run.mjs [--browser chromium|firefox]`, with Playwright): it serves, with the test server of the browser harness (`tools/browser/server`, built with `cargo build -p zemdb-browser-server` there), the page of `test/www`, the package of `dist/` as `/dist/`, and the package without its wasm as `/broken/`, and runs each case of the page in a context of its own:
  - `open`: an `open`, posted as soon as the Worker is created, before its module loads, gets the client id, and then a `shutdown` gets a reply without a value, without errors on the console;
  - `refused`: what is not a message gets nothing, and a message whose command does not read, of no command, or that the client does not take before it opens, gets the error `Config`, with its message and its details;
  - `broken`: a Worker whose module does not load has its `error` event, and replies nothing.

  The page talks to the Worker with the codec of objects of JavaScript of the client, as a page does until the package has its own API: each message an object (`crates/client/src/dispatch/objects.rs` and `posted.rs` say their shape).

`npm test` runs both, once `npm run build` ran. The `package` job of the CI runs all of it, in the Chromium and the Firefox of Playwright.
