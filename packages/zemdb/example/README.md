# The reference app, in TypeScript

The ranking by votes (§6 of the [plan of Fase 4](../../../docs/proposals/2026-10-fase4-plan.md)) over the package, built with Vite: the acceptance of the JavaScript API (DC53 of the [plan of Fase 4.6](../../../docs/proposals/2026-12-fase4_6-api-javascript.md)), as `crates/client/examples/ranking` is that of the Rust API.

- `src/app.ts`: the schema and what the app does over a room of the package (rankings, members, rounds with encrypted notes, votes, and the standings, read or watched).
- `src/backend.ts`: the backend of the app and the rest of the test server of the browser harness (`tools/browser/README.md`), which the scenarios reach by its routes.
- `src/scenarios.ts` and `src/main.ts`: the scenarios, which `index.html?scenario=<name>&run=<id>` runs, leaving its outcome in `window.result`.

It installs the package by its path (`"zemdb": "file:.."`), so build the package first (`npm run build` in `packages/zemdb`). Then `npm ci` here, and the runner of the package (`node test/run.mjs` there) builds it with `vite build` and runs its scenarios against the test server. By hand, `npx vite build` and the test server on `dist/` (`zemdb-browser-server --www dist`). `vite.config.js` gives `server.fs.allow` the directory of the package, so `vite dev` serves its wasm too (DC52), but the scenarios need the routes of the test server, which `vite dev` does not have.
