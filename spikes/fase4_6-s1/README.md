# Spike S1 of Fase 4.6 (not to be merged)

The questions of §1.2 of `docs/proposals/2026-12-fase4_6-api-javascript.md`:
- `crate/`: a `cdylib` with the real entry point (`start_worker`, for the weight of the wasm) and
  probes of `JsString::is_valid_utf16` and `as_string`.
- `pkg-src/` (+ the output of `wasm-bindgen` in `pkg/dist/`): a minimal package `zemdb` that creates
  its Worker and loads its wasm by the forms of DC52.
- `app/` (the package by path, a symlink) and `app-tgz/` (by the `.tgz` of `npm pack`): a Vite app
  that probes the structured clone and the UTF-16 checks (questions 1 and 3); `run.mjs` runs them
  in Chromium and Firefox with Playwright, `safari.sh` in Safari.
- `safari/`: two tabs with a Web Lock and a `BroadcastChannel`, the leader hidden (question 2).
- `.github/workflows/spike-4-6-s1.yml` runs it on runners.
