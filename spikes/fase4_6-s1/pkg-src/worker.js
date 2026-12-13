// Spike: the Worker. Keeps messages from its first line, loads the wasm by the form of DC52.
import init, { valid_utf16, as_string_probe, start } from './zemdb.js';

const early = [];
const keep = ({ data }) => early.push(data);
self.addEventListener('message', keep);

const describe = (v) => {
  const t = Object.prototype.toString.call(v);
  if (typeof v === 'number') return { t, negZero: Object.is(v, -0), nan: Number.isNaN(v), v: String(v) };
  if (typeof v === 'bigint') return { t, v: v.toString() };
  if (v instanceof Date) return { t, time: v.getTime() };
  if (v instanceof Uint8Array) return { t, len: v.length, bufLen: v.buffer.byteLength };
  if (typeof v === 'string') return { t, len: v.length, code0: v.charCodeAt(0) };
  return { t, v: String(v) };
};

let wasm = 'not loaded';

const handle = (data) => {
  if (data.kind === 'hello') {
    self.postMessage({ wasm, early: early.length });
  } else if (data.kind === 'clone') {
    const out = {};
    for (const [k, v] of Object.entries(data.values)) out[k] = describe(v);
    out.back = data.values;
    self.postMessage(out);
  } else if (data.kind === 'utf16') {
    const out = {};
    for (const [k, s] of Object.entries(data.strings)) {
      out[k] = { valid: valid_utf16(s), asString: as_string_probe(s) };
    }
    self.postMessage(out);
  } else if (data.kind === 'start') {
    try { start([]); self.postMessage('started'); } catch (e) { self.postMessage(`start: ${e}`); }
  }
};
// No top-level await: `vite build` bundles a Worker as iife by default (`worker.format`).
(async () => {
  try {
    const url = new URL('./zemdb_bg.wasm', import.meta.url);
    await init({ module_or_path: url });
    wasm = `loaded from ${url.href}`;
  } catch (error) {
    wasm = `failed: ${error}`;
  }
  self.removeEventListener('message', keep);
  for (const m of early) handle(m);
  self.addEventListener('message', ({ data }) => handle(data));
})();
