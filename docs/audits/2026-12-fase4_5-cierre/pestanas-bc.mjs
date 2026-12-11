// ¿Un Worker que llamó a close() puede seguir publicando por un BroadcastChannel desde las
// microtareas del momento? (El hook de pánico de start_worker llama a close() y las tareas listas
// siguen corriendo.) Control: el postMessage a la página.
import { createRequire } from 'node:module';
import http from 'node:http';
const require = createRequire(new URL('../../../tools/browser/package.json', import.meta.url));
const playwright = require('playwright');

const worker = `
const bc = new BroadcastChannel('zemdb-exp');
self.onmessage = ({ data }) => {
  if (data === 'go') {
    bc.postMessage('bc before close');
    Promise.resolve().then(() => { bc.postMessage('bc after close (microtask)'); self.postMessage('page after close (microtask)'); });
    queueMicrotask(() => { try { bc.postMessage('bc after close (queueMicrotask)'); } catch (e) { self.postMessage('bc threw ' + e.name); } });
    self.close();
    bc.postMessage('bc after close (same task)');
    self.postMessage('page after close (same task)');
    setTimeout(() => bc.postMessage('bc after close (timer)'), 0);
  }
};
self.postMessage('ready');
`;
const page = `<!doctype html><script>
window.got = [];
const bc = new BroadcastChannel('zemdb-exp');
bc.onmessage = ({ data }) => window.got.push(data);
const w = new Worker('/w.js');
w.onmessage = ({ data }) => { window.got.push(data); if (data === 'ready') w.postMessage('go'); };
w.onerror = (e) => window.got.push('error ' + e.message);
</script>`;
const server = http.createServer((req, res) => {
  if (req.url === '/w.js') { res.setHeader('content-type', 'text/javascript'); res.end(worker); }
  else { res.setHeader('content-type', 'text/html'); res.end(page); }
});
await new Promise((r) => server.listen(9831, '127.0.0.1', r));
const name = process.argv[2] ?? 'chromium';
const browser = await playwright[name].launch(process.argv[3] ? { executablePath: process.argv[3] } : {});
try {
  const p = await browser.newPage();
  await p.goto('http://127.0.0.1:9831/');
  await p.waitForTimeout(1500);
  console.log(name, browser.version(), JSON.stringify(await p.evaluate(() => window.got), null, 1));
} finally {
  await browser.close();
  server.close();
}
