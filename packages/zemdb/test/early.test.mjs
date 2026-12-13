// The script of the Worker, as `npm run build` leaves it in dist/, in Node with a fake module of
// the client (`zemdb.js`, whose load the test ends when it wants) and the global scope as the
// target of the messages: every message that comes before the module loads goes to the entry
// point, in its order; once it started, the script listens no more, and keeps no message (a
// message of the page may hold a large buffer).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { copyFileSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';

setFlagsFromString('--expose-gc');
const gc = runInNewContext('gc');

// The entry point records the names of the messages it got, and keeps none of them.
const FAKE_MODULE = `
export default function init() {
  return new Promise((resolve) => { globalThis.fakeModule.loaded = resolve; });
}
export function start(early) {
  globalThis.fakeModule.started.push(early.map((message) => message.name));
}
`;

test('the messages before the load go to the entry point, all and in order, and none is kept', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'zemdb-worker-'));
  const target = new EventTarget();
  let listening = 0;
  globalThis.addEventListener = (...args) => { listening += 1; target.addEventListener(...args); };
  globalThis.removeEventListener = (...args) => { listening -= 1; target.removeEventListener(...args); };
  globalThis.fakeModule = { started: [] };
  try {
    copyFileSync(new URL('../dist/worker.js', import.meta.url), join(dir, 'worker.js'));
    writeFileSync(join(dir, 'zemdb.js'), FAKE_MODULE);
    await import(pathToFileURL(join(dir, 'worker.js')).href);
    const post = (data) => target.dispatchEvent(new MessageEvent('message', { data }));
    let weak;
    (() => {
      const big = { name: 'first', buffer: new ArrayBuffer(1 << 20) };
      weak = new WeakRef(big);
      post(big);
    })();
    post({ name: 'second' });
    post({ name: 'third' });
    globalThis.fakeModule.loaded();
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(globalThis.fakeModule.started, [['first', 'second', 'third']]);
    assert.equal(listening, 0, 'the script listens no more');
    await new Promise((resolve) => setImmediate(resolve));
    gc();
    assert.equal(weak.deref(), undefined, 'a message before the load is not kept');
  } finally {
    delete globalThis.addEventListener;
    delete globalThis.removeEventListener;
    delete globalThis.fakeModule;
    rmSync(dir, { recursive: true, force: true });
  }
});
