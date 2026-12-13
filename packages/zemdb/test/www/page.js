// The page of the tests of the package in a browser (run.mjs), which talks to the Worker of the
// package as a page does until the package has its own API: each message a command in the binary
// codec of the client, in an `ArrayBuffer` that it transfers, with the codec of the tests
// (`codec/`). It runs the case of its URL (`?case=…&run=…`) and leaves its outcome in
// `window.result`, `{ ok: true, … }` or `{ ok: false, why }`.
//
// - `open`: an `Open`, sent at once after the Worker is created, before its module loads, gets
//   the client id, and then a `Shutdown`, sent once the module loaded, gets `Done`.
// - `broken`: a Worker whose module does not load (the package without its wasm) has its `error`
//   event, and replies nothing.
import initCodec, { open_command, shutdown_command, read_message } from './codec/zemdb_test_codec.js';

const params = new URLSearchParams(location.search);
const run = params.get('run');
const TAB = 1n;
const LIMIT_MS = 20000;

// Posts the bytes of a command, in an `ArrayBuffer` of its own, which it transfers.
function send(worker, bytes) {
  const buffer = bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
  worker.postMessage(buffer, [buffer]);
}

// What the Worker gives: each reply by its id, and its `error` event, as promises.
function listen(worker) {
  const replies = new Map();
  const reply = (id) => {
    if (!replies.has(id)) {
      let resolve;
      replies.set(id, { promise: new Promise((r) => { resolve = r; }), resolve });
    }
    return replies.get(id);
  };
  const failed = new Promise((resolve) => {
    worker.addEventListener('error', (event) => {
      event.preventDefault();
      resolve(event.message || 'an error without a message');
    });
  });
  worker.addEventListener('message', ({ data }) => {
    const message = JSON.parse(read_message(new Uint8Array(data)));
    if (message.Reply !== undefined) {
      reply(BigInt(message.Reply.id)).resolve(message.Reply);
    }
  });
  return { reply: (id) => reply(id).promise, failed };
}

// `promise`, or a failure past the limit that names what was awaited.
function within(promise, what) {
  let timer;
  const late = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`no ${what} within ${LIMIT_MS} ms`)), LIMIT_MS);
  });
  return Promise.race([promise, late]).finally(() => clearTimeout(timer));
}

const cases = {
  async open() {
    const worker = new Worker('/dist/worker.js', { type: 'module' });
    const { reply, failed } = listen(worker);
    // Posted in the same task as the Worker is created: it comes before the script of the Worker
    // fetched and compiled its module, while the script keeps its messages.
    send(worker, open_command(TAB, 1n, location.origin, `zemdb-package-tests/${run}`, false));
    const error = failed.then((message) => { throw new Error(`the Worker failed: ${message}`); });
    const opened = await within(Promise.race([reply(1n), error]), 'reply to the Open');
    const clientId = opened.result?.Ok?.ClientId;
    if (typeof clientId !== 'string' || clientId === '') {
      throw new Error(`the Open gave ${JSON.stringify(opened)}`);
    }
    send(worker, shutdown_command(TAB, 2n));
    const shut = await within(Promise.race([reply(2n), error]), 'reply to the Shutdown');
    if (shut.result?.Ok !== 'Done') {
      throw new Error(`the Shutdown gave ${JSON.stringify(shut)}`);
    }
    worker.terminate();
    return { clientId };
  },

  async broken() {
    const worker = new Worker('/broken/worker.js', { type: 'module' });
    const { reply, failed } = listen(worker);
    send(worker, open_command(TAB, 1n, location.origin, `zemdb-package-tests/${run}`, false));
    let replied = false;
    reply(1n).then(() => { replied = true; });
    const error = await within(failed, 'error event of the Worker');
    // A moment for a reply that should not come.
    await new Promise((resolve) => setTimeout(resolve, 200));
    worker.terminate();
    if (replied) {
      throw new Error('a Worker without its module replied');
    }
    return { error };
  },
};

async function main() {
  const name = params.get('case');
  if (cases[name] === undefined) {
    throw new Error(`no case ${name}`);
  }
  // The codec loads before the Worker is created, so that the first command goes at once.
  await initCodec();
  return cases[name]();
}

main().then(
  (outcome) => { window.result = { ok: true, ...outcome }; },
  (error) => { window.result = { ok: false, why: String(error?.message ?? error) }; },
).finally(() => {
  document.getElementById('outcome').textContent = JSON.stringify(window.result);
});
