// The page of the tests of the package in a browser (run.mjs), which talks to the Worker of the
// package as a page does until the package has its own API: each message an object with its `id`,
// its `type` and the fields of its command, and each message of the Worker an object with its
// `type`. It runs the case of its URL (`?case=…&run=…`) and leaves its outcome in
// `window.result`, `{ ok: true, … }` or `{ ok: false, why }`.
//
// - `open`: an `open`, sent at once after the Worker is created, before its module loads, gets
//   the client id, and then a `shutdown`, sent once the module loaded, gets a reply without a
//   value.
// - `refused`: what is not a message gets nothing, and a message whose command does not read, or
//   that the client does not take before it opens, gets the error `Config`, with its message and
//   its details.
// - `broken`: a Worker whose module does not load (the package without its wasm) has its `error`
//   event, and replies nothing.

const params = new URLSearchParams(location.search);
const run = params.get('run');
const LIMIT_MS = 20000;

// What the Worker gives: each reply by its id, every message, and its `error` event.
function listen(worker) {
  const replies = new Map();
  const messages = [];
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
    messages.push(data);
    if (data?.type === 'reply') {
      reply(data.id).resolve(data);
    }
  });
  return { reply: (id) => reply(id).promise, messages, failed };
}

// `promise`, or a failure past the limit that names what was awaited.
function within(promise, what) {
  let timer;
  const late = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`no ${what} within ${LIMIT_MS} ms`)), LIMIT_MS);
  });
  return Promise.race([promise, late]).finally(() => clearTimeout(timer));
}

// The `open` of a client in the directory of this run.
const open = (id) => ({
  id,
  type: 'open',
  options: { server: location.origin, person: 'package-tests', directory: `zemdb-package-tests/${run}` },
});

// The reply to `id`, unless the Worker fails first.
function replied(listening, id, what) {
  const error = listening.failed.then((message) => { throw new Error(`the Worker failed: ${message}`); });
  return within(Promise.race([listening.reply(id), error]), what);
}

const cases = {
  async open() {
    const worker = new Worker('/dist/worker.js', { type: 'module' });
    const listening = listen(worker);
    // Posted in the same task as the Worker is created: it comes before the script of the Worker
    // fetched and compiled its module, while the script keeps its messages.
    worker.postMessage(open(1));
    const opened = await replied(listening, 1, 'reply to the open');
    const clientId = opened.value;
    if (typeof clientId !== 'string' || clientId === '' || 'error' in opened) {
      throw new Error(`the open gave ${JSON.stringify(opened)}`);
    }
    worker.postMessage({ id: 2, type: 'shutdown' });
    const shut = await replied(listening, 2, 'reply to the shutdown');
    if ('value' in shut || 'error' in shut) {
      throw new Error(`the shutdown gave ${JSON.stringify(shut)}`);
    }
    worker.terminate();
    return { clientId };
  },

  async refused() {
    const worker = new Worker('/dist/worker.js', { type: 'module' });
    const listening = listen(worker);
    for (const other of ['a string', 7, null, [1, 2], { type: 'clientId' }, { id: -1, type: 'clientId' }]) {
      worker.postMessage(other);
    }
    // A `get` without its key, a message of no command, and the client id before the open.
    worker.postMessage({ id: 1, type: 'get', roomId: 'room', table: 'notes' });
    worker.postMessage({ id: 2, type: 'nothing' });
    worker.postMessage({ id: 3, type: 'clientId' });
    const codes = [];
    for (const id of [1, 2, 3]) {
      const { error } = await replied(listening, id, `reply to ${id}`);
      const shaped = typeof error?.message === 'string' && error.message !== ''
        && typeof error.details === 'object' && Object.keys(error.details).length === 0;
      if (error?.code !== 'Config' || !shaped) {
        throw new Error(`${id} gave ${JSON.stringify(error)}`);
      }
      codes.push(error.code);
    }
    // A moment for a reply that should not come.
    await new Promise((resolve) => setTimeout(resolve, 200));
    worker.terminate();
    if (listening.messages.length !== 3) {
      throw new Error(`the Worker posted ${JSON.stringify(listening.messages)}`);
    }
    return { codes };
  },

  async broken() {
    const worker = new Worker('/broken/worker.js', { type: 'module' });
    const listening = listen(worker);
    worker.postMessage(open(1));
    let answered = false;
    listening.reply(1).then(() => { answered = true; });
    const error = await within(listening.failed, 'error event of the Worker');
    // A moment for a reply that should not come.
    await new Promise((resolve) => setTimeout(resolve, 200));
    worker.terminate();
    if (answered) {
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
  return cases[name]();
}

main().then(
  (outcome) => { window.result = { ok: true, ...outcome }; },
  (error) => { window.result = { ok: false, why: String(error?.message ?? error) }; },
).finally(() => {
  document.getElementById('outcome').textContent = JSON.stringify(window.result);
});
