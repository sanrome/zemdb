// The page of the tests of the package in a browser (run.mjs). Its first cases talk to the Worker
// of the package by its messages, as the API does: each message an object with its `id`, its
// `type` and the fields of its command, and each message of the Worker an object with its `type`;
// the case `api` uses the API of the package (`dist/index.js`). It runs the case of its URL
// (`?case=…&run=…`) and leaves its outcome in `window.result`, `{ ok: true, … }` or
// `{ ok: false, why }`.
//
// - `open`: an `open`, sent at once after the Worker is created, before its module loads, gets
//   the client id, and then a `shutdown`, sent once the module loaded, gets a reply without a
//   value.
// - `refused`: what is not a message gets nothing, and a message whose command does not read, or
//   that the client does not take before it opens, gets the error `Config`, with its message and
//   its details.
// - `broken`: a Worker whose module does not load (the package without its wasm) has its `error`
//   event, and replies nothing.
// - `api`: each call of the API against the test server, with the tokens of the test server, in
//   the two modes of `int64`, and the errors that the calls give.

import { open as openClient, ZemdbError } from '/dist/index.js';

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

// A route of the harness of the test server, `POST` with a JSON body: the text of its answer.
async function harness(path, body, status) {
  const response = await fetch(path, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  const text = await response.text();
  if (response.status !== status) {
    throw new Error(`${path}: HTTP ${response.status}: ${text}`);
  }
  return text;
}

// A table `notes` with a column of each type, and a unique `text`.
const column = (name, type, nullable = true) => ({ name, data_type: type, nullable, encrypted: false });
const SCHEMA = {
  tables: [{
    table_id: 0,
    name: 'notes',
    primary_key: ['id'],
    columns: [
      column('id', 'Int', false),
      column('text', 'String', false),
      column('big', 'Int'),
      column('ratio', 'Float'),
      column('done', 'Bool'),
      column('at', 'Timestamp'),
      column('data', 'Bytes'),
      column('uid', 'Uuid'),
    ],
    unique: [{ name: 'notes_text', columns: ['text'] }],
  }],
};

// The error of `promise`, which must fail with a `ZemdbError`.
async function failure(promise, what) {
  const error = await promise.then(() => null, (error) => error);
  if (!(error instanceof ZemdbError)) {
    throw new Error(`${what} gave ${error === null ? 'no error' : String(error)}`);
  }
  return error;
}

function expect(condition, what) {
  if (!condition) {
    throw new Error(what);
  }
}

const show = (value) => JSON.stringify(value, (_, v) => (typeof v === 'bigint' ? `${v}n` : v));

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

  async api() {
    const roomId = `api-${run}`;
    await harness('/harness/admin/schemas', { schema_id: roomId, schema: SCHEMA }, 201);
    await harness('/harness/admin/rooms', { room_id: roomId, schema_id: roomId, lifecycle: {} }, 201);
    const asked = [];
    const token = async (request) => {
      asked.push(request);
      return harness('/harness/token', { client_id: request.clientId, room_id: request.roomId }, 200);
    };
    const options = { server: location.origin, person: 'package-tests', directory: `zemdb-package-tests/${run}`, token };
    const client = await within(openClient(options), 'open');
    expect(typeof client.persisted === 'boolean', `persisted is ${client.persisted}`);
    const room = await within(client.room(roomId), 'room');
    expect(show(asked) === show([{ clientId: client.clientId, roomId }]), `asked ${show(asked)}`);
    const notes = room.table('notes');

    const at = new Date(1765000000123);
    const row = {
      id: 1, text: 'ñandú 🦤', big: -(2 ** 53 - 1), ratio: -0, done: true, at,
      data: new Uint8Array([0, 1, 255]), uid: 'A1B2C3D4-0000-4000-8000-00000000000F',
    };
    const key = await notes.insert(row);
    expect(show(key) === show({ id: 1 }), `the insert gave ${show(key)}`);
    const got = await notes.get({ id: 1 });
    expect(got.text === row.text && got.big === row.big && Object.is(got.ratio, 0) && got.done === true,
      `got ${show(got)}`);
    expect(got.at instanceof Date && got.at.getTime() === at.getTime(), `at ${got.at}`);
    expect(got.data instanceof Uint8Array && got.data.join() === '0,1,255', `data ${got.data}`);
    expect(got.uid === 'a1b2c3d4-0000-4000-8000-00000000000f', `uid ${got.uid}`);
    await notes.insert({ id: 2, text: 'big', big: 2n ** 60n });
    const range = await failure(notes.get({ id: 2 }), 'a read past 2^53');
    expect(range.code === 'OutOfRange' && show(range.details) === show({ table: 'notes', column: 'big' }),
      `the read past 2^53 gave ${range.code} ${show(range.details)}`);

    // Two calls in flight.
    const [one, rows] = await Promise.all([
      notes.get({ id: 1 }),
      notes.scan({ columns: ['id', 'text'], backward: true, limit: 1 }),
    ]);
    expect(one.id === 1 && show(rows) === show([{ id: 2, text: 'big' }]), `got ${show([one, rows])}`);
    const from = await notes.scan({ from: { key: { id: 1 }, exclusive: true }, columns: ['id'] });
    expect(show(from) === show([{ id: 2 }]), `the scan gave ${show(from)}`);

    const unique = await failure(notes.insert({ id: 4, text: 'big' }), 'a text that is not unique');
    const violation = show({ violation: 'unique', constraint: 'notes_text' });
    expect(unique.code === 'PrecheckFailed' && show(unique.details) === violation,
      `a text that is not unique gave ${unique.code} ${show(unique.details)}`);
    await notes.update({ id: 1 }, { text: 'changed', ratio: undefined });
    expect((await notes.get({ id: 1 })).text === 'changed', 'the update did not change the row');
    const missing = await failure(notes.update({ id: 99 }, { text: 'x' }), 'an update of no row');
    expect(missing.code === 'PrecheckFailed' && missing.details.violation === 'rowMissing',
      `an update of no row gave ${missing.code} ${show(missing.details)}`);
    const wrong = await failure(notes.insert({ id: 3, text: 7 }), 'a number in a string column');
    expect(wrong.code === 'InvalidOperation', `a number in a string column gave ${wrong.code}`);
    const nothing = await failure(room.table('nothing').get({ id: 1 }), 'a table that does not exist');
    expect(nothing.code === 'InvalidOperation', `a table that does not exist gave ${nothing.code}`);
    await notes.delete({ id: 2 });
    expect((await notes.get({ id: 2 })) === null, 'the delete did not delete');
    await notes.insert({ id: 3, text: 'bigint', big: 2n ** 60n });

    const status = await room.status();
    expect(typeof status.headSeq === 'bigint' && typeof status.writesInFlight === 'number', `status ${show(status)}`);
    await room.sync();
    await room.setFreshness('manual');
    const hmac = await crypto.subtle.generateKey({ name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
    const notAes = await failure(room.setKey(hmac), 'a key that is not AES-GCM');
    expect(notAes.code === 'Config', `a key that is not AES-GCM gave ${notAes.code}`);
    const aes = await crypto.subtle.generateKey({ name: 'AES-GCM', length: 256 }, false, ['encrypt', 'decrypt']);
    await room.setKey(aes);
    await room.removeKey();
    await room.close();
    const closed = await failure(notes.get({ id: 1 }), 'a read of a closed room');
    expect(closed.code === 'RoomClosed' && closed.details.roomId === roomId, `a closed room gave ${closed.code}`);

    const inUse = await failure(openClient(options), 'a second open of the directory');
    expect(inUse.code === 'InUse', `a second open of the directory gave ${inUse.code}`);
    await client.shutdown();
    const terminated = await failure(client.room(roomId), 'a room after the shutdown');
    expect(terminated.code === 'Terminated', `a room after the shutdown gave ${terminated.code}`);

    const big = await within(openClient({ ...options, int64: 'bigint' }), 'open in bigint');
    const again = await big.room(roomId);
    const three = await again.table('notes').get({ id: 3 });
    expect(three.id === 3n && three.big === 2n ** 60n, `in bigint got ${show(three)}`);
    await again.discard();
    await big.shutdown();
    return { persisted: client.persisted, codes: [range, unique, missing, wrong, nothing, notAes, closed, inUse, terminated].map((e) => e.code) };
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
