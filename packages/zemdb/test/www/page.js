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
// - `watch`: the `watch` and `watchScan` of the API against the test server: their values, the
//   reference that stays without a new one, the error with the last value, one value in flight
//   at a time (as the Worker sees it), the close, and the end with the close and the discard of
//   the room.
// - `react`: a `watch` in a component of React with `useSyncExternalStore` (`test/react.mjs`,
//   bundled as `react.js`).
// - `away` (Chromium, in a browser with its bfcache): the page goes to another page and comes
//   back from the bfcache (the runner takes it, once it says `package away`): a write in flight
//   on `pagehide` is `OutcomeUnknown`, and the server has it at most once; another Worker restores
//   the key, the room and the watches, and a value that did not change (`NaN`, bytes, a date) is
//   not told again.
// - `freeze`: the events `freeze` and `resume` of the page, which the case dispatches (Chromium
//   freezes no page of a context of Playwright): a write in flight is `OutcomeUnknown`; the calls
//   during the restoration wait, and one past 1024 is `InUse`.
// - `hidden`: a page with no `freeze` (Chromium's taken away), whose visibility the case sets, and
//   with a deadline of 300 ms in place of 180 s: shown before the deadline, it keeps its Worker;
//   hidden past it, it lets go of the directory, which another client then opens without
//   `share`, and once shown it restores its watch.
// - `crash`: a Worker of the package that throws (as a panic does, with its trap) leaves the
//   client `Terminated`, with `onTerminated`; and an open whose module does not load fails.
// - `frozen` (Chromium, in a Chromium reached through CDP): the leader in a second page, which
//   the runner freezes: with its `freeze` kept from the package, the restoration of this page
//   waits, and ends once the leader runs again, or once its page closes; with the `freeze` of the
//   package, its Worker terminates, this page leads, and the second, active again, follows it.
// - `deadline`: the option 1 of Safari in two pages: the leader hidden past the deadline lets go
//   of the directory, the second page leads, and this one, shown, follows it with its watch.
// - `relay` (Chromium, with its bfcache): the page of the leader goes away, the second page leads,
//   and this one, back from the bfcache, follows it with its watch.
// - `values` (`values.js`): the values of every type, at random from a seed, written and read back
//   in the two modes of `int64`, alone and through a leader, and the ways to break that.
// - `hidden-lead`, `hidden-follow` and `prerender` (`hand.js`): by hand, from the page of the
//   acceptance (`acceptance.html`), not by the runner.
// - `peer`: the second page of the three, which the first asks on a `BroadcastChannel`.

import { open as openClient, ZemdbError } from '/dist/index.js';
import { hand } from './hand.js';
import { values } from './values.js';
import { restored } from './restored.js';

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

// A table `notes` with a column of each type, and a unique `text`; and a table `secrets` with an
// encrypted column, which reads only with the key of the room.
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
  }, {
    table_id: 1,
    name: 'secrets',
    primary_key: ['id'],
    columns: [column('id', 'Int', false), { ...column('secret', 'String'), encrypted: true }],
    unique: [],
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

// A room of the test server with the table `notes`, and the options of a client of this run with
// the tokens of the test server.
async function prepared(prefix) {
  const roomId = `${prefix}-${run}`;
  await harness('/harness/admin/schemas', { schema_id: roomId, schema: SCHEMA }, 201);
  await harness('/harness/admin/rooms', { room_id: roomId, schema_id: roomId, lifecycle: {} }, 201);
  const token = (request) => harness('/harness/token', { client_id: request.clientId, room_id: request.roomId }, 200);
  const options = { server: location.origin, person: 'package-tests', directory: `zemdb-package-tests/${run}`, token };
  return { roomId, options };
}

// The first state of `watch` for which `wanted` holds, now or once it comes.
function until(watch, wanted, what) {
  return within(new Promise((resolve) => {
    const check = () => {
      const snapshot = watch.getSnapshot();
      if (wanted(snapshot)) {
        unsubscribe();
        resolve(snapshot);
      }
    };
    const unsubscribe = watch.subscribe(check);
    check();
  }), what);
}

// A Worker of the package that counts the values that it posts and the confirms that the page
// posts, each of which it holds back a moment: `twice` counts a value of a subscription that came
// before the confirm of the one before reached the Worker.
function counted(flight) {
  const worker = new Worker('/dist/worker.js', { type: 'module' });
  const unconfirmed = new Set();
  worker.addEventListener('message', ({ data }) => {
    if (data?.type === 'value') {
      flight.values += 1;
      flight.twice += unconfirmed.has(data.subscription) ? 1 : 0;
      unconfirmed.add(data.subscription);
    }
  });
  const post = worker.postMessage.bind(worker);
  worker.postMessage = (message, ...rest) => {
    if (message?.type !== 'confirm') {
      post(message, ...rest);
      return;
    }
    flight.confirms += 1;
    setTimeout(() => {
      unconfirmed.delete(message.subscription);
      post(message, ...rest);
    }, 30);
  };
  return worker;
}

const ready = (snapshot) => snapshot.status === 'ready';
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const show = (value) => JSON.stringify(value, (_, v) => (typeof v === 'bigint' ? `${v}n` : v));

// Workers of the package, which `made` keeps: for the option `worker`.
function workers(script = '/dist/worker.js') {
  const made = [];
  const create = () => {
    const worker = new Worker(script, { type: 'module' });
    made.push(worker);
    return worker;
  };
  return { made, create };
}

// The head of the room, once the replica caught up with the server.
async function head(room) {
  await room.sync();
  return (await room.status()).headSeq;
}

// What `watch` tells from now on.
function telling(watch) {
  const told = [];
  watch.subscribe(() => told.push(watch.getSnapshot()));
  return told;
}

// The row that the watches of `away` and `freeze` see, with values that a structural comparison
// takes as the same only if it compares them as columns (the engine keeps `-0` as `0`).
const STILL = { id: 1, text: 'still', ratio: -0, big: 5, data: new Uint8Array([1, 2]), at: new Date(5) };

// Asks the runner for `what` on the console.
const ask = (what) => console.log(`package ${what}`);

// A page without `freeze` (Chromium's taken away), whose visibility the case sets with the
// function it gives, and whose deadline of 180 s is 300 ms.
function simulated() {
  delete Document.prototype.onfreeze;
  expect(!('onfreeze' in document), 'the page has freeze');
  const original = window.setTimeout;
  window.setTimeout = (callback, ms, ...rest) => original(callback, ms === 180000 ? 300 : ms, ...rest);
  let visibility = 'visible';
  Object.defineProperty(document, 'visibilityState', { configurable: true, get: () => visibility });
  return (state) => {
    visibility = state;
    document.dispatchEvent(new Event('visibilitychange'));
  };
}

// Asks the runner to set the lifecycle state of the second page (`frozen` or `active`) through
// CDP, or to close it (`closed`), and waits until it says it did.
async function lifecycle(state) {
  const answer = new Promise((resolve) => { window.lifecycleSet = resolve; });
  ask(`lifecycle ${state}`);
  const said = await within(answer, `the second page ${state}`);
  expect(said === state, `the runner did not make the second page ${state}: ${said}`);
}

// The channel between the first page of a case and its second page (the case `peer`).
const PEER = `zemdb-package-peer-${run}`;

// Opens the second page, with the `features` of `window.open`, and waits until it listens:
// `ask(what, fields)` resolves with its answer, on a channel of its own that it closes after, so
// that the page keeps no channel open while it is away.
async function second(features) {
  let next = 0;
  const answer = (id, what) => {
    const channel = new BroadcastChannel(PEER);
    return within(new Promise((resolve, reject) => {
      channel.onmessage = ({ data }) => {
        if (data?.from !== 'peer' || data.id !== id) return;
        if (data.error === undefined) resolve(data.value);
        else reject(new Error(`the second page, asked ${what}: ${data.error}`));
      };
    }), `the answer of the second page to ${what}`).finally(() => channel.close());
  };
  const listens = answer(0, 'whether it listens');
  window.open(`index.html?case=peer&run=${run}`, '_blank', features);
  await listens;
  return {
    ask(what, fields = {}) {
      next += 1;
      const answered = answer(next, what);
      const channel = new BroadcastChannel(PEER);
      channel.postMessage({ from: 'first', id: next, what, ...fields });
      channel.close();
      return answered;
    },
  };
}

// Once this client leads, which it does once a read goes: a write before it might go to a leader
// that went away, and be `OutcomeUnknown`. How many reads failed before.
async function leads(notes) {
  const deadline = Date.now() + LIMIT_MS;
  for (let failed = 0; ; failed += 1) {
    const read = await notes.get({ id: 1 }).then(() => null, (error) => error);
    if (read === null) return failed;
    if (Date.now() > deadline) throw new Error(`no read went within ${LIMIT_MS} ms: ${read}`);
    await sleep(50);
  }
}

// The texts of what `watch` told.
const texts = (told) => told.map((snapshot) => snapshot.value?.text ?? snapshot.status);

const cases = {
  values,
  ...hand,
  ...restored,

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

  async watch() {
    const { roomId, options } = await prepared('watch');
    const flight = { values: 0, confirms: 0, twice: 0 };
    const client = await within(openClient({ ...options, worker: () => counted(flight) }), 'open');
    const room = await within(client.room(roomId), 'room');
    const notes = room.table('notes');
    const one = notes.watch({ id: 1 });
    expect(one.getSnapshot().status === 'pending', `a new watch is ${show(one.getSnapshot())}`);
    const missing = await until(one, ready, 'the first value');
    expect(missing.value === null && Object.isFrozen(missing), `a missing row gave ${show(missing)}`);
    await notes.insert({ id: 1, text: 'one', big: 1 });
    const first = await until(one, (s) => ready(s) && s.value !== null, 'the row inserted');
    expect(first.value.text === 'one' && Object.isFrozen(first.value), `the row gave ${show(first)}`);

    // A row of another key, which another watch sees, does not change its reference.
    const all = notes.watchScan({ columns: ['id', 'text'] });
    await notes.insert({ id: 2, text: 'two' });
    const both = await until(all, (s) => ready(s) && s.value.length === 2, 'the two rows');
    expect(Object.isFrozen(both.value) && both.value.every(Object.isFrozen), 'the rows are not frozen');
    await sleep(200);
    expect(one.getSnapshot() === first, `a row of another key gave ${show(one.getSnapshot())}`);
    const watching = (await room.status()).watches;
    expect(watching === 2, `the room counts ${watching} watches`);

    // An error keeps the last value, and a value after it is ready.
    await notes.update({ id: 1 }, { big: 2n ** 60n });
    const error = await until(one, (s) => s.status === 'error', 'the error past 2^53');
    expect(error.error instanceof ZemdbError && error.error.code === 'OutOfRange' && error.value === first.value,
      `the error gave ${show(error)}`);
    await notes.update({ id: 1 }, { big: 2 });
    await until(one, (s) => ready(s) && s.value.big === 2, 'the value after the error');

    // Writes that do not wait for each other (in no order between them), and one after them: one
    // value in flight at a time.
    await Promise.all(Array.from({ length: 30 }, (_, n) => notes.update({ id: 1 }, { big: n + 10 })));
    await notes.update({ id: 1 }, { big: 39 });
    await until(one, (s) => ready(s) && s.value.big === 39, 'the write after them');

    // A close ends it at once, and nothing comes after it.
    let told = 0;
    one.subscribe(() => { told += 1; });
    await one.close();
    const closed = one.getSnapshot();
    expect(closed.status === 'ended' && closed.value.big === 39 && told === 1, `the close gave ${show(closed)}, ${told}`);
    const left = (await room.status()).watches;
    expect(left === 1, `after the close the room counts ${left} watches`);
    await notes.update({ id: 1 }, { text: 'after' });
    await until(all, (s) => ready(s) && s.value[0].text === 'after', 'the write after the close');
    await sleep(200);
    expect(one.getSnapshot() === closed && told === 1, `after the close: ${show(one.getSnapshot())}, ${told}`);

    // The close and the discard of the room end its watches, with their last value.
    const two = notes.watch({ id: 2 });
    await until(two, ready, 'the row 2');
    await room.close();
    const ended = await until(two, (s) => s.status === 'ended', 'the end with the close of the room');
    expect(ended.value.text === 'two', `the end gave ${show(ended)}`);
    const scanEnded = await until(all, (s) => s.status === 'ended', 'the end of the scan');
    expect(scanEnded.value.length === 2, `the end of the scan gave ${show(scanEnded)}`);
    const again = await within(client.room(roomId), 'the room again');
    const three = again.table('notes').watch({ id: 2 });
    await until(three, (s) => ready(s) && s.value?.text === 'two', 'the row 2 again');
    await again.discard();
    await until(three, (s) => s.status === 'ended', 'the end with the discard');

    await client.shutdown();
    expect(flight.twice === 0, `${flight.twice} values came before the confirm of the one before`);
    expect(flight.values >= 6 && flight.confirms === flight.values,
      `${flight.values} values and ${flight.confirms} confirms`);
    return { values: flight.values };
  },

  async react() {
    const { mount } = await import('./react.js');
    const { roomId, options } = await prepared('react');
    const client = await within(openClient(options), 'open');
    const room = await within(client.room(roomId), 'room');
    const notes = room.table('notes');
    const watch = notes.watch({ id: 1 });
    const element = document.createElement('p');
    document.body.append(element);
    const mounted = mount(watch, element);
    const shown = (text) => within(new Promise((resolve) => {
      const check = () => {
        if (element.textContent === text) {
          observer.disconnect();
          resolve();
        }
      };
      const observer = new MutationObserver(check);
      observer.observe(element, { subtree: true, childList: true, characterData: true });
      check();
    }), `'${text}' on the page, which shows '${element.textContent}'`);
    await shown('none');
    await notes.insert({ id: 1, text: 'one' });
    await shown('one');
    const renders = mounted.renders();
    await notes.insert({ id: 2, text: 'two' });
    await notes.get({ id: 2 });
    await sleep(200);
    expect(mounted.renders() === renders, `${mounted.renders() - renders} renders without a value`);
    await notes.update({ id: 1 }, { text: 'changed' });
    await shown('changed');
    mounted.unmount();
    await watch.close();
    await client.shutdown();
    return { renders: mounted.renders() };
  },
};

Object.assign(cases, {
  async away() {
    if (sessionStorage.getItem('away') !== null) {
      throw new Error('the page came back loaded, not from the bfcache');
    }
    const { roomId, options } = await prepared('away');
    // Before the listener of the package: the write is in flight as the page terminates its Worker.
    let inFlight = null;
    addEventListener('pagehide', () => {
      inFlight ??= notes.update({ id: 3 }, { big: 3 }).then(() => 'done', (error) => error.code);
    });
    const client = await openClient(options);
    const room = await client.room(roomId);
    const key = await crypto.subtle.generateKey({ name: 'AES-GCM', length: 256 }, false, ['encrypt', 'decrypt']);
    await room.setKey(key);
    const notes = room.table('notes');
    const secrets = room.table('secrets');
    await secrets.insert({ id: 1, secret: 'kept' });
    await notes.insert(STILL);
    await notes.insert({ id: 2, text: 'two', ratio: NaN });
    // The write in flight is of a row out of the scan.
    await notes.insert({ id: 3, text: 'three' });
    const still = notes.watch({ id: 1 });
    const scan = notes.watchScan({ to: { key: { id: 2 } } });
    await until(still, ready, 'the row');
    await until(scan, (snapshot) => ready(snapshot) && snapshot.value.length === 2, 'the rows');
    const told = telling(still);
    const toldScan = telling(scan);
    const before = await head(room);
    sessionStorage.setItem('away', 'went');
    const back = new Promise((resolve) => {
      addEventListener('pageshow', (event) => event.persisted && resolve());
    });
    ask('away');
    await within(back, 'the page back from the bfcache');
    const outcome = await inFlight;
    expect(outcome === 'OutcomeUnknown', `the write in flight gave ${outcome}`);
    // It waits for the restoration.
    const row = await notes.get({ id: 1 });
    expect(row.big === 5, `the row is ${show(row)}`);
    const secret = await secrets.get({ id: 1 }).then((found) => found?.secret, (error) => error.code);
    expect(secret === 'kept', `the encrypted column, with the key restored, gave ${secret}`);
    const after = await head(room);
    expect(after - before <= 1n, `the server has ${after - before} writes of one`);
    await sleep(300);
    expect(told.length === 0, `the watch of a row that did not change was told ${told.length} times`);
    expect(toldScan.length === 0, `the scan of rows that did not change was told ${toldScan.length} times`);
    await notes.update({ id: 1 }, { text: 'moved' });
    await until(still, (snapshot) => snapshot.value?.text === 'moved', 'the watch restored');
    await still.close();
    await scan.close();
    await client.shutdown();
    return { writes: Number(after - before) };
  },

  async freeze() {
    const { roomId, options } = await prepared('freeze');
    const { made, create } = workers();
    let inFlight = null;
    document.addEventListener('freeze', () => {
      inFlight ??= notes.insert({ id: 3, text: 'three' }).then(() => 'done', (error) => error.code);
    });
    const client = await openClient({ ...options, worker: create });
    const room = await client.room(roomId);
    const notes = room.table('notes');
    await notes.insert(STILL);
    const still = notes.watch({ id: 1 });
    await until(still, ready, 'the row');
    const told = telling(still);
    // After the listener of the package: the calls go during the restoration.
    const waiting = new Promise((resolve) => {
      document.addEventListener('resume', () => {
        const calls = Array.from({ length: 1024 }, (_, n) => notes.get({ id: n % 4 }));
        resolve({ calls, late: notes.get({ id: 1 }).then(() => 'done', (error) => error.code) });
      }, { once: true });
    });
    document.dispatchEvent(new Event('freeze'));
    document.dispatchEvent(new Event('resume'));
    const { calls, late } = await waiting;
    expect((await late) === 'InUse', `the call past 1024 gave ${await late}`);
    const rows = await Promise.all(calls);
    expect(rows[1].text === 'still', `a call that waited gave ${show(rows[1])}`);
    expect((await inFlight) === 'OutcomeUnknown', `the write in flight gave ${await inFlight}`);
    expect(made.length === 2, `${made.length} Workers`);
    await sleep(300);
    expect(told.length === 0, `the watch was told ${told.length} times`);
    await notes.update({ id: 1 }, { text: 'moved' });
    await until(still, (snapshot) => snapshot.value?.text === 'moved', 'the watch restored');
    await client.shutdown();
    return { workers: made.length };
  },

  async hidden() {
    const { roomId, options } = await prepared('hidden');
    const set = simulated();
    const { made, create } = workers();
    const client = await openClient({ ...options, worker: create });
    const room = await client.room(roomId);
    const notes = room.table('notes');
    await notes.insert(STILL);
    const still = notes.watch({ id: 1 });
    await until(still, ready, 'the row');
    set('hidden');
    await sleep(100);
    set('visible');
    await sleep(600);
    expect(made.length === 1, 'shown before the deadline, it keeps its Worker');
    await notes.update({ id: 1 }, { text: 'kept' });
    await until(still, (snapshot) => snapshot.value?.text === 'kept', 'the watch');
    set('hidden');
    await sleep(600);
    // The directory is free: another client opens it without `share`, and shuts it down.
    const other = new Worker('/dist/worker.js', { type: 'module' });
    const listening = listen(other);
    const { token, ...plain } = options;
    other.postMessage({ id: 1, type: 'open', options: { ...plain, share: false } });
    const opened = await replied(listening, 1, 'the open of another client');
    expect(typeof opened.value === 'string', `the other client gave ${show(opened)}`);
    other.postMessage({ id: 2, type: 'shutdown' });
    await replied(listening, 2, 'the shutdown of the other client');
    other.terminate();
    set('visible');
    await notes.update({ id: 1 }, { text: 'back' });
    await until(still, (snapshot) => snapshot.value?.text === 'back', 'the watch restored');
    expect(made.length === 2, `${made.length} Workers`);
    await client.shutdown();
    return { workers: made.length };
  },

  async crash() {
    const { roomId, options } = await prepared('crash');
    const broken = await openClient({ ...options, worker: workers('/broken/worker.js').create })
      .then(() => 'opened', (error) => error.code);
    expect(broken === 'Terminated', `an open whose module does not load gave ${broken}`);
    const { made, create } = workers('/crash.js');
    const client = await openClient({ ...options, worker: create });
    const room = await client.room(roomId);
    const notes = room.table('notes');
    await notes.insert(STILL);
    const still = notes.watch({ id: 1 });
    await until(still, ready, 'the row');
    const ended = new Promise((resolve) => client.onTerminated(resolve));
    const write = notes.update({ id: 1 }, { big: 6 }).then(() => 'done', (error) => error.code);
    made[0].postMessage('crash');
    await within(ended, 'onTerminated');
    expect((await write) === 'OutcomeUnknown' || (await write) === 'done', `the write gave ${await write}`);
    const after = await notes.get({ id: 1 }).then(() => 'done', (error) => error.code);
    expect(after === 'Terminated', `a call after it gave ${after}`);
    const snapshot = still.getSnapshot();
    expect(snapshot.status === 'error' && snapshot.error.code === 'Terminated', `the watch is ${show(snapshot)}`);
    await client.shutdown();
    return { write: await write };
  },

  // The second page of `frozen`, `deadline` and `relay`, which the first opens: a client of the
  // directory with `share`, a watch of the row 1 of the room, and what the first page asks.
  async peer() {
    let client = null;
    let notes = null;
    let still = null;
    let told = [];
    let blocking = false;
    const { made, create } = workers();
    // Before the listener of the package, which then does not see the event: its leader stays.
    addEventListener('freeze', (event) => {
      if (blocking) event.stopImmediatePropagation();
    }, true);
    const asked = {
      async open({ roomId, seed }) {
        const token = (request) => harness('/harness/token', { client_id: request.clientId, room_id: request.roomId }, 200);
        const directory = `zemdb-package-tests/${run}`;
        client = await openClient({ server: location.origin, person: 'package-tests', directory, token, share: true, worker: create });
        notes = (await client.room(roomId)).table('notes');
        if (seed) await notes.insert({ id: 1, text: 'one' });
        still = notes.watch({ id: 1 });
        await until(still, ready, 'the row in the second page');
        told = telling(still);
      },
      async block({ on }) {
        blocking = on;
      },
      async write({ text }) {
        const failed = await leads(notes);
        await notes.update({ id: 1 }, { text });
        return failed;
      },
      async see({ text }) {
        await until(still, (snapshot) => snapshot.value?.text === text, `'${text}' in the second page`);
        return texts(told);
      },
      async workers() {
        return made.length;
      },
      async shutdown() {
        await still.close();
        await client.shutdown();
      },
    };
    const channel = new BroadcastChannel(PEER);
    const answer = (message) => {
      const back = new BroadcastChannel(PEER);
      back.postMessage({ from: 'peer', ...message });
      back.close();
    };
    channel.onmessage = ({ data }) => {
      if (data?.from !== 'first') return;
      asked[data.what](data).then(
        (value) => answer({ id: data.id, value }),
        (error) => answer({ id: data.id, error: String(error?.message ?? error) }),
      );
    };
    // For the runner: once the first page went away, this client leads, and writes.
    window.led = () => asked.write({ text: 'led' });
    answer({ id: 0, value: null });
    return new Promise(() => {});
  },

  // The leader in the second page, frozen through CDP, in a Chromium of its own. First with its
  // listener of `freeze` kept from the package, as a page that does not run: the restoration of
  // this page waits, and ends once it runs again. Then with the `freeze` of the package, which
  // terminates its Worker: this page leads, and the second, active again, restores and follows it.
  // Last, this page goes away and the second leads, frozen with its `freeze` kept: the restoration
  // of this page waits, and ends once the runner closes the second page, and its Worker with it.
  async frozen() {
    const { roomId, options } = await prepared('frozen');
    const peer = await second();
    await peer.ask('open', { roomId, seed: true });
    await peer.ask('block', { on: true });
    const { made, create } = workers();
    const client = await openClient({ ...options, share: true, worker: create });
    const notes = (await client.room(roomId)).table('notes');
    const still = notes.watch({ id: 1 });
    await until(still, ready, 'the row');
    const told = telling(still);
    await lifecycle('frozen');
    document.dispatchEvent(new Event('freeze'));
    document.dispatchEvent(new Event('resume'));
    let settled = false;
    const read = notes.get({ id: 1 }).finally(() => { settled = true; });
    await sleep(1000);
    const waited = !settled;
    await lifecycle('active');
    expect(waited, 'the restoration did not wait for the frozen leader');
    const row = await within(read, 'the read once the leader runs again');
    expect(row?.text === 'one', `the read gave ${show(row)}`);
    expect(made.length === 2, `${made.length} Workers`);
    await peer.ask('block', { on: false });
    await lifecycle('frozen');
    const failed = await leads(notes);
    await notes.update({ id: 1 }, { text: 'led' });
    await until(still, (snapshot) => snapshot.value?.text === 'led', 'the write of the new leader');
    await lifecycle('active');
    await peer.ask('see', { text: 'led' });
    await notes.update({ id: 1 }, { text: 'back' });
    const seen = await peer.ask('see', { text: 'back' });
    const theirs = await peer.ask('workers');
    expect(theirs === 2, `the second page has ${theirs} Workers`);
    expect(show(seen) === show(['led', 'back']), `the second page was told ${show(seen)}`);
    await until(still, (snapshot) => snapshot.value?.text === 'back', 'the write after');
    document.dispatchEvent(new Event('freeze'));
    const handed = await peer.ask('write', { text: 'theirs' });
    await peer.ask('block', { on: true });
    await lifecycle('frozen');
    document.dispatchEvent(new Event('resume'));
    let restored = false;
    const after = notes.get({ id: 1 }).finally(() => { restored = true; });
    await sleep(1000);
    const held = !restored;
    await lifecycle('closed');
    expect(held, 'the restoration did not wait for the frozen leader, the second time');
    const last = await within(after, 'the read once the page of the leader closed');
    expect(last?.text === 'theirs', `the read gave ${show(last)}`);
    expect(made.length === 3, `${made.length} Workers`);
    await notes.update({ id: 1 }, { text: 'mine' });
    await until(still, (snapshot) => snapshot.value?.text === 'mine', 'the write of this page, the leader');
    const all = show(texts(told));
    expect(all === show(['led', 'back', 'theirs', 'mine']), `the watch was told ${all}`);
    await client.shutdown();
    return { failed, handed, workers: made.length, theirs };
  },

  // The option 1 of Safari, in two pages: this page, the leader, hidden past the deadline (as
  // `hidden`), lets go of the directory, and the second page, with `share`, leads; shown, this
  // page restores and follows it, with its watch.
  async deadline() {
    const { roomId, options } = await prepared('deadline');
    const set = simulated();
    const { made, create } = workers();
    const client = await openClient({ ...options, share: true, worker: create });
    const notes = (await client.room(roomId)).table('notes');
    await notes.insert({ id: 1, text: 'one' });
    const still = notes.watch({ id: 1 });
    await until(still, ready, 'the row');
    const told = telling(still);
    const peer = await second();
    await peer.ask('open', { roomId });
    set('hidden');
    await sleep(600);
    expect(made.length === 1, `${made.length} Workers while hidden`);
    const failed = await peer.ask('write', { text: 'led' });
    set('visible');
    await until(still, (snapshot) => snapshot.value?.text === 'led', 'the watch restored, following the second page');
    expect(made.length === 2, `${made.length} Workers`);
    await notes.update({ id: 1 }, { text: 'back' });
    const seen = await peer.ask('see', { text: 'back' });
    expect(show(seen) === show(['led', 'back']), `the second page was told ${show(seen)}`);
    await until(still, (snapshot) => snapshot.value?.text === 'back', 'the write after');
    expect(show(texts(told)) === show(['led', 'back']), `the watch was told ${show(texts(told))}`);
    await peer.ask('shutdown');
    await client.shutdown();
    return { failed, workers: made.length };
  },

  // The handover of the leader whose page goes away (Chromium, in a browser with its bfcache):
  // this page leads, and the second follows; this page goes to another page (the runner takes it,
  // once it says `package away`, and asks the second page to write while it is away, which it
  // does once it leads); back from the bfcache, this page restores and follows it, with its watch.
  async relay() {
    if (sessionStorage.getItem('relay') !== null) {
      throw new Error('the page came back loaded, not from the bfcache');
    }
    const { roomId, options } = await prepared('relay');
    const { made, create } = workers();
    const client = await openClient({ ...options, share: true, worker: create });
    const notes = (await client.room(roomId)).table('notes');
    await notes.insert({ id: 1, text: 'one' });
    const still = notes.watch({ id: 1 });
    await until(still, ready, 'the row');
    const told = telling(still);
    // Without its opener, which would keep this page out of the bfcache.
    const peer = await second('noopener');
    await peer.ask('open', { roomId });
    sessionStorage.setItem('relay', 'went');
    const back = new Promise((resolve) => {
      addEventListener('pageshow', (event) => event.persisted && resolve());
    });
    ask('away');
    await within(back, 'the page back from the bfcache');
    await until(still, (snapshot) => snapshot.value?.text === 'led', 'the watch restored, following the second page');
    expect(made.length === 2, `${made.length} Workers`);
    await notes.update({ id: 1 }, { text: 'back' });
    const seen = await peer.ask('see', { text: 'back' });
    expect(show(seen) === show(['led', 'back']), `the second page was told ${show(seen)}`);
    await until(still, (snapshot) => snapshot.value?.text === 'back', 'the write after');
    expect(show(texts(told)) === show(['led', 'back']), `the watch was told ${show(texts(told))}`);
    await peer.ask('shutdown');
    await client.shutdown();
    return { workers: made.length };
  },
});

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
