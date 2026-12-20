// The client of the page across its Workers, as `npm run build` leaves it in dist/, in Node with
// fake Workers and doubles of `window` and `document`: the Worker that the page terminates as it
// goes away (`pagehide`, `freeze`, or hidden for a while where there is no `freeze`), the calls in
// flight then, the restoration in another Worker and its order, the calls that wait for it, the
// values that do not change, the `error` of the Worker and a restoration that fails.
import { test, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';
import { open, ZemdbError } from '../dist/index.js';
import { FakeWorker, settle } from './fake.mjs';

setFlagsFromString('--expose-gc');
const gc = runInNewContext('gc');

const OPTIONS = { server: 'http://server', person: 'ana', directory: 'zemdb/test' };
const HIDDEN_MS = 180_000;

// The Workers that the page created, in their order.
let workers;

// An event target that counts the listeners that it has.
class Counted extends EventTarget {
  #listening = [];

  get listeners() {
    return this.#listening.length;
  }

  addEventListener(type, listener, ...rest) {
    if (!this.#listening.some((one) => one.type === type && one.listener === listener)) {
      this.#listening.push({ type, listener });
    }
    super.addEventListener(type, listener, ...rest);
  }

  removeEventListener(type, listener, ...rest) {
    this.#listening = this.#listening.filter((one) => one.type !== type || one.listener !== listener);
    super.removeEventListener(type, listener, ...rest);
  }
}

// A page: `window`, and a `document` with `freeze` or without it, shown or hidden.
function page({ freeze = true, hidden = false } = {}) {
  globalThis.window = new Counted();
  const document = new Counted();
  document.visibilityState = hidden ? 'hidden' : 'visible';
  if (freeze) {
    document.onfreeze = null;
  }
  globalThis.document = document;
}

beforeEach(() => {
  workers = [];
  page();
});

afterEach(() => {
  delete globalThis.window;
  delete globalThis.document;
  mock.timers.reset();
});

const create = () => {
  const worker = new FakeWorker();
  workers.push(worker);
  return worker;
};

// The reply to the last message of `type` that `worker` got.
function answer(worker, type, outcome = {}) {
  worker.reply(worker.last(type).id, outcome);
}

// A client open on a fake Worker, with the room `room-1` open: the client, the room and the table
// `notes`.
async function opened(options = {}) {
  const opening = open({ ...OPTIONS, ...options, worker: create });
  await settle();
  answer(workers[0], 'open', { value: 'client-1' });
  const client = await opening;
  const roomOpening = client.room('room-1');
  await settle();
  answer(workers[0], 'room');
  const room = await roomOpening;
  return { client, room, notes: room.table('notes') };
}

// A watch whose subscription `subscription` the last Worker gave.
async function subscribed(watch, type = 'watch', subscription = 7) {
  await settle();
  answer(workers.at(-1), type, { value: subscription });
  await settle();
  return watch;
}

const value = (worker, value, subscription = 7) => worker.send({ type: 'value', subscription, value });
const posted = (worker) => worker.posted.map(({ id, ...message }) => message);
const failed = (code, details = {}) => ({ code, message: `failed with ${code}`, details });
const fire = (target, type, fields = {}) => target.dispatchEvent(Object.assign(new Event(type), fields));
const pagehide = () => fire(window, 'pagehide');
const pageshow = () => fire(window, 'pageshow', { persisted: true });

// The error of `promise`, which must fail with a `ZemdbError`.
async function failure(promise) {
  const error = await promise.then(() => null, (error) => error);
  assert.ok(error instanceof ZemdbError, `not a ZemdbError: ${error}`);
  return error;
}

// Answers the restoration in the last Worker, until it posts nothing more of it: its open, and
// each of its commands, with `outcomes[type]` (or `outcomes['type room']`), or with no value; the
// subscriptions get 20, 21 and on.
const RESTORES = ['open', 'setKey', 'setFreshness', 'room', 'watch', 'watchScan'];
async function restore(outcomes = {}) {
  const worker = workers.at(-1);
  let subscription = 20;
  for (let answered = 0; ;) {
    await settle();
    if (answered === worker.posted.length) {
      return worker;
    }
    for (; answered < worker.posted.length; answered += 1) {
      const { id, type, roomId } = worker.posted[answered];
      if (RESTORES.includes(type)) {
        const fallback = type === 'open' ? { value: 'client-1' } : type.startsWith('watch') ? { value: subscription++ } : {};
        worker.reply(id, outcomes[`${type} ${roomId}`] ?? outcomes[type] ?? fallback);
      }
    }
  }
}

test('pagehide terminates the Worker: a write in flight is OutcomeUnknown, the rest Terminated, and a watch waits', async () => {
  const { room, notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  value(workers[0], { id: 1, text: 'a' });
  const ready = watch.getSnapshot();
  const insert = notes.insert({ id: 2, text: 'b' });
  const discard = room.discard();
  const get = notes.get({ id: 1 });
  await settle();
  const [old] = workers;
  pagehide();
  assert.ok(old.terminated);
  assert.equal(old.listeners, 0, 'the page listens to the old Worker no more');
  assert.equal((await failure(insert)).code, 'OutcomeUnknown');
  assert.equal((await failure(discard)).code, 'OutcomeUnknown');
  assert.equal((await failure(get)).code, 'Terminated');
  assert.equal(watch.getSnapshot(), ready, 'the watch waits with its value');
  old.send({ type: 'value', subscription: 7, value: { id: 1, text: 'late' } });
  assert.equal(watch.getSnapshot(), ready, 'a message of the old Worker in the queue is not applied');
  assert.equal(workers.length, 1, 'no Worker until the page comes back');
  fire(window, 'pageshow', { persisted: false });
  assert.equal(workers.length, 1, 'a page that loads is no page that comes back');
});

test('back from the bfcache, another Worker restores the keys, the modes, the rooms and then the watches, and the write is not sent again', async () => {
  const { client, room, notes } = await opened();
  const key = { a: 'key' };
  for (const [call, type] of [[() => room.setKey(key), 'setKey'], [() => room.setFreshness('periodic'), 'setFreshness']]) {
    const done = call();
    await settle();
    answer(workers[0], type);
    await done;
  }
  const other = client.room('room-2');
  await settle();
  answer(workers[0], 'room');
  const room2 = await other;
  const removing = room2.setKey(key).then(() => room2.removeKey());
  await settle();
  answer(workers[0], 'setKey');
  await settle();
  answer(workers[0], 'removeKey');
  await removing;
  const watch = await subscribed(notes.watch({ id: 1 }));
  const scan = notes.watchScan({ limit: 2 });
  await settle();
  const insert = notes.insert({ id: 2, text: 'b' });
  await settle();
  pagehide();
  await failure(insert);
  pageshow();
  // Each step waits for the replies of the one before.
  const stepping = workers.at(-1);
  await settle();
  answer(stepping, 'open', { value: 'client-1' });
  await settle();
  assert.deepEqual(posted(stepping).map(({ type }) => type), ['open', 'setKey']);
  answer(stepping, 'setKey');
  await settle();
  assert.deepEqual(posted(stepping).map(({ type }) => type), ['open', 'setKey', 'setFreshness']);
  answer(stepping, 'setFreshness');
  await settle();
  assert.deepEqual(posted(stepping).slice(3).map(({ type }) => type), ['room', 'room']);
  const worker = await restore();
  assert.equal(worker, stepping);
  assert.deepEqual(posted(worker), [
    { type: 'open', options: OPTIONS },
    { type: 'setKey', roomId: 'room-1', key },
    { type: 'setFreshness', roomId: 'room-1', freshness: 'periodic' },
    { type: 'room', roomId: 'room-1' },
    { type: 'room', roomId: 'room-2' },
    { type: 'watch', roomId: 'room-1', table: 'notes', key: { id: 1 } },
    { type: 'watchScan', roomId: 'room-1', table: 'notes', scan: { limit: 2 } },
  ]);
  // Each value goes to its watch by the subscriptions of the new Worker.
  value(worker, { id: 1, text: 'new' }, 20);
  value(worker, [], 21);
  assert.deepEqual(watch.getSnapshot(), { status: 'ready', value: { id: 1, text: 'new' } });
  assert.deepEqual(scan.getSnapshot(), { status: 'ready', value: [] });
  const get = notes.get({ id: 2 });
  await settle();
  answer(worker, 'get', { value: null });
  assert.equal(await get, null);
  assert.equal(posted(worker).filter(({ type }) => type === 'insert').length, 0, 'the write is not sent again');
});

test('a value or an error the same as the last one is not told again: -0, NaN, a bigint, a Date and bytes', async () => {
  const { notes } = await opened();
  const watch = await subscribed(notes.watchScan(), 'watchScan');
  const rows = () => [{ id: 1n, ratio: -0, big: NaN, at: new Date(5), bad: new Date(NaN), data: new Uint8Array([1, 2]) }];
  value(workers[0], rows());
  const ready = watch.getSnapshot();
  const told = [];
  watch.subscribe(() => told.push(watch.getSnapshot()));
  pagehide();
  pageshow();
  const worker = await restore();
  value(worker, rows(), 20);
  assert.equal(watch.getSnapshot(), ready, 'the same value keeps the state');
  assert.equal(told.length, 0);
  assert.equal(posted(worker).filter(({ type }) => type === 'confirm').length, 1, 'and it is confirmed');
  const changed = [
    { ratio: 0 },
    { big: 1 },
    { id: 2n },
    { at: new Date(6) },
    { bad: new Date(0) },
    { data: new Uint8Array([1, 3]) },
    { data: new Uint8Array([1]) },
    { text: 'more' },
  ];
  for (const change of changed) {
    const before = watch.getSnapshot();
    value(worker, [{ ...rows()[0], ...change }], 20);
    const changed = watch.getSnapshot();
    assert.notEqual(changed, before, `a change: ${Object.keys(change)}`);
    value(worker, rows(), 20);
    assert.notEqual(watch.getSnapshot(), changed, `and back: ${Object.keys(change)}`);
  }
  value(worker, [...rows(), ...rows()], 20);
  const two = watch.getSnapshot();
  assert.equal(two.value.length, 2, 'another row');
  value(worker, [{ id: 1n }, ...rows()], 20);
  assert.notEqual(watch.getSnapshot(), two, 'a row without a column');
  const error = failed('ConstraintViolation', { violation: 'unique', constraint: 'notes_text' });
  worker.send({ type: 'value', subscription: 20, error });
  const errored = watch.getSnapshot();
  worker.send({ type: 'value', subscription: 20, error: { ...error, message: 'another message' } });
  assert.equal(watch.getSnapshot(), errored, 'the same code and details');
  worker.send({ type: 'value', subscription: 20, error: { ...error, details: { violation: 'unique' } } });
  assert.notEqual(watch.getSnapshot(), errored, 'other details');
  const other = watch.getSnapshot();
  worker.send({ type: 'value', subscription: 20, error: failed('Network', { violation: 'unique' }) });
  assert.notEqual(watch.getSnapshot(), other, 'another code');
});

test('a value the same as the last one is told once the watch had an error', async () => {
  const { notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  value(workers[0], { id: 1 });
  workers[0].send({ type: 'value', subscription: 7, error: failed('Network') });
  value(workers[0], { id: 1 });
  assert.equal(watch.getSnapshot().status, 'ready');
});

test('a room with its close or its discard in flight is not restored, and its watches end', async () => {
  const { client, room, notes } = await opened();
  const other = client.room('room-2');
  await settle();
  answer(workers[0], 'room');
  const room2 = await other;
  const watch = await subscribed(notes.watch({ id: 1 }));
  value(workers[0], { id: 1 });
  const watch2 = await subscribed(room2.table('notes').watch({ id: 1 }), 'watch', 8);
  const closing = room.close();
  const discarding = room2.discard();
  await settle();
  pagehide();
  assert.equal((await failure(closing)).code, 'Terminated');
  assert.equal((await failure(discarding)).code, 'OutcomeUnknown');
  pageshow();
  const worker = await restore();
  assert.deepEqual(posted(worker), [{ type: 'open', options: OPTIONS }]);
  assert.deepEqual(watch.getSnapshot(), { status: 'ended', value: { id: 1 } });
  assert.deepEqual(watch2.getSnapshot(), { status: 'ended' });
});

test('a room that does not open again leaves its watches with its error, and the others go on', async () => {
  const { client, notes } = await opened();
  const other = client.room('room-2');
  await settle();
  answer(workers[0], 'room');
  const room2 = await other;
  const watch = await subscribed(notes.watch({ id: 1 }));
  const watch2 = await subscribed(room2.table('notes').watch({ id: 1 }), 'watch', 8);
  pagehide();
  pageshow();
  const worker = await restore({ 'room room-2': { error: failed('Offline', { roomId: 'room-2' }) } });
  const snapshot = watch2.getSnapshot();
  assert.deepEqual([snapshot.status, snapshot.error.code, snapshot.error.details], ['error', 'Offline', { roomId: 'room-2' }]);
  assert.deepEqual(posted(worker).filter(({ type }) => type === 'watch').map(({ roomId }) => roomId), ['room-1']);
  value(worker, { id: 1 }, 20);
  assert.deepEqual(watch.getSnapshot(), { status: 'ready', value: { id: 1 } });
  // It is not restored the next time either.
  pagehide();
  pageshow();
  const next = await restore();
  assert.deepEqual(posted(next).filter(({ type }) => type === 'room').map(({ roomId }) => roomId), ['room-1']);
});

test('a call during the restoration waits for it, in its order; one past the limit is InUse and is not sent', async () => {
  const { room, notes } = await opened();
  pagehide();
  const waiting = [];
  for (let n = 0; n < 1024; n += 1) {
    waiting.push(n % 2 === 0 ? notes.get({ id: n }) : notes.update({ id: n }, { big: 1 }));
  }
  const late = await failure(room.sync());
  assert.equal(late.code, 'InUse');
  assert.deepEqual(late.details, {});
  assert.match(late.message, /restoration/);
  const watch = notes.watch({ id: 1 });
  await settle();
  const snapshot = watch.getSnapshot();
  assert.deepEqual([snapshot.status, snapshot.error?.code], ['error', 'InUse'], 'a watch past the limit too');
  pageshow();
  await settle();
  const worker = workers.at(-1);
  assert.deepEqual(posted(worker).map(({ type }) => type), ['open'], 'nothing goes before the open');
  answer(worker, 'open', { value: 'client-1' });
  await settle();
  answer(worker, 'room');
  await settle();
  await settle();
  const sent = posted(worker).slice(2);
  assert.equal(sent.length, 1024);
  assert.deepEqual(sent.slice(0, 2), [
    { type: 'get', roomId: 'room-1', table: 'notes', key: { id: 0 } },
    { type: 'update', roomId: 'room-1', table: 'notes', key: { id: 1 }, changes: { big: 1 } },
  ]);
  assert.ok(!sent.some(({ type }) => type === 'sync' || type === 'watch'));
  answer(worker, 'get', { value: { id: 1022 } });
  assert.deepEqual(await waiting[1022], { id: 1022 });
});

test('a shutdown with the queue full cuts the restoration and answers: the calls that waited are Terminated', async () => {
  const { client, notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  pagehide();
  pageshow();
  const waiting = [];
  for (let n = 0; n < 1023; n += 1) {
    waiting.push(failure(notes.update({ id: n }, { big: 1 })));
  }
  // The last of the 1024.
  const queued = notes.watch({ id: 2 });
  await settle();
  const worker = workers.at(-1);
  const shutdown = client.shutdown();
  await settle();
  assert.deepEqual(posted(worker).map(({ type }) => type), ['open', 'shutdown'], 'its shutdown goes during its open');
  for (const call of waiting) {
    assert.equal((await call).code, 'Terminated');
  }
  assert.equal((await failure(notes.get({ id: 1 }))).code, 'Terminated', 'a call during the shutdown');
  answer(worker, 'open', { value: 'client-1' });
  await settle();
  assert.deepEqual(posted(worker).map(({ type }) => type), ['open', 'shutdown'], 'the restoration does not go on');
  answer(worker, 'shutdown');
  await shutdown;
  assert.ok(worker.terminated);
  assert.equal(watch.getSnapshot().status, 'ended');
  assert.deepEqual(queued.getSnapshot(), { status: 'ended' }, 'a watch that waited ends, as the others');
  assert.equal((await failure(notes.get({ id: 1 }))).code, 'Terminated');
});

test('a shutdown while the page is away answers at once, without a Worker', async () => {
  const { client, notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  pagehide();
  const waiting = notes.get({ id: 1 });
  await client.shutdown();
  assert.equal((await failure(waiting)).code, 'Terminated');
  assert.equal(watch.getSnapshot().status, 'ended');
  pageshow();
  assert.equal(workers.length, 1, 'the page is followed no more');
  assert.equal(window.listeners + document.listeners, 0);
});

test('a watch closed during the restoration ends at once and is not restored, or is unwatched once subscribed', async () => {
  const { notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  const later = await subscribed(notes.watch({ id: 2 }), 'watch', 8);
  pagehide();
  pageshow();
  const closed = watch.close();
  assert.equal(watch.getSnapshot().status, 'ended');
  await closed;
  const worker = workers.at(-1);
  await settle();
  answer(worker, 'open', { value: 'client-1' });
  await settle();
  answer(worker, 'room');
  await settle();
  assert.deepEqual(posted(worker).filter(({ type }) => type === 'watch').map(({ key }) => key), [{ id: 2 }]);
  const closing = later.close();
  await settle();
  assert.equal(worker.last('unwatch'), undefined, 'its subscription did not come yet');
  answer(worker, 'watch', { value: 30 });
  await settle();
  assert.deepEqual(posted(worker).at(-1), { type: 'unwatch', subscription: 30 });
  answer(worker, 'unwatch');
  await closing;
});

test('a subscription in flight as the page goes away subscribes in the next Worker', async () => {
  const { notes } = await opened();
  const watch = notes.watch({ id: 1 });
  await settle();
  pagehide();
  await settle();
  assert.equal(watch.getSnapshot().status, 'pending');
  pageshow();
  const worker = await restore();
  value(worker, { id: 1 }, 20);
  assert.deepEqual(watch.getSnapshot(), { status: 'ready', value: { id: 1 } });
});

test('the page that goes away during the restoration restores again once it comes back', async () => {
  const { notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  pagehide();
  pageshow();
  const waiting = notes.get({ id: 1 });
  await settle();
  const cut = workers.at(-1);
  answer(cut, 'open', { value: 'client-1' });
  await settle();
  pagehide();
  assert.ok(cut.terminated);
  answer(cut, 'room');
  pageshow();
  const worker = await restore();
  assert.equal(workers.length, 3);
  assert.deepEqual(posted(worker).map(({ type }) => type), ['open', 'room', 'watch', 'get']);
  answer(worker, 'get', { value: null });
  assert.equal(await waiting, null);
  value(worker, { id: 1 }, 20);
  assert.equal(watch.getSnapshot().status, 'ready');
});

test('freeze and resume terminate the Worker and restore it, as pagehide and pageshow', async () => {
  const { notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  fire(document, 'freeze');
  assert.ok(workers[0].terminated);
  fire(document, 'resume');
  const worker = await restore();
  fire(window, 'pageshow', { persisted: true });
  assert.equal(workers.length, 2, 'once');
  value(worker, { id: 1 }, 20);
  assert.equal(watch.getSnapshot().status, 'ready');
});

test('an error of the Worker leaves the client Terminated, and calls onTerminated', async () => {
  const { client, notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  value(workers[0], { id: 1 });
  let called = 0;
  client.onTerminated(() => { called += 1; });
  const stopped = client.onTerminated(() => assert.fail('it stopped'));
  stopped();
  client.onTerminated(() => { throw new Error('a callback that throws'); });
  const reported = [];
  globalThis.reportError = (error) => reported.push(error.message);
  try {
    const insert = notes.insert({ id: 2 });
    const get = notes.get({ id: 1 });
    await settle();
    fire(workers[0], 'error');
    assert.ok(workers[0].terminated);
    assert.equal((await failure(insert)).code, 'OutcomeUnknown');
    assert.equal((await failure(get)).code, 'Terminated');
    const snapshot = watch.getSnapshot();
    assert.deepEqual([snapshot.status, snapshot.error.code, snapshot.value], ['error', 'Terminated', { id: 1 }]);
    assert.equal(called, 1);
    assert.deepEqual(reported, ['a callback that throws']);
    assert.equal((await failure(notes.get({ id: 1 }))).code, 'Terminated');
    let late = 0;
    client.onTerminated(() => { late += 1; });
    await settle();
    assert.equal(late, 1, 'one that comes after it is called too');
    pagehide();
    pageshow();
    assert.equal(workers.length, 1, 'it does not open again');
    assert.equal(window.listeners + document.listeners, 0, 'it follows the page no more');
    await client.shutdown();
  } finally {
    delete globalThis.reportError;
  }
});

test('an error of the Worker during the open rejects it with Terminated', async () => {
  const opening = open({ ...OPTIONS, worker: create });
  await settle();
  fire(workers[0], 'error');
  assert.equal((await failure(opening)).code, 'Terminated');
  assert.ok(workers[0].terminated);
});

test('a page that goes away during the open ends it, Terminated', async () => {
  const opening = open({ ...OPTIONS, worker: create });
  await settle();
  pagehide();
  assert.equal((await failure(opening)).code, 'Terminated');
  pageshow();
  assert.equal(workers.length, 1);
});

test('a restoration that fails ends the client: each watch keeps its error, and the calls that waited are Terminated', async () => {
  const { client, notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  let called = 0;
  client.onTerminated(() => { called += 1; });
  pagehide();
  const waiting = failure(notes.get({ id: 1 }));
  pageshow();
  await restore({ open: { error: failed('InUse') } });
  assert.equal((await waiting).code, 'Terminated');
  const snapshot = watch.getSnapshot();
  assert.deepEqual([snapshot.status, snapshot.error.code], ['error', 'InUse']);
  assert.equal(called, 1);
  assert.ok(workers[1].terminated);
});

test('a page with no freeze terminates its Worker once hidden for 180 s, and opens another one once shown', async () => {
  mock.timers.enable({ apis: ['setTimeout'] });
  page({ freeze: false });
  const { notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  document.visibilityState = 'hidden';
  fire(document, 'visibilitychange');
  fire(document, 'visibilitychange');
  mock.timers.tick(HIDDEN_MS - 1);
  assert.ok(!workers[0].terminated, 'not before the deadline');
  document.visibilityState = 'visible';
  fire(document, 'visibilitychange');
  mock.timers.tick(HIDDEN_MS);
  assert.ok(!workers[0].terminated, 'shown before the deadline: the deadline is cleared');
  assert.equal(workers.length, 1);
  document.visibilityState = 'hidden';
  fire(document, 'visibilitychange');
  fire(document, 'visibilitychange');
  mock.timers.tick(HIDDEN_MS);
  assert.ok(workers[0].terminated, 'hidden for the deadline, once');
  document.visibilityState = 'visible';
  fire(document, 'visibilitychange');
  const worker = await restore();
  value(worker, { id: 1 }, 20);
  assert.equal(watch.getSnapshot().status, 'ready');
});

test('a page with no freeze that opens hidden arms the deadline, and pagehide clears it', async () => {
  mock.timers.enable({ apis: ['setTimeout'] });
  page({ freeze: false, hidden: true });
  await opened();
  mock.timers.tick(HIDDEN_MS);
  assert.ok(workers[0].terminated, 'hidden since the open');
  document.visibilityState = 'visible';
  fire(document, 'visibilitychange');
  await restore();
  document.visibilityState = 'hidden';
  fire(document, 'visibilitychange');
  pagehide();
  pageshow();
  const worker = await restore();
  mock.timers.tick(HIDDEN_MS);
  assert.ok(!worker.terminated, 'the deadline went with the pagehide');
});

test('a page with freeze has no deadline when hidden', async () => {
  mock.timers.enable({ apis: ['setTimeout'] });
  await opened();
  document.visibilityState = 'hidden';
  fire(document, 'visibilitychange');
  mock.timers.tick(HIDDEN_MS * 2);
  assert.ok(!workers[0].terminated);
});

test('the callbacks of onTerminated are kept until they are called, or stopped', async () => {
  const { client } = await opened();
  let kept;
  let stoppedKept;
  (() => {
    const callback = () => undefined;
    kept = new WeakRef(callback);
    client.onTerminated(callback);
    const stopped = () => undefined;
    stoppedKept = new WeakRef(stopped);
    client.onTerminated(stopped)();
  })();
  await settle();
  gc();
  assert.notEqual(kept.deref(), undefined, 'kept until the client is Terminated');
  assert.equal(stoppedKept.deref(), undefined, 'one stopped is kept no more');
  fire(workers[0], 'error');
  await settle();
  gc();
  assert.equal(kept.deref(), undefined, 'one called is kept no more');
});

test('a watch made while the page is away, and closed before it comes back, is not subscribed', async () => {
  const { notes } = await opened();
  pagehide();
  const watch = notes.watch({ id: 1 });
  const kept = notes.watch({ id: 2 });
  await watch.close();
  assert.equal(watch.getSnapshot().status, 'ended');
  pageshow();
  const worker = await restore();
  assert.deepEqual(posted(worker).filter(({ type }) => type === 'watch').map(({ key }) => key), [{ id: 2 }]);
  value(worker, { id: 2 }, 20);
  assert.equal(kept.getSnapshot().status, 'ready');
});

test('a watch whose subscription failed is not subscribed again', async () => {
  const { notes } = await opened();
  const watch = notes.watch({ id: 1 });
  await settle();
  answer(workers[0], 'watch', { error: failed('Validation') });
  await settle();
  assert.equal(watch.getSnapshot().error.code, 'Validation');
  pagehide();
  pageshow();
  const worker = await restore();
  assert.deepEqual(posted(worker).map(({ type }) => type), ['open', 'room']);
  assert.equal(watch.getSnapshot().error.code, 'Validation');
});

test('the page that goes away while the watches subscribe again cuts the restoration, and the calls keep waiting', async () => {
  const { notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  pagehide();
  const waiting = notes.get({ id: 1 });
  pageshow();
  const cut = workers.at(-1);
  await settle();
  answer(cut, 'open', { value: 'client-1' });
  await settle();
  answer(cut, 'room');
  await settle();
  assert.equal(cut.last('watch').type, 'watch');
  pagehide();
  await settle();
  assert.equal(cut.last('get'), undefined, 'the call did not go');
  pageshow();
  const worker = await restore();
  answer(worker, 'get', { value: null });
  assert.equal(await waiting, null);
  value(worker, { id: 1 }, 20);
  assert.equal(watch.getSnapshot().status, 'ready');
});

test('an error of the Worker during the shutdown fails it, Terminated, and calls no onTerminated', async () => {
  const { client, notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  let called = 0;
  client.onTerminated(() => { called += 1; });
  const shutdown = failure(client.shutdown());
  await settle();
  fire(workers[0], 'error');
  assert.equal((await shutdown).code, 'Terminated');
  assert.ok(workers[0].terminated);
  assert.equal(called, 0);
  assert.equal(watch.getSnapshot().status, 'ended');
});

test('a shutdown while the restoration waits for its open, its keys or its modes cuts it there', async () => {
  for (const step of ['open', 'setKey', 'setFreshness']) {
    workers = [];
    const { client, room } = await opened();
    for (const [call, type] of [[() => room.setKey({ a: 'key' }), 'setKey'], [() => room.setFreshness('manual'), 'setFreshness']]) {
      const done = call();
      await settle();
      answer(workers[0], type);
      await done;
    }
    pagehide();
    pageshow();
    const worker = workers.at(-1);
    await settle();
    if (step !== 'open') {
      answer(worker, 'open', { value: 'client-1' });
      await settle();
    }
    if (step === 'setFreshness') {
      answer(worker, 'setKey');
      await settle();
    }
    const shutdown = client.shutdown();
    await settle();
    answer(worker, step, step === 'open' ? { value: 'client-1' } : {});
    await settle();
    answer(worker, 'shutdown');
    await shutdown;
    const types = posted(worker).map(({ type }) => type);
    assert.equal(types.at(-1), 'shutdown', `nothing after the shutdown, waiting for ${step}: ${types}`);
    assert.ok(!types.includes('room'));
  }
});

test('a room whose room answers after its close is not restored', async () => {
  const { client, room } = await opened();
  const again = client.room('room-1');
  const closing = room.close();
  await settle();
  const [roomId, closeId] = [workers[0].last('room').id, workers[0].last('close').id];
  workers[0].reply(roomId);
  workers[0].reply(closeId);
  await again;
  await closing;
  pagehide();
  pageshow();
  const worker = await restore();
  assert.deepEqual(posted(worker).map(({ type }) => type), ['open']);
});

test('a watch closed while it waits leaves its place to another call', async () => {
  const { notes } = await opened();
  pagehide();
  const watch = notes.watch({ id: 1 });
  const waiting = [];
  for (let n = 0; n < 1023; n += 1) {
    waiting.push(notes.get({ id: n }));
  }
  await watch.close();
  const last = notes.get({ id: 1023 });
  pageshow();
  const worker = await restore();
  const gets = worker.posted.filter(({ type }) => type === 'get');
  assert.equal(gets.length, 1024, 'the 1024th call took the place of the watch');
  for (const { id } of gets) {
    worker.reply(id, { value: null });
  }
  assert.equal(await last, null);
  await Promise.all(waiting);
});

test('a Worker that cannot be created fails the open, and the page is followed no more', async () => {
  const opening = open({ ...OPTIONS, worker: () => { throw new Error('refused by the policy'); } });
  await assert.rejects(opening, /refused by the policy/);
  assert.equal(window.listeners + document.listeners, 0);
});

test('the deadline of a hidden page goes with the shutdown, and keeps nothing', async () => {
  mock.timers.enable({ apis: ['setTimeout'] });
  page({ freeze: false, hidden: true });
  let kept;
  await (async () => {
    const token = () => null;
    kept = new WeakRef(token);
    const { client } = await opened({ token });
    const shutdown = client.shutdown();
    await settle();
    answer(workers[0], 'shutdown');
    await shutdown;
  })();
  await settle();
  gc();
  assert.equal(kept.deref(), undefined, 'the deadline keeps the client no more');
});

test('a room whose close answers before its room is not restored', async () => {
  const { client, room } = await opened();
  const again = client.room('room-1');
  const closing = room.close();
  await settle();
  const [roomId, closeId] = [workers[0].last('room').id, workers[0].last('close').id];
  workers[0].reply(closeId);
  await settle();
  workers[0].reply(roomId);
  await again;
  await closing;
  pagehide();
  pageshow();
  const worker = await restore();
  assert.deepEqual(posted(worker).map(({ type }) => type), ['open']);
});

test('a room opened again after its close answered is restored', async () => {
  const { client, room } = await opened();
  const closing = room.close();
  await settle();
  answer(workers[0], 'close');
  await closing;
  const again = client.room('room-1');
  await settle();
  answer(workers[0], 'room');
  await again;
  pagehide();
  pageshow();
  const worker = await restore();
  assert.deepEqual(posted(worker).map(({ type }) => type), ['open', 'room']);
});

test('a room that another client released is not restored, and its watches end', async () => {
  const { client, notes } = await opened();
  const other = client.room('room-2');
  await settle();
  answer(workers[0], 'room');
  await other;
  const watch = await subscribed(notes.watch({ id: 1 }));
  workers[0].send({ type: 'ended', subscription: 7 });
  workers[0].send({ type: 'released', roomId: 'room-1' });
  assert.equal(watch.getSnapshot().status, 'ended');
  pagehide();
  pageshow();
  const worker = await restore();
  assert.deepEqual(posted(worker).map(({ type, roomId }) => [type, roomId]), [['open', undefined], ['room', 'room-2']]);
});

test('a room whose room answers after the room was released is restored, as it opened it again', async () => {
  const { client } = await opened();
  const again = client.room('room-1');
  await settle();
  workers[0].send({ type: 'released', roomId: 'room-1' });
  answer(workers[0], 'room');
  await again;
  pagehide();
  pageshow();
  const worker = await restore();
  assert.deepEqual(posted(worker).map(({ type }) => type), ['open', 'room']);
});

test('the page that goes away with a shutdown in flight terminates its Worker, and the shutdown is Terminated', async () => {
  for (const away of ['pagehide', 'freeze', 'hidden']) {
    workers = [];
    page({ freeze: away !== 'hidden' });
    mock.timers.enable({ apis: ['setTimeout'] });
    const { client, notes } = await opened();
    const insert = notes.insert({ id: 1, text: 'a' });
    const shutdown = client.shutdown();
    await settle();
    assert.equal(workers[0].last('shutdown')?.type, 'shutdown', away);
    if (away === 'pagehide') {
      pagehide();
    } else if (away === 'freeze') {
      fire(document, 'freeze');
    } else {
      document.visibilityState = 'hidden';
      fire(document, 'visibilitychange');
      mock.timers.tick(HIDDEN_MS);
    }
    assert.ok(workers[0].terminated, `${away}: the Worker still runs`);
    assert.equal((await failure(shutdown)).code, 'Terminated', away);
    assert.equal((await failure(insert)).code, 'OutcomeUnknown', away);
    assert.equal(window.listeners + document.listeners, 0, `${away}: the page is followed no more`);
    mock.timers.reset();
  }
});

test('a restoration whose Worker cannot be created ends the client, Terminated', async () => {
  let refuse = false;
  const opening = open({
    ...OPTIONS,
    worker: () => {
      if (refuse) {
        throw new Error('refused by the policy');
      }
      return create();
    },
  });
  await settle();
  answer(workers[0], 'open', { value: 'client-1' });
  const client = await opening;
  const room = client.room('room-1');
  await settle();
  answer(workers[0], 'room');
  const notes = (await room).table('notes');
  const watch = await subscribed(notes.watch({ id: 1 }));
  let called = 0;
  client.onTerminated(() => {
    called += 1;
  });
  pagehide();
  const waiting = notes.get({ id: 1 });
  refuse = true;
  const unhandled = [];
  const record = (reason) => unhandled.push(reason);
  process.on('unhandledRejection', record);
  try {
    pageshow();
    assert.equal((await failure(waiting)).code, 'Terminated');
    await settle();
    assert.equal(called, 1);
    const snapshot = watch.getSnapshot();
    assert.deepEqual([snapshot.status, snapshot.error.code], ['error', 'Terminated']);
    assert.equal((await failure(notes.get({ id: 1 }))).code, 'Terminated');
    assert.equal(window.listeners + document.listeners, 0, 'the page is followed no more');
    assert.deepEqual(unhandled, []);
  } finally {
    process.off('unhandledRejection', record);
  }
});
