// The `watch` of the API of the page, as `npm run build` leaves it in dist/, in Node with a fake
// Worker: its states and their references, the confirmation of each value, the end, the close,
// the shutdown and what it keeps.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';
import { open, ZemdbError } from '../dist/index.js';
import { FakeWorker, settle } from './fake.mjs';

setFlagsFromString('--expose-gc');
const gc = runInNewContext('gc');

const OPTIONS = { server: 'http://server', person: 'ana', directory: 'zemdb/test' };

// The table `notes` of the room `room-1`, open on a fake Worker: the client, the room, the table
// and the Worker.
async function table() {
  const worker = new FakeWorker();
  const opening = open({ ...OPTIONS, worker: () => worker });
  await settle();
  worker.reply(worker.last('open').id, { value: 'client-1' });
  const client = await opening;
  const roomOpening = client.room('room-1');
  await settle();
  worker.reply(worker.last('room').id);
  const room = await roomOpening;
  return { client, room, notes: room.table('notes'), worker };
}

// A watch whose subscription `subscription` the Worker gave, and what its subscribers were told.
async function subscribed(watching, worker, subscription = 7) {
  await settle();
  worker.reply(worker.last(watching.type).id, { value: subscription });
  await settle();
  const told = [];
  watching.watch.subscribe(() => told.push(watching.watch.getSnapshot()));
  return { watch: watching.watch, told };
}

const confirms = (worker) => worker.posted.filter((message) => message.type === 'confirm');
const value = (worker, value, subscription = 7) => worker.send({ type: 'value', subscription, value });
const failed = (code, details = {}) => ({ code, message: `failed with ${code}`, details });

test('a watch posts its message, and is pending until its first value, which it confirms', async () => {
  const { notes, worker } = await table();
  const watch = notes.watch({ id: 1 });
  const pending = watch.getSnapshot();
  assert.deepEqual(pending, { status: 'pending' });
  assert.ok(Object.isFrozen(pending));
  await settle();
  const { id, ...message } = worker.last('watch');
  assert.deepEqual(message, { type: 'watch', roomId: 'room-1', table: 'notes', key: { id: 1 } });
  worker.reply(id, { value: 7 });
  await settle();
  assert.equal(watch.getSnapshot(), pending, 'the subscription is no value');
  const told = [];
  watch.subscribe(() => told.push(watch.getSnapshot()));
  const row = { id: 1, text: 'a', data: new Uint8Array([1]), at: new Date(5) };
  value(worker, row);
  const ready = watch.getSnapshot();
  assert.deepEqual(ready, { status: 'ready', value: row });
  assert.ok(Object.isFrozen(ready) && Object.isFrozen(ready.value));
  assert.deepEqual(told, [ready]);
  assert.deepEqual(confirms(worker).map(({ id, ...rest }) => rest), [{ type: 'confirm', subscription: 7 }]);
});

test('the reference does not change without a value, an error or the end', async () => {
  const { client, notes, worker } = await table();
  const { watch, told } = await subscribed({ watch: notes.watch({ id: 1 }), type: 'watch' }, worker);
  value(worker, null);
  const first = watch.getSnapshot();
  assert.deepEqual(first, { status: 'ready', value: null });
  assert.equal(watch.getSnapshot(), first);
  // The reply to its confirm, a value of another subscription, and other calls.
  worker.reply(confirms(worker)[0].id);
  value(worker, { id: 2 }, 8);
  const room = client.room('room-2');
  await settle();
  worker.reply(worker.last('room').id);
  await room;
  assert.equal(watch.getSnapshot(), first);
  assert.equal(told.length, 1);
  value(worker, { id: 1 });
  assert.notEqual(watch.getSnapshot(), first);
  assert.equal(told.length, 2);
});

test('each value and each error is confirmed once, as it comes: one in flight at a time', async () => {
  const { notes, worker } = await table();
  const { watch } = await subscribed({ watch: notes.watch({ id: 1 }), type: 'watch' }, worker);
  const seen = [];
  watch.subscribe(() => seen.push(confirms(worker).length));
  for (let n = 1; n <= 3; n += 1) {
    value(worker, { id: 1, n });
    assert.equal(confirms(worker).length, n, `confirmed as value ${n} came`);
  }
  worker.send({ type: 'value', subscription: 7, error: failed('Network') });
  assert.equal(confirms(worker).length, 4, 'an error is confirmed too');
  assert.deepEqual(seen, [0, 1, 2, 3], 'each kept before it is confirmed');
  assert.ok(confirms(worker).every((message) => message.subscription === 7));
});

test('an error keeps the last value, if there was one, and a value after it is ready', async () => {
  const { notes, worker } = await table();
  const { watch } = await subscribed({ watch: notes.watch({ id: 1 }), type: 'watch' }, worker);
  worker.send({ type: 'value', subscription: 7, error: failed('OutOfRange', { table: 'notes', column: 'big' }) });
  const first = watch.getSnapshot();
  assert.equal(first.status, 'error');
  assert.ok(first.error instanceof ZemdbError);
  assert.deepEqual([first.error.code, first.error.details], ['OutOfRange', { table: 'notes', column: 'big' }]);
  assert.equal('value' in first, false, 'no value before the first');
  assert.ok(Object.isFrozen(first));
  value(worker, null);
  worker.send({ type: 'value', subscription: 7, error: failed('Decryption') });
  const second = watch.getSnapshot();
  assert.deepEqual([second.status, second.error.code, 'value' in second, second.value], ['error', 'Decryption', true, null]);
  value(worker, { id: 1 });
  assert.deepEqual(watch.getSnapshot(), { status: 'ready', value: { id: 1 } });
});

test('a watch that does not subscribe is an error without a value', async () => {
  const { notes, worker } = await table();
  const watch = notes.watchScan({ limit: 1 });
  const told = [];
  watch.subscribe(() => told.push(watch.getSnapshot()));
  await settle();
  worker.reply(worker.last('watchScan').id, { error: failed('RoomClosed', { roomId: 'room-1' }) });
  await settle();
  const snapshot = watch.getSnapshot();
  assert.deepEqual([snapshot.status, snapshot.error.code, 'value' in snapshot], ['error', 'RoomClosed', false]);
  assert.deepEqual(told, [snapshot]);
  await watch.close();
  assert.equal(worker.last('unwatch'), undefined, 'no subscription to end');
});

test('watchScan posts its scan, and freezes its rows and their array', async () => {
  const { notes, worker } = await table();
  const all = notes.watchScan();
  await settle();
  const { id: _, ...message } = worker.last('watchScan');
  assert.deepEqual(message, { type: 'watchScan', roomId: 'room-1', table: 'notes' });
  const scan = { from: { key: { id: 1 } }, backward: true, columns: ['id'] };
  const { watch } = await subscribed({ watch: notes.watchScan(scan), type: 'watchScan' }, worker);
  assert.deepEqual(worker.last('watchScan').scan, scan);
  const rows = [{ id: 1, data: new Uint8Array([1, 2]) }, { id: 2, at: new Date(3) }];
  value(worker, rows);
  const { value: got } = watch.getSnapshot();
  assert.deepEqual(got, rows);
  assert.ok(Object.isFrozen(got) && got.every((row) => Object.isFrozen(row)));
  assert.equal(all.getSnapshot().status, 'pending');
});

test('the end of a subscription is ended with the last value, and nothing after it', async () => {
  const { notes, worker } = await table();
  const { watch, told } = await subscribed({ watch: notes.watch({ id: 1 }), type: 'watch' }, worker);
  value(worker, { id: 1 });
  worker.send({ type: 'ended', subscription: 7 });
  const ended = watch.getSnapshot();
  assert.deepEqual(ended, { status: 'ended', value: { id: 1 } });
  assert.ok(Object.isFrozen(ended));
  value(worker, { id: 1, late: true });
  worker.send({ type: 'ended', subscription: 7 });
  assert.equal(watch.getSnapshot(), ended);
  assert.equal(told.length, 2);
  assert.equal(confirms(worker).length, 2, 'a value after the end is confirmed, and not told');
  await watch.close();
  assert.equal(worker.last('unwatch'), undefined, 'an ended subscription is not unwatched');
});

test('close unwatches once, ends at once, and tells nothing afterwards', async () => {
  const { notes, worker } = await table();
  const { watch, told } = await subscribed({ watch: notes.watch({ id: 1 }), type: 'watch' }, worker);
  value(worker, { id: 1 });
  const closing = watch.close();
  const again = watch.close();
  const ended = watch.getSnapshot();
  assert.deepEqual(ended, { status: 'ended', value: { id: 1 } });
  assert.equal(told.length, 2, 'the end is told once');
  // What was in the queue of the page.
  value(worker, { id: 1, late: true });
  worker.send({ type: 'value', subscription: 7, error: failed('Network') });
  worker.send({ type: 'ended', subscription: 7 });
  assert.equal(watch.getSnapshot(), ended);
  assert.equal(told.length, 2);
  assert.equal(confirms(worker).length, 3, 'what the page let go is still confirmed');
  await settle();
  const unwatches = worker.posted.filter((message) => message.type === 'unwatch');
  assert.deepEqual(unwatches.map(({ id, ...rest }) => rest), [{ type: 'unwatch', subscription: 7 }]);
  let closed = 0;
  closing.then(() => { closed += 1; });
  again.then(() => { closed += 1; });
  await settle();
  assert.equal(closed, 0, 'both, until its reply');
  worker.reply(unwatches[0].id);
  await closing;
  await again;
});

test('a close before the subscription unwatches it once it comes', async () => {
  const { notes, worker } = await table();
  const watch = notes.watch({ id: 1 });
  const told = [];
  watch.subscribe(() => told.push(watch.getSnapshot()));
  const closing = watch.close();
  assert.deepEqual(watch.getSnapshot(), { status: 'ended' });
  await settle();
  assert.equal(worker.last('unwatch'), undefined);
  worker.reply(worker.last('watch').id, { value: 9 });
  value(worker, { id: 1 }, 9);
  await settle();
  assert.equal(worker.last('unwatch').subscription, 9);
  worker.reply(worker.last('unwatch').id);
  await closing;
  assert.equal(told.length, 1);
  assert.deepEqual(watch.getSnapshot(), { status: 'ended' });
});

test('a close from a notice ends the telling of that change, and one subscribed after the end is kept no more', async () => {
  const { notes, worker } = await table();
  const { watch } = await subscribed({ watch: notes.watch({ id: 1 }), type: 'watch' }, worker);
  const heard = [];
  watch.subscribe(() => {
    heard.push(`a:${watch.getSnapshot().status}`);
    if (watch.getSnapshot().status === 'ready') watch.close();
  });
  let left;
  const leaving = watch.subscribe(() => { left(); });
  watch.subscribe(() => { heard.push(`b:${watch.getSnapshot().status}`); });
  left = watch.subscribe(() => { heard.push('c'); });
  value(worker, { id: 1 });
  assert.deepEqual(heard, ['a:ready', 'a:ended', 'b:ended']);
  let callback;
  (() => {
    const own = () => undefined;
    callback = new WeakRef(own);
    watch.subscribe(own);
  })();
  await settle();
  gc();
  assert.equal(callback.deref(), undefined);
  leaving();
});

test('an unsubscribed callback is not told, and one that throws does not stop the others', async () => {
  const { notes, worker } = await table();
  const { watch, told } = await subscribed({ watch: notes.watch({ id: 1 }), type: 'watch' }, worker);
  const thrown = [];
  globalThis.reportError = (error) => thrown.push(error.message);
  let other = 0;
  const unsubscribe = watch.subscribe(() => { other += 1; });
  const { subscribe, getSnapshot } = watch;
  const throwing = subscribe(() => { throw new Error('a callback that throws'); });
  let later = 0;
  const once = watch.subscribe(() => {
    once();
    watch.subscribe(() => { later += 1; });
  });
  value(worker, { id: 1 });
  assert.equal(later, 0, 'one subscribed as the others are told waits for the next change');
  unsubscribe();
  unsubscribe();
  value(worker, { id: 2 });
  throwing();
  await settle();
  delete globalThis.reportError;
  assert.equal(other, 1);
  assert.equal(later, 1);
  assert.equal(told.length, 2, 'the first one is told, also after one that throws');
  assert.deepEqual(thrown, ['a callback that throws', 'a callback that throws']);
  assert.deepEqual(getSnapshot(), { status: 'ready', value: { id: 2 } }, 'its methods are bound');
  assert.equal(confirms(worker).length, 2);
});

test('the shutdown ends each watch, and keeps none, and a watch after it is Terminated', async () => {
  const { client, notes, worker } = await table();
  const { watch } = await subscribed({ watch: notes.watch({ id: 1 }), type: 'watch' }, worker);
  value(worker, { id: 1 });
  const unanswered = notes.watchScan();
  let kept;
  await (async () => {
    const { watch: another } = await subscribed({ watch: notes.watch({ id: 2 }), type: 'watch' }, worker, 8);
    kept = new WeakRef(another);
  })();
  const shutdown = client.shutdown();
  await settle();
  worker.reply(worker.last('shutdown').id);
  await shutdown;
  assert.deepEqual(watch.getSnapshot(), { status: 'ended', value: { id: 1 } });
  assert.deepEqual(unanswered.getSnapshot(), { status: 'ended' }, 'also one whose reply did not come');
  await watch.close();
  const after = notes.watch({ id: 1 });
  await settle();
  const snapshot = after.getSnapshot();
  assert.deepEqual([snapshot.status, snapshot.error.code], ['error', 'Terminated']);
  gc();
  assert.equal(kept.deref(), undefined, 'the page keeps no watch of the Worker that ended');
});

test('an ended watch keeps its subscribers no more', async () => {
  const { notes, worker } = await table();
  const { watch } = await subscribed({ watch: notes.watch({ id: 1 }), type: 'watch' }, worker);
  let callback;
  (() => {
    const own = () => undefined;
    callback = new WeakRef(own);
    watch.subscribe(own);
  })();
  worker.send({ type: 'ended', subscription: 7 });
  await settle();
  gc();
  assert.equal(callback.deref(), undefined);
  assert.equal(watch.getSnapshot().status, 'ended');
});

test('a watch keeps only its last value, and once ended or closed the page keeps it no more', async () => {
  const { notes, worker } = await table();
  const big = () => ({ id: 1, text: new Array(1 << 16).fill('x').join('') });
  let first;
  let watch;
  let ended;
  await (async () => {
    const { watch: one } = await subscribed({ watch: notes.watch({ id: 1 }), type: 'watch' }, worker, 7);
    const { watch: two } = await subscribed({ watch: notes.watch({ id: 2 }), type: 'watch' }, worker, 8);
    const row = big();
    first = new WeakRef(row);
    value(worker, row, 7);
    value(worker, big(), 7);
    watch = new WeakRef(one);
    ended = new WeakRef(two);
    worker.send({ type: 'ended', subscription: 8 });
    const closing = one.close();
    await settle();
    worker.reply(worker.last('unwatch').id);
    await closing;
  })();
  await settle();
  gc();
  assert.equal(first.deref(), undefined, 'the value before the last');
  assert.equal(watch.deref(), undefined, 'a watch closed');
  assert.equal(ended.deref(), undefined, 'a watch ended');
});
