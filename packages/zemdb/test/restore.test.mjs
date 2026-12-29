// Chains of the client of the page that cross the life of the page, the restoration in another
// Worker and the protocol of the tabs: what another client of the directory does to a room during
// a restoration, and the deadline of a hidden page during a restoration. With fake Workers and a
// fake page, as in session.test.mjs.
import { test, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import { open } from '../dist/index.js';
import { FakeWorker, settle } from './fake.mjs';

const OPTIONS = { server: 'http://server', person: 'ana', directory: 'zemdb/test' };
const HIDDEN_MS = 180_000;

let workers;

function page({ freeze = true, hidden = false } = {}) {
  globalThis.window = new EventTarget();
  const document = new EventTarget();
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

function answer(worker, type, outcome = {}) {
  worker.reply(worker.last(type).id, outcome);
}

async function opened() {
  const opening = open({ ...OPTIONS, worker: create });
  await settle();
  answer(workers[0], 'open', { value: 'client-1' });
  const client = await opening;
  const roomOpening = client.room('room-1');
  await settle();
  answer(workers[0], 'room');
  const room = await roomOpening;
  return { client, room, notes: room.table('notes') };
}

async function subscribed(watch, subscription = 7) {
  await settle();
  answer(workers.at(-1), 'watch', { value: subscription });
  await settle();
  return watch;
}

const posted = (worker) => worker.posted.map(({ id, ...message }) => message);
const fire = (target, type, fields = {}) => target.dispatchEvent(Object.assign(new Event(type), fields));
const pagehide = () => fire(window, 'pagehide');
const pageshow = () => fire(window, 'pageshow', { persisted: true });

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

test('a room that another tab discards during the restoration ends its watch and is not restored again', async () => {
  const { notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  workers[0].send({ type: 'value', subscription: 7, value: { id: 1, text: 'a' } });
  pagehide();
  pageshow();
  const worker = workers.at(-1);
  await settle();
  answer(worker, 'open', { value: 'client-1' });
  await settle();
  // The room opens again in the new Worker, and another tab discards it before the watches go:
  // the front of the tab tells the page, in that order.
  answer(worker, 'room');
  worker.send({ type: 'released', roomId: 'room-1' });
  await restore();
  assert.equal(posted(worker).filter(({ type }) => type === 'watch').length, 0, 'the watch is not subscribed again');
  assert.equal(watch.getSnapshot().status, 'ended');
  assert.deepEqual(watch.getSnapshot().value, { id: 1, text: 'a' }, 'with its last value');
  pagehide();
  pageshow();
  const next = await restore();
  assert.deepEqual(posted(next).map(({ type }) => type), ['open'], 'the room is not restored again');
});

test('a discard by another tab after the watches went ends the watch once', async () => {
  const { notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  pagehide();
  pageshow();
  const worker = await restore();
  const told = [];
  watch.subscribe(() => told.push(watch.getSnapshot().status));
  // The dispatcher ends the subscriptions of the room, and then the front says the room went.
  worker.send({ type: 'ended', subscription: 20 });
  worker.send({ type: 'released', roomId: 'room-1' });
  await settle();
  assert.deepEqual(told, ['ended']);
  pagehide();
  pageshow();
  const next = await restore();
  assert.deepEqual(posted(next).map(({ type }) => type), ['open']);
});

test('a page with no freeze hidden past the deadline during a restoration restores again and sends a waiting write once', async () => {
  mock.timers.enable({ apis: ['setTimeout'] });
  page({ freeze: false });
  const { notes } = await opened();
  const watch = await subscribed(notes.watch({ id: 1 }));
  pagehide();
  pageshow();
  const first = workers.at(-1);
  await settle();
  answer(first, 'open', { value: 'client-1' });
  await settle();
  // The restoration waits for its room; the application writes meanwhile.
  const insert = notes.insert({ id: 2, text: 'b' });
  document.visibilityState = 'hidden';
  fire(document, 'visibilitychange');
  mock.timers.tick(HIDDEN_MS);
  assert.ok(first.terminated, 'the restoration is cut by the deadline');
  answer(first, 'room');
  assert.equal(posted(first).filter(({ type }) => type === 'insert').length, 0, 'the write waits');
  document.visibilityState = 'visible';
  fire(document, 'visibilitychange');
  const second = await restore();
  assert.notEqual(second, first);
  const inserts = second.posted.filter(({ type }) => type === 'insert');
  assert.equal(inserts.length, 1, 'the write goes once, in the Worker that restored');
  second.reply(inserts[0].id, { value: { id: 2 } });
  assert.deepEqual(await insert, { id: 2 });
  second.send({ type: 'value', subscription: 20, value: { id: 1 } });
  assert.equal(watch.getSnapshot().status, 'ready');
});
