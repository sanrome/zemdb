// The API of the page, as `npm run build` leaves it in dist/, in Node with a fake Worker (the
// option `worker`), and doubles of `document` and `navigator.storage`: the options it checks, the
// activation of a prerendered page and `persist()` before the Worker, the messages of each call
// and their replies by their ids, the errors, the tokens, the keys and the shutdown.
import { test, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';
import { open, ZemdbError, ERROR_CODES } from '../dist/index.js';

setFlagsFromString('--expose-gc');
const gc = runInNewContext('gc');

// A Worker that records what the page posts, and gives the page what the test sends.
class FakeWorker extends EventTarget {
  posted = [];
  terminated = false;
  listeners = 0;

  addEventListener(...args) {
    this.listeners += 1;
    super.addEventListener(...args);
  }

  removeEventListener(...args) {
    this.listeners -= 1;
    super.removeEventListener(...args);
  }

  postMessage(data) {
    if (this.terminated) throw new Error('posted to a terminated Worker');
    this.posted.push(structuredClone(data));
  }

  terminate() {
    this.terminated = true;
  }

  send(data) {
    this.dispatchEvent(new MessageEvent('message', { data }));
  }

  reply(id, outcome = {}) {
    this.send({ type: 'reply', id, ...outcome });
  }

  // The last message posted of `type`.
  last(type) {
    return this.posted.findLast((message) => message.type === type);
  }
}

const settle = () => new Promise((resolve) => setImmediate(resolve));

// `persist()`, which records when it was called.
let persisted;
let calls;

beforeEach(() => {
  calls = [];
  persisted = async () => { calls.push('persist'); return true; };
  globalThis.document = undefined;
  Object.defineProperty(globalThis, 'navigator', {
    configurable: true,
    value: { storage: { persist: () => persisted() } },
  });
});

afterEach(() => {
  delete globalThis.document;
});

const OPTIONS = { server: 'http://server', person: 'ana', directory: 'zemdb/test' };

// A client open on a fake Worker: the client, and the Worker.
async function opened(options = {}) {
  const worker = new FakeWorker();
  const opening = open({ ...OPTIONS, ...options, worker: () => { calls.push('worker'); return worker; } });
  await settle();
  worker.reply(worker.last('open').id, { value: 'client-1' });
  return { client: await opening, worker };
}

test('open sends the options without its functions, and gives the client id and persisted', async () => {
  const token = async () => null;
  const { client, worker } = await opened({ int64: 'bigint', share: true, writeTimeout: 500, token });
  assert.deepEqual(worker.posted, [{
    id: worker.posted[0].id,
    type: 'open',
    options: { ...OPTIONS, int64: 'bigint', share: true, writeTimeout: 500 },
  }]);
  assert.equal(client.clientId, 'client-1');
  assert.equal(client.persisted, true);
  assert.deepEqual(calls, ['persist', 'worker'], 'persist() comes before the Worker');
});

test('persisted is false when persist() gives false, throws, or does not exist', async () => {
  persisted = async () => false;
  assert.equal((await opened()).client.persisted, false);
  persisted = async () => { throw new Error('refused'); };
  assert.equal((await opened()).client.persisted, false);
  Object.defineProperty(globalThis, 'navigator', { configurable: true, value: {} });
  assert.equal((await opened()).client.persisted, false);
});

test('an answer of persist() that does not come does not hold the open', async () => {
  let answer;
  persisted = () => { calls.push('persist'); return new Promise((resolve) => { answer = resolve; }); };
  const { client } = await opened();
  assert.equal(client.persisted, false);
  answer(true);
  await settle();
  assert.equal(client.persisted, false, 'what it was when the open resolved');
});

test('a prerendered page waits for its activation before persist() and the Worker', async () => {
  const page = new EventTarget();
  page.prerendering = true;
  globalThis.document = page;
  const worker = new FakeWorker();
  const opening = open({ ...OPTIONS, worker: () => { calls.push('worker'); return worker; } });
  await settle();
  await settle();
  assert.deepEqual(calls, [], 'nothing before the activation');
  page.prerendering = false;
  page.dispatchEvent(new Event('prerenderingchange'));
  await settle();
  assert.deepEqual(calls, ['persist', 'worker']);
  worker.reply(worker.last('open').id, { value: 'client-1' });
  assert.equal((await opening).clientId, 'client-1');
});

test('options of another type, or unknown, are Config, without a Worker', async () => {
  for (const wrong of [
    {},
    { server: 1 },
    { person: undefined },
    { int64: 'float' },
    { freshness: 'often' },
    { share: 'yes' },
    { writeTimeout: '5' },
    { token: 'a token' },
    { worker: {} },
    { writeTimout: 5 },
  ]) {
    const options = Object.keys(wrong).length === 0 ? {} : { ...OPTIONS, ...wrong };
    const error = await open(options).then(() => null, (error) => error);
    assert.ok(error instanceof ZemdbError, JSON.stringify(wrong));
    assert.equal(error.code, 'Config', JSON.stringify(wrong));
    assert.match(error.message, /^Invalid configuration: /);
  }
  assert.deepEqual(calls, [], 'no Worker, and no persist()');
});

test('an open that fails rejects with its error and terminates the Worker', async () => {
  const worker = new FakeWorker();
  const opening = open({ ...OPTIONS, worker: () => worker });
  await settle();
  const error = { code: 'InUse', message: 'in use', details: {} };
  worker.reply(worker.last('open').id, { error });
  const failed = await opening.then(() => null, (error) => error);
  assert.ok(failed instanceof ZemdbError && failed instanceof Error);
  assert.deepEqual([failed.code, failed.message, failed.details], ['InUse', 'in use', {}]);
  assert.equal(failed.name, 'ZemdbError');
  assert.equal(worker.terminated, true);
});

test('each call posts its message once, and resolves with the reply to its id', async () => {
  const { client, worker } = await opened();
  const roomOpening = client.room('room-1');
  await settle();
  assert.deepEqual(worker.last('room'), { id: worker.last('room').id, type: 'room', roomId: 'room-1' });
  worker.reply(worker.last('room').id);
  const room = await roomOpening;
  assert.equal(room.roomId, 'room-1');
  const notes = room.table('notes');
  assert.equal(worker.posted.length, 2, 'a table posts nothing');
  const key = { id: 1 };
  const scan = { from: { key, exclusive: true }, limit: 2, columns: ['id'] };
  const pending = [
    [notes.get(key), { type: 'get', table: 'notes', key }, { value: null }, null],
    [notes.scan(scan), { type: 'scan', table: 'notes', scan }, { value: [key] }, [key]],
    [notes.scan(), { type: 'scan', table: 'notes' }, { value: [] }, []],
    [notes.insert({ id: 1, text: 'a' }), { type: 'insert', table: 'notes', row: { id: 1, text: 'a' } }, { value: key }, key],
    [notes.update(key, { text: 'b' }), { type: 'update', table: 'notes', key, changes: { text: 'b' } }, {}, undefined],
    [notes.delete(key), { type: 'delete', table: 'notes', key }, {}, undefined],
    [room.status(), { type: 'status' }, { value: { headSeq: 3n, worker: null } }, { headSeq: 3n, worker: null }],
    [room.sync(), { type: 'sync' }, {}, undefined],
    [room.setFreshness('manual'), { type: 'setFreshness', freshness: 'manual' }, {}, undefined],
    [room.removeKey(), { type: 'removeKey' }, {}, undefined],
    [room.close(), { type: 'close' }, {}, undefined],
    [room.discard(), { type: 'discard' }, {}, undefined],
  ];
  await settle();
  const posted = worker.posted.slice(2);
  assert.equal(posted.length, pending.length, 'one message for each call');
  const ids = new Set(worker.posted.map((message) => message.id));
  assert.equal(ids.size, worker.posted.length, 'each with an id of its own');
  for (const [index, [, message]] of pending.entries()) {
    const { id, ...rest } = posted[index];
    assert.deepEqual(rest, { roomId: 'room-1', ...message });
  }
  // Replied in the reverse order: each resolves with the reply to its own id.
  for (const [index, [, , outcome]] of [...pending.entries()].reverse()) {
    worker.reply(posted[index].id, outcome);
  }
  for (const [promise, , , value] of pending) {
    assert.deepEqual(await promise, value);
  }
  await settle();
  assert.equal(worker.posted.length, 2 + pending.length, 'nothing posted again');
});

test('two calls in flight that end in the other order', async () => {
  const { client, worker } = await opened();
  const first = client.room('first');
  const second = client.room('second');
  await settle();
  const [one, two] = worker.posted.slice(1);
  worker.reply(two.id, { error: { code: 'Offline', message: "Room 'second' is offline", details: { roomId: 'second' } } });
  const failed = await second.then(() => null, (error) => error);
  assert.deepEqual([failed.code, failed.details], ['Offline', { roomId: 'second' }]);
  let done = false;
  first.then(() => { done = true; });
  await settle();
  assert.equal(done, false, 'the other one still waits');
  worker.reply(one.id);
  assert.equal((await first).roomId, 'first');
});

test('a call that got its reply is not kept, nor is its value', async () => {
  const { client, worker } = await opened();
  const opening = client.room('room-1');
  await settle();
  worker.reply(worker.last('room').id);
  const notes = (await opening).table('notes');
  let weak;
  await (async () => {
    const row = { id: 1, text: new Array(1 << 16).fill('x').join('') };
    weak = new WeakRef(row);
    const got = notes.get({ id: 1 });
    await settle();
    worker.reply(worker.last('get').id, { value: row });
    assert.equal(await got, row);
  })();
  await settle();
  gc();
  assert.equal(weak.deref(), undefined);
});

test('the details of an error, the lastError of a status, and a reply to no call', async () => {
  const { client, worker } = await opened();
  worker.reply(999, { value: 'to no call' });
  worker.send({ type: 'value', subscription: 1, value: 1 });
  worker.send('not a message');
  const room = client.room('room-1');
  await settle();
  worker.reply(worker.last('room').id);
  const status = (await room).status();
  await settle();
  const lastError = { code: 'Network', message: 'Network error: down', details: {} };
  const worker_ = { freshness: 'live', effective: 'live', streamOpen: false, running: true, connected: null, lastError };
  worker.reply(worker.last('status').id, { value: { headSeq: 0n, worker: worker_ } });
  const { worker: got } = await status;
  assert.ok(got.lastError instanceof ZemdbError);
  assert.deepEqual([got.lastError.code, got.lastError.message], ['Network', 'Network error: down']);
  const insert = (await room).table('notes').insert({ id: 1 });
  await settle();
  const details = { violation: 'unique', constraint: 'one_name' };
  worker.reply(worker.last('insert').id, { error: { code: 'ConstraintViolation', message: 'breaks', details } });
  const error = await insert.then(() => null, (error) => error);
  assert.deepEqual([error.code, error.details], ['ConstraintViolation', details]);
});

test('a value that does not clone is InvalidOperation, and nothing is posted', async () => {
  const { client, worker } = await opened();
  const room = client.room('room-1');
  await settle();
  worker.reply(worker.last('room').id);
  const insert = (await room).table('notes').insert({ id: () => 1 });
  const error = await insert.then(() => null, (error) => error);
  assert.ok(error instanceof ZemdbError);
  assert.equal(error.code, 'InvalidOperation');
  assert.doesNotMatch(error.message, /=>/, 'without the value');
  assert.equal(worker.last('insert'), undefined);
});

test('setKey posts the key next to its command', async () => {
  const { client, worker } = await opened();
  const room = client.room('room-1');
  await settle();
  worker.reply(worker.last('room').id);
  const key = { algorithm: 'a key' };
  const set = (await room).setKey(key);
  await settle();
  const { id, ...message } = worker.last('setKey');
  assert.deepEqual(message, { type: 'setKey', roomId: 'room-1', key });
  worker.reply(id, { error: { code: 'Config', message: 'not AES-GCM', details: {} } });
  assert.equal((await set.then(() => null, (error) => error)).code, 'Config');
});

test('a token asked is answered with what the option gives, and null for anything else', async () => {
  const given = [];
  const answers = [
    async () => 'token-1',
    async () => { throw new Error('no token'); },
    async () => 7,
    () => 'not a promise',
  ];
  let next = 0;
  const token = (request) => { given.push(request); return answers[next++](); };
  const { worker } = await opened({ token });
  for (const request of [1, 2, 3, 4]) {
    worker.send({ type: 'token', request, clientId: 'client-1', roomId: `room-${request}` });
    await settle();
  }
  assert.deepEqual(given, [1, 2, 3, 4].map((n) => ({ clientId: 'client-1', roomId: `room-${n}` })));
  const tokens = worker.posted.filter((message) => message.type === 'token');
  assert.deepEqual(
    tokens.map(({ request, token }) => [request, token]),
    [[1, 'token-1'], [2, null], [3, null], [4, 'not a promise']],
  );
  for (const { id } of tokens) worker.reply(id);
  const { worker: without } = await opened();
  without.send({ type: 'token', request: 9, clientId: 'client-1', roomId: 'room' });
  await settle();
  const { id, ...answer } = without.last('token');
  assert.deepEqual(answer, { type: 'token', request: 9, token: null });
});

test('shutdown terminates the Worker; a write in flight is OutcomeUnknown, the rest Terminated', async () => {
  const { client, worker } = await opened();
  const room = client.room('room-1');
  await settle();
  worker.reply(worker.last('room').id);
  const notes = (await room).table('notes');
  const write = notes.insert({ id: 1 }).then(() => null, (error) => error);
  const update = notes.update({ id: 1 }, { text: 'b' }).then(() => null, (error) => error);
  const remove = notes.delete({ id: 1 }).then(() => null, (error) => error);
  const discard = (await room).discard().then(() => null, (error) => error);
  const read = notes.get({ id: 1 }).then(() => null, (error) => error);
  const shutdown = client.shutdown();
  const again = client.shutdown();
  await settle();
  assert.equal(worker.posted.filter((message) => message.type === 'shutdown').length, 1);
  assert.equal(worker.terminated, false, 'not before its reply');
  worker.reply(worker.last('shutdown').id);
  await shutdown;
  await again;
  assert.equal(worker.terminated, true);
  assert.equal(worker.listeners, 0, 'the page listens to it no more');
  const codes = await Promise.all([write, update, remove, discard, read]);
  assert.deepEqual(codes.map((error) => error.code),
    ['OutcomeUnknown', 'OutcomeUnknown', 'OutcomeUnknown', 'OutcomeUnknown', 'Terminated']);
  const after = await client.room('room-2').then(() => null, (error) => error);
  assert.equal(after.code, 'Terminated');
  await client.shutdown();
  // A reply of the Worker that was in the queue is not applied.
  worker.reply(worker.last('get').id, { value: { id: 1 } });
  assert.equal((await read).code, 'Terminated');
});

test('a shutdown that fails still terminates the Worker', async () => {
  const { client, worker } = await opened();
  const shutdown = client.shutdown().then(() => null, (error) => error);
  await settle();
  worker.reply(worker.last('shutdown').id, { error: { code: 'Storage', message: 'disk', details: {} } });
  assert.equal((await shutdown).code, 'Storage');
  assert.equal(worker.terminated, true);
});

test('the codes of the errors are a frozen list, of which each error has one', () => {
  assert.ok(Object.isFrozen(ERROR_CODES));
  assert.equal(new Set(ERROR_CODES).size, ERROR_CODES.length);
  assert.ok(ERROR_CODES.includes('Terminated') && ERROR_CODES.includes('OutOfRange'));
});
