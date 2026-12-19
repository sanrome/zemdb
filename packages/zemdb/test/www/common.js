// What the cases of `values.js` and `hand.js` share: the run of the URL, the limit of a wait, and
// the routes of the harness of the test server.
import { ZemdbError } from '/dist/index.js';

export const params = new URLSearchParams(location.search);
export const run = params.get('run');
export const LIMIT_MS = 20000;

export function expect(condition, what) {
  if (!condition) throw new Error(what);
}

// A value, for a message: also a `bigint`, a number that JSON does not have, `-0`, bytes and a
// `Date` (as its milliseconds: an invalid one is `Date(NaN)`).
export const show = (value) => JSON.stringify(value, function replace(key, v) {
  if (this[key] instanceof Date) return `Date(${this[key].getTime()})`;
  if (typeof v === 'bigint') return `${v}n`;
  if (typeof v === 'number' && !Number.isFinite(v)) return String(v);
  if (Object.is(v, -0)) return '-0';
  if (v instanceof Uint8Array) return `bytes[${v.join()}]`;
  return v;
});

export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// `promise`, or a failure past `ms` that names what was awaited.
export function within(promise, what, ms = LIMIT_MS) {
  let timer;
  const late = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${what}: nothing within ${ms} ms`)), ms);
  });
  return Promise.race([promise, late]).finally(() => clearTimeout(timer));
}

// A route of the harness of the test server, `POST` with a JSON body: the text of its answer,
// whose status must be one of `statuses`.
export async function harness(path, body, ...statuses) {
  const response = await fetch(path, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
  });
  const text = await response.text();
  if (!statuses.includes(response.status)) throw new Error(`${path}: HTTP ${response.status}: ${text}`);
  return text;
}

// The token of the test server, for the option `token`.
export const token = (request) => harness('/harness/token', { client_id: request.clientId, room_id: request.roomId }, 200);

// The error of `promise`, which must fail with a `ZemdbError`.
export async function failure(promise, what) {
  const error = await promise.then(() => null, (error) => error);
  if (!(error instanceof ZemdbError)) {
    throw new Error(`${what} gave ${error === null ? 'no error' : String(error)}`);
  }
  return error;
}

// The first state of `watch` for which `wanted` holds (by default, one that is not `pending`).
export function settled(watch, what, wanted = (snapshot) => snapshot.status !== 'pending', ms = LIMIT_MS) {
  return within(new Promise((resolve) => {
    const seen = () => {
      if (!wanted(watch.getSnapshot())) return;
      unsubscribe();
      resolve(watch.getSnapshot());
    };
    const unsubscribe = watch.subscribe(seen);
    seen();
  }), what, ms);
}

// Whether a client of this origin waits for the lock of `directory`, which another holds, as a
// follower does while its leader holds it (the name of the lock is that of the client's
// directory lock): its name and the client that holds it, or `null`.
export async function waiting(directory) {
  const { held, pending } = await navigator.locks.query();
  const asked = pending.find((lock) => lock.mode === 'exclusive' && lock.name === `zemdb:${directory}`);
  const holder = asked === undefined ? undefined : held.find((lock) => lock.name === asked.name);
  return holder === undefined ? null : { name: holder.name, clientId: holder.clientId };
}
