// The case `values` of the page of the tests (page.js): every value crosses the boundary between
// the page and the Worker, either way, unchanged, or the call fails with `InvalidOperation`, whose
// message names the table and the column, without the value; read in the mode `number`, an `Int` past
// ±(2⁵³−1) is `OutOfRange`, never rounded.
//
// Its values come at random from a seed (`?seed=`, or one of its own), which its outcome says, and
// which a failure says too: the same seed gives the same values. Each type of a column, written
// and read back in the two modes of `int64`: in rows (`cells`, with columns left out and null), as
// the key of a table of its own (`k_<type>`, read back by the same key written another way, and
// scanned between two of them), and through a watch. And the same through a leader: a client of
// the page that follows another of the page, in the other mode, writes, and each reads what the
// other wrote. Then the ways to break it that do not come at random: numbers that are not safe
// integers in an `Int`, a `bigint` past i64, an invalid `Date`, lone surrogates, a string that is
// not a UUID, `NaN` in a key, `-0`, a column added between two writes.
import { open as openClient, ZemdbError } from '/dist/index.js';
import { expect, failure, harness, LIMIT_MS, params, run, settled, show, token, waiting, within } from './common.js';

const MAX_SAFE = 2n ** 53n - 1n;
const I64_MAX = 2n ** 63n - 1n;
const I64_MIN = -(2n ** 63n);
const MAX_DATE = 8.64e15;

// Whether `error` is the `InvalidOperation` that names the column `name` of `table` in its message.
const named = (error, table, name) => error.code === 'InvalidOperation' && show(error.details) === '{}'
  && error.message.includes(`'${table}'`) && error.message.includes(`'${name}'`);

// Numbers at random from `seed` (sfc32).
function random(seed) {
  let a = 0x9e3779b9;
  let b = 0x243f6a88;
  let c = 0xb7e15162;
  let d = seed >>> 0;
  const u32 = () => {
    const t = (((a + b) | 0) + d) | 0;
    d = (d + 1) | 0;
    a = b ^ (b >>> 9);
    b = (c + (c << 3)) | 0;
    c = (c << 21) | (c >>> 11);
    c = (c + t) | 0;
    return t >>> 0;
  };
  for (let i = 0; i < 16; i += 1) u32();
  const below = (n) => Math.floor((u32() / 2 ** 32) * n);
  return {
    u32,
    below,
    chance: (p) => u32() / 2 ** 32 < p,
    pick: (list) => list[below(list.length)],
    u64: () => (BigInt(u32()) << 32n) | BigInt(u32()),
  };
}

// The columns of `cells`, by their types; and the types that are the key of a table of their own.
const CELLS = { id: 'Int', i: 'Int', f: 'Float', s: 'String', b: 'Bool', t: 'Timestamp', y: 'Bytes', u: 'Uuid' };
const KEYS = ['Int', 'Float', 'String', 'Bool', 'Timestamp', 'Bytes', 'Uuid'];

const column = (name, type, nullable = true) => ({ name, data_type: type, nullable, encrypted: false });
const SCHEMA = {
  tables: [
    {
      table_id: 0,
      name: 'cells',
      primary_key: ['id'],
      columns: Object.entries(CELLS).map(([name, type]) => column(name, type, name !== 'id')),
      unique: [],
    },
    ...KEYS.map((type, i) => ({
      table_id: i + 1,
      name: `k_${type.toLowerCase()}`,
      primary_key: ['k'],
      columns: [column('k', type, false), column('n', 'Int')],
      unique: [],
    })),
  ],
};

// A value of each type at random, as the page writes it (`written`) and as it must come back
// (`expected`: an `Int` as a `bigint`, a `Timestamp` as its milliseconds, `Bytes` as an array, a
// `Uuid` in lowercase and with hyphens, a `Float` with `-0` as `0`). `key` leaves `NaN` out.
const generate = {
  Int(rng) {
    const value = rng.pick([
      () => BigInt(rng.below(2001)) - 1000n,
      () => rng.pick([0n, MAX_SAFE, -MAX_SAFE, MAX_SAFE + 1n, -MAX_SAFE - 1n, I64_MAX, I64_MIN]),
      () => BigInt.asIntN(64, rng.u64()),
      () => BigInt.asIntN(55, rng.u64()),
    ])();
    const safe = value >= -MAX_SAFE && value <= MAX_SAFE;
    return { written: safe && rng.chance(0.5) ? Number(value) : value, expected: value };
  },
  Float(rng, key) {
    let value = rng.pick([
      () => rng.pick([0, -0, 1.5, 3, Infinity, -Infinity, Number.MIN_VALUE, -Number.MAX_VALUE, NaN]),
      () => {
        const view = new DataView(new ArrayBuffer(8));
        view.setUint32(0, rng.u32());
        view.setUint32(4, rng.u32());
        return view.getFloat64(0);
      },
      () => (rng.u32() - 2 ** 31) / (rng.below(1000) + 1),
    ])();
    if (key && Number.isNaN(value)) value = 0.25;
    return { written: value, expected: Object.is(value, -0) ? 0 : value };
  },
  String(rng) {
    let value = '';
    for (let n = rng.below(12); n > 0; n -= 1) {
      value += String.fromCodePoint(rng.pick([
        () => rng.below(0x80),
        () => 0x80 + rng.below(0x780),
        () => {
          const unit = 0x800 + rng.below(0x10000 - 0x800 - 0x800);
          return unit >= 0xd800 ? unit + 0x800 : unit;
        },
        () => 0x10000 + rng.below(0x100000),
      ])());
    }
    return { written: value, expected: value };
  },
  Bool(rng) {
    const value = rng.chance(0.5);
    return { written: value, expected: value };
  },
  Timestamp(rng) {
    const ms = rng.pick([
      () => rng.pick([0, MAX_DATE, -MAX_DATE, -1]),
      () => Math.floor((rng.u32() / 2 ** 32) * 2 * MAX_DATE) - MAX_DATE,
      () => 1765000000000 + rng.below(2 ** 31),
    ])();
    return { written: new Date(ms), expected: ms };
  },
  Bytes(rng) {
    const bytes = Array.from({ length: rng.pick([0, rng.below(40)]) }, () => rng.below(256));
    // Sometimes a view of a larger buffer, of which only its own bytes go.
    const written = rng.chance(0.3)
      ? new Uint8Array([7, ...bytes, 9]).subarray(1, bytes.length + 1)
      : new Uint8Array(bytes);
    return { written, expected: bytes };
  },
  Uuid(rng) {
    const hex = Array.from({ length: 32 }, () => rng.below(16).toString(16)).join('');
    return { written: spell(hex, rng), expected: dashed(hex) };
  },
};

const dashed = (hex) => `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;

// A UUID written at random: in either case, letter by letter, with or without its hyphens.
function spell(hex, rng) {
  const cased = [...hex].map((digit) => (rng.chance(0.5) ? digit.toUpperCase() : digit)).join('');
  return rng.chance(0.5) ? dashed(cased) : cased;
}

// The same value written another way, where it has one: a safe `Int` as a `bigint` if it was
// written as a `number`, and the other way around; a UUID with its hyphens if it was written
// without them, and the other way around (in either case, letter by letter); `0` as `-0`, and the
// other way around.
function again(type, value, rng) {
  if (type === 'Int' && value.expected >= -MAX_SAFE && value.expected <= MAX_SAFE) {
    return typeof value.written === 'bigint' ? Number(value.expected) : value.expected;
  }
  if (type === 'Uuid') {
    const cased = [...value.expected.replaceAll('-', '')].map((digit) => (rng.chance(0.5) ? digit.toUpperCase() : digit)).join('');
    return value.written.includes('-') ? cased : dashed(cased);
  }
  if (type === 'Float' && value.expected === 0) return Object.is(value.written, -0) ? 0 : -0;
  return value.written;
}

// Whether `got`, read in `mode`, is the value that `expected` says; and whether that read is
// `OutOfRange`.
const outOfRange = (type, expected, mode) => type === 'Int' && mode === 'number' && expected !== null
  && (expected > MAX_SAFE || expected < -MAX_SAFE);

function same(type, got, expected, mode) {
  if (expected === null) return got === null;
  switch (type) {
    case 'Int': return mode === 'bigint' ? got === expected : got === Number(expected);
    case 'Float': return typeof got === 'number' && (Number.isNaN(expected) ? Number.isNaN(got) : Object.is(got, expected));
    case 'Timestamp': return got instanceof Date && got.getTime() === expected;
    case 'Bytes': return got instanceof Uint8Array && got.length === expected.length && got.every((byte, i) => byte === expected[i]);
    default: return got === expected;
  }
}

// The order of the key of a table, as the engine keeps it.
function compare(type, x, y) {
  switch (type) {
    case 'String': return compare('Bytes', [...x].map((c) => c.codePointAt(0)), [...y].map((c) => c.codePointAt(0)));
    case 'Bytes': {
      for (let i = 0; i < Math.min(x.length, y.length); i += 1) {
        if (x[i] !== y[i]) return x[i] - y[i];
      }
      return x.length - y.length;
    }
    default: return x < y ? -1 : x > y ? 1 : 0;
  }
}

const canon = (expected) => show(expected);

// Checks a read of `table` (`columns`, by their types) against `expected` (its values, by
// column, a column left out as `null`) in `mode`: the row, or `OutOfRange` that names the column.
async function check(read, table, columns, expected, mode, what) {
  const range = Object.keys(columns).find((name) => outOfRange(columns[name], expected[name] ?? null, mode));
  if (range !== undefined) {
    const error = await failure(read(), `${what}, read in number`);
    expect(error.code === 'OutOfRange' && show(error.details) === show({ table, column: range }),
      `${what} gave ${error.code} ${show(error.details)}, not OutOfRange of ${range}`);
    return;
  }
  const got = await read();
  expect(got !== null, `${what} found no row`);
  expect(show(Object.keys(got).sort()) === show(Object.keys(columns).sort()), `${what} has the columns ${show(Object.keys(got))}`);
  for (const [name, type] of Object.entries(columns)) {
    expect(same(type, got[name], expected[name] ?? null, mode),
      `${what}: ${name} came back ${show(got[name])}, not ${show(expected[name] ?? null)} (${mode})`);
  }
}

// A client of this run in `mode`, in its directory `name`, sharing it with another of the page
// if `share`; and its room.
async function client(roomId, name, mode, share = false) {
  const directory = `zemdb-package-tests/${run}/values-${name}`;
  const opened = await within(openClient({
    server: location.origin, person: 'package-tests', directory, token, int64: mode, share,
  }), `the open in ${mode}`);
  const room = await within(opened.room(roomId), `the room in ${mode}`);
  return { client: opened, room, mode, directory };
}

async function prepared(name) {
  const roomId = `values-${name}-${run}`;
  await harness('/harness/admin/schemas', { schema_id: roomId, schema: SCHEMA }, 201);
  await harness('/harness/admin/rooms', { room_id: roomId, schema_id: roomId, lifecycle: {} }, 201);
  return roomId;
}

// Rows of `cells` at random, from `next` on, which `writer` writes and each of `readers` reads
// back, by its key, in a scan, and through a watch.
async function rows(rng, writer, readers, next, count) {
  const written = [];
  for (let id = next; id < next + count; id += 1) {
    const row = { id: rng.chance(0.5) ? id : BigInt(id) };
    const expected = { id: BigInt(id) };
    for (const [name, type] of Object.entries(CELLS).slice(1)) {
      const roll = rng.below(10);
      if (roll === 0) continue;
      if (roll === 1) {
        row[name] = null;
        continue;
      }
      const value = generate[type](rng, false);
      row[name] = value.written;
      expected[name] = value.expected;
    }
    const key = await writer.room.table('cells').insert(row);
    expect(same('Int', key.id, BigInt(id), writer.mode), `the insert of ${id} gave the key ${show(key)}`);
    written.push(expected);
    for (const reader of readers) {
      const cells = reader.room.table('cells');
      await check(() => cells.get({ id: again('Int', { written: row.id, expected: BigInt(id) }, rng) }), 'cells', CELLS, expected, reader.mode,
        `the row ${id} written in ${writer.mode}, read in ${reader.mode}: ${show(row)}`);
    }
  }
  for (const reader of readers) {
    const cells = reader.room.table('cells');
    await reader.room.sync();
    const from = { key: { id: next } };
    const to = { key: { id: next + count }, exclusive: true };
    const scanned = await cells.scan({ from, to }).then((list) => list, (error) => error);
    const range = written.find((row) => outOfRange('Int', row.i ?? null, reader.mode));
    if (range === undefined) {
      expect(Array.isArray(scanned) && scanned.length === count, `the scan in ${reader.mode} gave ${show(scanned)}`);
      for (const [i, expected] of written.entries()) {
        await check(async () => scanned[i], 'cells', CELLS, expected, reader.mode, `the row ${expected.id} of the scan in ${reader.mode}`);
      }
    } else {
      expect(scanned instanceof ZemdbError && scanned.code === 'OutOfRange' && scanned.details.column === 'i',
        `the scan in number of ${range.i} gave ${show(scanned)}`);
    }
    // Without `i`, which in `number` is out of range in about half the rows: the other columns of
    // every row, read in a scan in both modes.
    const { i: _, ...others } = CELLS;
    const rest = await cells.scan({ from, to, columns: Object.keys(others) });
    expect(rest.length === count, `the scan without i in ${reader.mode} gave ${rest.length} rows`);
    for (const [i, { i: _i, ...expected }] of written.entries()) {
      await check(async () => rest[i], 'cells', others, expected, reader.mode, `the row ${expected.id} of the scan without i in ${reader.mode}`);
    }
    // A watch of a row, which tells it as a read does.
    const pick = written[rng.below(written.length)];
    const watch = cells.watch({ id: pick.id });
    const told = await settled(watch, `the watch of ${pick.id}`);
    await check(async () => {
      if (told.status === 'error') throw told.error;
      return told.value;
    }, 'cells', CELLS, pick, reader.mode, `the watch of ${pick.id} in ${reader.mode}`);
    await watch.close();
  }
  return count;
}

// For each type, keys at random in its table, which `writer` writes and each of `readers` reads
// back by the same key written another way, and scans whole and between two of them.
async function keys(rng, writer, readers, offset) {
  let count = 0;
  for (const type of KEYS) {
    const table = `k_${type.toLowerCase()}`;
    const columns = { k: type, n: 'Int' };
    const chosen = new Map();
    for (let tries = 0; tries < 12; tries += 1) {
      const value = generate[type](rng, true);
      if (!chosen.has(canon(value.expected))) chosen.set(canon(value.expected), value);
    }
    const values = [...chosen.values()];
    for (const [i, value] of values.entries()) {
      // In `number`, the insert of a key past 2⁵³ writes it, and its answer is `OutOfRange`.
      await check(() => writer.room.table(table).insert({ k: value.written, n: offset + i }), table, { k: type },
        { k: value.expected }, writer.mode, `the key ${show(value.written)} of ${table} given back`);
    }
    count += values.length;
    const sorted = values.map((value, i) => ({ ...value, n: BigInt(offset + i) }))
      .sort((x, y) => compare(type, x.expected, y.expected));
    for (const reader of readers) {
      const kept = reader.room.table(table);
      await reader.room.sync();
      for (const value of sorted) {
        await check(() => kept.get({ k: again(type, value, rng) }), table, columns, { k: value.expected, n: value.n },
          reader.mode, `${show(value.written)} in ${table}, read in ${reader.mode}`);
      }
      // The order of the keys, by `n`, which reads in both modes.
      const order = await kept.scan({ columns: ['n'] });
      expect(show(order.map((row) => BigInt(row.n))) === show(sorted.map((value) => value.n)),
        `the order of ${table} in ${reader.mode}: ${show(order)}, not ${show(sorted.map((value) => value.expected))}`);
      const low = rng.below(sorted.length);
      // Up to the end, with no upper bound, too.
      const high = low + rng.below(sorted.length - low + 1);
      const between = await kept.scan({
        from: { key: { k: again(type, sorted[low], rng) } },
        ...(high === sorted.length ? {} : { to: { key: { k: again(type, sorted[high], rng) }, exclusive: true } }),
        columns: ['n'],
      });
      expect(show(between.map((row) => BigInt(row.n))) === show(sorted.slice(low, high).map((value) => value.n)),
        `the scan of ${table} between ${low} and ${high} in ${reader.mode}: ${show(between)}`);
    }
  }
  return count;
}

// The ways to break it that do not come at random, through `writer`, which each of `readers`
// reads.
async function broken(writer, readers, id) {
  const cells = writer.room.table('cells');
  const refused = [
    ['i', 1.5], ['i', 2 ** 53], ['i', -(2 ** 53)], ['i', 2n ** 63n], ['i', I64_MIN - 1n], ['i', 'one'], ['i', true],
    ['f', 1n], ['f', '1'], ['t', new Date(NaN)], ['t', 5], ['s', 'lone \uD800 high'], ['s', '\uDC00 low'],
    ['s', 'last \uDBFF'], ['s', 'swapped \uDC00\uD800'], ['s', 3], ['u', 'a1b2c3d4-0000-4000-8000-00000000000'],
    ['u', 'g1b2c3d4-0000-4000-8000-00000000000f'], ['u', new Uint8Array(16)], ['y', 'bytes'], ['b', 1],
  ];
  for (const [name, value] of refused) {
    const error = await failure(cells.insert({ id, [name]: value }), `${show(value)} in ${name}`);
    expect(named(error, 'cells', name), `${show(value)} in ${name} gave ${error.code}: ${error.message}`);
    if (typeof value === 'string' && value.length > 1) {
      expect(!error.message.includes(value), `the error of ${show(value)} has the value: ${error.message}`);
    }
  }
  const key = await failure(cells.get({ id: 0.5 }), 'a key that is not an integer');
  expect(named(key, 'cells', 'id'), `a key 0.5 gave ${key.code}: ${key.message}`);
  const floats = writer.room.table('k_float');
  const nan = new DataView(new ArrayBuffer(8));
  nan.setUint32(0, 0xfff80000);
  nan.setUint32(4, 0xdead);
  for (const [what, call] of [
    ['an insert', () => floats.insert({ k: NaN, n: 0 })],
    ['an insert of another payload', () => floats.insert({ k: nan.getFloat64(0), n: 0 })],
    ['a read', () => floats.get({ k: NaN })],
    ['a bound', () => floats.scan({ from: { key: { k: NaN } } })],
    ['a watch', async () => {
      const watch = floats.watch({ k: NaN });
      const told = await settled(watch, 'the watch of NaN');
      await watch.close();
      if (told.status === 'error') throw told.error;
    }],
  ]) {
    const nan = await failure(call(), `NaN as the key of ${what}`);
    expect(named(nan, 'k_float', 'k'), `NaN as the key of ${what} gave ${nan.code}: ${nan.message}`);
  }

  // What it takes, as it comes back: an integer in a `Float`; `-0`, the infinities and `NaN` with
  // other payloads; the extremes of `Date`; an uppercase UUID; empty bytes and a view; a short row.
  const taken = [
    [{ id, f: 3 }, { id: BigInt(id), f: 3 }],
    [{ id: id + 1, f: -0, t: new Date(MAX_DATE) }, { id: BigInt(id + 1), f: 0, t: MAX_DATE }],
    [{ id: id + 2, f: nan.getFloat64(0), t: new Date(-MAX_DATE) }, { id: BigInt(id + 2), f: NaN, t: -MAX_DATE }],
    [{ id: id + 3, f: -Infinity, u: 'A1B2C3D4E5F60718293A4B5C6D7E8F90' }, { id: BigInt(id + 3), f: -Infinity, u: 'a1b2c3d4-e5f6-0718-293a-4b5c6d7e8f90' }],
    [{ id: id + 4, y: new Uint8Array(), s: '' }, { id: BigInt(id + 4), y: [], s: '' }],
    [{ id: id + 5, y: new Uint8Array([1, 2, 3, 4]).subarray(1, 3), i: MAX_SAFE }, { id: BigInt(id + 5), y: [2, 3], i: MAX_SAFE }],
    [{ id: id + 6, i: -Number(MAX_SAFE), s: '🦤\u0000' }, { id: BigInt(id + 6), i: -MAX_SAFE, s: '🦤\u0000' }],
    [{ id: id + 7, i: I64_MAX }, { id: BigInt(id + 7), i: I64_MAX }],
    [{ id: id + 8, i: I64_MIN }, { id: BigInt(id + 8), i: I64_MIN }],
  ];
  for (const [row, expected] of taken) {
    await cells.insert(row);
    for (const reader of readers) {
      await check(() => reader.room.table('cells').get({ id: row.id }), 'cells', CELLS, expected, reader.mode,
        `${show(row)} read in ${reader.mode}`);
    }
  }
  // A watch whose value goes out of the range of `number`: `OutOfRange` in it, and the value in
  // `bigint`.
  const watches = readers.map((reader) => reader.room.table('cells').watch({ id: id + 5 }));
  await Promise.all(watches.map((watch) => settled(watch, 'the watch before', (snapshot) => snapshot.status === 'ready')));
  await cells.update({ id: id + 5 }, { i: MAX_SAFE + 1n });
  for (const [i, reader] of readers.entries()) {
    const told = await settled(watches[i], `the watch past 2⁵³ in ${reader.mode}`,
      (snapshot) => snapshot.status === 'error' || BigInt(snapshot.value.i) !== MAX_SAFE);
    await check(async () => {
      if (told.status === 'error') throw told.error;
      return told.value;
    }, 'cells', CELLS, { id: BigInt(id + 5), y: [2, 3], i: MAX_SAFE + 1n }, reader.mode, `the watch past 2⁵³ in ${reader.mode}`);
    await watches[i].close();
  }
  // `-0` as a key is `0`.
  const zero = await floats.insert({ k: -0, n: 0 }).then(() => null, (error) => error);
  expect(zero === null || zero.code === 'PrecheckFailed', `-0 as a key gave ${zero?.code}`);
  for (const reader of readers) {
    const row = await reader.room.table('k_float').get({ k: 0 });
    expect(row !== null && Object.is(row.k, 0), `the key -0 read in ${reader.mode} is ${show(row)}`);
  }
  return refused.length;
}

// A column added between two writes: the write that names it fails before, and goes after.
async function added(roomId, writer, readers, id) {
  const cells = writer.room.table('cells');
  const before = await failure(cells.insert({ id, extra: 1 }), 'a column before it is added');
  expect(before.code === 'InvalidOperation', `a column before it is added gave ${before.code}`);
  await harness(`/harness/admin/schemas/${roomId}/columns`, { table_name: 'cells', column: column('extra', 'Int') }, 200);
  const deadline = Date.now() + LIMIT_MS;
  for (;;) {
    await writer.room.sync();
    const error = await cells.insert({ id, extra: 2n ** 60n }).then(() => null, (error) => error);
    if (error === null) break;
    expect(error.code === 'InvalidOperation' && Date.now() < deadline, `a column after it is added gave ${error.code}`);
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  for (const reader of readers) {
    await reader.room.sync();
    await check(() => reader.room.table('cells').get({ id }), 'cells', { ...CELLS, extra: 'Int' },
      { id: BigInt(id), extra: 2n ** 60n }, reader.mode, `the added column read in ${reader.mode}`);
  }
}

async function alone(rng, mode) {
  const roomId = await prepared(mode);
  const one = await client(roomId, mode, mode);
  const said = {
    rows: await rows(rng, one, [one], 1, 40),
    keys: await keys(rng, one, [one], 0),
    refused: await broken(one, [one], 1000),
  };
  await added(roomId, one, [one], 2000);
  await one.room.discard();
  await one.client.shutdown();
  return said;
}

// Through a leader: a client in `leading` leads, and another in `following`, which shares its
// directory, follows; each writes, and both read.
async function led(rng, leading, following) {
  const name = `led-${following}`;
  const roomId = await prepared(name);
  const leader = await client(roomId, name, leading, true);
  const follower = await client(roomId, name, following, true);
  expect((await waiting(follower.directory)) !== null, `the second client does not wait for the lock of the directory: ${show(await navigator.locks.query())}`);
  const both = [follower, leader];
  const said = {
    rows: await rows(rng, follower, both, 1, 25) + await rows(rng, leader, both, 101, 15),
    keys: await keys(rng, follower, both, 0),
    refused: await broken(follower, both, 1000),
  };
  await added(roomId, follower, both, 2000);
  await follower.client.shutdown();
  await leader.room.discard();
  await leader.client.shutdown();
  return said;
}

export async function values() {
  const asked = params.get('seed');
  const seed = asked === null ? crypto.getRandomValues(new Uint32Array(1))[0] : Number(asked);
  expect(Number.isInteger(seed) && seed >= 0 && seed < 2 ** 32, `the seed ${asked} is not an integer below 2^32`);
  // Said before it runs, for the runner to say if the case does not end.
  document.getElementById('outcome').textContent = `running values with the seed ${seed}`;
  try {
    // A generator for each part, so that one part gives the same values whatever the others do.
    return {
      seed,
      number: await alone(random(seed), 'number'),
      bigint: await alone(random(seed + 1), 'bigint'),
      ledInBigint: await led(random(seed + 2), 'number', 'bigint'),
      ledInNumber: await led(random(seed + 3), 'bigint', 'number'),
    };
  } catch (error) {
    throw new Error(`seed ${seed}: ${error?.message ?? error}`);
  }
}
