// A tab of a browser as a client of the scenarios: the reference app in TypeScript, over the
// package, which takes the setup and the orders of `src/device.rs` and answers them, in the JSON of
// serde, as `src/bin/client.rs` does. `browser.mjs` calls what it leaves in `window.tab`.
import { open, ZemdbError, type OpenOptions, type Room, type Row, type Value, type ZemdbClient } from 'zemdb';
import { join, standings, standingsOf, vote, watchVotes } from '../../../packages/zemdb/example/src/app.js';

type Json = any;

declare global {
  interface Window {
    tab: object;
    /** The token of the client of an id, from the test. */
    token: (clientId: string) => Promise<string>;
  }
}

/** The room of the scenarios. */
const ROOM = 'room';

let client: ZemdbClient;
let room: Room;
let votes: ReturnType<typeof watchVotes>;
/** The type of each column of each table. */
const types = new Map<string, Map<string, string>>();

/** Opens the client of `setup`: the tabs of a person in a browser share its directory. */
async function start({ config, schema }: Json): Promise<Json> {
  for (const { name, columns } of schema.tables) {
    types.set(name, new Map(columns.map((column: Json) => [column.name, column.data_type])));
  }
  const ms = ({ secs, nanos }: Json): number => secs * 1000 + nanos / 1e6;
  const options: OpenOptions = {
    server: location.origin,
    person: config.person,
    directory: config.person,
    share: true,
    token: ({ clientId }) => window.token(clientId),
    precheck: config.precheck,
    freshness: config.freshness.toLowerCase(),
    writeTimeout: ms(config.write_timeout),
    backoffBase: ms(config.backoff_base),
    backoffMax: ms(config.backoff_max),
    heartbeatInterval: ms(config.heartbeat_interval),
    retryBase: ms(config.retry_base),
    retryMax: ms(config.retry_max),
    eventsRetry: ms(config.events_retry),
    maxSnapshotBytes: config.max_snapshot_bytes,
  };
  client = await open(options);
  room = await client.room(ROOM);
  // The app shows the standings by it, so the room is live.
  votes = watchVotes(room);
  votes.subscribe(() => undefined);
  return 'Done';
}

/** What `ask` gives, or the error of the client: any other is of the harness, and is thrown. */
async function answer(ask: Json): Promise<Json> {
  try {
    if (ask === 'Status') return { Ok: { Status: await status() } };
    if (ask === 'Replica') return { Ok: { Replica: await replica() } };
    await (ask === 'Sync' ? room.sync() : write(ask.Write));
    return { Ok: 'Done' };
  } catch (error) {
    return { Err: failure(error) };
  }
}

/** Makes a write as the app does it, if it is one of those of the app. */
async function write({ mark, table, change }: Json): Promise<unknown> {
  if ('Delete' in change) return room.table(table).delete(values(change.Delete.key));
  if ('Update' in change) return room.table(table).update(values(change.Update.key), values(change.Update.changes));
  const row = values(change.Insert.row) as Record<string, string>;
  if (table === 'members') return join(marking(mark), row.ranking_id, row.display_name);
  if (table === 'votes') return vote(marking(mark), row.ranking_id, row.round_id, row.candidate);
  return room.table(table).insert(row);
}

/** The room, for an insert of the app, whose row gets `mark`: the app does not know of the marks. */
function marking(mark: string): Room {
  const table = (name: string) => ({ insert: (row: Row) => room.table(name).insert({ ...row, write: mark }) });
  return { table } as unknown as Room;
}

/** `row`, with the values of serde. */
function values(row: Json): Row {
  const value = (value: Json): Value => {
    if (value === 'Null') return null;
    const [[type, inner]] = Object.entries<Json>(value);
    return type === 'Uuid' ? uuid(inner) : inner;
  };
  return Object.fromEntries(Object.entries(row).map(([column, given]) => [column, value(given)]));
}

/** A row of `table` as serde writes it. */
function posted(table: string, row: object): Json {
  const value = (column: string, value: Value): Json => {
    const type = types.get(table)!.get(column)!;
    if (value === null) return 'Null';
    return { [type]: type === 'Uuid' ? bytes(value as string) : value };
  };
  return Object.fromEntries(Object.entries(row).map(([column, given]) => [column, value(column, given)]));
}

const uuid = (bytes: number[]): string => bytes.map((byte) => byte.toString(16).padStart(2, '0')).join('')
  .replace(/^(.{8})(.{4})(.{4})(.{4})/, '$1-$2-$3-$4-');

const bytes = (uuid: string): number[] =>
  uuid.replaceAll('-', '').match(/../g)!.map((byte) => Number.parseInt(byte, 16));

async function status(): Promise<Json> {
  const { headSeq, epoch, worker, ...now } = await room.status();
  const mode = (freshness: string): string => freshness[0].toUpperCase() + freshness.slice(1);
  return {
    head_seq: Number(headSeq),
    epoch: Number(epoch),
    registered: now.registered,
    failed_closed: now.failedClosed,
    writes_in_flight: now.writesInFlight,
    retained: now.retained,
    watches: now.watches,
    // Without its last error, which no scenario asks for.
    worker: worker && {
      freshness: mode(worker.freshness),
      effective: mode(worker.effective),
      stream_open: worker.streamOpen,
      running: worker.running,
      connected: worker.connected,
      last_error: null,
    },
  };
}

/**
 * Every table, read again if the replica advanced meanwhile, or if the standings that the app
 * shows, by its watch, are not yet those that it reads.
 */
async function replica(): Promise<Json> {
  for (;;) {
    const { headSeq } = await room.status();
    const tables: Json = {};
    for (const table of types.keys()) {
      tables[table] = (await room.table(table).scan()).map((row) => posted(table, row));
    }
    let shown = true;
    for (const { ranking_id: ranking } of await room.table<{ ranking_id: string }>('rankings').scan()) {
      const read = JSON.stringify(await standings(room, ranking));
      shown &&= JSON.stringify(standingsOf(votes.getSnapshot(), ranking)) === read;
    }
    if (shown && (await room.status()).headSeq === headSeq) {
      return { name: '', head: Number(headSeq), tables };
    }
    await new Promise((resolve) => { setTimeout(resolve, 5); });
  }
}

/** The error of a call of the package, as serde writes that of the client. */
function failure(error: unknown): Json {
  // The first two are of the package alone, and no client of the scenarios has the precheck.
  if (!(error instanceof ZemdbError) || ['OutOfRange', 'Terminated', 'PrecheckFailed'].includes(error.code)) throw error;
  const { code, message, details: { violation, constraint, roomId } } = error;
  if (code === 'RowMissing' || code === 'OutcomeUnknown') return code;
  if (violation === undefined) return { [code]: roomId ?? message };
  const name = violation[0].toUpperCase() + violation.slice(1);
  return { [code]: constraint === undefined ? name : { [name]: { constraint } } };
}

window.tab = { start, answer, stop: () => client.shutdown() };
