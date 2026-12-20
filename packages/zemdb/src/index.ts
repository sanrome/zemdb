// The API of the package for a page: `open` starts the client in a dedicated Worker, and each
// call of the client, of a room and of a table is a message to it (README.md).
import type { TokenProvider } from './channel.js';
import { config, posted, type PostedError, ZemdbError } from './errors.js';
import { Session } from './session.js';
import { Watch } from './watch.js';

export { ERROR_CODES, ZemdbError } from './errors.js';
export type { ErrorCode, ErrorDetails } from './errors.js';
export type { TokenProvider, TokenRequest } from './channel.js';
export { Watch } from './watch.js';
export type { WatchSnapshot } from './watch.js';

/** How a room keeps up with the server. */
export type Freshness = 'live' | 'periodic' | 'manual';

/**
 * A value of a column: an `Int` is a `number` or a `bigint` (as `int64` says, when it is read),
 * a `Float` a `number`, a `Timestamp` a `Date`, a `Uuid` a `string` (in lowercase, when it is
 * read), and a `Bytes` a `Uint8Array`.
 */
export type Value = null | boolean | number | bigint | string | Uint8Array | Date;

/** A row, a key, or the changes of an update: the values of their columns, by their names. */
export type Row = Record<string, Value>;

/** A bound of a scan: inclusive, unless `exclusive`. */
export interface Bound {
  key: Row;
  exclusive?: boolean;
}

/** A scan of a table, by its key: all of it, by default, and every column. */
export interface Scan {
  from?: Bound;
  to?: Bound;
  backward?: boolean;
  limit?: number;
  columns?: string[];
}

/** The options of `open`. The durations are in milliseconds. */
export interface OpenOptions {
  server: string;
  person: string;
  directory: string;
  share?: boolean;
  precheck?: boolean;
  int64?: 'number' | 'bigint';
  freshness?: Freshness;
  writeTimeout?: number;
  backoffBase?: number;
  backoffMax?: number;
  heartbeatInterval?: number;
  retryBase?: number;
  retryMax?: number;
  eventsRetry?: number;
  idleTimeout?: number;
  maxSnapshotBytes?: number;
  maxStreams?: number;
  /** The token of a room; without it, every room opens without one. */
  token?: TokenProvider;
  /** Creates the Worker, in place of the package: for another bundler, or a CSP of its own. */
  worker?: () => Worker;
}

/** The diagnosis of the worker of a room. */
export interface WorkerStatus {
  freshness: Freshness;
  effective: Freshness;
  streamOpen: boolean;
  running: boolean;
  connected: boolean | null;
  lastError: ZemdbError | null;
}

/** The diagnosis of a room. */
export interface RoomStatus {
  headSeq: bigint;
  epoch: bigint;
  registered: boolean;
  failedClosed: boolean;
  writesInFlight: number;
  retained: number;
  worker: WorkerStatus | null;
  watches: number;
}

/** The type that each option takes. */
const KINDS: Record<keyof OpenOptions, string | readonly string[]> = {
  server: 'string',
  person: 'string',
  directory: 'string',
  share: 'boolean',
  precheck: 'boolean',
  int64: ['number', 'bigint'],
  freshness: ['live', 'periodic', 'manual'],
  writeTimeout: 'number',
  backoffBase: 'number',
  backoffMax: 'number',
  heartbeatInterval: 'number',
  retryBase: 'number',
  retryMax: 'number',
  eventsRetry: 'number',
  idleTimeout: 'number',
  maxSnapshotBytes: 'number',
  maxStreams: 'number',
  token: 'function',
  worker: 'function',
};

const NEEDED = ['server', 'person', 'directory'];

/**
 * The options that go to the Worker, once their types are checked: `Config` for an option that
 * is not one, or of another type. The Worker checks their values.
 */
function checked(options: OpenOptions): Record<string, unknown> {
  if (typeof options !== 'object' || options === null) {
    throw config('the options are not an object');
  }
  const sent: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(options)) {
    // Only its own names: one of `Object.prototype`, such as `constructor`, is no option.
    const kind = Object.hasOwn(KINDS, name) ? KINDS[name as keyof OpenOptions] : undefined;
    if (kind === undefined) {
      throw config(`there is no option '${name}'`);
    }
    if (value === undefined) {
      continue;
    }
    if (typeof kind === 'string' ? typeof value !== kind : !kind.includes(value)) {
      throw config(`the option '${name}' is not ${typeof kind === 'string' ? `a ${kind}` : kind.join(' or ')}`);
    }
    if (kind !== 'function') {
      sent[name] = value;
    }
  }
  for (const name of NEEDED) {
    if (sent[name] === undefined) {
      throw config(`the option '${name}' is missing`);
    }
  }
  return sent;
}

/** Once the page is active: at once, or once a prerendered page is shown. */
function activated(): Promise<void> {
  // `document.prerendering` is not in every browser, nor in the types of the DOM.
  const page = typeof document === 'undefined'
    ? undefined
    : (document as Document & { prerendering?: boolean });
  if (!page?.prerendering) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    page.addEventListener('prerenderingchange', () => resolve(), { once: true });
  });
}

/**
 * Asks the browser to persist the storage of the origin: whether it did, `false` if it refuses or
 * fails. Firefox may ask the person first, and answer only then.
 */
async function persist(): Promise<boolean> {
  try {
    return (await globalThis.navigator?.storage?.persist?.()) === true;
  } catch {
    return false;
  }
}

/**
 * Opens a client in a Worker of its own. A prerendered page waits until it is shown; then it asks
 * the browser to persist the storage, and creates the Worker without waiting for its answer, which
 * may wait for the person: `persisted` is that answer if it came before the open, and `false`
 * otherwise. It does not make the open fail. From then on the client follows the page: it
 * terminates its Worker as the page goes away, and opens another one as it comes back.
 */
export async function open(options: OpenOptions): Promise<ZemdbClient> {
  const sent = checked(options);
  await activated();
  let persisted = false;
  void persist().then((answer) => {
    persisted = answer;
  });
  const create = options.worker ?? ((): Worker => new Worker(new URL('./worker.js', import.meta.url), { type: 'module' }));
  const session = new Session(sent, create, options.token);
  const clientId = await session.open();
  return new ZemdbClient(session, clientId, persisted);
}

/** A client of ZemDB, in the Worker of the page. */
export class ZemdbClient {
  readonly clientId: string;
  /** Whether the browser said, before the open, that it persists the storage of the origin. */
  readonly persisted: boolean;
  readonly #session: Session;

  /** @internal By `open`. */
  constructor(session: Session, clientId: string, persisted: boolean) {
    this.#session = session;
    this.clientId = clientId;
    this.persisted = persisted;
  }

  /** Opens the room `roomId`. */
  async room(roomId: string): Promise<Room> {
    await this.#session.call('room', { roomId });
    return new Room(this.#session, roomId);
  }

  /**
   * Shuts the client down, and then terminates its Worker, also if it fails: a later call is
   * `Terminated`, and one in flight too, or `OutcomeUnknown` for a write or a discard.
   */
  shutdown(): Promise<void> {
    return this.#session.shutdown();
  }

  /**
   * Calls `callback` once the client is `Terminated` by an error of its Worker (a panic) or a
   * restoration that fails, not by `shutdown`: at once if it is. What stops calling it.
   */
  onTerminated(callback: () => void): () => void {
    return this.#session.onTerminated(callback);
  }
}

/** A room open in the client. */
export class Room {
  readonly roomId: string;
  readonly #session: Session;

  /** @internal By `ZemdbClient.room`. */
  constructor(session: Session, roomId: string) {
    this.#session = session;
    this.roomId = roomId;
  }

  #call(type: string, fields: object = {}, writes = false): Promise<unknown> {
    return this.#session.call(type, { roomId: this.roomId, ...fields }, writes);
  }

  /**
   * The table `name`, which the first call checks. Its rows may be typed, unchecked, as `T` (an
   * interface or a type).
   */
  table<T extends object = Row>(name: string): Table<T> {
    return new Table<T>(this.#session, { roomId: this.roomId, table: name });
  }

  /** Sets the key of the encrypted columns: an AES-GCM key of 256 bits that encrypts and decrypts. */
  async setKey(key: CryptoKey): Promise<void> {
    await this.#call('setKey', { key });
  }

  async removeKey(): Promise<void> {
    await this.#call('removeKey');
  }

  async status(): Promise<RoomStatus> {
    const status = (await this.#call('status')) as RoomStatus;
    const lastError = status.worker?.lastError as PostedError | null | undefined;
    if (status.worker && lastError) {
      status.worker.lastError = posted(lastError);
    }
    return status;
  }

  async sync(): Promise<void> {
    await this.#call('sync');
  }

  async setFreshness(freshness: Freshness): Promise<void> {
    await this.#call('setFreshness', { freshness });
  }

  async close(): Promise<void> {
    await this.#call('close');
  }

  /** Discards the replica of the room. It is sent once: if its reply does not come, `OutcomeUnknown`. */
  async discard(): Promise<void> {
    await this.#call('discard', {}, true);
  }
}

/** A table of a room. Each write is sent once: if its reply does not come, `OutcomeUnknown`. */
export class Table<T extends object = Row> {
  readonly #session: Session;
  /** Its room and its name. */
  readonly #names: { roomId: string; table: string };

  /** @internal By `Room.table`. */
  constructor(session: Session, names: { roomId: string; table: string }) {
    this.#session = session;
    this.#names = names;
  }

  #call(type: string, fields: object, writes = false): Promise<unknown> {
    return this.#session.call(type, { ...this.#names, ...fields }, writes);
  }

  /** The row of `key`, or `null` if the replica does not have it. */
  async get(key: Row): Promise<T | null> {
    return (await this.#call('get', { key })) as T | null;
  }

  async scan(scan?: Scan): Promise<T[]> {
    return (await this.#call('scan', scan === undefined ? {} : { scan })) as T[];
  }

  /**
   * Inserts `row`: its key. In the mode `number`, an insert whose key has an `Int` past
   * ±(2⁵³−1), given as a `bigint`, rejects with `OutOfRange` once it was written: its key does not
   * fit in a `number`, and the insert is not to be sent again.
   */
  async insert(row: T): Promise<Row> {
    return (await this.#call('insert', { row }, true)) as Row;
  }

  async update(key: Row, changes: Partial<T>): Promise<void> {
    await this.#call('update', { key, changes }, true);
  }

  async delete(key: Row): Promise<void> {
    await this.#call('delete', { key }, true);
  }

  /** Watches the row of `key`: `null` while the replica does not have it. */
  watch(key: Row): Watch<Readonly<T> | null> {
    return new Watch(this.#session, 'watch', { ...this.#names, key });
  }

  /** Watches the rows of `scan`: all of the table, by default. */
  watchScan(scan?: Scan): Watch<readonly Readonly<T>[]> {
    return new Watch(this.#session, 'watchScan', { ...this.#names, ...(scan === undefined ? {} : { scan }) });
  }
}
