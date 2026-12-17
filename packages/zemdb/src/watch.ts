// A `watch` of the page: the state of a subscription of the Worker, for `useSyncExternalStore`.
import type { Sink } from './channel.js';
import { report, type ZemdbError } from './errors.js';
import type { Entry, Fields, Session } from './session.js';

/**
 * The state of a watch: `pending` until its first value; `ready` with its value; `error` with
 * the last value, if there was one; and `ended`, with the last value, if there was one. Each is a
 * new frozen object, as are its rows and their array (a `Uint8Array` and a `Date` cannot be
 * frozen: they are not to be changed).
 */
export type WatchSnapshot<V> =
  | { readonly status: 'pending' }
  | { readonly status: 'ready'; readonly value: V }
  | { readonly status: 'error'; readonly error: ZemdbError; readonly value?: V }
  | { readonly status: 'ended'; readonly value?: V };

/**
 * A row, or the rows of a scan, as they keep changing. Its state changes its reference only when
 * a value, an error or the end comes, and not for a value or an error the same as those it has
 * (a Worker opened again publishes its first value, DC50); it keeps only the last value. It holds
 * a subscription in the Worker until it ends or `close` ends it, also across the Workers of the
 * page.
 */
export class Watch<V> {
  #snapshot: WatchSnapshot<V> = Object.freeze({ status: 'pending' });
  /** The last value, if one came. */
  #last: { value: V } | undefined;
  readonly #callbacks = new Set<() => void>();
  readonly #session: Session;
  readonly #entry: Entry;
  #closed: Promise<void> | undefined;

  /** @internal By `Table.watch` and `Table.watchScan`. */
  constructor(session: Session, type: string, fields: Fields) {
    this.#session = session;
    const sink: Sink = {
      value: (value) => this.#value(value as V),
      error: (error) => this.#error(error),
      ended: () => this.#end(),
    };
    this.#entry = session.watch(type, fields, sink);
  }

  /** Tells `callback` each time the state changes: what stops telling it. */
  readonly subscribe = (callback: () => void): (() => void) => {
    if (this.#snapshot.status === 'ended') {
      // It changes no more.
      return () => undefined;
    }
    const own = (): void => callback();
    this.#callbacks.add(own);
    return () => {
      this.#callbacks.delete(own);
    };
  };

  /** The state now: the same object until it changes. */
  readonly getSnapshot = (): WatchSnapshot<V> => this.#snapshot;

  /**
   * Ends the watch now (`ended`, with the last value), tells its subscribers once, and then ends
   * its subscription in the Worker: nothing is told afterwards. It does not fail.
   */
  close(): Promise<void> {
    this.#closed ??= (async () => {
      if (this.#snapshot.status === 'ended') {
        return;
      }
      this.#end();
      await this.#session.unwatch(this.#entry);
    })();
    return this.#closed;
  }

  #value(value: V): void {
    const now = this.#snapshot;
    if (now.status === 'ready' && same(now.value, value)) {
      return;
    }
    this.#last = { value: frozen(value) };
    this.#set({ status: 'ready', value: this.#last.value });
  }

  #error(error: ZemdbError): void {
    const now = this.#snapshot;
    if (now.status === 'error' && now.error.code === error.code && same(now.error.details, error.details)) {
      return;
    }
    this.#set({ status: 'error', error, ...this.#last });
  }

  #end(): void {
    this.#set({ status: 'ended', ...this.#last });
    this.#callbacks.clear();
  }

  /**
   * Changes the state, unless it ended, and tells each subscriber, also after one that throws, but
   * one that subscribed or left meanwhile (a close from a notice lets every one go).
   */
  #set(snapshot: WatchSnapshot<V>): void {
    if (this.#snapshot.status === 'ended') {
      return;
    }
    this.#snapshot = Object.freeze(snapshot);
    for (const callback of [...this.#callbacks]) {
      if (!this.#callbacks.has(callback)) {
        continue;
      }
      try {
        callback();
      } catch (error) {
        report(error);
      }
    }
  }
}

/** `value` frozen: a row, or the rows of a scan and their array. */
function frozen<V>(value: V): V {
  if (Array.isArray(value)) {
    value.forEach((row) => Object.freeze(row));
  }
  return typeof value === 'object' && value !== null ? Object.freeze(value) : value;
}

/**
 * Whether two values are the same, as values of columns: each `number` by `Object.is` (`-0` is
 * not `0`, and `NaN` is `NaN`), a `bigint` by its value, a `Date` by its time (an invalid one is
 * the same as another), a `Uint8Array` byte by byte, an array element by element, and a row (or
 * the details of an error) column by column.
 */
function same(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) {
    return true;
  }
  if (a instanceof Date || b instanceof Date) {
    return a instanceof Date && b instanceof Date && Object.is(a.getTime(), b.getTime());
  }
  if (a instanceof Uint8Array || b instanceof Uint8Array) {
    return a instanceof Uint8Array && b instanceof Uint8Array && a.length === b.length
      && a.every((byte, i) => byte === b[i]);
  }
  if (Array.isArray(a) || Array.isArray(b)) {
    return Array.isArray(a) && Array.isArray(b) && a.length === b.length && a.every((item, i) => same(item, b[i]));
  }
  if (typeof a !== 'object' || typeof b !== 'object' || a === null || b === null) {
    return false;
  }
  const names = Object.keys(a);
  return names.length === Object.keys(b).length
    && names.every((name) => Object.hasOwn(b, name) && same((a as Record<string, unknown>)[name], (b as Record<string, unknown>)[name]));
}
