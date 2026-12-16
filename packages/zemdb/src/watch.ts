// A `watch` of the page: the state of a subscription of the Worker, for `useSyncExternalStore`.
import type { Channel, Sink } from './channel.js';
import type { ZemdbError } from './errors.js';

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
 * a value, an error or the end comes; it keeps only the last value. It holds a subscription in the
 * Worker until it ends or `close` ends it.
 */
export class Watch<V> {
  #snapshot: WatchSnapshot<V> = Object.freeze({ status: 'pending' });
  /** The last value, if one came. */
  #last: { value: V } | undefined;
  readonly #callbacks = new Set<() => void>();
  readonly #channel: Channel;
  /** The subscription, once the Worker gave it; `undefined` if it gave an error. */
  readonly #subscribed: Promise<number | undefined>;
  #closed: Promise<void> | undefined;

  /** @internal By `Table.watch` and `Table.watchScan`. */
  constructor(channel: Channel, type: string, fields: object) {
    this.#channel = channel;
    const sink: Sink = {
      value: (value) => this.#value(value as V),
      error: (error) => this.#error(error),
      ended: () => this.#end(),
    };
    this.#subscribed = channel.subscribe(type, fields, sink).then(
      (subscription) => subscription,
      (error: ZemdbError) => {
        this.#error(error);
        return undefined;
      },
    );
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
      const subscription = await this.#subscribed;
      if (subscription !== undefined) {
        await this.#channel.unsubscribe(subscription).catch(() => undefined);
      }
    })();
    return this.#closed;
  }

  #value(value: V): void {
    this.#last = { value: frozen(value) };
    this.#set({ status: 'ready', value: this.#last.value });
  }

  #error(error: ZemdbError): void {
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

/** Reports the error of a subscriber, as an error that nobody caught. */
function report(error: unknown): void {
  const reportError = (globalThis as { reportError?: (error: unknown) => void }).reportError;
  if (reportError !== undefined) {
    reportError(error);
  } else {
    queueMicrotask(() => {
      throw error;
    });
  }
}
