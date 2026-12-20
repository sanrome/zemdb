// The client of the page across its Workers: the page terminates its Worker when it goes
// away (`pagehide`, `freeze`, or hidden for a while where there is no `freeze`), and once it comes
// back it opens another one with the same options and restores what the page had there: its keys,
// the modes of its rooms, its rooms and its watches, in that order. Meanwhile the calls of the
// application wait, up to `WAITING`; a write or a discard is never sent again. An `error`
// of the Worker, or a restoration that fails, leaves the client `Terminated`.
import { Channel, type Sink, type TokenProvider } from './channel.js';
import { report, restoring, terminated, type ZemdbError } from './errors.js';
import { follow } from './lifecycle.js';

/** The most calls that wait for a restoration: one more is `InUse`, and did not run. */
export const WAITING = 1024;

/** What a watch reads: its room, its table, and its key or its scan. */
export type Fields = { readonly roomId: string } & Record<string, unknown>;

/** A watch of the page: what it subscribes to, where its values go, and its subscription now. */
export interface Entry {
  readonly type: string;
  readonly fields: Fields;
  readonly sink: Sink;
  /** Its place among the calls that wait for a restoration, while it has one. */
  waiting?: Waiting;
  /** Its last subscription: the Worker of it, and its id, or `undefined` if it gave none. */
  channel?: Channel;
  subscribed?: Promise<number | undefined>;
}

/**
 * A call that waits for a restoration: what sends it, what fails it instead, and, for a watch,
 * what ends it on a shutdown.
 */
interface Waiting {
  go: () => void;
  fail: (error: ZemdbError) => void;
  end?: () => void;
}

type State = 'opening' | 'running' | 'suspended' | 'restoring' | 'ended';

/** The client of the page, in one Worker at a time. */
export class Session {
  #state: State = 'opening';
  #channel: Channel | null = null;
  readonly #options: object;
  readonly #create: () => Worker;
  readonly #token: TokenProvider | undefined;
  readonly #waiting: Waiting[] = [];
  /** What it restores: the rooms open, the mode of each room, its key, and the watches. */
  readonly #rooms = new Set<string>();
  /** Each `room` in flight, by its room, until it answers or the room is left. */
  readonly #opening = new Map<string, Set<object>>();
  readonly #modes = new Map<string, unknown>();
  readonly #keys = new Map<string, unknown>();
  readonly #watches = new Set<Entry>();
  readonly #terminated = new Set<() => void>();
  /** Whether an error of the Worker or a restoration ended it. */
  #crashed = false;
  #shutdown: Promise<void> | undefined;
  readonly #unfollow: () => void;

  constructor(options: object, create: () => Worker, token: TokenProvider | undefined) {
    this.#options = options;
    this.#create = create;
    this.#token = token;
    this.#unfollow = follow({ suspend: () => this.#suspend(), resume: () => this.#resume() });
  }

  /** Opens the client in its first Worker: its id. If it fails, the session ends. */
  async open(): Promise<string> {
    try {
      const channel = this.#start();
      const clientId = (await channel.call('open', { options: this.#options })) as string;
      this.#state = 'running';
      return clientId;
    } catch (error) {
      this.#end();
      throw error;
    }
  }

  /**
   * Posts the command `type` of the application: at once, or once a restoration ends. A write or
   * a discard says so (`writes`).
   */
  call(type: string, fields: { roomId?: string } = {}, writes = false): Promise<unknown> {
    if (this.#state === 'running') {
      return this.#send(type, fields, writes);
    }
    if (this.#state === 'ended') {
      return Promise.reject(terminated());
    }
    return new Promise((resolve, reject) => {
      this.#wait({ go: () => this.#send(type, fields, writes).then(resolve, reject), fail: reject });
    });
  }

  /** Subscribes `sink` to what `type` and `fields` read: at once, or once a restoration ends. */
  watch(type: string, fields: Fields, sink: Sink): Entry {
    const entry: Entry = { type, fields, sink };
    if (this.#state === 'running') {
      void this.#subscribe(entry);
    } else if (this.#state === 'ended') {
      void Promise.resolve().then(() => sink.error(terminated()));
    } else {
      entry.waiting = { go: () => void this.#subscribe(entry), fail: (error) => sink.error(error), end: () => sink.ended() };
      this.#wait(entry.waiting);
    }
    return entry;
  }

  /** Ends `entry`, which is not subscribed again: its `unwatch`, once its subscription came. */
  async unwatch(entry: Entry): Promise<void> {
    this.#watches.delete(entry);
    // It waits no more: it leaves its place to another call.
    const place = entry.waiting === undefined ? -1 : this.#waiting.indexOf(entry.waiting);
    if (place >= 0) {
      this.#waiting.splice(place, 1);
    }
    const subscription = await entry.subscribed;
    if (subscription !== undefined) {
      await entry.channel?.unsubscribe(subscription).catch(() => undefined);
    }
  }

  /** Calls `callback` once an error of the Worker or a restoration ends the client. */
  onTerminated(callback: () => void): () => void {
    if (this.#crashed) {
      queueMicrotask(callback);
      return () => undefined;
    }
    const own = (): void => callback();
    this.#terminated.add(own);
    return () => {
      this.#terminated.delete(own);
    };
  }

  /**
   * Shuts the client down, also during a restoration (the Worker answers it as its open), and then
   * terminates its Worker, also if it fails: the calls that waited, and those after it, are
   * `Terminated`, and each watch ends.
   */
  shutdown(): Promise<void> {
    this.#shutdown ??= (async () => {
      if (this.#state === 'ended') {
        return;
      }
      this.#state = 'ended';
      // A watch that waited ends, as the others do.
      for (const { fail, end } of this.#waiting.splice(0)) {
        if (end === undefined) {
          fail(terminated());
        } else {
          end();
        }
      }
      const channel = this.#channel;
      try {
        await channel?.call('shutdown');
      } finally {
        this.#end();
        const watches = [...this.#watches];
        this.#watches.clear();
        for (const { sink } of watches) {
          sink.ended();
        }
      }
    })();
    return this.#shutdown;
  }

  #start(): Channel {
    const channel = new Channel(
      this.#create(),
      this.#token,
      () => this.#crash(channel),
      (roomId) => {
        // A `room` that answers after it ran after the discard, and opened the room again: its
        // answer restores it.
        if (this.#channel === channel) {
          this.#rooms.delete(roomId);
        }
      },
    );
    this.#channel = channel;
    return channel;
  }

  /**
   * The page left the room `roomId`, by its `close` or its `discard`: it is not restored, also if a
   * `room` of it sent before answers after it.
   */
  #left(roomId: string): void {
    this.#rooms.delete(roomId);
    this.#opening.get(roomId)?.clear();
    this.#opening.delete(roomId);
  }

  #wait(waiting: Waiting): void {
    if (this.#waiting.length >= WAITING) {
      waiting.fail(restoring(WAITING));
    } else {
      this.#waiting.push(waiting);
    }
  }

  /**
   * Posts a call to the Worker now, and keeps what its reply changes of what is restored. A room
   * whose `close` or `discard` settles is not restored, whatever it answers (one in flight settles
   * as the Worker ends), also if a `room` of it sent before answers after it, in either order.
   */
  #send(type: string, fields: { roomId?: string; key?: unknown; freshness?: unknown }, writes: boolean): Promise<unknown> {
    const { roomId = '' } = fields;
    const reply = (this.#channel as Channel).call(type, fields, writes);
    if (type === 'close' || type === 'discard') {
      const left = (): void => this.#left(roomId);
      reply.then(left, left);
    }
    if (type === 'room') {
      // Its own mark, which the room left takes away: then its answer does not restore it.
      const mark = {};
      const marks = this.#opening.get(roomId) ?? new Set<object>();
      marks.add(mark);
      this.#opening.set(roomId, marks);
      const answered = (opened: boolean): void => {
        if (marks.delete(mark) && opened) {
          this.#rooms.add(roomId);
        }
        if (marks.size === 0 && this.#opening.get(roomId) === marks) {
          this.#opening.delete(roomId);
        }
      };
      reply.then(() => answered(true), () => answered(false));
    }
    reply.then(() => {
      if (type === 'setFreshness') {
        this.#modes.set(roomId, fields.freshness);
      } else if (type === 'setKey') {
        this.#keys.set(roomId, fields.key);
      } else if (type === 'removeKey') {
        this.#keys.delete(roomId);
      }
    }, () => undefined);
    return reply;
  }

  /**
   * Subscribes `entry` in the Worker now: its subscription, or `undefined` if it gave none. Its
   * error, unless the Worker ended first, is its last state.
   */
  #subscribe(entry: Entry): Promise<number | undefined> {
    const channel = this.#channel as Channel;
    this.#watches.add(entry);
    const sink: Sink = {
      value: (value) => entry.sink.value(value),
      error: (error) => entry.sink.error(error),
      ended: () => {
        this.#watches.delete(entry);
        entry.sink.ended();
      },
    };
    entry.channel = channel;
    entry.subscribed = channel.subscribe(entry.type, entry.fields, sink).then(
      (subscription) => subscription,
      (error: ZemdbError) => {
        if (!channel.ended) {
          this.#watches.delete(entry);
          entry.sink.error(error);
        }
        return undefined;
      },
    );
    return entry.subscribed;
  }

  /**
   * Terminates the Worker as the page goes away: a call in flight fails (a write or a discard with
   * `OutcomeUnknown`), and the watches wait for the next one. A client that did not open yet ends,
   * and so does one whose shutdown is in flight, which fails with `Terminated`, as after a crash.
   */
  #suspend(): void {
    if (this.#state === 'opening' || this.#state === 'ended') {
      this.#end();
    } else if (this.#state === 'running' || this.#state === 'restoring') {
      this.#state = 'suspended';
      this.#channel?.end();
      this.#channel = null;
    }
  }

  #resume(): void {
    if (this.#state === 'suspended') {
      void this.#restore();
    }
  }

  /**
   * Opens another Worker and restores the client there; then the calls that waited go, in their
   * order. It stops if the page goes away again or shuts down meanwhile. A room that does not
   * open again is not restored, and its watches keep its error; if the open fails, the client is
   * `Terminated`, and each watch keeps that error.
   */
  async #restore(): Promise<void> {
    this.#state = 'restoring';
    let channel: Channel;
    try {
      channel = this.#start();
    } catch {
      // The option `worker` threw: the client ends, as when the open fails.
      this.#fail(terminated());
      return;
    }
    const current = (): boolean => this.#channel === channel && this.#state === 'restoring';
    try {
      await channel.call('open', { options: this.#options });
    } catch (error) {
      if (current()) {
        this.#fail(error as ZemdbError);
      }
      return;
    }
    if (!current()) {
      return;
    }
    // Neither fails with what the Worker took before.
    const quiet = (type: string, fields: object): Promise<unknown> => channel.call(type, fields).catch(() => undefined);
    await Promise.all([...this.#keys].map(([roomId, key]) => quiet('setKey', { roomId, key })));
    if (!current()) {
      return;
    }
    await Promise.all([...this.#modes].map(([roomId, freshness]) => quiet('setFreshness', { roomId, freshness })));
    if (!current()) {
      return;
    }
    const failed = new Map<string, ZemdbError>();
    await Promise.all([...this.#rooms].map((roomId) => channel.call('room', { roomId }).catch((error: ZemdbError) => {
      failed.set(roomId, error);
    })));
    if (!current()) {
      return;
    }
    for (const entry of [...this.#watches]) {
      const { roomId } = entry.fields;
      if (!this.#rooms.has(roomId) || failed.has(roomId)) {
        this.#watches.delete(entry);
        const error = failed.get(roomId);
        if (error === undefined) {
          entry.sink.ended();
        } else {
          entry.sink.error(error);
        }
      }
    }
    for (const roomId of failed.keys()) {
      this.#rooms.delete(roomId);
    }
    await Promise.all([...this.#watches].map((entry) => this.#subscribe(entry)));
    if (!current()) {
      return;
    }
    this.#state = 'running';
    for (const { go } of this.#waiting.splice(0)) {
      go();
    }
  }

  /**
   * On the `error` event of the Worker of `channel`, the Worker now (the page stops listening to
   * one that it ends): the client is `Terminated`, also during a shutdown, whose call fails.
   */
  #crash(channel: Channel): void {
    channel.end();
    this.#fail(terminated());
  }

  /**
   * Ends the client after an error: the calls that waited are `Terminated`, each watch keeps
   * `error`, and `onTerminated` is called.
   */
  #fail(error: ZemdbError): void {
    if (this.#state === 'ended') {
      return;
    }
    this.#state = 'ended';
    this.#crashed = true;
    this.#end();
    for (const { fail } of this.#waiting.splice(0)) {
      fail(terminated());
    }
    const watches = [...this.#watches];
    this.#watches.clear();
    for (const { sink } of watches) {
      sink.error(error);
    }
    const callbacks = [...this.#terminated];
    this.#terminated.clear();
    for (const callback of callbacks) {
      try {
        callback();
      } catch (thrown) {
        report(thrown);
      }
    }
  }

  /** Ends the session here, also again: no Worker, and no events of the page. */
  #end(): void {
    this.#state = 'ended';
    this.#channel?.end();
    this.#channel = null;
    this.#unfollow();
  }
}
