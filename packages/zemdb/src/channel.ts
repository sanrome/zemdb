// What the page says to one Worker: each call is a message with an id of its own, which the reply
// to that id resolves or rejects, in any order; each value of a subscription goes to its sink,
// and is confirmed at once; each token that the Worker asks for is answered with what the option
// `token` gives; and its `error` event, and each room that another client released, are told.
import {
  outcomeUnknown,
  posted,
  terminated,
  ZemdbError,
  type PostedError,
} from './errors.js';

/** What the Worker asks a token for: the client and the room. */
export interface TokenRequest {
  clientId: string;
  roomId: string;
}

/** The option `token`: the token of a room, or `null` for none. */
export type TokenProvider = (request: TokenRequest) => Promise<string | null> | string | null;

/** What takes the values of a subscription, its errors and its end. */
export interface Sink {
  value(value: unknown): void;
  error(error: ZemdbError): void;
  ended(): void;
}

/**
 * A call in flight: what settles its promise, whether it writes (or discards), and, for a
 * subscription, what takes its values.
 */
interface Pending {
  resolve: (value: unknown) => void;
  reject: (error: ZemdbError) => void;
  writes: boolean;
  sink?: Sink;
}

/**
 * The messages between the page and one Worker. It keeps each call in flight until its reply, and
 * each subscription until its end, its `unwatch` or the end of the Worker, and nothing else. It
 * sends each message once: a write or a discard is never sent again.
 */
export class Channel {
  #worker: Worker | null;
  #next = 1;
  readonly #pending = new Map<number, Pending>();
  readonly #subscriptions = new Map<number, Sink>();
  readonly #token: TokenProvider | undefined;
  readonly #listener = (event: MessageEvent): void => this.#received(event.data);
  readonly #failed: () => void;
  readonly #released: (roomId: string) => void;

  /**
   * On `worker`, whose `error` event (a panic, or a load that fails) calls `failed`, and whose
   * `released` of a room (another client discarded it, and its subscriptions ended) calls
   * `released`.
   */
  constructor(
    worker: Worker,
    token: TokenProvider | undefined,
    failed: () => void,
    released: (roomId: string) => void,
  ) {
    this.#worker = worker;
    this.#token = token;
    this.#failed = failed;
    this.#released = released;
    worker.addEventListener('message', this.#listener);
    worker.addEventListener('error', failed);
  }

  /** Whether the Worker was terminated. */
  get ended(): boolean {
    return this.#worker === null;
  }

  /**
   * Posts the command `type` with `fields`: its reply. A write, or a discard, says so (`writes`):
   * if its reply does not come, it is `OutcomeUnknown`, and else `Terminated`.
   */
  call(type: string, fields: object = {}, writes = false): Promise<unknown> {
    return this.#post(type, fields, { writes });
  }

  /**
   * Posts the command `type` of a subscription with `fields`: the id of the subscription, whose
   * values go to `sink` from its reply on, each confirmed as it comes, until its end.
   */
  subscribe(type: string, fields: object, sink: Sink): Promise<number> {
    return this.#post(type, fields, { writes: false, sink }) as Promise<number>;
  }

  /** Ends `subscription`: nothing of it goes to its sink anymore. */
  async unsubscribe(subscription: number): Promise<void> {
    this.#subscriptions.delete(subscription);
    await this.call('unwatch', { subscription });
  }

  #post(type: string, fields: object, { writes, sink }: { writes: boolean; sink?: Sink }): Promise<unknown> {
    const worker = this.#worker;
    if (worker === null) {
      return Promise.reject(terminated());
    }
    const id = this.#next;
    this.#next += 1;
    return new Promise((resolve, reject) => {
      try {
        worker.postMessage({ ...fields, id, type });
      } catch {
        // A value that does not clone, such as a function: nothing was posted. The error of the
        // browser may hold the value, which an error never says.
        reject(new ZemdbError('InvalidOperation', 'Invalid operation: a value of the call does not clone'));
        return;
      }
      this.#pending.set(id, { resolve, reject, writes, sink });
    });
  }

  /**
   * Terminates the Worker, whose messages and errors no longer reach the page, also those already
   * in its queue: each call in flight fails, a write or a discard with `OutcomeUnknown`, the rest
   * (a subscription whose reply did not come, too) with `Terminated`, and the subscriptions are
   * let go without a word to their sinks: what becomes of a watch is of the session.
   */
  end(): void {
    const worker = this.#worker;
    if (worker === null) {
      return;
    }
    this.#worker = null;
    worker.removeEventListener('message', this.#listener);
    worker.removeEventListener('error', this.#failed);
    worker.terminate();
    this.#subscriptions.clear();
    const pending = [...this.#pending.values()];
    this.#pending.clear();
    for (const { reject, writes } of pending) {
      reject(writes ? outcomeUnknown() : terminated());
    }
  }

  #received(data: unknown): void {
    if (typeof data !== 'object' || data === null) {
      return;
    }
    const message = data as { type?: unknown; id?: unknown };
    if (message.type === 'reply') {
      const reply = data as { id: number; value?: unknown; error?: PostedError };
      const pending = this.#pending.get(reply.id);
      if (pending === undefined) {
        return;
      }
      this.#pending.delete(reply.id);
      if (reply.error !== undefined) {
        pending.reject(posted(reply.error));
        return;
      }
      if (pending.sink !== undefined) {
        // Before the next message: the first value comes after the reply.
        this.#subscriptions.set(reply.value as number, pending.sink);
      }
      pending.resolve(reply.value);
    } else if (message.type === 'value') {
      const notice = data as { subscription: number; value?: unknown; error?: PostedError };
      const sink = this.#subscriptions.get(notice.subscription);
      if (notice.error !== undefined) {
        sink?.error(posted(notice.error));
      } else {
        sink?.value(notice.value);
      }
      // Kept, or of a subscription that the page let go: the Worker may post the next one, or its
      // end, which may wait for it. Its reply says nothing.
      this.call('confirm', { subscription: notice.subscription }).catch(() => undefined);
    } else if (message.type === 'ended') {
      const { subscription } = data as { subscription: number };
      const sink = this.#subscriptions.get(subscription);
      this.#subscriptions.delete(subscription);
      sink?.ended();
    } else if (message.type === 'token') {
      void this.#answer(data as { request: number } & TokenRequest);
    } else if (message.type === 'released') {
      this.#released((data as { roomId: string }).roomId);
    }
  }

  /** Answers the request of a token: `null` for no option, an exception, or no string. */
  async #answer({ request, clientId, roomId }: { request: number } & TokenRequest): Promise<void> {
    let token: string | null = null;
    if (this.#token !== undefined) {
      try {
        const given = await this.#token({ clientId, roomId });
        token = typeof given === 'string' ? given : null;
      } catch {
        token = null;
      }
    }
    // Its reply says nothing; once the Worker ended, it has no one to answer.
    this.call('token', { request, token }).catch(() => undefined);
  }
}
