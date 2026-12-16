// What the page says to its Worker: each call is a message with an id of its own, which the reply
// to that id resolves or rejects, in any order; and each token that the Worker asks for is
// answered with what the option `token` gives.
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

/** A call in flight: what settles its promise, and whether it writes (or discards). */
interface Pending {
  resolve: (value: unknown) => void;
  reject: (error: ZemdbError) => void;
  writes: boolean;
}

/**
 * The messages between the page and its Worker. It keeps each call in flight until its reply,
 * and nothing else. It sends each message once: a write or a discard is never sent again.
 */
export class Channel {
  #worker: Worker | null;
  #next = 1;
  readonly #pending = new Map<number, Pending>();
  readonly #token: TokenProvider | undefined;
  readonly #listener = (event: MessageEvent): void => this.#received(event.data);

  constructor(worker: Worker, token: TokenProvider | undefined) {
    this.#worker = worker;
    this.#token = token;
    worker.addEventListener('message', this.#listener);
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
      this.#pending.set(id, { resolve, reject, writes });
    });
  }

  /**
   * Terminates the Worker, whose messages no longer reach the page, also those already in its
   * queue: each call in flight fails, a write or a discard with `OutcomeUnknown`, the rest with
   * `Terminated`.
   */
  end(): void {
    const worker = this.#worker;
    if (worker === null) {
      return;
    }
    this.#worker = null;
    worker.removeEventListener('message', this.#listener);
    worker.terminate();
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
      } else {
        pending.resolve(reply.value);
      }
    } else if (message.type === 'token') {
      void this.#answer(data as { request: number } & TokenRequest);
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
