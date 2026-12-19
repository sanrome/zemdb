// The backend of the app and the rest of the test server of the browser harness
// (`tools/browser/README.md`), which the scenarios reach by its routes `/harness/...`: the
// backend provisions the schema and the rooms through the Control Plane and issues the token of
// each device for each room; the rest belongs to the test (the network of the page, the log of a
// room as the operator of the server sees it, the native clients, the vias and the data directory
// of the server).
import type { TokenRequest } from 'zemdb';
import { SCHEMA } from './app.js';

/** How long a wait for something that the workers do on their own may last. */
export const WAIT_MS = 30000;

async function post(path: string, body: unknown, status: number): Promise<string> {
  const response = await fetch(path, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  const text = await response.text();
  if (response.status !== status) {
    throw new Error(`${path}: HTTP ${response.status}: ${text}`);
  }
  return text;
}

/** How much of its log a room keeps: as the server does by default, or a segment of 5 operations, pruned soon. */
export type Retention = 'default' | 'short';

/** Registers the schema of the app as `schemaId`, and creates `roomId` with it. */
export async function provision(schemaId: string, roomId: string, retention: Retention): Promise<void> {
  await post('/harness/admin/schemas', { schema_id: schemaId, schema: SCHEMA }, 201);
  const lifecycle = retention === 'short' ? { ram_max_ops: 5 } : {};
  await post('/harness/admin/rooms', { room_id: roomId, schema_id: schemaId, lifecycle }, 201);
}

/** The token of a device for a room: the option `token` of the package. */
export function token({ clientId, roomId }: TokenRequest): Promise<string> {
  return post('/harness/token', { client_id: clientId, room_id: roomId }, 200);
}

/** Cuts the network between the page and the server, or restores it. */
export async function network(up: boolean): Promise<void> {
  await post('/harness/network', { up }, 204);
}

/** The oldest sequence that the log of `roomId` retains, its head, and the snapshot of the relay. */
export async function log(roomId: string): Promise<{ tail: number; head: number; snapshot: number | null }> {
  return JSON.parse(await post('/harness/log', { room_id: roomId }, 200));
}

/** A via of the server that records which of `marks` each request holds, also an uploaded snapshot, decoded. */
export async function via(id: string, marks: string[]): Promise<string> {
  await post('/harness/fault', { id, marks }, 204);
  return `${location.origin}/harness/via/${id}`;
}

export interface Seen {
  requests: Array<{ endpoint: string; marks: string[]; snapshot: { Ok: string[] } | { Err: string } | null }>;
}

/** What the via `id` saw. */
export async function seen(id: string): Promise<Seen> {
  return JSON.parse(await post('/harness/fault/check', { id }, 200));
}

/** In how many files of the data directory of the server each of `marks` is, and how many files it has. */
export async function disk(marks: string[]): Promise<{ files: number; marks: Record<string, number> }> {
  return JSON.parse(await post('/harness/disk', { marks }, 200));
}

/** A value of a native client: a `Uuid` goes as `{ uuid }`, and comes as a string. */
type NativeValue = null | boolean | number | string | { uuid: string };

/**
 * A device of another platform, a native client of the test server, in `manual`: what it holds
 * is what it synced, and it reaches the server without the network of the page.
 */
export class Native {
  readonly name: string;
  readonly clientId: string;

  private constructor(name: string, clientId: string) {
    this.name = name;
    this.clientId = clientId;
  }

  /** The native client `name` of `person`, with `roomId` open. */
  static async open(name: string, person: string, roomId: string): Promise<Native> {
    const opened = JSON.parse(await post('/harness/native/open', { name, person, room_id: roomId }, 200));
    return new Native(name, opened.client_id);
  }

  /** Inserts `row`: `null`, or the error of the client if it fails. It does not wait for a sync. */
  async insert(table: string, row: Record<string, NativeValue>): Promise<string | null> {
    return this.#write('insert', { table, row });
  }

  /** Deletes the row of `key`: `null`, or the error of the client if it fails. */
  async delete(table: string, key: Record<string, NativeValue>): Promise<string | null> {
    return this.#write('delete', { table, key });
  }

  async #write(route: string, fields: object): Promise<string | null> {
    const response = await fetch(`/harness/native/${route}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ name: this.name, ...fields }),
    });
    const text = await response.text();
    if (response.status === 200) return null;
    if (response.status === 409) return JSON.parse(text).error;
    throw new Error(`the native ${this.name}: ${route}: HTTP ${response.status}: ${text}`);
  }

  /** Syncs until its replica reaches `head` (a sync, by default), and the rows of `table`. */
  async scan<T>(table: string, head = 0): Promise<{ head: number; rows: T[] }> {
    return JSON.parse(await post('/harness/native/scan', { name: this.name, table, head }, 200));
  }

  async close(): Promise<void> {
    await post('/harness/native/close', { name: this.name }, 200);
  }
}

/** The value of a `Uuid` for a native client. */
export const uuid = (value: string): { uuid: string } => ({ uuid: value });
