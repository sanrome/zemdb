// The cases of the restoration of a client across its Workers, with two clients of the page or
// many Workers in a row.
//
// - `released`: two clients of this page share the directory (the first leads, the second
//   follows), and both open a room, which the second discards. The first gets `RoomClosed`, and
//   its watch ends. The page goes away and comes back (`freeze` and `resume`): both restore, each
//   in another Worker, and the first does not open the room again, which still reads `RoomClosed`.
// - `rounds`: `freeze` and `resume` back to back, many times, without `share`: each new Worker
//   opens the directory right after the page terminated the one before, whose lock the browser
//   lets go of asynchronously, and a read after each finds no `InUse`.
import { open as openClient, ZemdbError } from '/dist/index.js';
import { expect, harness, params, run, settled, token, within } from './common.js';

const column = (name, type) => ({ name, data_type: type, nullable: false, encrypted: false });
const SCHEMA = {
  tables: [{
    table_id: 0,
    name: 'notes',
    primary_key: ['id'],
    columns: [column('id', 'Int'), column('text', 'String')],
    unique: [],
  }],
};

// A room of its own for the case `name`, and the options of its clients.
async function prepared(name) {
  const roomId = `${name}-${run}`;
  await harness('/harness/admin/schemas', { schema_id: roomId, schema: SCHEMA }, 201);
  await harness('/harness/admin/rooms', { room_id: roomId, schema_id: roomId, lifecycle: {} }, 201);
  const options = { server: location.origin, person: 'package-tests', directory: `zemdb-package-tests/${run}`, token };
  return { roomId, options };
}

// The code of what `promise` gives: `ok`, or that of its error.
const code = (promise) => promise.then(() => 'ok', (error) => (error instanceof ZemdbError ? error.code : String(error)));

// The page goes away and comes back.
function away() {
  document.dispatchEvent(new Event('freeze'));
  document.dispatchEvent(new Event('resume'));
}

export const restored = {
  async released() {
    const { roomId, options } = await prepared('released');
    const first = await openClient({ ...options, share: true });
    const second = await openClient({ ...options, share: true });
    const notes = (await first.room(roomId)).table('notes');
    await notes.insert({ id: 1, text: 'one' });
    const watch = notes.watch({ id: 1 });
    await settled(watch, 'the watch of the first');
    await (await second.room(roomId)).discard();
    await settled(watch, 'the end of the watch of the first', (snapshot) => snapshot.status === 'ended');
    const before = await code(notes.get({ id: 1 }));
    expect(before === 'RoomClosed', `the first, released, read with ${before}`);
    away();
    // A read waits for the restoration, and goes after it.
    const after = await within(code(notes.get({ id: 1 })), 'a read of the first after the restoration');
    await second.shutdown();
    await first.shutdown();
    expect(after === 'RoomClosed', `the room that the discard of the other client released read with ${after} once restored: the restoration opened it again`);
    return { before, after };
  },

  async rounds() {
    const { roomId, options } = await prepared('rounds');
    let workers = 0;
    const create = () => {
      workers += 1;
      return new Worker('/dist/worker.js', { type: 'module' });
    };
    const client = await openClient({ ...options, worker: create });
    let terminated = false;
    client.onTerminated(() => {
      terminated = true;
    });
    const notes = (await client.room(roomId)).table('notes');
    await notes.insert({ id: 1, text: 'one' });
    const rounds = Number(params.get('rounds') ?? 20);
    for (let round = 0; round < rounds; round += 1) {
      away();
      const read = await within(code(notes.get({ id: 1 })), `the read of round ${round}`);
      expect(read === 'ok', `round ${round}: a read after freeze and resume gave ${read} (terminated: ${terminated})`);
    }
    await client.shutdown();
    expect(workers === rounds + 1, `${workers} Workers for ${rounds} rounds`);
    return { workers };
  },
};
