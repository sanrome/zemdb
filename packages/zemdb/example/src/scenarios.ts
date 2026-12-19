// The scenarios of the reference app in the browser (§6 of the plan of Fase 4, as the native
// example runs them, `crates/client/examples/ranking/scenarios.rs`), each in a room of its own of
// the test server: the members of the page are clients of the package, each with a directory of
// its own in the Origin Private File System, and the others, native clients of the test server
// (`backend.ts`). Each fails with what it found otherwise.
import { open, ZemdbError, type OpenOptions, type Room, type ZemdbClient } from 'zemdb';
import {
  createRanking, deleteRanking, join, leave, openRound, roundOf, sorted, standings, standingsOf,
  tally, vote, voteOf, watchVotes, type Standings, type Vote,
} from './app.js';
import { disk, log, Native, network, provision, seen, token, uuid, via, WAIT_MS, type Retention } from './backend.js';

const run = new URLSearchParams(location.search).get('run') ?? 'by-hand';
const roomId = `friends-${run}`;

/** The notes of the rounds, which only the members read. */
const FIRST_NOTES = 'The one who loses pays for dinner';
const SECOND_NOTES = 'Bob owes Carla a beer';
const THIRD_NOTES = 'Dani brings the cards';

/**
 * The key of the notes, which the members share outside the server. The page keeps it across a
 * reload (`reload`), in its session storage: a test of the harness, not how an app keeps a key.
 */
const notesKey = (async (): Promise<CryptoKey> => {
  const usages: KeyUsage[] = ['encrypt', 'decrypt'];
  const saved = sessionStorage.getItem(`key-${run}`);
  if (saved !== null) {
    const raw = Uint8Array.from(atob(saved), (char) => char.charCodeAt(0));
    return crypto.subtle.importKey('raw', raw, 'AES-GCM', false, usages);
  }
  const key = await crypto.subtle.generateKey({ name: 'AES-GCM', length: 256 }, true, usages);
  const raw = new Uint8Array(await crypto.subtle.exportKey('raw', key));
  sessionStorage.setItem(`key-${run}`, btoa(String.fromCharCode(...raw)));
  return key;
})();

export const show = (value: unknown): string =>
  JSON.stringify(value, (_, v) => (typeof v === 'bigint' ? `${v}n` : v));

function expect(condition: unknown, what: string): asserts condition {
  if (!condition) throw new Error(what);
}

/** The error of `promise`, which must fail with a `ZemdbError` of `code` and `details`. */
async function fails(promise: Promise<unknown>, code: string, details: object, what: string): Promise<ZemdbError> {
  const error = await promise.then(() => null, (thrown: unknown) => thrown);
  expect(error instanceof ZemdbError, `${what} gave ${error === null ? 'no error' : String(error)}`);
  expect(error.code === code && show(error.details) === show(details),
    `${what} gave ${error.code} ${show(error.details)}, not ${code} ${show(details)}`);
  return error;
}

const sleep = (ms: number) => new Promise((resolve) => { setTimeout(resolve, ms); });

/**
 * The first value of `check` that is not `undefined` or `false`, within `ms`, looking every 50 ms;
 * a `check` that does not settle counts against `ms` too.
 */
async function until<T>(what: string, check: () => Promise<T | undefined | false> | T | undefined | false, ms = WAIT_MS): Promise<T> {
  const deadline = Date.now() + ms;
  const late = Symbol('late');
  for (;;) {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const expired = new Promise<typeof late>((resolve) => { timer = setTimeout(() => resolve(late), deadline - Date.now()); });
    const value = await Promise.race([Promise.resolve(check()), expired]).finally(() => clearTimeout(timer));
    if (value === late || Date.now() > deadline) throw new Error(`not ${what} within ${ms} ms`);
    if (value !== undefined && value !== false) return value;
    await sleep(50);
  }
}

/** A member of the page: a client of the package, with the room of the friends open and the key of the notes. */
interface Device {
  person: string;
  client: ZemdbClient;
  room: Room;
}

/** The device `who` of `person` in this page, whose heartbeats are 500 ms apart unless `options` say otherwise. */
async function device(person: string, who = person, options: Partial<OpenOptions> = {}): Promise<Device> {
  const client = await open({
    server: location.origin, person, directory: `ranking/${run}/${who}`, token, heartbeatInterval: 500, ...options,
  });
  const room = await client.room(roomId);
  await room.setKey(await notesKey);
  return { person, client, room };
}

/** A native device of `person`, of another platform. */
const native = (person: string, who = person) => Native.open(`${who}-${run}`, person, roomId);

/** The head of the replica of `room`. */
const head = async (room: Room) => Number((await room.status()).headSeq);

/** Joins `ranking` from a native device, once it caught up with `at`. */
async function nativeJoins(member: Native, ranking: string, at: number, name: string): Promise<void> {
  await member.scan('members', at);
  const failed = await member.insert('members', { ranking_id: uuid(ranking), display_name: name });
  expect(failed === null, `${member.name} did not join: ${failed}`);
}

/** Votes from a native device, once it caught up with `at`. */
async function nativeVotes(member: Native, ranking: string, round: string, candidate: string, at = 0): Promise<void> {
  await member.scan('votes', at);
  const failed = await member.insert('votes', { ranking_id: uuid(ranking), round_id: uuid(round), candidate });
  expect(failed === null, `${member.name} did not vote: ${failed}`);
}

/** The standings of `ranking` in the replica of a native device, once it caught up with `at`. */
async function nativeStandings(member: Native, ranking: string, at = 0): Promise<Standings> {
  return tally((await member.scan<Vote>('votes', at)).rows, ranking);
}

/**
 * Waits until the workers bring the replica of each device of the page to `expected`, all within
 * `WAIT_MS`, and the natives sync to it.
 */
async function reach(devices: Device[], natives: Native[], ranking: string, expected: Standings): Promise<void> {
  const deadline = Date.now() + WAIT_MS;
  for (const { person, room } of devices) {
    await until(`${person} reaches ${show(expected)}`, async () => show(await standings(room, ranking)) === show(expected),
      Math.max(0, deadline - Date.now()));
  }
  const { head: at } = await log(roomId);
  for (const member of natives) {
    const got = await nativeStandings(member, ranking, at);
    expect(show(got) === show(expected), `${member.name} has ${show(got)}, not ${show(expected)}`);
  }
}

async function friends(retention: Retention): Promise<void> {
  await provision(`ranking-${run}`, roomId, retention);
}

/** Ana, Bob and Carla in the page, in a ranking with two rounds and six votes. */
async function played(options: Partial<OpenOptions> = {}) {
  const member = (person: string) => device(person, person, options);
  const [ana, bob, carla] = [await member('ana'), await member('bob'), await member('carla')];
  const ranking = await createRanking(ana.room, 'Mus');
  await join(ana.room, ranking, 'Ana');
  for (const [member, name] of [[bob, 'Bob'], [carla, 'Carla']] as const) {
    await member.room.sync();
    await join(member.room, ranking, name);
  }
  await ana.room.sync();
  const first = await openRound(ana.room, ranking, 'Round 1', FIRST_NOTES);
  await vote(ana.room, ranking, first, 'bob');
  await bob.room.sync();
  await vote(bob.room, ranking, first, 'carla');
  await carla.room.sync();
  await vote(carla.room, ranking, first, 'bob');
  const second = await openRound(bob.room, ranking, 'Round 2', SECOND_NOTES);
  for (const [member, candidate] of [[ana, 'carla'], [bob, 'carla'], [carla, 'ana']] as const) {
    await member.room.sync();
    await vote(member.room, ranking, second, candidate);
  }
  const expected: Standings = [['carla', 3], ['bob', 2], ['ana', 1]];
  return { members: [ana, bob, carla], ranking, rounds: [first, second], standings: expected };
}

/**
 * Once every member of `played` acknowledged the head, the server prunes the log; then Dani, new,
 * opens the room behind the log, the server asks a member for a snapshot, and Dani's worker
 * downloads it and catches up from it.
 */
async function welcome(game: Awaited<ReturnType<typeof played>>, options: Partial<OpenOptions> = {}): Promise<Device> {
  for (const { room } of game.members) await room.sync();
  const pruned = await until('the server prunes the log', async () => {
    const bounds = await log(roomId);
    return bounds.tail > 1 && bounds;
  });
  expect(pruned.snapshot === null, `a snapshot at ${pruned.snapshot} before Dani came`);
  const dani = await device('dani', 'dani', options);
  await until('dani catches up', async () => show(await standings(dani.room, game.ranking)) === show(game.standings));
  const { snapshot } = await log(roomId);
  // The snapshot of a member at the head, since nobody wrote meanwhile.
  expect(snapshot === pruned.head, `the snapshot is at ${snapshot}, not at the head ${pruned.head}`);
  return dani;
}

/** Shuts the devices of the page down, and closes the native ones. */
async function shutdown(...devices: Array<Device | Native>): Promise<void> {
  for (const device of devices) {
    await (device instanceof Native ? device.close() : device.client.shutdown());
  }
}

/** Whether `bytes` hold `text`, in UTF-8. */
function holds(bytes: Uint8Array, text: string): boolean {
  const needle = new TextEncoder().encode(text);
  outer: for (let at = 0; at + needle.length <= bytes.length; at += 1) {
    for (let i = 0; i < needle.length; i += 1) {
      if (bytes[at + i] !== needle[i]) continue outer;
    }
    return true;
  }
  return false;
}

/** In how many files of the Origin Private File System each of `marks` is, and how many files it has. */
async function opfs(marks: string[]): Promise<{ files: number; marks: Record<string, number> }> {
  const found: Record<string, number> = Object.fromEntries(marks.map((mark) => [mark, 0]));
  let files = 0;
  const walk = async (dir: FileSystemDirectoryHandle): Promise<void> => {
    // `entries()` is not in the DOM library of TypeScript yet.
    for await (const [, entry] of (dir as unknown as AsyncIterable<[string, FileSystemHandle]>)) {
      if (entry.kind === 'directory') {
        await walk(entry as FileSystemDirectoryHandle);
      } else {
        files += 1;
        const bytes = new Uint8Array(await (await (entry as FileSystemFileHandle).getFile()).arrayBuffer());
        for (const mark of marks) found[mark] += holds(bytes, mark) ? 1 : 0;
      }
    }
  };
  await walk(await navigator.storage.getDirectory());
  return { files, marks: found };
}

export const scenarios: Record<string, () => Promise<object>> = {
  /**
   * Several members vote in two rounds, Ana and Carla in the page and Bob in a native device, and
   * every replica reaches the same standings. Only the members of the page open rounds: a native
   * device has no key for the notes, and a write of a row with an encrypted column needs one.
   */
  async standings() {
    await friends('default');
    const [ana, carla] = [await device('ana'), await device('carla')];
    const bob = await native('bob');
    const ranking = await createRanking(ana.room, 'Mus');
    await join(ana.room, ranking, 'Ana');
    await nativeJoins(bob, ranking, await head(ana.room), 'Bob');
    await carla.room.sync();
    await join(carla.room, ranking, 'Carla');
    await ana.room.sync();
    const first = await openRound(ana.room, ranking, 'Round 1', FIRST_NOTES);
    await vote(ana.room, ranking, first, 'bob');
    await nativeVotes(bob, ranking, first, 'carla', await head(ana.room));
    await carla.room.sync();
    await vote(carla.room, ranking, first, 'bob');
    const second = await openRound(carla.room, ranking, 'Round 2', SECOND_NOTES);
    await nativeVotes(bob, ranking, second, 'carla', await head(carla.room));
    await vote(carla.room, ranking, second, 'ana');
    await ana.room.sync();
    await vote(ana.room, ranking, second, 'carla');
    const expected: Standings = [['carla', 3], ['bob', 2], ['ana', 1]];
    await reach([ana, carla], [bob], ranking, expected);
    const notes = [(await roundOf(ana.room, ranking, first))?.notes, (await roundOf(ana.room, ranking, second))?.notes];
    expect(show(notes) === show([FIRST_NOTES, SECOND_NOTES]), `ana reads the notes ${show(notes)}`);
    await shutdown(ana, carla, bob);
    return { standings: expected };
  },

  /**
   * A second vote in the same round is rejected (`Duplicate`), and so are a vote for someone who
   * is not a member and one of someone who is not a member (`ForeignKey`), and a second round with
   * the title of another (`Unique`), which is of the first in the order of the log.
   */
  async rejections() {
    await friends('default');
    const ana = await device('ana');
    const bob = await native('bob');
    // Carla syncs only when she asks: her replica may lag behind the log.
    const carla = await device('carla', 'carla', { freshness: 'manual' });
    const eve = await device('eve');
    const ranking = await createRanking(ana.room, 'Truco');
    await join(ana.room, ranking, 'Ana');
    await nativeJoins(bob, ranking, await head(ana.room), 'Bob');
    await carla.room.sync();
    await join(carla.room, ranking, 'Carla');
    await ana.room.sync();
    const round = await openRound(ana.room, ranking, 'Round 1', 'At Carla\'s');
    await carla.room.sync();
    await vote(carla.room, ranking, round, 'bob');

    // With the replica in the state of the log, the precheck rejects each, and nothing is sent.
    const before = (await log(roomId)).head;
    const rejected = [
      await fails(vote(carla.room, ranking, round, 'ana'), 'PrecheckFailed', { violation: 'duplicate' }, 'a second vote'),
      await fails(vote(ana.room, ranking, round, 'eve'), 'PrecheckFailed',
        { violation: 'foreignKey', constraint: 'votes_candidate' }, 'a vote for eve'),
      await eve.room.sync().then(() => fails(vote(eve.room, ranking, round, 'bob'), 'PrecheckFailed',
        { violation: 'foreignKey', constraint: 'votes_voter' }, 'a vote of eve')),
      await fails(openRound(carla.room, ranking, 'Round 1', 'Again'), 'PrecheckFailed',
        { violation: 'unique', constraint: 'rounds_title' }, 'a title again'),
    ];
    expect((await log(roomId)).head === before, 'a rejected write reached the server');

    // A title is of the first in the order of the log: Carla's replica has not seen Ana's second
    // round, so hers goes to the server, which sequences it after Ana's, and her replica rejects it.
    await ana.room.sync();
    const anas = await openRound(ana.room, ranking, 'Round 2', 'At Bob\'s');
    const late = await fails(openRound(carla.room, ranking, 'Round 2', 'At Ana\'s'), 'ConstraintViolation',
      { violation: 'unique', constraint: 'rounds_title' }, 'a title of the log before');
    expect((await log(roomId)).head === before + 2, 'the server did not sequence both rounds');
    const hers = await roundOf(carla.room, ranking, anas);
    expect(hers?.opened_by === 'ana' && hers.notes === 'At Bob\'s', `carla has ${show(hers)}`);
    await shutdown(ana, carla, eve, bob);
    return { codes: [...rejected, late].map(({ code, details }) => `${code} ${show(details)}`) };
  },

  /**
   * The same person votes from two devices, the page and a native one, two client ids of the
   * same owner: their replicas converge, and the second vote is rejected (`Duplicate`).
   */
  async devices() {
    await friends('default');
    const laptop = await device('ana', 'laptop', { freshness: 'manual' });
    const phone = await native('ana', 'phone');
    const bob = await native('bob');
    const ids = [laptop.client.clientId, phone.clientId];
    expect(ids[0] !== ids[1] && ids.every((id) => id.startsWith('ana#')), `the client ids are ${show(ids)}`);
    const ranking = await createRanking(laptop.room, 'Paddle');
    await join(laptop.room, ranking, 'Ana');
    await nativeJoins(bob, ranking, await head(laptop.room), 'Bob');
    await laptop.room.sync();
    const round = await openRound(laptop.room, ranking, 'Round 1', 'Court 3');
    // The phone is a member as the laptop is: they are the same person.
    await nativeVotes(phone, ranking, round, 'bob', await head(laptop.room));
    // The laptop votes before catching up with the vote of the phone: the server sequences it
    // after the phone's, and the replica rejects it.
    const second = await fails(vote(laptop.room, ranking, round, 'bob'), 'ConstraintViolation',
      { violation: 'duplicate' }, 'the vote of the laptop');
    const expected: Standings = [['bob', 1]];
    await laptop.room.sync();
    await reach([laptop], [phone, bob], ranking, expected);
    const voted = await voteOf(laptop.room, 'ana', ranking, round);
    expect(voted === 'bob', `the laptop says ana voted ${voted}`);
    await shutdown(laptop, phone, bob);
    return { clientId: laptop.client.clientId, second: second.code };
  },

  /** The members that joined keep the creator from deleting the ranking (`Restrict`); once they left, she deletes it. */
  async restrict() {
    await friends('default');
    const ana = await device('ana');
    const [bob, carla] = [await native('bob'), await native('carla')];
    const ranking = await createRanking(ana.room, 'Chess');
    await nativeJoins(bob, ranking, await head(ana.room), 'Bob');
    await nativeJoins(carla, ranking, await head(ana.room), 'Carla');
    await ana.room.sync();
    const restrict = { violation: 'restrict', constraint: 'members_ranking' };
    await fails(deleteRanking(ana.room, ranking), 'PrecheckFailed', restrict, 'the delete with members');

    // A ranking without members of others, she deletes.
    const alone = await createRanking(ana.room, 'Solitaire');
    await deleteRanking(ana.room, alone);

    // Once one leaves, the other still keeps it; once both left, she deletes it.
    const left = await bob.delete('members', { ranking_id: uuid(ranking), member_id: 'bob' });
    expect(left === null, `bob did not leave: ${left}`);
    await ana.room.sync();
    await fails(deleteRanking(ana.room, ranking), 'PrecheckFailed', restrict, 'the delete with a member');
    await carla.scan('members', (await log(roomId)).head);
    const gone = await carla.delete('members', { ranking_id: uuid(ranking), member_id: 'carla' });
    expect(gone === null, `carla did not leave: ${gone}`);
    await ana.room.sync();
    await deleteRanking(ana.room, ranking);
    // Leaving is also the app's: from the page.
    const own = await createRanking(ana.room, 'Go');
    await join(ana.room, own, 'Ana');
    await leave(ana.room, own, 'ana');
    await deleteRanking(ana.room, own);
    await shutdown(ana, bob, carla);
    return {};
  },

  /** A new member enters a ranking whose history is pruned, and catches up from a snapshot that another member uploads. */
  async snapshot() {
    await friends('short');
    const game = await played();
    const dani = await welcome(game);
    const [first, second] = game.rounds;
    const notes = (await roundOf(dani.room, game.ranking, first))?.notes;
    expect(notes === FIRST_NOTES, `dani reads the notes ${notes}`);
    // Dani joins and votes, as any member.
    await join(dani.room, game.ranking, 'Dani');
    await vote(dani.room, game.ranking, second, 'ana');
    const expected: Standings = [['carla', 3], ['ana', 2], ['bob', 2]];
    await reach([...game.members, dani], [], game.ranking, expected);
    await shutdown(...game.members, dani);
    return { standings: expected };
  },

  /** Without network, the standings still read, and a vote is `Offline`, with nothing sent; once the network is back, the vote goes. */
  async offline() {
    await friends('default');
    const ana = await device('ana');
    const [bob, carla] = [await native('bob'), await native('carla')];
    const ranking = await createRanking(ana.room, 'Pool');
    await join(ana.room, ranking, 'Ana');
    await nativeJoins(bob, ranking, await head(ana.room), 'Bob');
    await nativeJoins(carla, ranking, await head(ana.room), 'Carla');
    await ana.room.sync();
    const round = await openRound(ana.room, ranking, 'Round 1', 'Table 2');
    await nativeVotes(bob, ranking, round, 'carla', await head(ana.room));
    await ana.room.sync();
    const before = await standings(ana.room, ranking);
    expect(show(before) === show([['carla', 1]]), `ana has ${show(before)}`);

    await network(false);
    try {
      await until('ana\'s worker finds no network', async () => (await ana.room.status()).worker?.connected === false);
      // Carla votes meanwhile, which Ana does not see.
      await nativeVotes(carla, ranking, round, 'ana');
      const still = await standings(ana.room, ranking);
      expect(show(still) === show(before), `without network ana has ${show(still)}`);
      const { head: at } = await log(roomId);
      await fails(vote(ana.room, ranking, round, 'bob'), 'Offline', { roomId }, 'a vote without network');
      expect((await log(roomId)).head === at, 'the vote without network reached the server');
    } finally {
      await network(true);
    }
    await until('ana\'s worker reaches the server again', async () => (await ana.room.status()).worker?.connected === true);
    await vote(ana.room, ranking, round, 'bob');
    const expected = sorted([['ana', 1], ['bob', 1], ['carla', 1]]);
    await reach([ana], [bob, carla], ranking, expected);
    await shutdown(ana, bob, carla);
    return { before, standings: expected };
  },

  /** A watch of the standings gives them as the votes arrive, and the last value is what a read gives. */
  async watch() {
    await friends('default');
    // Ana's heartbeats are almost a minute apart, so the votes reach her replica by the events of
    // the stream of her worker, which runs live while she watches.
    const ana = await device('ana', 'ana', { heartbeatInterval: 59000 });
    const others = [await native('bob'), await native('carla'), await native('dani')];
    const ranking = await createRanking(ana.room, 'Darts');
    await join(ana.room, ranking, 'Ana');
    for (const [member, name] of others.map((member, at) => [member, ['Bob', 'Carla', 'Dani'][at]] as const)) {
      await nativeJoins(member, ranking, await head(ana.room), name);
    }
    await ana.room.sync();
    const round = await openRound(ana.room, ranking, 'Round 1', 'Bring your own darts');

    const votes = watchVotes(ana.room);
    const told: string[] = [];
    votes.subscribe(() => {
      const now = standingsOf(votes.getSnapshot(), ranking);
      if (now !== null && show(now) !== told.at(-1)) told.push(show(now));
    });
    await until('the first standings', () => show(standingsOf(votes.getSnapshot(), ranking)) === show([]));
    const status = await ana.room.status();
    expect(status.watches === 1 && status.worker?.effective === 'live', `while watching: ${show(status)}`);
    await until('ana\'s worker opens the event stream', async () => (await ana.room.status()).worker?.streamOpen === true);
    const at = await head(ana.room);
    const steps: Array<[Native, string, Standings]> = [
      [others[0], 'carla', [['carla', 1]]],
      [others[1], 'bob', [['bob', 1], ['carla', 1]]],
      [others[2], 'carla', [['carla', 2], ['bob', 1]]],
    ];
    for (const [member, candidate, expected] of steps) {
      await nativeVotes(member, ranking, round, candidate, at);
      await until(`ana sees ${show(expected)}`, () => show(standingsOf(votes.getSnapshot(), ranking)) === show(expected));
    }
    // Each standings once, in their order: none older after a newer one.
    const each = [[], ...steps.map(([, , expected]) => expected)].map(show);
    expect(show(told) === show(each), `the watch told ${show(told)}`);
    const last = await standings(ana.room, ranking);
    expect(show(last) === show(steps[2][2]), `a read gives ${show(last)}`);
    // Without the watch, the worker goes back to its mode.
    await votes.close();
    const after = await ana.room.status();
    expect(after.watches === 0 && after.worker?.effective === 'periodic', `without the watch: ${show(after)}`);
    await shutdown(ana, ...others);
    return { told };
  },

  /**
   * The notes never travel in the clear: not in a request of the page (a commit, an uploaded
   * snapshot, decoded), not in the data directory of the server and not in the Origin Private File
   * System. The members read them, and the titles, in the clear, are in each.
   */
  async notes() {
    await friends('short');
    const id = `notes-${run}`;
    const notes = [FIRST_NOTES, SECOND_NOTES, THIRD_NOTES];
    const server = await via(id, [...notes, 'Round 1', 'Round 2']);
    const game = await played({ server });
    const [ana, bob] = game.members;
    const read = (await roundOf(bob.room, game.ranking, game.rounds[0]))?.notes;
    expect(read === FIRST_NOTES, `bob reads the notes ${read}`);
    const dani = await welcome(game, { server });
    const second = (await roundOf(dani.room, game.ranking, game.rounds[1]))?.notes;
    expect(second === SECOND_NOTES, `dani reads the notes ${second}`);
    await join(dani.room, game.ranking, 'Dani');
    await openRound(dani.room, game.ranking, 'Round 3', THIRD_NOTES);
    await until('ana reads the third notes', async () => {
      const rounds = await ana.room.table<{ notes: string | null }>('rounds').scan();
      return rounds.some((round) => round.notes === THIRD_NOTES);
    });

    const { requests } = await seen(id);
    const plain = requests.filter(({ marks }) => marks.some((mark) => notes.includes(mark)));
    expect(plain.length === 0, `requests with the notes: ${show(plain)}`);
    expect(requests.some(({ marks }) => marks.includes('Round 1')), 'no request with the title of a round');
    const snapshots = requests.flatMap(({ snapshot }) => (snapshot === null ? [] : [snapshot]));
    const decoded = snapshots.flatMap((snapshot) => ('Ok' in snapshot ? [snapshot.Ok] : []));
    expect(snapshots.length > 0 && decoded.length === snapshots.length, `the snapshots uploaded: ${show(snapshots)}`);
    expect(decoded.every((marks) => marks.includes('Round 1') && marks.includes('Round 2')
      && !marks.some((mark) => notes.includes(mark))), `the snapshots hold ${show(decoded)}`);

    // The title of each round is the control of its notes: in the clear where they would be. On
    // the server, the log of the short room may have been pruned past the first two rounds, and
    // the snapshot of the relay is compressed, so there only the third, the last, is the control;
    // in the page, the replicas of Ana, Bob and Carla wrote each round.
    const marks = [...notes, 'Round 1', 'Round 2', 'Round 3'];
    const onServer = await disk(marks);
    expect(notes.every((mark) => onServer.marks[mark] === 0) && onServer.marks['Round 3'] > 0,
      `the server has ${show(onServer)}`);
    await shutdown(...game.members, dani);
    const inPage = await opfs(marks);
    expect(notes.every((mark) => inPage.marks[mark] === 0)
      && ['Round 1', 'Round 2', 'Round 3'].every((mark) => inPage.marks[mark] > 0),
      `the Origin Private File System has ${show(inPage)}`);
    return { requests: requests.length, server: onServer.files, opfs: inPage.files };
  },

  /**
   * The replica survives a reload of the page: once the page reloads, without network, the client
   * opens the room from its replica, with the standings it had, and a vote is `Offline`; once the
   * network is back, the room catches up and votes.
   */
  async reload() {
    const saved = sessionStorage.getItem(`reload-${run}`);
    if (saved === null) {
      await friends('default');
      const ana = await device('ana');
      const bob = await native('bob');
      const ranking = await createRanking(ana.room, 'Cards');
      await join(ana.room, ranking, 'Ana');
      await nativeJoins(bob, ranking, await head(ana.room), 'Bob');
      await ana.room.sync();
      const round = await openRound(ana.room, ranking, 'Round 1', 'At home');
      await vote(ana.room, ranking, round, 'bob');
      await nativeVotes(bob, ranking, round, 'ana', await head(ana.room));
      const expected: Standings = [['ana', 1], ['bob', 1]];
      await reach([ana], [bob], ranking, expected);
      sessionStorage.setItem(`reload-${run}`, JSON.stringify({ ranking, first: round, expected }));
      // As a person does: the page goes, with the client open.
      location.reload();
      return new Promise<never>(() => {});
    }
    const { ranking, first, expected } = JSON.parse(saved) as { ranking: string; first: string; expected: Standings };
    const bob = await native('bob');
    await network(false);
    let ana: Device;
    try {
      ana = await device('ana');
      const status = await ana.room.status();
      expect(!status.registered, `without network the room is ${show(status)}`);
      const read = await standings(ana.room, ranking);
      expect(show(read) === show(expected), `after the reload ana has ${show(read)}`);
      // The encrypted part of the replica too, with the key that the page keeps.
      const notes = (await roundOf(ana.room, ranking, first))?.notes;
      expect(notes === 'At home', `after the reload ana reads the notes ${notes}`);
      await fails(openRound(ana.room, ranking, 'Round 2', 'Elsewhere'), 'Offline', { roomId }, 'a round without network');
    } finally {
      await network(true);
    }
    await until('ana\'s worker reaches the server again', async () => (await ana.room.status()).registered);
    const round = await openRound(ana.room, ranking, 'Round 2', 'Elsewhere');
    await nativeVotes(bob, ranking, round, 'ana', await head(ana.room));
    await vote(ana.room, ranking, round, 'bob');
    const after: Standings = [['ana', 2], ['bob', 2]];
    await reach([ana], [bob], ranking, after);
    await shutdown(ana, bob);
    return { before: expected, after };
  },

  /**
   * The page goes to another page and comes back from the bfcache (Chromium, by the runner; by
   * hand, from the page of the acceptance of the package, in Safari): the package terminates the
   * Worker as the page goes, and another one restores the room, the key and the watch of the
   * standings, which goes on with the votes that arrive.
   */
  async back() {
    if (sessionStorage.getItem(`back-${run}`) !== null) {
      throw new Error('the page came back without the bfcache');
    }
    await friends('default');
    const ana = await device('ana');
    const bob = await native('bob');
    const ranking = await createRanking(ana.room, 'Dominoes');
    await join(ana.room, ranking, 'Ana');
    await nativeJoins(bob, ranking, await head(ana.room), 'Bob');
    await ana.room.sync();
    const round = await openRound(ana.room, ranking, 'Round 1', 'Double six');
    const votes = watchVotes(ana.room);
    await until('the first standings', () => show(standingsOf(votes.getSnapshot(), ranking)) === show([]));
    sessionStorage.setItem(`back-${run}`, 'went');
    const back = new Promise<void>((resolve) => {
      addEventListener('pageshow', (event) => { if (event.persisted) resolve(); });
    });
    // The runner takes it; by hand (the page of the acceptance), a person.
    console.log('package away');
    document.getElementById('outcome')!.textContent = 'go to another page in this tab and press Back, within 30 s';
    await until('the page back from the bfcache', () => back.then(() => true));
    await nativeVotes(bob, ranking, round, 'ana', await head(ana.room));
    await until('the watch restored sees bob\'s vote', () => show(standingsOf(votes.getSnapshot(), ranking)) === show([['ana', 1]]));
    await vote(ana.room, ranking, round, 'bob');
    const expected: Standings = [['ana', 1], ['bob', 1]];
    await until('the watch sees ana\'s vote', () => show(standingsOf(votes.getSnapshot(), ranking)) === show(expected));
    await reach([ana], [bob], ranking, expected);
    const notes = (await roundOf(ana.room, ranking, round))?.notes;
    expect(notes === 'Double six', `back, ana reads the notes ${notes}`);
    await votes.close();
    await shutdown(ana, bob);
    return { standings: expected };
  },
};
