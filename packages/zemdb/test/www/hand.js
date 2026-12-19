// The cases of the page that a person runs, from the page of the acceptance (`acceptance.html`):
// the runner does not run them.
//
// - `hidden-lead` and `hidden-follow`: the option 1 of Safari (and Firefox), with its real 180 s,
//   in two tabs of one window. The leader, hidden past 180 s, terminates its Worker and lets go of
//   the directory; the follower then leads, which it sees in the Web Locks of the origin, and
//   writes; the leader, shown again, restores its room and its watch with another Worker, follows
//   the new leader, sees what it wrote, and writes, which the follower sees. Chromium has
//   `freeze`, so the package sets no deadline of 180 s there, and the leader does not let go.
// - `prerender`: a page that the page of the acceptance prerenders (with its speculation rules),
//   and that the person then opens: whether it was prerendered, and that the package created the
//   Worker of its client only once the page was shown.
import { open as openClient } from '/dist/index.js';
import { expect, harness, run, settled, show, sleep, token, waiting, within } from './common.js';

// Captured as the module runs: in a prerendered page, before the person opens it.
const prerendering = document.prerendering === true;

// A page hidden past 180 s terminates its Worker; the person is asked for 185 s, with a margin.
const HIDDEN_MS = 180000;
// What a person takes, at most, for each step.
const HAND_MS = 10 * 60 * 1000;

// Tells the person what to do now, under the outcome.
function say(text) {
  let said = document.getElementById('say');
  if (said === null) {
    said = document.createElement('p');
    said.id = 'say';
    said.style.font = 'bold 18px system-ui, sans-serif';
    document.body.append(said);
  }
  said.textContent = text;
}

const SCHEMA = {
  tables: [{
    table_id: 0,
    name: 'notes',
    primary_key: ['id'],
    columns: [
      { name: 'id', data_type: 'Int', nullable: false, encrypted: false },
      { name: 'text', data_type: 'String', nullable: false, encrypted: false },
    ],
    unique: [],
  }],
};

// The room of the pair, which either page may create first; and a client of the page, in the
// directory that the two share, with the Workers that it made.
async function pair() {
  const roomId = `hidden-${run}`;
  const directory = `zemdb-package-tests/${run}/hidden`;
  await harness('/harness/admin/schemas', { schema_id: roomId, schema: SCHEMA }, 201, 409);
  await harness('/harness/admin/rooms', { room_id: roomId, schema_id: roomId, lifecycle: {} }, 201, 409);
  const made = [];
  const worker = () => {
    const created = new Worker('/dist/worker.js', { type: 'module' });
    made.push(created);
    return created;
  };
  const client = await within(openClient({
    server: location.origin, person: 'package-tests', directory, token, share: true, worker,
  }), 'the open');
  const notes = (await within(client.room(roomId), 'the room')).table('notes');
  return { client, notes, made, directory };
}

// The text of the note, once `watch` has `text`.
const has = (watch, text, what) => settled(watch, what, (snapshot) => snapshot.value?.text === text, HAND_MS);

export const hand = {
  async 'hidden-lead'() {
    const { client, notes, made } = await pair();
    await notes.insert({ id: 1, text: 'one' });
    const note = notes.watch({ id: 1 });
    await has(note, 'one', 'the note');
    // How long the page was hidden, each time it is shown.
    let hiddenAt = null;
    let longest = 0;
    let shown = () => {};
    document.addEventListener('visibilitychange', () => {
      if (document.visibilityState === 'hidden') {
        hiddenAt = Date.now();
      } else if (hiddenAt !== null) {
        longest = Math.max(longest, Date.now() - hiddenAt);
        hiddenAt = null;
        shown();
      }
    });
    say('This page leads. Open the page of the follower in another tab of this window, wait until it '
      + 'says it follows, and stay in that tab for more than 3 minutes (185 s); then come back here.');
    // Once shown after it terminated its Worker, which the package replaces as the page is shown
    // (a moment is given for it): also if the person came back between 180 and 185 s.
    await within(new Promise((resolve, reject) => {
      shown = async () => {
        await sleep(1000);
        if (made.length >= 2) resolve();
        else if (longest < HIDDEN_MS) say(`Hidden ${Math.round(longest / 1000)} s, not enough: go to the other tab again for more than 185 s.`);
        else reject(new Error(`the page did not terminate its Worker, hidden ${longest} ms`));
      };
    }), 'the page shown after it terminated its Worker', 3 * HAND_MS);
    say('Back: following the page that leads now.');
    await has(note, 'led', 'the note of the new leader, in the watch restored');
    await notes.update({ id: 1 }, { text: 'back' });
    say('Done: the follower says PASS once it sees what this page wrote.');
    await note.close();
    await client.shutdown();
    return { hiddenSeconds: Math.round(longest / 1000), workers: made.length };
  },

  async 'hidden-follow'() {
    const { client, notes, made, directory } = await pair();
    const lock = await waiting(directory);
    expect(lock !== null, 'this page does not wait for the lock of the directory: open the page of the leader first');
    const note = notes.watch({ id: 1 });
    await has(note, 'one', 'the note of the leader');
    say('This page follows. Stay in this tab: once the other is hidden for 180 s, this page leads.');
    const started = Date.now();
    for (;;) {
      const { held } = await navigator.locks.query();
      const holder = held.find((taken) => taken.name === lock.name);
      if (holder !== undefined && holder.clientId !== lock.clientId) break;
      expect(Date.now() - started < HAND_MS, 'this page did not lead within 10 minutes');
      await sleep(1000);
    }
    const led = Math.round((Date.now() - started) / 1000);
    await notes.update({ id: 1 }, { text: 'led' });
    await has(note, 'led', 'the note written');
    say(`This page leads (after ${led} s) and wrote. Now go back to the tab of the leader.`);
    await has(note, 'back', 'the note that the page of the old leader wrote');
    say('Done.');
    await note.close();
    await client.shutdown();
    return { ledAfterSeconds: led, workers: made.length };
  },

  async prerender() {
    const navigation = performance.getEntriesByType('navigation')[0];
    const roomId = `prerender-${run}`;
    // A prerender that the browser cancelled may have created them, with the same run.
    await harness('/harness/admin/schemas', { schema_id: roomId, schema: SCHEMA }, 201, 409);
    await harness('/harness/admin/rooms', { room_id: roomId, schema_id: roomId, lifecycle: {} }, 201, 409);
    let created = null;
    const worker = () => {
      created = { at: performance.now(), prerendering: document.prerendering === true };
      return new Worker('/dist/worker.js', { type: 'module' });
    };
    const client = await within(openClient({
      server: location.origin, person: 'package-tests', directory: `zemdb-package-tests/${run}/prerender`, token, worker,
    }), 'the open', 2 * HAND_MS);
    const activation = navigation?.activationStart ?? 0;
    expect(created !== null && !created.prerendering && created.at >= activation,
      `the Worker was created at ${created?.at} ms, prerendering ${created?.prerendering}, and the page shown at ${activation} ms`);
    const notes = (await client.room(roomId)).table('notes');
    await notes.insert({ id: 1, text: 'shown' });
    const read = await notes.get({ id: 1 });
    expect(read?.text === 'shown', `the note read back is ${show(read)}`);
    await client.shutdown();
    return { prerendered: prerendering || activation > 0, activationStart: Math.round(activation), workerAt: Math.round(created.at) };
  },
};
