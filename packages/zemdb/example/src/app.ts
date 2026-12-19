// The ranking by votes, the reference app (§6 of the plan of Fase 4), in TypeScript over the
// package: friends share rankings, open rounds in them, and in each round each member votes for
// another, and each vote is a point. Its schema, and what the app does over a room of the
// package, as the native example does (`crates/client/examples/ranking/app.rs`).
import type { Room, Watch, WatchSnapshot } from 'zemdb';

/** The id under which the backend registers [`SCHEMA`]. */
export const SCHEMA_ID = 'ranking';

const column = (name: string, type: 'Uuid' | 'String', nullable = false, encrypted = false) => ({
  name, data_type: type, nullable, encrypted,
});
const restrict = (name: string, columns: string[], references: string) => ({
  name, columns, references, on_delete: 'Restrict',
});

/**
 * The schema of the app, as the Control Plane takes it. The owners are persons, the part of a
 * client id before `#`, so that the devices of a person write the same rows; the SDK fills them.
 * - `rankings(ranking_id, creator, name)`, of its creator.
 * - `members(ranking_id, member_id, display_name)`, of the member: each joins by themselves, a
 *   ranking that exists.
 * - `rounds(ranking_id, round_id, opened_by, title, notes)`, of the member of the ranking who
 *   opens it, with a title unique in the ranking and the notes encrypted.
 * - `votes(voter, ranking_id, round_id, candidate)`, of the voter, immutable: one per member in
 *   a round of the ranking, for a member of the ranking.
 *
 * The foreign keys to `members` share `ranking_id`, so a vote does not mix the round of a ranking
 * with a member of another. Since votes are immutable, a member who voted or got votes cannot
 * leave, a round with votes cannot be deleted, and a ranking with members of others cannot be
 * deleted either (`Restrict`). That nobody votes for themselves is a rule of the app.
 */
export const SCHEMA = {
  version: 1,
  tables: [{
    table_id: 0,
    name: 'rankings',
    primary_key: ['ranking_id'],
    columns: [column('ranking_id', 'Uuid'), column('creator', 'String'), column('name', 'String')],
    unique: [],
    foreign_keys: [],
    owner: { column: 'creator', identity: 'ClientId' },
    immutable: false,
  }, {
    table_id: 1,
    name: 'members',
    primary_key: ['ranking_id', 'member_id'],
    columns: [column('ranking_id', 'Uuid'), column('member_id', 'String'), column('display_name', 'String')],
    unique: [],
    foreign_keys: [restrict('members_ranking', ['ranking_id'], 'rankings')],
    owner: { column: 'member_id', identity: 'ClientId' },
    immutable: false,
  }, {
    table_id: 2,
    name: 'rounds',
    primary_key: ['ranking_id', 'round_id'],
    columns: [
      column('ranking_id', 'Uuid'), column('round_id', 'Uuid'), column('opened_by', 'String'),
      column('title', 'String'), column('notes', 'String', true, true),
    ],
    unique: [{ name: 'rounds_title', columns: ['ranking_id', 'title'] }],
    foreign_keys: [
      restrict('rounds_ranking', ['ranking_id'], 'rankings'),
      restrict('rounds_member', ['ranking_id', 'opened_by'], 'members'),
    ],
    owner: { column: 'opened_by', identity: 'ClientId' },
    immutable: false,
  }, {
    table_id: 3,
    name: 'votes',
    primary_key: ['voter', 'ranking_id', 'round_id'],
    columns: [
      column('voter', 'String'), column('ranking_id', 'Uuid'), column('round_id', 'Uuid'),
      column('candidate', 'String'),
    ],
    unique: [],
    foreign_keys: [
      restrict('votes_round', ['ranking_id', 'round_id'], 'rounds'),
      restrict('votes_voter', ['ranking_id', 'voter'], 'members'),
      restrict('votes_candidate', ['ranking_id', 'candidate'], 'members'),
    ],
    owner: { column: 'voter', identity: 'ClientId' },
    immutable: true,
  }],
};

export interface Ranking { ranking_id: string; creator: string; name: string }
export interface Member { ranking_id: string; member_id: string; display_name: string }
export interface Round { ranking_id: string; round_id: string; opened_by: string; title: string; notes: string | null }
export interface Vote { voter: string; ranking_id: string; round_id: string; candidate: string }

/** Creates a ranking named `name`, of the person of the client, and returns its id. Its creator is not a member until they join it. */
export async function createRanking(room: Room, name: string): Promise<string> {
  const ranking = crypto.randomUUID();
  await room.table<Partial<Ranking>>('rankings').insert({ ranking_id: ranking, name });
  return ranking;
}

/** Deletes `ranking`, of the person of the client. */
export function deleteRanking(room: Room, ranking: string): Promise<void> {
  return room.table<Ranking>('rankings').delete({ ranking_id: ranking });
}

/** Joins `ranking` as `displayName`. The replica has to hold the ranking: a member invited to it catches up first (`room.sync()`). */
export async function join(room: Room, ranking: string, displayName: string): Promise<void> {
  await room.table<Partial<Member>>('members').insert({ ranking_id: ranking, display_name: displayName });
}

/** Leaves `ranking`, as `person`. */
export function leave(room: Room, ranking: string, person: string): Promise<void> {
  return room.table<Member>('members').delete({ ranking_id: ranking, member_id: person });
}

/** Opens a round of `ranking` titled `title`, with `notes` that only the members read, and returns its id. */
export async function openRound(room: Room, ranking: string, title: string, notes: string): Promise<string> {
  const round = crypto.randomUUID();
  await room.table<Partial<Round>>('rounds').insert({ ranking_id: ranking, round_id: round, title, notes });
  return round;
}

/** `round` of `ranking`, in the replica, with its notes decrypted, or `null`. */
export function roundOf(room: Room, ranking: string, round: string): Promise<Round | null> {
  return room.table<Round>('rounds').get({ ranking_id: ranking, round_id: round });
}

/** Votes for `candidate` in `round` of `ranking`. */
export async function vote(room: Room, ranking: string, round: string, candidate: string): Promise<void> {
  await room.table<Partial<Vote>>('votes').insert({ ranking_id: ranking, round_id: round, candidate });
}

/** Whom `voter` voted for in `round` of `ranking`, in the replica. */
export async function voteOf(room: Room, voter: string, ranking: string, round: string): Promise<string | null> {
  const found = await room.table<Vote>('votes').get({ voter, ranking_id: ranking, round_id: round });
  return found?.candidate ?? null;
}

/** The points of each member that got votes in a ranking, one per vote, from the most, and in the order of their names on a tie. */
export type Standings = Array<[string, number]>;

/** The votes of the room, with the columns that the standings count. */
const VOTES = { columns: ['ranking_id', 'candidate'] };

/** The standings of `ranking`, which the replica counts from the votes of every round. */
export async function standings(room: Room, ranking: string): Promise<Standings> {
  return tally(await room.table<Vote>('votes').scan(VOTES), ranking);
}

/**
 * A watch of the votes of the room, of which `standingsOf` counts the standings of `ranking`: in
 * React, `useSyncExternalStore(watch.subscribe, watch.getSnapshot)`, and the standings of its value.
 */
export function watchVotes(room: Room): Watch<readonly Readonly<Vote>[]> {
  return room.table<Vote>('votes').watchScan(VOTES);
}

/** The standings of `ranking` in a snapshot of `watchVotes`, or `null` while it has no value. */
export function standingsOf(snapshot: WatchSnapshot<readonly Readonly<Vote>[]>, ranking: string): Standings | null {
  return 'value' in snapshot && snapshot.value !== undefined ? tally(snapshot.value, ranking) : null;
}

/** The standings of the votes of `votes` in `ranking`. */
export function tally(votes: readonly Pick<Vote, 'ranking_id' | 'candidate'>[], ranking: string): Standings {
  const points = new Map<string, number>();
  for (const { ranking_id: of, candidate } of votes) {
    if (of === ranking) points.set(candidate, (points.get(candidate) ?? 0) + 1);
  }
  return sorted([...points]);
}

/** `points`, in the order of the standings. */
export function sorted(points: Standings): Standings {
  return [...points].sort(([a, aPoints], [b, bPoints]) => bPoints - aPoints || (a < b ? -1 : a > b ? 1 : 0));
}
