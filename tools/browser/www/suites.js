// The suites of the harness (README.md). Each suite is a list of actions, which the page runs
// in order:
//   { run: 'step' }      runs a step, an export of the steps crate, in the Worker of the page;
//   { reload: true }     reloads the page, which goes on with the next action;
//   { peer: 'step' }     runs a step in the Worker of a second page of the same context, which
//                        the page opens the first time;
//   { terminate: true }  terminates the Worker of the page (the next `run` starts another one);
//   { closePeer: true }  closes the second page;
//   { reloadPeer: true } reloads the second page, and waits until it is ready again;
//   { away: true }       the page terminates its Worker on its `pagehide` event, as a page of
//                        the SDK does, and goes to another page and comes back: the runner takes
//                        it (or a person, by hand); back from the bfcache it starts another Worker
//                        for the next `run`, and loaded again it goes on as after a reload.
// A suite does not reload while its second page is open: the page would lose it.
export const suites = {
  reload: [{ run: 'reload_write' }, { reload: true }, { run: 'reload_read' }],
  tabs: [
    { run: 'tabs_hold' },
    { peer: 'tabs_taken' },
    { terminate: true },
    { peer: 'tabs_free' },
    { closePeer: true },
  ],
  server: [{ run: 'server_register' }, { run: 'server_offline' }],
  // The directory of the file layer of the storage over the OPFS, on the real layer.
  files: [
    { run: 'files_write' },
    { reload: true },
    { run: 'files_after_reload' },
    { run: 'files_taken' },
    { run: 'files_refused' },
    { run: 'files_dropped' },
    { run: 'files_errors' },
  ],
  // The files of the file layer of the storage over the OPFS, on the real layer: the openings,
  // the I/O, the rename of an open file, a file taken (also by the Worker of the second page) and
  // operations dropped by their callers.
  handles: [
    { run: 'handles_write' },
    { run: 'handles_rename' },
    { reload: true },
    { run: 'handles_after_reload' },
    { run: 'handles_generations' },
    { run: 'handles_hold' },
    { peer: 'handles_taken' },
    { run: 'handles_release' },
    { peer: 'handles_free' },
    { closePeer: true },
    { run: 'handles_dropped' },
  ],
  // The disk engine of the storage on the file layer over the OPFS, the real engine on the real
  // layer: a room open across a reload, with its automatic compactions; the Worker terminated with
  // a loop of batches, of compactions, of snapshot installations and of deletions in flight, and
  // the room that reopens at a prefix of its log; snapshots of the native engine and of its own,
  // across a reload; a second page that opens a room that the first one has open; and operations
  // dropped by their callers.
  engine: [
    { run: 'engine_write' },
    { reload: true },
    { run: 'engine_after_reload' },
    { run: 'engine_batches_in_flight' },
    { terminate: true },
    { run: 'engine_batches_cut' },
    { run: 'engine_compactions_in_flight' },
    { terminate: true },
    { run: 'engine_compactions_cut' },
    { run: 'engine_snapshots_in_flight' },
    { terminate: true },
    { run: 'engine_snapshots_cut' },
    { run: 'engine_deletes_in_flight' },
    { terminate: true },
    { run: 'engine_deletes_cut' },
    { run: 'engine_snapshots' },
    { reload: true },
    { run: 'engine_snapshots_after_reload' },
    { run: 'engine_hold' },
    { peer: 'engine_locked' },
    { run: 'engine_release' },
    { peer: 'engine_free' },
    { closePeer: true },
    { run: 'engine_dropped' },
  ],
  // The client of the SDK in wasm32, on the engine and the metadata of the OPFS, with a transport
  // of the steps that answers with frames: a room that registers, syncs and writes, a write
  // dropped by its caller and a `watch`, and after the reload the room that opens without network;
  // the timers of the browser (the heartbeats, the deadline of a write and their backoffs, and the
  // worker stopped); and the metadata saved again after the reload and after a save that failed.
  client: [
    { run: 'client_open' },
    { run: 'client_dropped_write' },
    { run: 'client_watch' },
    { reload: true },
    { run: 'client_after_reload' },
    { run: 'client_heartbeats' },
    { run: 'client_write_deadline' },
    { run: 'client_stop' },
    { run: 'client_metadata_save' },
    { reload: true },
    { run: 'client_metadata_after_reload' },
  ],
  // The transport of the browser over `fetch`, against the real router through the vias of the
  // test server, which record each request and inject the faults of a step: the event stream that
  // opens at once, with the comment of the server; each message at its endpoint with its token;
  // a `fetch` by hand, whose abort closes its connection; the timeouts; dropped requests, aborted;
  // the event stream block by block, and its refusals; rooms that go in and out of `Live` over the
  // limit of the streams; the permits of the syncs and of the uploads of the workers; then, behind
  // the steps that let requests go, so that a connection one of them left taken would show there,
  // the limit of a response, the limit of the streams and the permit of the downloads; and the
  // acceptance with the real server, across a reload: offline, and caught up once the network is
  // back, in `Live`.
  fetch: [
    { run: 'fetch_open' },
    { run: 'fetch_messages' },
    { run: 'fetch_abort_by_hand' },
    { run: 'fetch_timeouts' },
    { run: 'fetch_dropped' },
    { run: 'fetch_stream' },
    { run: 'fetch_refusals' },
    { run: 'fetch_streams_swapped' },
    { run: 'fetch_permits_syncs' },
    { run: 'fetch_permits_uploads' },
    { run: 'fetch_limits' },
    { run: 'fetch_streams' },
    { run: 'fetch_permits_transfers' },
    { run: 'fetch_accept' },
    { reload: true },
    { run: 'fetch_accept_after_reload' },
  ],
  // One tab at a time opens a directory of the client, with the lock of its directory, over the
  // engine and the metadata of the OPFS: a second page that does not wait gets `InUse` and
  // touches no file, and another directory opens meanwhile; one that waits opens once the first
  // page shuts down, and once its Worker is terminated with many handles open, in the middle of a
  // compaction and of a save of the metadata; files held without the lock longer than the wait
  // give `InUse`, counted from the lock, which the store then releases, and a room its own
  // error, and held for a moment after the lock, each wait ends; the deletion and the openings of
  // a room try a file held for a moment again; and the page that reloads opens it again. A
  // step `_start` of the second page starts an opening that waits in its Worker, and a step
  // `_end` waits for it, after what the first page does in between.
  lock: [
    { run: 'lock_hold' },
    { peer: 'lock_in_use' },
    { peer: 'lock_wait_start' },
    { run: 'lock_shutdown' },
    { peer: 'lock_wait_end' },
    { run: 'lock_many' },
    { peer: 'lock_many_start' },
    { terminate: true },
    { peer: 'lock_many_end' },
    { run: 'lock_compaction' },
    { peer: 'lock_compaction_start' },
    { terminate: true },
    { peer: 'lock_compaction_end' },
    { run: 'lock_save' },
    { peer: 'lock_save_start' },
    { terminate: true },
    { peer: 'lock_save_end' },
    { run: 'lock_raw_hold' },
    { peer: 'lock_deadline_start' },
    { run: 'lock_raw_release_lock' },
    { peer: 'lock_deadline_end' },
    { run: 'lock_raw_swap' },
    { peer: 'lock_room_deadline' },
    { run: 'lock_raw_free' },
    { run: 'lock_room_retries' },
    { run: 'lock_slow_hold' },
    { peer: 'lock_slow_start' },
    { run: 'lock_slow_release' },
    { peer: 'lock_slow_end' },
    { closePeer: true },
    { run: 'lock_reload_hold' },
    { reload: true },
    { run: 'lock_after_reload' },
  ],
  // The `CryptoEngine` of the client in the browser, over WebCrypto, with keys of the Worker that
  // are not extractable, under the facade over the engine and the metadata of the OPFS and the
  // real router: each type of value, `NULL` too, written and read back, also by another client
  // and through a `watch`; ciphertexts of another cell, room, key or version; a nonce of its own
  // for each encryption; a room without a key, and the keys that are refused; the snapshot that
  // the client uploads; and a ciphertext made outside the engine. The vias of its steps see that
  // no request, nor an uploaded snapshot, carries a plaintext.
  crypto: [
    { run: 'crypto_round_trip' },
    { run: 'crypto_foreign' },
    { run: 'crypto_nonce' },
    { run: 'crypto_no_key' },
    { run: 'crypto_upload' },
    { run: 'crypto_fixed' },
  ],
  // The entry point of the Worker of the SDK, through the boundary of a page: the Worker of the
  // page starts Workers of the SDK (www/sdk-worker.js), nested in its own, talks to them only by
  // `postMessage` with the binary codec, and terminates one on its `error` event. Each command,
  // several in flight, also before the module of the Worker is ready; what does not decode; a
  // `watch`, one value at a time; the key of a room next to its command; the token of the page; a
  // panic, which closes the Worker, and an allocation that fails, which the page terminates, while
  // another Worker follows it; and a shutdown of a follower, and of an open that waits for a
  // directory that no tab serves.
  worker: [
    { run: 'worker_commands' },
    { run: 'worker_undecodable' },
    { run: 'worker_watch' },
    { run: 'worker_key' },
    { run: 'worker_token' },
    { run: 'worker_panic' },
    { run: 'worker_alloc' },
    { run: 'worker_shutdown_waiting' },
  ],
  // The tabs of a directory, each a Worker of the SDK that the page starts as in `worker`: the
  // first holds the directory and serves the others, which follow it through the channels and the
  // locks of the browser. A tab that finds the leader, and reads, writes and watches through it
  // without touching the OPFS; the server of a leader and of its followers, written in other
  // ways; three tabs, each with what is its own, and a write of a follower that the leader
  // retries; followers of another person, server or version of the protocol; a follower that
  // shuts down, or terminates, with a write in flight; a key behind a write that waits for a
  // leader; a key of a follower that encrypts in the leader; and a `watch` of a follower whose key
  // the leader gives and removes. And the handover, once the leader goes away: the next tab leads,
  // and the others go on; a write in flight with it, and one with a busy leader; a key behind a
  // write during a handover, and a `watch` of an encrypted row; an open of the next tab that fails;
  // and the page of the leader, in the second page, which reloads, and then closes.
  leader: [
    { run: 'leader_follow' },
    { run: 'leader_server' },
    { run: 'leader_three' },
    { run: 'leader_incompatible' },
    { run: 'leader_close' },
    { run: 'leader_key_behind' },
    { run: 'leader_clear' },
    { run: 'leader_watch_decryption' },
    { run: 'leader_handover' },
    { run: 'leader_handover_write' },
    { run: 'leader_handover_key' },
    { run: 'leader_open_fails' },
    { peer: 'leader_page_lead' },
    { run: 'leader_page_follow' },
    { reloadPeer: true },
    { peer: 'leader_page_reloaded' },
    { run: 'leader_page_led' },
    { closePeer: true },
    { run: 'leader_page_closed' },
  ],
  // The acceptance, through the entry point of the Worker of the SDK as in `worker`, against the
  // test server, with a native client of the server as the other client of each room: a replica
  // across a reload, which opens without network from its metadata and then catches up; a Worker
  // terminated in the middle of a batch, whose room opens again at a prefix of the log; and two
  // tabs in two pages, the second through the leader in the second page, which closes: the first
  // in the queue leads, with what the leader applied; and an encrypted column, in the clear only
  // for the tab that asked, never in a request, a file of the server or one of the replica.
  accept: [
    { run: 'accept_write' },
    { reload: true },
    { run: 'accept_offline' },
    { run: 'accept_cut' },
    { peer: 'accept_lead' },
    { run: 'accept_follow' },
    { closePeer: true },
    { run: 'accept_led' },
  ],
  // Only the runner runs these: `isolation` in another context of the browser, with the run id
  // of a run of `reload`; `rooms`, the time of opening tens of rooms, in another context too, so
  // that its steps have the time of a page of their own; `quota` in Chromium, in another context
  // whose quota it makes small (a room of the client, the quota filled, and after the reload the
  // room that does not open and its discard, which frees room; then a write over the quota);
  // `frozen` in Chromium, in another context, whose runner freezes the second page through CDP
  // when a step asks (the leader of a directory in the second page, frozen: a write of a follower
  // waits, and runs once the page is active again; and frozen once the page terminates its Worker
  // on its `freeze` event: the follower takes over); the other three in its self-check, which
  // checks that a step that fails, in either page, or that panics, fails the run with its name and
  // its error.
  isolation: [{ run: 'reload_isolated' }],
  // Only the runner runs these, each in two pages at once, with the same run id: `converge` in two
  // contexts, each with its own storage (two browsers and a native client write in one room, and
  // converge); `pagehide_lead` and `pagehide_follow` in two pages of one context (the page of the
  // leader terminates its Worker on its `pagehide` event and goes away: the follower in the other
  // page leads, with what the leader applied, and the page that came back starts another Worker,
  // which follows it). By hand: acceptance.html.
  converge: [{ run: 'converge_meet' }, { run: 'converge' }],
  pagehide_lead: [{ run: 'pagehide_lead' }, { away: true }, { run: 'pagehide_back' }],
  pagehide_follow: [{ run: 'pagehide_follow' }, { run: 'pagehide_led' }],
  rooms: [{ run: 'engine_rooms_10' }, { run: 'engine_rooms_30' }, { run: 'engine_rooms_60' }],
  quota: [
    { run: 'client_quota' },
    { reload: true },
    { run: 'client_quota_full' },
    { run: 'handles_quota' },
  ],
  frozen: [
    { peer: 'frozen_lead' },
    { run: 'frozen_waits' },
    { peer: 'frozen_terminates' },
    { run: 'frozen_handover' },
    { closePeer: true },
  ],
  // Spike: the suite of `fetch` without `fetch_dropped`, which hangs in the WebKit of Playwright.
  fetch_nodropped: [
    { run: 'fetch_open' },
    { run: 'fetch_messages' },
    { run: 'fetch_abort_by_hand' },
    { run: 'fetch_timeouts' },
    { run: 'fetch_stream' },
    { run: 'fetch_refusals' },
    { run: 'fetch_streams_swapped' },
    { run: 'fetch_permits_syncs' },
    { run: 'fetch_permits_uploads' },
    { run: 'fetch_limits' },
    { run: 'fetch_streams' },
    { run: 'fetch_permits_transfers' },
    { run: 'fetch_accept' },
    { reload: true },
    { run: 'fetch_accept_after_reload' },
  ],
  // Spike: three steps of `fetch`, each in a suite of its own.
  u_by_hand: [{ run: 'fetch_abort_by_hand' }],
  u_limits: [{ run: 'fetch_limits' }],
  u_swapped: [{ run: 'fetch_streams_swapped' }],
  fails: [{ run: 'fails_on_purpose' }],
  fails_in_peer: [{ peer: 'fails_on_purpose' }],
  panics: [{ run: 'panics_on_purpose' }],
};

// The suites of a page whose URL names none.
export const defaults = [
  'reload', 'tabs', 'server', 'files', 'handles', 'engine', 'client', 'fetch', 'lock', 'crypto',
  'worker', 'leader', 'accept',
];
