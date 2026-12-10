// The page of the harness (README.md): runs the suites that the URL names (`?suites=a,b`; the
// defaults of suites.js without it), with the run id of the URL (`?run=`) or a new one. It keeps
// its progress in sessionStorage across its reloads, and leaves the result in the page: in the
// list of steps, in `data-status` of the body (`pass` or `fail`) and in `window.harnessResult`,
// which the runner reads. A run stops at its first failing step. Once an `away` action ran, the
// result says how the page came back each time (`back`): from the bfcache, or loaded again.
import { defaults, suites } from './suites.js';

const STORAGE_KEY = 'zemdb-harness';
// The ids of the `away` actions in which the page terminated its Worker on its `pagehide` event,
// which its result says (`terminated`), across its reloads.
const TERMINATED_KEY = 'zemdb-harness-terminated';
// The longest a step may take; the runner has its own limit for the whole run.
const STEP_TIMEOUT_MS = 60_000;
const PEER_OPEN_TIMEOUT_MS = 10_000;
// This load of the page, the name of its Workers: a step tells by it in which page it runs.
const PAGE = `first page ${crypto.randomUUID()}`;

let worker = null;
// Set by an `away` action: the page terminates its Worker on its `pagehide` event, and with it
// the Workers of the SDK that the Worker started, as a page of the SDK terminates the Worker of
// the SDK.
let terminatesOnPagehide = false;
// The id of the `away` action in progress.
let leaving = null;
let peer = null;
let peerReady = null;
let nextId = 1;
const pending = new Map();

window.harnessProgress = { current: null };

window.addEventListener('message', (event) => {
  if (event.origin !== location.origin || peer === null || event.source !== peer) {
    return;
  }
  if (event.data.ready) {
    peerReady?.();
  } else {
    settle(event.data, peer);
  }
});

window.addEventListener('pagehide', () => {
  if (terminatesOnPagehide) {
    worker?.terminate();
    worker = null;
  }
});

// Once the listener before it ran: whether the page went away without its Worker. The runner runs
// a pair again, after Chromium did not keep the page in the bfcache only for a lock, only if the
// page terminated its Worker on its `pagehide`.
window.addEventListener('pagehide', () => {
  if (leaving !== null && worker === null) {
    sessionStorage.setItem(TERMINATED_KEY, JSON.stringify([...terminated(), leaving]));
  }
});

main().catch((error) => finish(load() ?? fresh(), `the harness failed: ${describe(error)}`));

async function main() {
  let state = load();
  if (state === null || state.url !== location.href) {
    state = fresh();
  } else if (state.away) {
    // The page went away in an `away` action and was loaded again: not from the bfcache.
    state.away = false;
    state.back.push('loaded');
    save(state);
  }
  const unknown = state.suites.filter((name) => !(name in suites));
  if (unknown.length > 0) {
    return finish(state, `there are no suites ${unknown.join(', ')}`);
  }
  render(state);
  while (state.suite < state.suites.length) {
    const name = state.suites[state.suite];
    const actions = suites[name];
    if (state.action >= actions.length) {
      state.suite += 1;
      state.action = 0;
      continue;
    }
    const action = actions[state.action];
    // A reload goes on with the next action.
    state.action += 1;
    save(state);
    if (action.reload) {
      location.reload();
      return;
    } else if (action.terminate) {
      worker?.terminate();
      worker = null;
    } else if (action.closePeer) {
      peer?.close();
      peer = null;
    } else if (action.reloadPeer) {
      await reloadPeer();
    } else if (action.away) {
      await away(state, name);
    } else {
      const step = action.run ?? action.peer;
      const label = `${name}/${step}`;
      window.harnessProgress.current = label;
      render(state, label);
      const started = performance.now();
      let error = null;
      try {
        const target = action.run ? ensureWorker() : await ensurePeer();
        await call(target, step, state.run);
      } catch (failure) {
        error = describe(failure);
      }
      const ms = Math.round(performance.now() - started);
      state.results.push({ step: label, page: action.run ? 'first' : 'second', ok: error === null, error, ms });
      save(state);
      if (error !== null) {
        break;
      }
    }
  }
  finish(state);
}

function fresh() {
  const params = new URLSearchParams(location.search);
  const names = params.get('suites')?.split(',').filter(Boolean) ?? defaults;
  return {
    url: location.href,
    run: params.get('run') ?? randomId(),
    suites: names,
    suite: 0,
    action: 0,
    results: [],
    away: false,
    back: [],
  };
}

// The page goes to another page and comes back: the runner takes it there and back once the page
// says `harness away` and an id on its console, or a person does it by hand. Back from the
// bfcache, the page goes on here, without the Worker that it terminated on `pagehide`; loaded
// again, `main` goes on with the next action.
async function away(state, name) {
  terminatesOnPagehide = true;
  state.away = true;
  save(state);
  const back = new Promise((resolve) => {
    window.addEventListener('pageshow', (event) => event.persisted && resolve());
  });
  render(state, `${name}: go to another page, and come back`);
  // With an id of its own: Chromium gives the console of a page again once it comes back from the
  // bfcache, and the runner goes away once for each id.
  leaving = crypto.randomUUID();
  console.log(`harness away ${leaving}`);
  await back;
  leaving = null;
  terminatesOnPagehide = false;
  state.away = false;
  state.back.push('bfcache');
  save(state);
}

function randomId() {
  const bytes = crypto.getRandomValues(new Uint8Array(8));
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');
}

function terminated() {
  try {
    return JSON.parse(sessionStorage.getItem(TERMINATED_KEY)) ?? [];
  } catch {
    return [];
  }
}

function load() {
  try {
    return JSON.parse(sessionStorage.getItem(STORAGE_KEY));
  } catch {
    return null;
  }
}

function save(state) {
  sessionStorage.setItem(STORAGE_KEY, JSON.stringify(state));
}

function ensureWorker() {
  if (worker !== null) {
    return worker;
  }
  worker = new Worker('worker.js', { type: 'module', name: PAGE });
  worker.onmessage = ({ data }) => settle(data, worker);
  // An error that no step caught (a failed allocation, say): the page terminates the Worker,
  // and its steps in flight fail.
  worker.onerror = (event) => {
    worker?.terminate();
    worker = null;
    for (const [id, call] of pending) {
      settle({ id, ok: false, error: `the Worker failed: ${event.message}` }, call.target);
    }
  };
  return worker;
}

async function ensurePeer() {
  if (peer !== null && !peer.closed) {
    return peer;
  }
  const ready = new Promise((resolve, reject) => {
    peerReady = resolve;
    setTimeout(
      () => reject(new Error('the second page did not open: does the browser block pop-ups?')),
      PEER_OPEN_TIMEOUT_MS,
    );
  });
  peer = window.open('peer.html', 'zemdb-harness-peer');
  if (peer === null) {
    throw new Error('the browser blocked the second page, a pop-up');
  }
  await ready;
  return peer;
}

// Reloads the second page, and waits until it is ready again.
async function reloadPeer() {
  if (peer === null || peer.closed) {
    throw new Error('there is no second page to reload');
  }
  const ready = new Promise((resolve, reject) => {
    peerReady = resolve;
    setTimeout(() => reject(new Error('the second page did not load again')), PEER_OPEN_TIMEOUT_MS);
  });
  peer.location.reload();
  await ready;
}

function call(target, step, run) {
  return new Promise((resolve, reject) => {
    const id = nextId;
    nextId += 1;
    pending.set(id, { target, resolve, reject });
    if (target === peer) {
      target.postMessage({ id, step, run }, location.origin);
    } else {
      target.postMessage({ id, step, run });
    }
    setTimeout(
      () => settle({ id, ok: false, error: `timed out after ${STEP_TIMEOUT_MS / 1000} s` }, target),
      STEP_TIMEOUT_MS,
    );
  });
}

// The answer `id`, from `source`: the Worker of the page, or the second page. A step of the
// second page answered by the Worker of this one, or the other way around, fails.
function settle({ id, ok, error }, source) {
  const call = pending.get(id);
  if (call === undefined) {
    return;
  }
  pending.delete(id);
  if (source !== call.target) {
    call.reject(new Error('the step was answered by another page than the one that ran it'));
  } else if (ok) {
    call.resolve();
  } else {
    call.reject(new Error(error));
  }
}

function finish(state, harnessError = null) {
  sessionStorage.removeItem(STORAGE_KEY);
  worker?.terminate();
  peer?.close();
  const failed = state.results.find((result) => !result.ok)
    ?? (harnessError === null ? null : { step: 'harness', error: harnessError });
  const result = {
    status: failed === null ? 'pass' : 'fail',
    run: state.run,
    suites: state.suites,
    results: state.results,
    back: state.back ?? [],
    terminated: terminated(),
    failed,
  };
  sessionStorage.removeItem(TERMINATED_KEY);
  window.harnessResult = result;
  document.body.dataset.status = result.status;
  render(state, null, result);
}

function render(state, current = null, result = null) {
  const list = document.getElementById('steps');
  list.replaceChildren(
    ...state.results.map((step) => {
      const item = document.createElement('li');
      item.className = step.ok ? 'ok' : 'fail';
      const where = step.page === 'second' ? ', in the second page' : '';
      item.textContent = `${step.ok ? 'ok' : 'FAIL'} ${step.step} (${step.ms} ms${where})`
        + (step.ok ? '' : `: ${step.error}`);
      return item;
    }),
  );
  const status = document.getElementById('status');
  if (result === null) {
    status.textContent = `Running ${state.suites.join(', ')}${current === null ? '' : `: ${current}`}…`;
  } else if (result.status === 'pass') {
    status.className = 'ok';
    const back = result.back.length === 0 ? '' : ` It came back: ${result.back.join(', ')}.`;
    status.textContent = `PASS: ${state.results.length} steps of ${state.suites.join(', ')} (run ${state.run}).${back}`;
  } else {
    status.className = 'fail';
    status.textContent = `FAIL at ${result.failed.step}: ${result.failed.error}`;
  }
}

function describe(error) {
  return error instanceof Error ? error.message : String(error);
}
