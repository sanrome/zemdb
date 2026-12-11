// Paso S2 of Fase 4.5 (never merged): a copy of tools/browser/run.mjs (at 1d893ec) with two
// options more, to measure whether the Firefox of Playwright comes back from the bfcache with
// some preferences: --ff-prefs <json> (its firefoxUserPrefs) and --back goBack|script (how the
// runner brings the page back from away.html: `page.goBack` as run.mjs, or `history.back()` in
// the page, without waiting for a navigation that Playwright may not see). Run it from
// tools/browser. The pages go through the proxy of the spike (proxy.mjs), whose probe reports the
// result of a page also when Playwright lost its execution context (a page back from the bfcache
// that Juggler does not see): then the runner takes the result from the probe, and says so.
// Everything else as in run.mjs.
//
// The runner of the browser harness (README.md). Starts the test server on a free port, opens
// the page in a browser without a window with Playwright, and fails if a step fails, naming it.
//
//   node run.mjs [--browser chromium|firefox|webkit] [--executable <path>] [--server <binary>]
//                [--suites <a,b>] [--headed]
//   node run.mjs --self-check [--browser ...] [--executable ...] [--server ...]
//
// Without --suites it runs the default suites of the page, then the suite `isolation` in
// another context of the browser, with the same run id, the suite `rooms` in a third one, and in
// Chromium the suite `quota` in a fourth context, whose quota it makes small through CDP, and the
// suite `frozen` in a fifth, whose second page it freezes through CDP when a step asks; and then
// the pairs (PAIRS), each two pages at once with the same run id: `converge` in two contexts, and
// `pagehide` in two pages of one context, in Chromium in a browser of its own with the bfcache,
// which the browser of Playwright turns off (and again, twice at most, if Chromium did not keep
// its page in the bfcache only for a lock: CONTENTION). `--suites quota` and `--suites frozen`
// run that suite alone, and only in Chromium; `--suites converge` and `--suites pagehide`, that
// pair. --executable runs another build of the browser than the one of Playwright. A step can
// print a console message that starts with `harness note: `, which the runner prints as a note of
// the run, or with
// `harness lifecycle: ` and a state (`frozen` or `active`), which the runner gives the second page
// of its context through CDP (`Page.setWebLifecycleState`), and then posts the state on the
// `BroadcastChannel` LIFECYCLE_CHANNEL, or why it could not set it. A page that prints
// `harness away ` and an id (the action `away`) is taken to away.html, and back: in a pair, once
// the other page said that it leads (LED), so that it leads while this one is away. --self-check
// checks the runner itself: a run of each of the suites `fails`, `fails_in_peer` and `panics`,
// whose step fails or panics on purpose, has to fail, naming the step and giving its error.
import { spawn } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { randomBytes } from 'node:crypto';
import { createRequire } from 'node:module';
import { Events, startProxy } from './proxy.mjs';

const here = fileURLToPath(new URL('../../tools/browser/', import.meta.url));
const playwright = createRequire(`${here}package.json`)('playwright');
// The longest a page may take to run its suites, across its reloads: Firefox runs those of the
// OPFS some fifteen times more slowly than Chromium.
const PAGE_TIMEOUT_MS = 300_000;
const SERVER_START_TIMEOUT_MS = 30_000;
// The test server closes its connections within 5 s, and then shuts its rooms down.
const SERVER_STOP_TIMEOUT_MS = 15_000;
// The quota of the origin for the suite `quota`, whose step writes over it.
const QUOTA_BYTES = 4 * 1024 * 1024;
// The longest the browser of the suite `frozen` may take to start, and to stop.
const AWAKE_TIMEOUT_MS = 30_000;
// The start of a console message of a step that the runner prints, as a note of the run.
const NOTE = 'harness note: ';
// The start of a console message of a step that asks for a lifecycle state of the second page,
// and the channel on which the runner answers.
const LIFECYCLE = 'harness lifecycle: ';
const LIFECYCLE_CHANNEL = 'zemdb-harness-lifecycle';
// The start of a console message of a page that asks to go to another page and come back, with
// an id: Chromium gives the console of a page again once it comes back from the bfcache.
const AWAY = 'harness away ';
// What the runner says of a page whose result says that it terminated its Worker on its
// `pagehide` event in each `away` (`terminated`, their ids); a page that went away without it
// fails.
const SAID_TERMINATED = '[runner] the page terminated its Worker on its pagehide';
// The note of the step of the other page of `pagehide` once its tab leads, and how long the page
// that went away waits for it at away.html: longer than the step waits to lead (15 s,
// `LEAD_WAIT_MS` in steps/src/pagehide.rs), so that a tab that leads late, within the time of its
// step, does not fail the page here, and one that does not lead fails its step first.
const LED = `${NOTE}pagehide_led: the tab of the follower leads`;
const LED_WAIT_MS = 20_000;
// Why Chromium did not keep a page in the bfcache when another tab asked for a lock that the
// Worker that the page terminated on its `pagehide` still held: a race with the end of that
// Worker, which a page cannot wait for (some 1 run in 20). A pair that failed only for it, whose
// page terminated its Worker on its `pagehide` (SAID_TERMINATED), runs again, with another run id,
// CONTENTION_RUNS times at most.
const CONTENTION = '[runner] the page did not stay in the bfcache: WebLocksContention';
const CONTENTION_RUNS = 3;
// The pages that run at once, each pair with its suites, and whether each page has a context of
// its own; `pagehide` needs the bfcache.
const PAIRS = {
  converge: { suites: ['converge', 'converge'], contexts: 2 },
  pagehide: { suites: ['pagehide_lead', 'pagehide_follow'], contexts: 1, bfcache: true },
};
// The suites that run alone, and only in Chromium: what they need is set through CDP.
const CDP_SUITES = ['quota', 'frozen'];

const options = parseArgs(process.argv.slice(2));
let probeEvents = null;
process.exitCode = options.selfCheck ? await selfCheck() : await run();

function parseArgs(args) {
  const options = {
    browser: 'chromium',
    server: `${here}target/debug/zemdb-browser-server`,
    executable: null,
    suites: null,
    headed: false,
    selfCheck: false,
    ffPrefs: {},
    back: 'goBack',
    persistent: null,
    mozLog: null,
    noProxy: false,
  };
  for (let i = 0; i < args.length; i += 1) {
    const value = () => {
      i += 1;
      if (i >= args.length) {
        usage(`${args[i - 1]} takes a value`);
      }
      return args[i];
    };
    switch (args[i]) {
      case '--browser': options.browser = value(); break;
      case '--server': options.server = value(); break;
      case '--executable': options.executable = value(); break;
      case '--suites': options.suites = value(); break;
      case '--headed': options.headed = true; break;
      case '--self-check': options.selfCheck = true; break;
      case '--ff-prefs': options.ffPrefs = JSON.parse(value()); break;
      case '--back': options.back = value(); break;
      case '--persistent': options.persistent = value(); break;
      case '--moz-log': options.mozLog = value(); break;
      case '--no-proxy': options.noProxy = true; break;
      default: usage(`unknown argument ${args[i]}`);
    }
  }
  if (!['chromium', 'firefox', 'webkit'].includes(options.browser)) {
    usage(`unknown browser ${options.browser}`);
  }
  const named = options.suites?.split(',') ?? [];
  for (const suite of CDP_SUITES) {
    if (named.includes(suite) && (named.length > 1 || options.browser !== 'chromium')) {
      usage(`the suite ${suite} runs alone, and only in Chromium: it needs CDP`);
    }
  }
  return options;
}

function usage(problem) {
  console.error(`${problem}\nusage: node run.mjs [--browser chromium|firefox|webkit] [--executable <path>] [--server <binary>] [--suites <a,b>] [--headed] [--self-check]`);
  process.exit(2);
}

async function run() {
  if (!existsSync(`${here}www/pkg/zemdb_browser_steps_bg.wasm`)) {
    console.error('www/pkg is missing: build first (sh build.sh)');
    return 1;
  }
  const server = await startServer(options.server);
  probeEvents = new Events();
  probeEvents.listeners.push((event) => {
    if (['pageshow', 'pagehide', 'load'].includes(event.kind) && /pagehide_lead|away/.test(event.page + (event.ofPage ?? ''))) {
      console.log(`[probe] ${event.kind} ${event.page}${event.ofPage ? ` of ${event.ofPage}` : ''} persisted=${event.persisted} navType=${event.navType}`);
    }
  });
  // With --no-proxy, the pages come straight from the test server, as in run.mjs.
  const proxy = options.noProxy ? null : await startProxy({ port: 9802, upstream: Number(new URL(server.url).port), events: probeEvents });
  if (proxy !== null) {
    server.url = 'http://127.0.0.1:9802/';
  }
  let browser = null;
  let failed = false;
  try {
    const executablePath = options.executable ?? undefined;
    browser = await playwright[options.browser].launch({
      headless: !options.headed, executablePath,
      firefoxUserPrefs: options.browser === 'firefox' ? options.ffPrefs : undefined,
      // With --moz-log <file>: the log of Firefox on its bfcache (why a page is not kept in it).
      env: options.mozLog === null ? undefined : { ...process.env, MOZ_LOG: 'SHIPBFCache:5,BFCache:5,timestamp', MOZ_LOG_FILE: options.mozLog, MOZ_DISABLE_CONTENT_SANDBOX: '1' },
    });
    console.log(`launched with firefoxUserPrefs ${JSON.stringify(options.ffPrefs)}, back by ${options.back}`);
    console.log(`${options.browser} ${browser.version()}, test server at ${server.url}`);
    const runId = randomBytes(8).toString('hex');
    const quotaPage = { query: `?suites=quota&run=${runId}`, quota: QUOTA_BYTES };
    const frozenPage = { query: `?suites=frozen&run=${runId}`, freezable: true };
    const pair = PAIRS[options.suites];
    let pages = pair !== undefined ? [] : options.suites === null
      ? [
        { query: `?run=${runId}` },
        { query: `?suites=isolation&run=${runId}` },
        { query: `?suites=rooms&run=${runId}` },
      ]
      : [{ query: `?suites=${encodeURIComponent(options.suites)}&run=${runId}` }];
    if (options.suites === 'quota') {
      pages = [quotaPage];
    } else if (options.suites === 'frozen') {
      pages = [frozenPage];
    }
    // The quota of an origin, and the lifecycle state of a page, can be set only through CDP,
    // which only Chromium has.
    if (options.suites === null && options.browser === 'chromium') {
      pages.push(quotaPage, frozenPage);
    } else if (options.suites === null) {
      console.log(`quota: not run in ${options.browser}, which has no CDP to set the quota of the origin`);
      console.log(`frozen: not run in ${options.browser}, which has no CDP to freeze a page`);
    }
    for (const { query, quota, freezable } of pages) {
      // A context of its own for each page: the second default one checks the isolation, the
      // third measures, the fourth has a small quota, and the fifth, of a browser of its own,
      // freezes its second page.
      const own = freezable ? await freezableBrowser() : null;
      const context = own?.context ?? await newContext(browser);
      const result = await runPage(context, `${server.url}${query}`, { quota }).finally(async () => {
        await (own === null ? context.close() : own.close());
      });
      // The isolation is checked with the run id of the URL: a page that took another one would
      // look for the files of another run.
      if (result.status === 'pass' && result.run !== runId) {
        result.status = 'fail';
        result.failed = { step: 'the page', error: `ran with the run id ${result.run}, not ${runId}` };
      }
      report(result);
      if (result.status !== 'pass') {
        failed = true;
        break;
      }
    }
    const pairs = pair !== undefined ? [options.suites] : options.suites === null ? Object.keys(PAIRS) : [];
    for (const name of failed ? [] : pairs) {
      if (!(await runPair(browser, name, server.url, runId))) {
        failed = true;
        break;
      }
    }
  } finally {
    await browser?.close();
    if (options.mozLog !== null) {
      printMozLog(options.mozLog);
    }
    proxy?.close();
    if (!(await server.stop())) {
      failed = true;
    }
  }
  console.log(failed ? 'FAILED' : 'passed');
  return failed ? 1 : 0;
}

// Runs the pair `name` (PAIRS) at the test server `url`: its two pages at once, with the run id
// `runId`. In Chromium,
// `pagehide` runs in a browser of its own: the Chromium of Playwright (not its shell without a
// window, which has no bfcache) without the flag with which Playwright turns the bfcache off, and
// its page that goes away has to come back from the bfcache; in another browser the runner says
// how it came back. A pair that failed only because Chromium did not keep the page in the bfcache
// for CONTENTION runs again. Whether both pages passed.
async function runPair(browser, name, url, runId) {
  for (let run = 1; ; run += 1) {
    const { results, contended } = await pairOnce(browser, name, `${url}?run=${runId}`);
    if (contended && run < CONTENTION_RUNS) {
      console.log(`${name}: the page that went away came back loaded (WebLocksContention); again, with another run id (${run + 1} of ${CONTENTION_RUNS})`);
      runId = randomBytes(8).toString('hex');
      continue;
    }
    let passed = true;
    for (const result of results) {
      report(result);
      passed &&= result.status === 'pass';
    }
    return passed;
  }
}

// The lines of the log of Firefox (MOZ_LOG, every process) that say whether a page went to the
// bfcache, and why not.
function printMozLog(base) {
  const dir = base.slice(0, base.lastIndexOf('/'));
  const name = base.slice(base.lastIndexOf('/') + 1);
  for (const file of readdirSync(dir).filter((f) => f.startsWith(name)).sort()) {
    const lines = readFileSync(join(dir, file), 'utf8').split('\n').filter((line) => line.trim() !== '');
    console.log(`[moz-log] ${file}: ${lines.length} lines`);
    // The pages of the harness, and the checks of the parent; not the requests of each load group.
    const about = lines.filter((line) => /127\.0\.0\.1|AllowedInBFCache|Checking|\s\*\s/.test(line)
      && !/Adding request|Removing request|Loadgroup/.test(line));
    for (const line of about.slice(0, 250)) {
      console.log(`[moz-log] ${line.slice(0, 300)}`);
    }
  }
}

// A new context of `browser`; with --persistent <dir>, a persistent context instead, each with a
// directory of its own (<dir>-<n>): the contexts of Playwright are ephemeral, like a private
// window, and the WebKit of Playwright has no OPFS in them.
async function newContext(browser) {
  if (options.persistent === null) {
    return browser.newContext();
  }
  newContext.count = (newContext.count ?? 0) + 1;
  return playwright[options.browser].launchPersistentContext(`${options.persistent}-${newContext.count}`, {
    headless: !options.headed, executablePath: options.executable ?? undefined,
    firefoxUserPrefs: options.browser === 'firefox' ? options.ffPrefs : undefined,
  });
}

// Runs the pair `name` once, with the run id of `base`: the results of its pages, and whether
// they failed only for CONTENTION.
async function pairOnce(browser, name, base) {
  const { suites, contexts, bfcache } = PAIRS[name];
  const own = bfcache && options.browser === 'chromium'
    ? await playwright.chromium.launch({
      headless: !options.headed,
      executablePath: options.executable ?? playwright.chromium.executablePath(),
      ignoreDefaultArgs: ['--disable-back-forward-cache'],
    })
    : null;
  const opened = [];
  try {
    for (let i = 0; i < contexts; i += 1) {
      opened.push(await (own === null ? newContext(browser) : own.newContext()));
    }
    console.log(`${name}: ${suites.join(' and ')}, at once, in ${contexts === 1 ? 'one context' : `${contexts} contexts`}`);
    // What the pages of the pair said on their console, for the page that goes away.
    const said = new Set();
    const results = await Promise.all(suites.map((suite, i) => {
      const url = `${base}&suites=${suite}`;
      return runPage(opened[i % contexts], url, { alone: true, said });
    }));
    let contended = results.every((result) => result.status === 'pass');
    for (const result of results) {
      if (result.trip?.length > 0) {
        console.log(`${name}: ${result.trip.join('; ')}`);
      }
      if (result.status === 'pass' && result.back.length > 0) {
        const back = result.back.join(', ');
        if (own !== null && back !== 'bfcache') {
          result.status = 'fail';
          result.failed = { step: 'the page that went away', error: `came back ${back}, not from the bfcache` };
          contended &&= back === 'loaded' && result.log.includes(CONTENTION)
            && result.log.includes(SAID_TERMINATED);
        } else {
          console.log(`${name}: the page that went away came back: ${back}`);
        }
      }
    }
    contended &&= results.some((result) => result.status !== 'pass');
    return { results, contended };
  } finally {
    for (const context of opened) {
      await context.close();
    }
    await own?.close();
  }
}

// Opens `url` and waits for its result, across the reloads of the page. The console of the
// page, of its Worker and of the second page is printed if the run fails. With `quota`, the
// quota of the origin in the context is that many bytes, set through CDP before the page opens.
// `alone`, a page that shares its context with another one that runs at once: the runner watches
// only its own page, which opens no second page. `said`, the console messages of the pages of a
// pair, in which a page that goes away waits at away.html for the other one to lead (LED).
async function runPage(context, url, { quota, alone = false, said } = {}) {
  const log = [];
  // Why the page failed when it went away, if it did, whatever its steps say; and what the runner
  // saw while it was away, which it prints.
  let awayFailed = null;
  const trip = [];
  // The first page, and the second, once the first opens it, with its session of CDP.
  let first = null;
  let second = null;
  let secondCdp = null;
  // Sets the lifecycle state of the second page that a step asks for, and answers the step.
  const lifecycle = async (state) => {
    let said = state;
    try {
      if (second === null) {
        throw new Error('there is no second page');
      }
      secondCdp ??= await context.newCDPSession(second);
      await secondCdp.send('Page.setWebLifecycleState', { state });
    } catch (error) {
      said = `not set: ${error.message}`;
    }
    log.push(`[runner] the second page ${said}`);
    const answer = ([name, text]) => {
      const channel = new BroadcastChannel(name);
      channel.postMessage(text);
      channel.close();
    };
    await first?.evaluate(answer, [LIFECYCLE_CHANNEL, said]).catch(() => {});
  };
  const watch = (page, name) => {
    page.on('console', (message) => {
      log.push(`[${name}] ${message.type()}: ${message.text()}`);
      said?.add(message.text());
      if (message.text().startsWith(NOTE)) {
        console.log(`note (${name}): ${message.text().slice(NOTE.length)}`);
      } else if (message.text().startsWith(LIFECYCLE)) {
        lifecycle(message.text().slice(LIFECYCLE.length));
      } else if (message.text().startsWith(AWAY) && !away.has(message.text())) {
        away.add(message.text());
        goAway(page);
      }
    });
    page.on('pageerror', (error) => log.push(`[${name}] uncaught: ${error.message}`));
    page.on('crash', () => log.push(`[${name}] crashed`));
  };
  // Back from the bfcache there is no `load`: the page shows once the navigation commits.
  const away = new Set();
  const goAway = async (page) => {
    try {
      // In Chromium, why the page did not stay in the bfcache, if it did not.
      if (options.browser === 'chromium') {
        const cdp = await context.newCDPSession(page);
        await cdp.send('Page.enable');
        cdp.on('Page.backForwardCacheNotUsed', ({ notRestoredExplanations }) => {
          const why = notRestoredExplanations.map(({ reason }) => reason).join(', ');
          log.push(`[runner] the page did not stay in the bfcache: ${why}`);
        });
      }
      await page.goto(new URL('away.html', url).href);
      if (said !== undefined) {
        const deadline = Date.now() + LED_WAIT_MS;
        while (!said.has(LED) && Date.now() < deadline) {
          await new Promise((resolve) => setTimeout(resolve, 20));
        }
        if (said.has(LED)) {
          trip.push('the other page led while this one was away');
        } else {
          awayFailed = `the other page did not lead within ${LED_WAIT_MS / 1000} s of this one going away`;
          trip.push(awayFailed);
        }
      }
      log.push(...trip.map((line) => `[runner] ${line}`));
      if (options.back === 'script') {
        await page.evaluate(() => setTimeout(() => history.back(), 0));
      } else {
        await page.goBack({ waitUntil: 'commit' });
      }
      log.push('[runner] the page went to away.html and back');
    } catch (error) {
      log.push(`[runner] the page did not go away and back: ${error.message}`);
    }
  };
  let pages = 0;
  const opens = (page) => {
    watch(page, pages === 0 ? 'page' : 'second page');
    if (pages === 0) {
      first = page;
    } else {
      [second, secondCdp] = [page, null];
    }
    pages += 1;
  };
  if (!alone) {
    context.on('page', opens);
  }
  const page = await context.newPage();
  if (alone) {
    opens(page);
  }
  if (quota !== undefined) {
    const cdp = await context.newCDPSession(page);
    await cdp.send('Storage.overrideQuotaForOrigin', { origin: new URL(url).origin, quotaSize: quota });
  }
  await page.goto(url);
  const deadline = Date.now() + PAGE_TIMEOUT_MS;
  for (;;) {
    // Between steps the page reloads, and an evaluation in flight fails: it is asked again.
    let result = await page.evaluate(() => window.harnessResult ?? null).catch(() => null);
    if (result === null) {
      const page = new URL(url).pathname.replace(/^\//, '') + new URL(url).search;
      const beacon = probeEvents.find((e) => e.kind === 'result' && e.page === page).pop();
      if (beacon !== undefined) {
        log.push('[runner] the result came from the probe: Playwright could not read the page');
        console.log(`[probe] the result of ${page} came from the probe: Playwright could not read the page`);
        result = beacon.result;
      }
    }
    if (result !== null) {
      // A step that the page says ran in the second page needs a second page of the browser,
      // whatever the page says.
      const second = result.results.find((step) => step.page === 'second');
      if (result.status === 'pass' && second !== undefined && pages < 2) {
        result.status = 'fail';
        result.failed = { step: second.step, error: 'ran in a second page, but the context never opened one' };
      }
      if (result.status === 'pass' && awayFailed !== null) {
        result.status = 'fail';
        result.failed = { step: 'the page that went away', error: awayFailed };
      }
      const ids = [...away].map((said) => said.slice(AWAY.length));
      if (ids.length > 0 && ids.every((id) => result.terminated?.includes(id))) {
        trip.push(SAID_TERMINATED.slice('[runner] '.length));
        log.push(SAID_TERMINATED);
      } else if (ids.length > 0 && result.status === 'pass') {
        // A page that goes away terminates its Worker on its `pagehide` event, as a page of the
        // SDK: one that terminates it a moment later (in a task after the event) may do it before
        // the browser freezes the page, and then the other tab leads while it is away all the same.
        result.status = 'fail';
        result.failed = { step: 'the page that went away', error: 'it did not terminate its Worker on its pagehide' };
      }
      // Printed if the run fails, also once a pair fails a page that passed.
      result.log = log;
      result.trip = trip;
      return result;
    }
    if (page.isClosed() || Date.now() > deadline) {
      const current = await page.evaluate(() => window.harnessProgress?.current ?? null).catch(() => null);
      const problem = page.isClosed() ? 'the page closed' : `timed out after ${PAGE_TIMEOUT_MS / 1000} s`;
      return { status: 'fail', results: [], failed: { step: current ?? 'the page', error: problem }, log };
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
}

function report(result) {
  for (const step of result.results) {
    const where = step.page === 'second' ? ', second page' : '';
    console.log(`${step.ok ? 'ok  ' : 'FAIL'} ${step.step} (${step.ms} ms${where})${step.ok ? '' : `: ${step.error}`}`);
  }
  if (result.status === 'pass' && result.results.length === 0) {
    result.status = 'fail';
    result.failed = { step: 'the page', error: 'no step ran' };
  }
  if (result.status !== 'pass') {
    // Unless the step itself failed, and its line above says why.
    const failedStep = result.results.some((step) => step.step === result.failed.step && !step.ok);
    if (!failedStep) {
      console.log(`FAIL ${result.failed.step}: ${result.failed.error}`);
    }
    for (const line of result.log ?? []) {
      console.log(`  ${line}`);
    }
  }
}

// A Chromium of its own, which the runner starts and reaches through CDP without the defaults of
// Playwright, and its default context, for the suite `frozen`: Playwright keeps each page of its
// own contexts awake (its emulation of the focus), and Chromium does not freeze a page that is
// kept awake. `close` stops it.
async function freezableBrowser() {
  const profile = mkdtempSync(join(tmpdir(), 'zemdb-harness-'));
  const executable = options.executable ?? playwright.chromium.executablePath();
  const args = [
    `--user-data-dir=${profile}`, '--remote-debugging-port=0', '--no-first-run',
    '--no-default-browser-check', '--no-sandbox', '--disable-popup-blocking', 'about:blank',
  ];
  // In a process group of its own, which `stop` ends whole, with the helpers of the browser.
  const child = spawn(executable, options.headed ? args : ['--headless', ...args], {
    stdio: ['ignore', 'ignore', 'pipe'],
    detached: true,
  });
  const exit = new Promise((resolve) => child.on('exit', resolve));
  const end = (signal) => {
    try {
      process.kill(-child.pid, signal);
    } catch {
      // The group already ended.
    }
  };
  const stop = async () => {
    end('SIGTERM');
    let timer;
    const stopped = await Promise.race([
      exit.then(() => true),
      new Promise((resolve) => { timer = setTimeout(() => resolve(false), AWAKE_TIMEOUT_MS); }),
    ]);
    clearTimeout(timer);
    if (!stopped) {
      end('SIGKILL');
      await exit;
    }
    end('SIGKILL');
    rmSync(profile, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  };
  try {
    const endpoint = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('the browser of the suite frozen did not start')), AWAKE_TIMEOUT_MS);
      let said = '';
      child.stderr.on('data', (chunk) => {
        said += chunk;
        const listening = /DevTools listening on (ws:\/\/\S+)/.exec(said);
        if (listening !== null) {
          clearTimeout(timer);
          resolve(listening[1]);
        }
      });
      child.on('error', (error) => reject(error));
    });
    const connected = await playwright.chromium.connectOverCDP(endpoint, { noDefaults: true });
    return {
      context: connected.contexts()[0],
      async close() {
        await connected.close();
        await stop();
      },
    };
  } catch (error) {
    await stop();
    throw error;
  }
}

// Starts the test server: resolves once it prints its URL. Closing its standard input stops it;
// `stop` resolves to whether it stopped in time, and with success.
function startServer(binary) {
  return new Promise((resolve, reject) => {
    const child = spawn(binary, ['--www', `${here}www`], { stdio: ['pipe', 'pipe', 'inherit'] });
    let exited = null;
    const exit = new Promise((resolveExit) => child.on('exit', (code, signal) => {
      exited = { code, signal };
      resolveExit(exited);
    }));
    child.on('error', (error) => reject(new Error(`the test server did not start: ${error.message}`)));
    exit.then(({ code, signal }) => reject(new Error(`the test server exited (${signal ?? code}) before it listened`)));
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
      reject(new Error('the test server did not listen in time'));
    }, SERVER_START_TIMEOUT_MS);
    const lines = createInterface({ input: child.stdout });
    lines.on('line', (line) => {
      const listening = /^listening on (http:\/\/\S+)$/.exec(line);
      if (listening === null) {
        console.log(`[server] ${line}`);
        return;
      }
      clearTimeout(timer);
      resolve({
        url: listening[1],
        async stop() {
          child.stdin.end();
          let stopTimer;
          const stopped = await Promise.race([
            exit,
            new Promise((resolveStop) => {
              stopTimer = setTimeout(() => resolveStop(null), SERVER_STOP_TIMEOUT_MS);
            }),
          ]);
          clearTimeout(stopTimer);
          if (stopped === null) {
            child.kill('SIGKILL');
            console.log(`FAIL the test server did not stop within ${SERVER_STOP_TIMEOUT_MS / 1000} s of its input closing`);
            return false;
          }
          if (stopped.code !== 0) {
            console.log(`FAIL the test server stopped with ${stopped.signal ?? `code ${stopped.code}`}`);
            return false;
          }
          return true;
        },
      });
    });
  });
}

// Runs each of the suites that fail on purpose in another process of this runner, which has to
// fail, naming the step and giving its error.
async function selfCheck() {
  const checks = [
    { suite: 'fails', failure: /^FAIL fails\/fails_on_purpose \(\d+ ms\): Error: this step fails on purpose$/m },
    {
      suite: 'fails_in_peer',
      failure: /^FAIL fails_in_peer\/fails_on_purpose \(\d+ ms, second page\): Error: this step fails on purpose$/m,
    },
    { suite: 'panics', failure: /^FAIL panics\/panics_on_purpose \(\d+ ms\): panicked at [^\n]+\nthis step panics on purpose$/m },
  ];
  let failed = false;
  for (const { suite, failure } of checks) {
    const args = [fileURLToPath(import.meta.url), '--browser', options.browser, '--server', options.server, '--suites', suite];
    if (options.executable !== null) {
      args.push('--executable', options.executable);
    }
    const child = spawn(process.execPath, args, { stdio: ['ignore', 'pipe', 'pipe'] });
    let output = '';
    child.stdout.on('data', (chunk) => { output += chunk; });
    child.stderr.on('data', (chunk) => { output += chunk; });
    const code = await new Promise((resolve) => child.on('exit', resolve));
    const named = failure.test(output);
    if (code === 1 && named) {
      console.log(`self-check: ${suite} fails the run, naming its step and giving its error`);
    } else {
      failed = true;
      console.log(`self-check FAILED: the run of ${suite} ended with code ${code}${named ? '' : ', without the expected failure'}:\n${output}`);
    }
  }
  console.log(failed ? 'self-check FAILED' : 'self-check passed');
  return failed ? 1 : 0;
}
