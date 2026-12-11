// Paso S2 of Fase 4.5 (never merged): runs the acceptance page of the browser harness
// (tools/browser/www/acceptance.html, as it is) in a browser that a person would use, doing what
// the page asks of a person, and prints what each page showed. Also the default suites of the
// harness, `isolation`, `rooms` and the self-check suites, as a person would open them.
//
//   node driver.mjs --browser safari|firefox|chromium --server <binary> --www <dir>
//        [--binary <browser>] [--profile <dir>] [--plan accept=3,converge=3,pagehide=5,suites=1,selfcheck=1]
//        [--leave-after <ms>] [--back-after <ms>]
//
// The pages go through a proxy (proxy.mjs) that injects probe.js, which reports what each page
// shows. Lines that start with `S2 ` are the results; `SUMMARY` closes the run.
import { randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Events, now, say, startProxy, startServer } from './proxy.mjs';
import { SafariBrowser, XdoBrowser, screenshot } from './browsers.mjs';

const UPSTREAM = 9801;
const PORT = 9802;
const BASE = `http://127.0.0.1:${PORT}/`;
const LED = 'pagehide_led: the tab of the follower leads';
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const options = parse(process.argv.slice(2));
const events = new Events();
const summary = [];

function parse(args) {
  const out = {
    browser: 'chromium', server: null, www: null, binary: null,
    profile: join(tmpdir(), `s2-profile-${randomBytes(4).toString('hex')}`),
    plan: 'accept=3,converge=3,pagehide=5,suites=1,selfcheck=1',
    leaveAfter: 4000, backAfter: 2000, converge: null, suitesList: null, stepsList: null, backBy: 'key', pageTimeout: 6 * 60_000, suitesTimeout: 30 * 60_000,
  };
  for (let i = 0; i < args.length; i += 2) {
    const key = args[i].replace(/^--/, '').replace(/-([a-z])/g, (_, c) => c.toUpperCase());
    if (!(key in out)) {
      throw new Error(`unknown argument ${args[i]}`);
    }
    out[key] = typeof out[key] === 'number' ? Number(args[i + 1]) : args[i + 1];
  }
  out.plan = Object.fromEntries(out.plan.split(',').filter(Boolean).map((part) => {
    const [name, times] = part.split('=');
    return [name, Number(times ?? 1)];
  }));
  return out;
}

function browser() {
  if (options.browser === 'safari') {
    return new SafariBrowser();
  }
  return new XdoBrowser({ kind: options.browser, binary: options.binary, profile: options.profile });
}

const pageOf = (url) => {
  const parsed = new URL(url);
  return parsed.pathname.replace(/^\//, '') + parsed.search;
};

// The result of the page at `url` (the first load of it from `from` on), or null after `ms`.
async function result(url, ms, from) {
  const page = pageOf(url);
  const event = await events.wait((e) => e.kind === 'result' && e.page === page, ms, from);
  return event?.result ?? null;
}

function printResult(label, url, res, from) {
  const page = pageOf(url);
  const steps = events.find((e) => e.kind === 'step' && e.page === page, from).map((e) => e.text);
  if (res === null) {
    say(`S2 ${label}: NO RESULT (${page}); its last status: ${events.find((e) => e.kind === 'status' && e.page === page, from).pop()?.text}`);
    for (const step of steps) {
      console.log(`    ${step}`);
    }
    return;
  }
  const ok = res.results.filter((s) => s.ok).length;
  const failed = res.results.filter((s) => !s.ok);
  say(`S2 ${label}: ${res.status.toUpperCase()} ${ok} steps ok, ${failed.length} failed; back=${JSON.stringify(res.back)} `
    + `terminated=${JSON.stringify(res.terminated)}${res.failed ? ` failed=${JSON.stringify(res.failed)}` : ''}`);
  for (const step of res.results) {
    console.log(`    ${step.ok ? 'ok  ' : 'FAIL'} ${step.step} (${step.ms} ms${step.page === 'second' ? ', second page' : ''})${step.ok ? '' : `: ${step.error}`}`);
  }
}

function dumpPage(url, from) {
  const page = pageOf(url);
  for (const e of events.find((x) => x.page === page || x.ofPage === page, from)) {
    if (['console', 'pageerror', 'note', 'load', 'pageshow', 'pagehide'].includes(e.kind)) {
      const { tab, load, page: p, seq, t, ua, ...rest } = e;
      console.log(`      [${(e.rt / 1000).toFixed(1)}] ${JSON.stringify(rest).slice(0, 400)}`);
    }
  }
}

// acceptance.html, loaded anew: its links, with the run id of this load.
async function acceptance(b, tab) {
  const from = events.mark();
  if (tab === null) {
    tab = await b.start(`${BASE}acceptance.html`);
  } else {
    await b.navigate(tab, `${BASE}acceptance.html`);
  }
  const links = await events.wait((e) => e.kind === 'links', 60_000, from);
  if (links === null) {
    await screenshot('no-acceptance');
    throw new Error('acceptance.html gave no links');
  }
  const byName = Object.fromEntries(links.links.map((link) => [link.suites, link.href]));
  return { tab, run: links.run, links: byName };
}

async function accept(b, i) {
  const page = await acceptance(b, null);
  const from = events.mark();
  const url = page.links.accept;
  say(`S2 accept #${i}: run ${page.run}, ${url}`);
  const started = Date.now();
  await b.newTab(url);
  const res = await result(url, options.pageTimeout, from);
  printResult(`accept #${i}`, url, res, from);
  const peer = events.find((e) => e.kind === 'load' && e.page === 'peer.html', from);
  say(`S2 accept #${i}: the second page (pop-up) loaded ${peer.length} time(s), hasOpener=${peer.map((e) => e.hasOpener)}; ${((Date.now() - started) / 1000).toFixed(1)} s`);
  if (res?.status !== 'pass') {
    dumpPage(url, from);
    if (res === null) {
      await screenshot(`accept-${i}`);
    }
  }
  summary.push({ scenario: 'accept', i, status: res?.status ?? 'none', steps: res?.results.length ?? 0, failed: res?.failed ?? null });
}

async function converge(b, i, second) {
  const page = await acceptance(b, null);
  const from = events.mark();
  const url = page.links.converge;
  say(`S2 converge #${i} (${second}): run ${page.run}, ${url}`);
  const started = Date.now();
  await b.newTab(url);
  if (second === 'private') {
    await b.privateWindow(url);
  } else {
    await b.secondProfile(url);
  }
  const loads = events.find((e) => e.kind === 'load' && e.page === pageOf(url), from);
  say(`S2 converge #${i}: opened ${((Date.now() - started) / 1000).toFixed(1)} s apart at most; loads ${loads.length}`);
  // Two pages, one URL: two results.
  const results = [];
  for (let n = 0; n < 2; n += 1) {
    const event = await events.wait((e) => e.kind === 'result' && e.page === pageOf(url) && !results.includes(e), options.pageTimeout, from);
    if (event === null) {
      break;
    }
    results.push(event);
  }
  for (const [n, event] of results.entries()) {
    printResult(`converge #${i} (${second}) page ${n + 1} [tab ${event.tab}]`, url, event.result, from);
  }
  if (results.length < 2 || results.some((e) => e.status !== 'pass')) {
    dumpPage(url, from);
    if (results.length < 2) {
      await screenshot(`converge-${i}`);
    }
  }
  summary.push({ scenario: `converge-${second}`, i, status: results.map((e) => e.status), failed: results.map((e) => e.result?.failed ?? null) });
}

async function pagehide(b, i) {
  const page = await acceptance(b, null);
  const from = events.mark();
  const leadUrl = page.links.pagehide_lead;
  const followUrl = page.links.pagehide_follow;
  const lead = pageOf(leadUrl);
  const follow = pageOf(followUrl);
  say(`S2 pagehide #${i}: run ${page.run}`);
  const leader = await b.newTab(leadUrl);
  const follower = await b.newTab(followUrl);
  const trip = { i, run: page.run };
  // 1. The page of the leader asks to go away: go to another page in its tab.
  const asked = await events.wait((e) => e.kind === 'console' && e.page === lead && e.text.startsWith('harness away '), 120_000, from);
  if (asked === null) {
    say(`S2 pagehide #${i}: the page of the leader never asked to go away`);
  } else {
    trip.awayId = asked.text.slice('harness away '.length);
    trip.askedAt = asked.rt;
    await sleep(options.leaveAfter);
    const beforeAway = events.mark();
    await b.navigate(leader, `${BASE}away.html${options.backBy === 'script' ? '#s2back' : ''}`);
    trip.wentAt = now();
    const awayLoad = await events.wait((e) => e.kind === 'load' && e.page === 'away.html', 20_000, beforeAway);
    trip.awayLoadedAt = awayLoad?.rt ?? null;
    const hidden = await events.wait((e) => e.kind === 'pagehide' && e.ofPage === lead, 20_000, beforeAway);
    trip.pagehidePersisted = hidden?.persisted ?? null;
    // 2. Watch the page of the follower until it notes that its tab leads.
    await b.select(follower);
    const led = await events.wait((e) => e.kind === 'note' && e.page === follow && e.text.includes(LED), 60_000, beforeAway);
    trip.ledAt = led?.rt ?? null;
    if (led === null) {
      say(`S2 pagehide #${i}: the page of the follower did not note that its tab leads within 60 s`);
      await screenshot(`pagehide-noled-${i}`);
    }
    // 3. Back, in the tab of the leader.
    await sleep(options.backAfter);
    const beforeBack = events.mark();
    if (options.backBy === 'script') {
      // history.back(), called by away.html itself (probe.js), not by the browser's Back.
      events.commands.set(awayLoad?.tab, 'back');
    } else {
      await b.back(leader);
    }
    trip.backBy = options.backBy;
    trip.backAt = now();
    const shown = await events.wait((e) => (e.kind === 'pageshow' && e.persisted && e.page === lead)
      || (e.kind === 'load' && e.page === lead), 30_000, beforeBack);
    trip.cameBack = shown === null ? 'not seen' : shown.kind === 'pageshow' ? 'bfcache' : `loaded (${shown.navType})`;
  }
  const leadRes = await result(leadUrl, options.pageTimeout, from);
  const followRes = await result(followUrl, options.pageTimeout, from);
  printResult(`pagehide #${i} leader`, leadUrl, leadRes, from);
  printResult(`pagehide #${i} follower`, followUrl, followRes, from);
  trip.leader = leadRes?.status ?? 'none';
  trip.follower = followRes?.status ?? 'none';
  trip.back = leadRes?.back ?? null;
  trip.terminatedOnPagehide = leadRes !== null && trip.awayId !== undefined && (leadRes.terminated ?? []).includes(trip.awayId);
  trip.ledMs = followRes?.results.find((s) => s.step.endsWith('/pagehide_led'))?.ms ?? null;
  trip.backMs = leadRes?.results.find((s) => s.step.endsWith('/pagehide_back'))?.ms ?? null;
  say(`S2 pagehide #${i}: ${JSON.stringify(trip)}`);
  if (trip.leader !== 'pass' || trip.follower !== 'pass') {
    dumpPage(leadUrl, from);
    dumpPage(followUrl, from);
    if (leadRes === null || followRes === null) {
      await screenshot(`pagehide-${i}`);
    }
  }
  summary.push({ scenario: 'pagehide', ...trip });
}

async function suites(b, i) {
  const run = randomBytes(8).toString('hex');
  // --suites-list "a,b;c": pages of their own, one after the other (the browser restarted between
  // them), each with those suites; by default one page with the default suites.
  const groups = options.suitesList === null ? [''] : options.suitesList.split(';');
  let from;
  for (const [n, group] of groups.entries()) {
    const url = group === '' ? `${BASE}index.html?run=${run}` : `${BASE}index.html?suites=${group}&run=${run}`;
    const label = group === '' ? 'defaults' : group;
    say(`S2 suites #${i}: ${label}, run ${run}`);
    from = events.mark();
    const started = Date.now();
    if (n > 0) {
      await b.quit();
    }
    await b.start(url);
    const res = await result(url, options.suitesTimeout, from);
    printResult(`suites #${i} (${label})`, url, res, from);
    say(`S2 suites #${i}: ${((Date.now() - started) / 1000).toFixed(0)} s`);
    if (res?.status !== 'pass') {
      dumpPage(url, from);
      if (res === null) {
        await screenshot(`suites-${i}`);
      }
    }
    summary.push({ scenario: 'suites', i, group: label, status: res?.status ?? 'none', steps: res?.results.length ?? 0, ok: res?.results.filter((s) => s.ok).length ?? 0, failed: res?.failed ?? null, s: Math.round((Date.now() - started) / 1000) });
  }
  // `isolation`, with the same run id, in another context: a private window, or another profile.
  const second = options.converge ?? (options.browser === 'chromium' ? 'private' : 'profile');
  from = events.mark();
  const isolation = `${BASE}index.html?suites=isolation&run=${run}`;
  if (second === 'private') {
    await b.privateWindow(isolation);
  } else {
    await b.secondProfile(isolation);
  }
  const iso = await result(isolation, options.pageTimeout, from);
  printResult(`suites #${i} isolation (${second})`, isolation, iso, from);
  summary.push({ scenario: `isolation-${second}`, i, status: iso?.status ?? 'none', failed: iso?.failed ?? null });
  // `rooms`, in a tab of its own, with a run id of its own.
  from = events.mark();
  const rooms = `${BASE}index.html?suites=rooms&run=${randomBytes(8).toString('hex')}`;
  await b.newTab(rooms);
  const roomsRes = await result(rooms, options.pageTimeout, from);
  printResult(`suites #${i} rooms`, rooms, roomsRes, from);
  summary.push({ scenario: 'rooms', i, status: roomsRes?.status ?? 'none', failed: roomsRes?.failed ?? null, ms: roomsRes?.results.map((s) => s.ms) });
}

// --steps-list "a,b,reload,c;d": the steps named, one by one, in /__s2/steps.html (www/steps.html,
// in the Worker of the harness as it is), each group in a page of its own, going on after a step
// that fails: to reach the steps that come after a failing one in its suite.
async function steps(b, i) {
  for (const group of (options.stepsList ?? '').split(';').filter(Boolean)) {
    const url = `${BASE}__s2/steps.html?steps=${group}&run=${randomBytes(8).toString('hex')}`;
    say(`S2 steps #${i}: ${group}`);
    const from = events.mark();
    await b.start(url);
    const res = await result(url, options.suitesTimeout, from);
    printResult(`steps #${i} (${group})`, url, res, from);
    if (res === null) {
      dumpPage(url, from);
      await screenshot(`steps-${i}`);
    }
    summary.push({ scenario: 'steps', i, group, status: res?.status ?? 'none', ok: res?.results.filter((s) => s.ok).length ?? 0, failed: res?.results.filter((s) => !s.ok) ?? null });
    await b.quit();
  }
}

// The suites that fail on purpose: each page has to fail, naming its step and its error.
async function selfcheck(b, i) {
  await b.start(`${BASE}acceptance.html`);
  for (const suite of ['fails', 'fails_in_peer', 'panics']) {
    const from = events.mark();
    const url = `${BASE}index.html?suites=${suite}&run=${randomBytes(8).toString('hex')}`;
    await b.newTab(url);
    const res = await result(url, 120_000, from);
    printResult(`selfcheck #${i} ${suite}`, url, res, from);
    summary.push({ scenario: `selfcheck-${suite}`, i, status: res?.status ?? 'none', failed: res?.failed ?? null });
  }
}

async function main() {
  const server = await startServer(options.server, options.www, UPSTREAM);
  const stepsPage = readFileSync(new URL('./www/steps.html', import.meta.url));
  const proxy = await startProxy({ port: PORT, upstream: UPSTREAM, events, extra: { '/__s2/steps.html': ['text/html; charset=utf-8', stepsPage] } });
  say(`test server at ${server.url}, the proxy at ${BASE}`);
  const b = browser();
  // Stopped from outside: the browser and the server go with the driver.
  for (const signal of ['SIGTERM', 'SIGINT']) {
    process.on(signal, async () => {
      say(`${signal}: stopping`);
      await b.quit().catch(() => {});
      say(`the test server: ${await server.stop()}`);
      process.exit(1);
    });
  }
  say(`browser: ${options.browser} ${await b.version()}`);
  // As they happen: each step that a page lists, its errors and its notes, to see where it stands.
  events.listeners.push((e) => {
    if (['step', 'pageerror', 'note'].includes(e.kind)) {
      say(`  · [${e.tab}] ${e.page.slice(0, 48)} ${e.kind === 'step' ? '' : `${e.kind}: `}${String(e.text).slice(0, 300)}`);
    }
  });
  const once = events.wait((e) => e.kind === 'load' && e.ua, 600_000);
  once.then((e) => e && say(`user agent: ${e.ua}`));
  const scenarios = { suites, accept, converge, pagehide, selfcheck, steps };
  try {
    for (const [name, times] of Object.entries(options.plan)) {
      for (let i = 1; i <= times; i += 1) {
        try {
          if (name === 'converge') {
            const seconds = options.converge !== null ? [options.converge]
              : options.browser !== 'chromium' ? (i === 1 ? ['private', 'profile'] : ['profile']) : ['private'];
            for (const second of seconds) {
              await converge(b, i, second);
              await b.quit();
            }
          } else {
            await scenarios[name](b, i);
          }
        } catch (error) {
          say(`S2 ${name} #${i}: the driver failed: ${error.stack}`);
          summary.push({ scenario: name, i, status: 'driver failed', error: error.message });
          await screenshot(`${name}-${i}-driver`);
        } finally {
          await b.quit();
        }
      }
    }
  } finally {
    await b.quit();
    proxy.close();
    say(`the test server: ${await server.stop()}`);
    console.log('SUMMARY');
    for (const line of summary) {
      console.log(`SUMMARY ${JSON.stringify(line)}`);
    }
  }
}

await main();
process.exit(0);
