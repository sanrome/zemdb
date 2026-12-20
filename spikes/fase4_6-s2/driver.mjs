// Paso S2 of Fase 4.6 (never merged): the page of the acceptance of the package
// (packages/zemdb/test/www/acceptance.html), driven as a person would, in Safari (or, to try the
// driver, in Chrome or Firefox under Xvfb). It starts the test server on the directory of
// assemble.mjs, and a collector of what probe.js reports; opens acceptance.html in a window; and
// runs each link of the page in a tab of its own of that window, with a run id of a fresh load of
// acceptance.html each:
//   - prerender: the page of the acceptance asks the browser to prerender the case; the driver
//     waits and then has the page click the link, in its tab;
//   - the ten scenarios of the reference app; for `back`, once its page asks (`package away` on
//     its console), the driver writes the address of away.html in its tab and then presses Back;
//   - values;
//   - hidden: the page of the leader in a tab, then the page of the follower in another one, in
//     front; once the follower leads (it says so) and the leader has been hidden for more than
//     190 s, the tab of the leader in front again.
// It prints a line `CASE <name> ok|FAIL …` per case, with what the pages reported, and exits with
// 1 if any failed.
//
// usage: node driver.mjs --browser safari|chrome|firefox [--binary <path>] --server <binary> --www <dir>
//          [--only prerender,scenarios,values,hidden] [--scenarios a,b] [--prerender <attempts>] [--back <times>]
import { spawn } from 'node:child_process';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { Safari, Xdo, say, screenshot, sleep } from './browsers.mjs';

const PORT = 9802;
const COLLECTOR = 9803;

const options = { only: 'prerender,scenarios,values,hidden', prerender: '2', back: '3', scenarios: '' };
const argv = process.argv.slice(2);
for (let i = 0; i < argv.length; i += 2) options[argv[i].replace(/^--/, '')] = argv[i + 1];
const parts = new Set(options.only.split(','));

class Events {
  constructor() {
    this.list = [];
    this.waiters = new Set();
    this.commands = new Map();
  }

  add(event) {
    event.rt = Date.now();
    this.list.push(event);
    if (event.kind === 'console' || event.kind === 'pageerror' || event.kind === 'say' || event.kind === 'result'
      || event.kind === 'load' || event.kind === 'pageshow' || event.kind === 'activated') {
      const what = event.kind === 'result' ? JSON.stringify(event.result) : (event.text ?? JSON.stringify({
        persisted: event.persisted, prerendering: event.prerendering, activationStart: event.activationStart, navType: event.navType,
      }));
      say(`  page ${event.url.slice(0, 90)} ${event.kind}${event.level ? `.${event.level}` : ''}: ${String(what).slice(0, 600)}`);
    }
    for (const waiter of [...this.waiters]) {
      if (waiter.pred(event)) {
        this.waiters.delete(waiter);
        clearTimeout(waiter.timer);
        waiter.resolve(event);
      }
    }
  }

  mark() {
    return this.list.length;
  }

  wait(pred, ms, from = 0) {
    const found = this.list.slice(from).find(pred);
    if (found !== undefined) return Promise.resolve(found);
    return new Promise((resolve) => {
      const waiter = { pred, resolve };
      waiter.timer = setTimeout(() => {
        this.waiters.delete(waiter);
        resolve(null);
      }, ms);
      this.waiters.add(waiter);
    });
  }

  of(key, from = 0) {
    return this.list.slice(from).filter((event) => event.url === key);
  }
}

function collector(events) {
  const server = http.createServer((req, res) => {
    const cors = { 'access-control-allow-origin': '*', 'cache-control': 'no-store' };
    const url = new URL(req.url, 'http://x');
    if (req.method === 'POST' && url.pathname === '/ev') {
      const chunks = [];
      req.on('data', (chunk) => chunks.push(chunk));
      req.on('end', () => {
        res.writeHead(204, cors).end();
        try {
          events.add(JSON.parse(Buffer.concat(chunks).toString()));
        } catch (error) {
          say(`a report that does not parse: ${error.message}`);
        }
      });
      return;
    }
    if (url.pathname === '/cmd') {
      const tab = url.searchParams.get('tab');
      const cmd = events.commands.get(tab) ?? null;
      events.commands.delete(tab);
      res.writeHead(200, { ...cors, 'content-type': 'application/json' }).end(JSON.stringify({ cmd }));
      return;
    }
    res.writeHead(204, cors).end();
  });
  return new Promise((resolve) => server.listen(COLLECTOR, '127.0.0.1', () => resolve(server)));
}

function startServer(binary, www) {
  return new Promise((resolve, reject) => {
    const child = spawn(binary, ['--www', www, '--port', String(PORT)], { stdio: ['pipe', 'pipe', 'inherit'] });
    child.on('error', reject);
    const timer = setTimeout(() => reject(new Error('the test server did not listen within 30 s')), 30_000);
    createInterface({ input: child.stdout }).on('line', (line) => {
      const listening = /^listening on (http:\/\/\S+)$/.exec(line);
      if (listening === null) return;
      clearTimeout(timer);
      resolve({ url: listening[1], stop: () => child.stdin.end() });
    });
  });
}

const keyOf = (href) => {
  const url = new URL(href);
  return url.pathname + url.search;
};

const events = new Events();
const outcomes = [];
let browser;
let base;

function report(name, key, from, result, extra = {}) {
  const mine = events.of(key, from);
  const loads = mine.filter((e) => e.kind === 'load').map((e) => ({ navType: e.navType, prerendering: e.prerendering, activationStart: e.activationStart }));
  const shows = mine.filter((e) => e.kind === 'pageshow').map((e) => e.persisted);
  const hides = mine.filter((e) => e.kind === 'pagehide').map((e) => e.persisted);
  const errors = mine.filter((e) => e.kind === 'pageerror' || (e.kind === 'console' && e.level === 'error')).map((e) => e.text);
  const shown = mine.filter((e) => e.kind === 'outcome').pop()?.text ?? null;
  const ok = result?.result?.ok === true;
  const line = { ...extra, result: result?.result ?? null, loads, pageshowPersisted: shows, pagehidePersisted: hides, errors };
  if (!ok && result === null) line.shown = shown;
  console.log(`CASE ${name} ${ok ? 'ok' : 'FAIL'} ${JSON.stringify(line)}`);
  outcomes.push({ name, ok });
  return ok;
}

// A fresh load of acceptance.html in tab 1: its links, by name.
async function fresh() {
  const from = events.mark();
  await browser.navigate(1, `${base}acceptance.html`);
  const links = await events.wait((e) => e.kind === 'links', 30_000, from);
  if (links === null) throw new Error('acceptance.html gave no links');
  const byName = {};
  for (const link of links.links) byName[link.name || link.text] = link.href;
  return { tab: links.tab, run: links.run, rules: links.rules, byName };
}

async function single(name, href, { timeout = 240_000, back = false } = {}) {
  const key = keyOf(href);
  const from = events.mark();
  const started = Date.now();
  const tab = await browser.newTab(href);
  const extra = {};
  if (back) {
    const asked = await events.wait((e) => e.url === key && e.kind === 'console' && e.text === 'package away', timeout, from);
    if (asked !== null) {
      await sleep(1000);
      const away = events.mark();
      await browser.navigate(tab, `${base}away.html`);
      const there = await events.wait((e) => e.url === '/away.html' && e.kind === 'load', 15_000, away);
      await sleep(2000);
      extra.awayLoaded = there !== null;
      await browser.back(tab);
      extra.backPressedAfterMs = Date.now() - asked.rt;
    }
  }
  const result = await events.wait((e) => e.url === key && e.kind === 'result', Math.max(1000, timeout - (Date.now() - started)), from);
  extra.tookMs = Date.now() - started;
  if (result === null) await screenshot(name);
  report(name, key, from, result, extra);
  await browser.close(tab);
}

async function prerender(attempt, waitMs) {
  const page = await fresh();
  const href = page.byName.prerender;
  const key = keyOf(href);
  const from = events.mark();
  await sleep(waitMs);
  const before = events.of(key, from).filter((e) => e.kind === 'load').length;
  events.commands.set(page.tab, 'prerender');
  const result = await events.wait((e) => e.url === key && e.kind === 'result', 120_000, from);
  if (result === null) await screenshot(`prerender-${attempt}`);
  report(`prerender#${attempt}`, key, from, result, { rules: page.rules, waitedMs: waitMs, loadsBeforeClick: before });
}

async function hidden() {
  const page = await fresh();
  const lead = page.byName['hidden-lead'];
  const follow = page.byName['hidden-follow'];
  const [leadKey, followKey] = [keyOf(lead), keyOf(follow)];
  const from = events.mark();
  const leadTab = await browser.newTab(lead);
  const leads = await events.wait((e) => e.url === leadKey && e.kind === 'say' && e.text.startsWith('This page leads'), 120_000, from);
  const extra = { leaderReady: leads !== null };
  if (leads !== null) {
    const followTab = await browser.newTab(follow);
    const hiddenAt = Date.now();
    const led = await events.wait((e) => e.url === followKey && e.kind === 'say' && e.text.startsWith('This page leads (after'), 600_000, from);
    extra.followerLedAfterMs = led === null ? null : led.rt - hiddenAt;
    const waited = Date.now() - hiddenAt;
    if (led !== null && waited < 190_000) await sleep(190_000 - waited);
    extra.leaderHiddenMs = Date.now() - hiddenAt;
    await browser.select(leadTab);
    const [leadResult, followResult] = await Promise.all([
      events.wait((e) => e.url === leadKey && e.kind === 'result', 300_000, from),
      events.wait((e) => e.url === followKey && e.kind === 'result', 300_000, from),
    ]);
    if (leadResult === null || followResult === null) await screenshot('hidden');
    extra.leaderVisibility = events.of(leadKey, from).filter((e) => e.kind === 'visibility').map((e) => `${e.visibility}@${e.rt - hiddenAt}`);
    report('hidden-lead', leadKey, from, leadResult, extra);
    report('hidden-follow', followKey, from, followResult, {});
    await browser.close(followTab);
  } else {
    await screenshot('hidden');
    report('hidden-lead', leadKey, from, null, extra);
  }
  await browser.close(leadTab);
}

async function main() {
  const server = await startServer(options.server, options.www);
  const listening = await collector(events);
  base = server.url;
  browser = options.browser === 'safari'
    ? new Safari()
    : new Xdo({ kind: options.browser, binary: options.binary, profile: join(tmpdir(), `s2-profile-${options.browser}`) });
  say(`${await browser.version()}; the test server at ${base}`);
  try {
    await browser.start('about:blank');
    if (parts.has('prerender')) {
      const attempts = Number(options.prerender);
      for (let i = 1; i <= attempts; i += 1) await prerender(i, i === 1 ? 8000 : 20000);
    }
    if (parts.has('scenarios')) {
      const chosen = options.scenarios === '' ? null : new Set(options.scenarios.split(','));
      const names = ['standings', 'rejections', 'devices', 'restrict', 'snapshot', 'offline', 'watch', 'notes', 'reload', 'back']
        .filter((name) => chosen === null || chosen.has(name));
      for (const name of names) {
        const times = name === 'back' ? Number(options.back) : 1;
        for (let i = 1; i <= times; i += 1) {
          const page = await fresh();
          await single(times > 1 ? `${name}#${i}` : name, page.byName[name], { back: name === 'back' });
        }
      }
    }
    if (parts.has('values')) {
      const page = await fresh();
      await single('values', page.byName.values, { timeout: 400_000 });
    }
    if (parts.has('hidden')) await hidden();
  } catch (error) {
    console.log(`DRIVER FAILED: ${error.stack}`);
    await screenshot('driver');
    outcomes.push({ name: 'driver', ok: false });
  } finally {
    await browser.quit();
    server.stop();
    listening.close();
  }
  const failed = outcomes.filter((o) => !o.ok);
  console.log(`SUMMARY ${outcomes.length - failed.length} of ${outcomes.length} passed${failed.length ? `; failed: ${failed.map((o) => o.name).join(', ')}` : ''}`);
  process.exit(failed.length === 0 ? 0 : 1);
}

main();
