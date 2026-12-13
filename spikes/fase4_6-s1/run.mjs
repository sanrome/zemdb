// Spike runner: the Vite app in dev (with and without exclude) and build+preview, in the
// browsers given (chromium, firefox), by Playwright. Prints one JSON line per case.
import { spawn, execSync } from 'node:child_process';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const require = createRequire(import.meta.url);
const pw = require(process.env.PLAYWRIGHT ?? 'playwright');
const here = path.dirname(fileURLToPath(import.meta.url));
const browsers = (process.argv[2] ?? 'chromium').split(',');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function serve(app, args, env, port) {
  const child = spawn('npx', ['vite', ...args], { cwd: app, detached: true, env: { ...process.env, ...env }, stdio: ['ignore', 'pipe', 'pipe'] });
  let log = '';
  child.stdout.on('data', (d) => { log += d; });
  child.stderr.on('data', (d) => { log += d; });
  for (let i = 0; i < 100; i++) {
    try { await fetch(`http://localhost:${port}/`); return { child, log: () => log }; } catch { await sleep(200); }
  }
  throw new Error(`vite did not start: ${log}`);
}

async function probe(name, port) {
  const browser = await pw[name].launch();
  const page = await browser.newPage();
  const requests = [];
  page.on('response', (r) => requests.push(`${r.status()} ${new URL(r.url()).pathname}`));
  const errors = [];
  page.on('pageerror', (e) => errors.push(String(e)));
  page.on('console', (m) => { if (m.type() === 'error') errors.push(m.text()); });
  await page.goto(`http://localhost:${port}/`);
  let result;
  try {
    await page.waitForFunction(() => window.spikeResult !== undefined, null, { timeout: 30000 });
    result = await page.evaluate(() => window.spikeResult);
  } catch (e) { result = { timeout: String(e) }; }
  await browser.close();
  return { result, errors, requests: requests.filter((r) => /wasm|worker|zemdb/.test(r)) };
}

const cases = [];
for (const app of ['app', 'app-tgz']) {
  for (const env of [{}, { SPIKE_EXCLUDE: '1' }, { SPIKE_ALLOW: '1' }, { SPIKE_ALLOW: '1', SPIKE_EXCLUDE: '1' }]) {
    if (app === 'app-tgz' && env.SPIKE_ALLOW) continue;
    cases.push({ app, mode: 'dev', env, args: ['--force'], port: 5173 });
  }
  cases.push({ app, mode: 'build+preview', env: {}, args: ['preview'], port: 4173, build: true });
  cases.push({ app, mode: 'build+preview', env: { SPIKE_WORKER_ES: '1' }, args: ['preview'], port: 4173, build: true });
}
const only = process.env.SPIKE_ONLY;
for (const c of cases) {
  const dir = path.join(here, c.app);
  const label = `${c.app} ${c.mode} ${JSON.stringify(c.env)}`;
  if (only && !label.includes(only)) continue;
  if (c.build) {
    try {
      execSync('rm -rf dist && npx vite build', { cwd: dir, env: { ...process.env, ...c.env }, stdio: 'pipe' });
      console.log(JSON.stringify({ label, dist: execSync('find dist -type f -printf "%s %p\\n"', { cwd: dir }).toString() }));
    } catch (e) {
      console.log(JSON.stringify({ label, buildFailed: String(e.stderr ?? e).slice(0, 600) }));
      continue;
    }
  }
  const server = await serve(dir, c.args, c.env, c.port);
  for (const name of browsers) {
    const out = await probe(name, c.port);
    console.log(JSON.stringify({ label, browser: name, ...out }));
  }
  process.kill(-server.child.pid, 'SIGTERM');
  const log = server.log().trim();
  if (log) console.log(JSON.stringify({ label, viteLog: log.slice(0, 600) }));
  await sleep(1500);
}
