// The tests of the package in a browser, with Playwright: it builds the directory that the test
// server of the browser harness serves (the page of `test/www`; the package as `npm run build`
// leaves it in `dist/`, as `/dist/`; the package without its wasm, as `/broken/`; and the component
// of React of `test/react.mjs`, bundled with React as `react.js`), starts that
// server on it, and runs each case of the page (`test/www/page.js`) in a context of its own, with
// its own Origin Private File System. A case may open a second page (`window.open`), whose console
// the runner watches too. A case that asks on its console `package away` is taken to another page
// and back, and if it has a second page, the runner asks it to write (`window.led`) while the
// first is away; one that asks `package lifecycle frozen` or `package lifecycle active`, its
// second page is given that state through CDP (`Page.setWebLifecycleState`), and with
// `package lifecycle closed` it is closed; the first page is told (`window.lifecycleSet`). Some cases run only in Chromium, each in a browser of its own
// (OWN), as the harness of the browser does: `away` and `relay` in the Chromium of Playwright with
// its bfcache (Playwright turns it off; Firefox keeps no page with Web Locks in its bfcache), and
// `frozen` in a Chromium that the runner starts and reaches through CDP, whose pages Playwright
// does not keep awake (its emulation of the focus, in its own contexts, keeps Chromium from
// freezing them).
//
// It also runs the scenarios of the reference app (`example/`), which it builds with `vite build`
// into the directory that the server serves, as `/example/`: each case `ranking-<scenario>` loads
// `example/index.html?scenario=<scenario>`. Of them, `ranking-back` runs only in Chromium, in the
// browser with its bfcache, and is taken to another page and back as `away` is.
//
// The case `values` takes its values at random from a seed, which it says, also if it does not
// end in time (the runner says what its page shows); `--seed` gives it one, below 2^32, to run it
// again with the same values.
//
// With `--serve`, it runs no case: it builds the directory, with the reference app, starts the
// server on it, and prints the URL of the page of the acceptance by hand (`test/www/acceptance.html`,
// for the step S2 in Safari) until it is stopped (Ctrl-C).
//
// usage: node test/run.mjs [--browser chromium|firefox] [--server <binary>] [--case <name>] [--seed <n>] [--serve]
import { spawn, spawnSync } from 'node:child_process';
import { cpSync, existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { randomUUID } from 'node:crypto';
import { buildSync } from 'esbuild';
import playwright from 'playwright';

const here = fileURLToPath(new URL('.', import.meta.url));
const root = join(here, '..');
const CASES = [
  'open', 'refused', 'broken', 'api', 'watch', 'react', 'away', 'freeze', 'hidden', 'crash',
  'frozen', 'deadline', 'relay', 'values', 'released', 'rounds',
  ...['standings', 'rejections', 'devices', 'restrict', 'snapshot', 'offline', 'watch', 'notes', 'reload', 'back']
    .map((scenario) => `ranking-${scenario}`),
];
// The cases that run only in Chromium, each with the browser it runs in.
const OWN = { away: 'bfcache', relay: 'bfcache', frozen: 'freezable', 'ranking-back': 'bfcache' };
// The cases with no error on the console, of either page.
const QUIET = [
  'open', 'api', 'watch', 'react', 'away', 'freeze', 'hidden', 'frozen', 'deadline', 'relay', 'values',
  ...CASES.filter((name) => name.startsWith('ranking-')),
];
const CASE_TIMEOUT_MS = 30000;
// A scenario of the reference app waits up to 30 s for each thing that the workers do on their own.
const SCENARIO_TIMEOUT_MS = 120000;
// The cases with the time of a scenario.
const SLOW = ['values'];
const SERVER_TIMEOUT_MS = 10000;
const BROWSER_TIMEOUT_MS = 30000;

function parse(argv) {
  const options = {
    browser: 'chromium',
    server: join(root, '../../tools/browser/target/debug/zemdb-browser-server'),
  };
  for (let i = 0; i < argv.length; i += 1) {
    const value = () => {
      if (argv[i + 1] === undefined) usage(`${argv[i]} needs a value`);
      i += 1;
      return argv[i];
    };
    switch (argv[i]) {
      case '--browser': options.browser = value(); break;
      case '--server': options.server = value(); break;
      case '--case': options.only = value(); break;
      case '--seed': options.seed = value(); break;
      case '--serve': options.serve = true; break;
      default: usage(`unknown argument ${argv[i]}`);
    }
  }
  if (!['chromium', 'firefox'].includes(options.browser)) usage(`no browser ${options.browser}`);
  if (options.only !== undefined && !CASES.includes(options.only)) usage(`no case ${options.only}`);
  if (options.seed !== undefined && !(/^\d{1,10}$/.test(options.seed) && Number(options.seed) < 2 ** 32)) {
    usage(`no seed ${options.seed}: an integer below 2^32`);
  }
  return options;
}

function usage(problem) {
  console.error(`${problem}\nusage: node test/run.mjs [--browser chromium|firefox] [--server <binary>] [--case <name>] [--seed <n>] [--serve]`);
  process.exit(2);
}

// The directory that the server serves, in a temporary directory, with the reference app if
// `example`.
function assemble(example) {
  if (!existsSync(join(root, 'dist/zemdb_bg.wasm'))) {
    throw new Error('dist/zemdb_bg.wasm is missing: build first (npm run build)');
  }
  const www = mkdtempSync(join(tmpdir(), 'zemdb-package-www-'));
  try {
    cpSync(join(here, 'www'), www, { recursive: true });
    cpSync(join(root, 'dist'), join(www, 'dist'), { recursive: true });
    cpSync(join(root, 'dist'), join(www, 'broken'), { recursive: true });
    rmSync(join(www, 'broken', 'zemdb_bg.wasm'));
    // The reference app, over the package as `npm run build` left it, installed by its path.
    if (example) {
      const app = join(root, 'example');
      if (!existsSync(join(app, 'node_modules', 'vite'))) {
        throw new Error('example/node_modules is missing: install it first (npm ci in example/)');
      }
      const built = spawnSync('npx', ['vite', 'build', '--outDir', join(www, 'example'), '--emptyOutDir', '--logLevel', 'warn'], {
        cwd: app, stdio: 'inherit',
      });
      if (built.status !== 0) throw new Error(`vite build of the example failed (${built.error?.message ?? built.status})`);
    }
    // In development, React says on the console what it warns of.
    buildSync({
      entryPoints: [join(here, 'react.mjs')],
      bundle: true,
      format: 'esm',
      outfile: join(www, 'react.js'),
      define: { 'process.env.NODE_ENV': '"development"' },
      logLevel: 'warning',
    });
  } catch (error) {
    rmSync(www, { recursive: true, force: true });
    throw error;
  }
  return www;
}

// Starts the test server on `www`: resolves with its URL once it listens, and a `stop` that
// closes its standard input, which stops it, and resolves to whether it stopped with success.
function startServer(binary, www) {
  return new Promise((resolve, reject) => {
    const child = spawn(binary, ['--www', www], { stdio: ['pipe', 'pipe', 'inherit'] });
    const exit = new Promise((resolveExit) => child.on('exit', (code, signal) => resolveExit({ code, signal })));
    child.on('error', (error) => reject(new Error(`the test server did not start: ${error.message}`)));
    exit.then(({ code, signal }) => reject(new Error(`the test server exited (${signal ?? code}) before it listened`)));
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
      reject(new Error('the test server did not listen in time'));
    }, SERVER_TIMEOUT_MS);
    createInterface({ input: child.stdout }).on('line', (line) => {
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
            new Promise((r) => { stopTimer = setTimeout(() => r(null), SERVER_TIMEOUT_MS); }),
          ]);
          clearTimeout(stopTimer);
          if (stopped === null) child.kill('SIGKILL');
          return stopped !== null && stopped.code === 0;
        },
      });
    });
  });
}

// Does what the first page of `pages` asks on its console: takes it to another page and back from
// the bfcache, once (`away`), with a write of its second page while it is away; and sets the
// lifecycle state of its second page (`lifecycle`).
function serve(pages, url, errors) {
  let away = false;
  return async (text) => {
    if (!text.startsWith('package ')) {
      return;
    }
    const { first, second } = pages;
    try {
      if (text === 'package away' && !away) {
        away = true;
        await first.goto(new URL('away.html', url).href);
        try {
          await second?.evaluate(() => window.led());
        } finally {
          await first.goBack({ waitUntil: 'commit' });
        }
      } else if (text.startsWith('package lifecycle ')) {
        const state = text.slice('package lifecycle '.length);
        let said = state;
        try {
          if (second === undefined) throw new Error('there is no second page');
          if (state === 'closed') {
            await second.close({ runBeforeUnload: false });
          } else {
            pages.cdp ??= await second.context().newCDPSession(second);
            await pages.cdp.send('Page.setWebLifecycleState', { state });
          }
        } catch (error) {
          said = `not set: ${error.message}`;
        }
        await first.evaluate((answer) => window.lifecycleSet(answer), said);
      }
    } catch (error) {
      errors.push(`the runner: ${text}: ${error.message}`);
    }
  };
}

// Runs `name` in `context`: its outcome, which `ok` says.
async function runCase(context, url, name, seed) {
  const errors = [];
  let page = null;
  try {
    page = await context.newPage();
    const pages = { first: page };
    const asked = serve(pages, url, errors);
    const watch = (watched, which) => {
      watched.on('pageerror', (error) => errors.push(`${which}${String(error)}`));
      watched.on('console', (message) => {
        if (message.type() === 'error') errors.push(`${which}${message.text()}`);
        if (watched === page) void asked(message.text());
      });
    };
    watch(page, '');
    context.on('page', (opened) => {
      if (opened === page) return;
      pages.second = opened;
      watch(opened, '(second page) ');
    });
    const scenario = name.startsWith('ranking-') ? name.slice('ranking-'.length) : null;
    const path = scenario === null ? `index.html?case=${name}` : `example/index.html?scenario=${scenario}`;
    const seeded = name === 'values' && seed !== undefined ? `&seed=${seed}` : '';
    await page.goto(`${url}${path}&run=${randomUUID()}${seeded}`);
    // By time: a page of the Chromium reached through CDP, without the focus, runs no animation frame.
    const timeout = scenario === null && !SLOW.includes(name) ? CASE_TIMEOUT_MS : SCENARIO_TIMEOUT_MS;
    await page.waitForFunction(() => window.result !== undefined, null, { timeout, polling: 100 });
    const result = await page.evaluate(() => window.result);
    if (result.ok && QUIET.includes(name) && errors.length > 0) {
      return { ok: false, why: `errors on the console: ${errors.join(' | ')}` };
    }
    return result;
  } catch (error) {
    const said = errors.length > 0 ? ` (on the console: ${errors.join(' | ')})` : '';
    // What the page shows, as `values` its seed while it runs.
    const shown = await page?.textContent('#outcome', { timeout: 1000 }).catch(() => null);
    const showing = shown ? ` (the page shows: ${shown})` : '';
    return { ok: false, why: `${String(error?.message ?? error)}${showing}${said}` };
  } finally {
    // The network of the server is one for every case: a case cut short with it down (by the
    // timeout) would leave it down for the next ones.
    await fetch(new URL('harness/network', url), {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: '{"up":true}',
    }).catch(() => {});
  }
}

// A context for `name`, in `browser` or in a browser of its own (OWN), and what closes it.
async function contextFor(name, browser) {
  if (OWN[name] === 'freezable') {
    return freezable();
  }
  // The Chromium of Playwright with its bfcache, not its shell without a window, which has none.
  const own = OWN[name] === 'bfcache'
    ? await playwright.chromium.launch({
      executablePath: playwright.chromium.executablePath(),
      ignoreDefaultArgs: ['--disable-back-forward-cache'],
    })
    : null;
  const context = await (own ?? browser).newContext();
  return { context, close: () => (own === null ? context.close() : own.close()) };
}

// A Chromium that the runner starts, without a window, and reaches through CDP without the
// defaults of Playwright, so that it can freeze its pages; its default context, and what stops it,
// with its helpers and its profile.
async function freezable() {
  const profile = mkdtempSync(join(tmpdir(), 'zemdb-package-chromium-'));
  const args = [
    '--headless', `--user-data-dir=${profile}`, '--remote-debugging-port=0', '--no-first-run',
    '--no-default-browser-check', '--no-sandbox', '--disable-popup-blocking', 'about:blank',
  ];
  // In a process group of its own, which `close` ends whole.
  const child = spawn(playwright.chromium.executablePath(), args, { stdio: ['ignore', 'ignore', 'pipe'], detached: true });
  // Also if it did not start, which gives no `exit`.
  const exit = new Promise((resolve) => {
    child.on('exit', resolve);
    child.on('error', resolve);
  });
  const end = (signal) => {
    try {
      process.kill(-child.pid, signal);
    } catch {
      // The group already ended.
    }
  };
  let connected = null;
  const close = async () => {
    await connected?.close().catch(() => {});
    end('SIGTERM');
    let timer;
    const stopped = await Promise.race([
      exit.then(() => true),
      new Promise((resolve) => { timer = setTimeout(() => resolve(false), BROWSER_TIMEOUT_MS); }),
    ]);
    clearTimeout(timer);
    end('SIGKILL');
    if (!stopped) await exit;
    rmSync(profile, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  };
  try {
    const endpoint = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('the Chromium to freeze did not start')), BROWSER_TIMEOUT_MS);
      let said = '';
      child.stderr.on('data', (chunk) => {
        said += chunk;
        const listening = /DevTools listening on (ws:\/\/\S+)/.exec(said);
        if (listening !== null) {
          clearTimeout(timer);
          resolve(listening[1]);
        }
      });
      child.on('error', (error) => {
        clearTimeout(timer);
        reject(error);
      });
    });
    connected = await playwright.chromium.connectOverCDP(endpoint, { noDefaults: true });
    return { context: connected.contexts()[0], close };
  } catch (error) {
    await close();
    throw error;
  }
}

// Serves the page of the acceptance by hand until the process is stopped.
async function serveByHand(options) {
  const www = assemble(true);
  try {
    const server = await startServer(options.server, www);
    console.log(`the acceptance by hand: ${server.url}acceptance.html (Ctrl-C stops it)`);
    await new Promise((resolve) => {
      process.once('SIGINT', resolve);
      process.once('SIGTERM', resolve);
    });
    return (await server.stop()) ? 0 : 1;
  } finally {
    rmSync(www, { recursive: true, force: true });
  }
}

async function main() {
  const options = parse(process.argv.slice(2));
  if (options.serve) return serveByHand(options);
  const cases = CASES.filter((name) => (options.browser === 'chromium' || OWN[name] === undefined)
    && (options.only === undefined || name === options.only));
  const www = assemble(cases.some((name) => name.startsWith('ranking-')));
  let server = null;
  let browser = null;
  let failed = 0;
  try {
    server = await startServer(options.server, www);
    browser = await playwright[options.browser].launch();
    for (const name of cases) {
      const started = Date.now();
      // A browser of its own that does not start, or does not stop, fails its case only.
      const result = await contextFor(name, browser).then(
        ({ context, close }) => runCase(context, server.url, name, options.seed).then(
          (outcome) => close().then(() => outcome, (error) => ({ ok: false, why: `the browser did not close: ${error.message}` })),
        ),
        (error) => ({ ok: false, why: `no browser: ${error.message}` }),
      );
      const took = `${Date.now() - started} ms`;
      if (result.ok) {
        const { ok, ...said } = result;
        console.log(`ok ${name} (${took}) ${JSON.stringify(said)}`);
      } else {
        failed += 1;
        console.log(`FAIL ${name} (${took}): ${result.why ?? JSON.stringify(result)}`);
      }
    }
  } finally {
    await browser?.close();
    if (server !== null && !(await server.stop())) {
      console.log('FAIL the test server did not stop with success');
      failed += 1;
    }
    rmSync(www, { recursive: true, force: true });
  }
  console.log(`${options.browser}: ${cases.length - failed} of ${cases.length} cases passed`);
  return failed === 0 ? 0 : 1;
}

main().then((code) => process.exit(code), (error) => {
  console.error(error);
  process.exit(1);
});
