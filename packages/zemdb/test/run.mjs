// The tests of the package in a browser, with Playwright: it builds the directory that the test
// server of the browser harness serves (the page of `test/www`; the package as `npm run build`
// leaves it in `dist/`, as `/dist/`; the package without its wasm, as `/broken/`; and the component
// of React of `test/react.mjs`, bundled with React as `react.js`), starts that
// server on it, and runs each case of the page (`test/www/page.js`) in a context of its own, with
// its own Origin Private File System.
//
// usage: node test/run.mjs [--browser chromium|firefox] [--server <binary>]
import { spawn } from 'node:child_process';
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
const CASES = ['open', 'refused', 'broken', 'api', 'watch', 'react'];
// The cases with no error on the console.
const QUIET = ['open', 'api', 'watch', 'react'];
const CASE_TIMEOUT_MS = 30000;
const SERVER_TIMEOUT_MS = 10000;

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
      default: usage(`unknown argument ${argv[i]}`);
    }
  }
  if (!['chromium', 'firefox'].includes(options.browser)) usage(`no browser ${options.browser}`);
  return options;
}

function usage(problem) {
  console.error(`${problem}\nusage: node test/run.mjs [--browser chromium|firefox] [--server <binary>]`);
  process.exit(2);
}

// The directory that the server serves, in a temporary directory.
function assemble() {
  if (!existsSync(join(root, 'dist/zemdb_bg.wasm'))) {
    throw new Error('dist/zemdb_bg.wasm is missing: build first (npm run build)');
  }
  const www = mkdtempSync(join(tmpdir(), 'zemdb-package-www-'));
  try {
    cpSync(join(here, 'www'), www, { recursive: true });
    cpSync(join(root, 'dist'), join(www, 'dist'), { recursive: true });
    cpSync(join(root, 'dist'), join(www, 'broken'), { recursive: true });
    rmSync(join(www, 'broken', 'zemdb_bg.wasm'));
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

// Runs `name` in a context of its own: its outcome, which `ok` says.
async function runCase(browser, url, name) {
  const context = await browser.newContext();
  try {
    const page = await context.newPage();
    const errors = [];
    page.on('pageerror', (error) => errors.push(String(error)));
    page.on('console', (message) => {
      if (message.type() === 'error') errors.push(message.text());
    });
    await page.goto(`${url}index.html?case=${name}&run=${randomUUID()}`);
    await page.waitForFunction(() => window.result !== undefined, null, { timeout: CASE_TIMEOUT_MS });
    const result = await page.evaluate(() => window.result);
    if (result.ok && QUIET.includes(name) && errors.length > 0) {
      return { ok: false, why: `errors on the console: ${errors.join(' | ')}` };
    }
    return result;
  } catch (error) {
    return { ok: false, why: String(error?.message ?? error) };
  } finally {
    await context.close();
  }
}

async function main() {
  const options = parse(process.argv.slice(2));
  const www = assemble();
  let server = null;
  let browser = null;
  let failed = 0;
  try {
    server = await startServer(options.server, www);
    browser = await playwright[options.browser].launch();
    for (const name of CASES) {
      const started = Date.now();
      const result = await runCase(browser, server.url, name);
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
  console.log(`${options.browser}: ${CASES.length - failed} of ${CASES.length} cases passed`);
  return failed === 0 ? 0 : 1;
}

main().then((code) => process.exit(code), (error) => {
  console.error(error);
  process.exit(1);
});
