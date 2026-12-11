// Paso S2 of Fase 4.5 (never merged): whether the Firefox of Playwright keeps a page in the
// bfcache, with its defaults and with some preferences, on two plain pages (probe/www). Run from
// tools/browser, so that it takes the Playwright of the harness:
//   node ../../spikes/fase4_5-s2/probe/pwff.mjs [firefox|webkit|chromium]
import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createRequire } from 'node:module';

const require = createRequire(join(process.cwd(), 'package.json'));
const playwright = require('playwright');
const www = join(dirname(fileURLToPath(import.meta.url)), 'www');
const kind = process.argv[2] ?? 'firefox';

const server = createServer(async (req, res) => {
  if (req.method === 'POST') {
    req.resume();
    res.writeHead(204).end();
    return;
  }
  try {
    const path = new URL(req.url, 'http://x').pathname;
    const body = await readFile(join(www, path));
    res.writeHead(200, { 'content-type': path.endsWith('.html') ? 'text/html' : 'text/javascript', 'cache-control': 'no-cache' });
    res.end(body);
  } catch {
    res.writeHead(404).end();
  }
});
await new Promise((resolve) => server.listen(9803, '127.0.0.1', resolve));
const base = 'http://127.0.0.1:9803/';

const variants = kind !== 'firefox' ? [{}] : [
  {},
  { 'fission.bfcacheInParent': true },
  { 'browser.sessionhistory.max_total_viewers': 8 },
  { 'fission.bfcacheInParent': true, 'browser.sessionhistory.max_total_viewers': 8 },
  { 'fission.autostart': false, 'browser.sessionhistory.max_total_viewers': 8 },
];
for (const prefs of variants) {
  for (const [headless, how] of [[true, 'goBack'], [false, 'goBack'], [false, 'keyboard'], [false, 'script']]) {
    let browser;
    try {
      browser = await playwright[kind].launch({ headless, firefoxUserPrefs: kind === 'firefox' ? prefs : undefined });
      const context = await browser.newContext();
      const page = await context.newPage();
      const seen = [];
      page.on('console', (m) => seen.push(m.text()));
      await page.goto(`${base}bf-a.html`);
      await page.evaluate(() => {
        window.__marker = 'kept';
        addEventListener('pageshow', (e) => console.log(`pageshow persisted=${e.persisted}`));
        addEventListener('pagehide', (e) => { sessionStorage.setItem('ph', String(e.persisted)); });
      });
      await page.goto(`${base}bf-b.html`);
      const pagehide = await page.evaluate(() => sessionStorage.getItem('ph'));
      let backError = '';
      if (how === 'goBack') {
        await page.goBack({ waitUntil: 'commit', timeout: 8000 }).catch((e) => { backError = ` goBack: ${e.message.split('\n')[0]}`; });
      } else if (how === 'keyboard') {
        await page.keyboard.press('Alt+ArrowLeft');
      } else {
        await page.evaluate(() => setTimeout(() => history.back(), 0));
      }
      await page.waitForTimeout(2000);
      const marker = await page.evaluate(() => window.__marker ?? 'gone');
      const nav = await page.evaluate(() => performance.getEntriesByType('navigation')[0]?.type);
      console.log(`PWBF ${kind} ${browser.version()} headless=${headless} back=${how} prefs=${JSON.stringify(prefs)}: `
        + `pagehide.persisted=${pagehide} marker=${marker} navType=${nav} url=${page.url()} console=${JSON.stringify(seen)}${backError}`);
    } catch (error) {
      console.log(`PWBF ${kind} headless=${headless} back=${how} prefs=${JSON.stringify(prefs)}: error ${error.message.split('\n')[0]}`);
    } finally {
      await browser?.close();
    }
  }
}
server.close();
