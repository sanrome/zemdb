// A browser of the scenarios, with Playwright: a context, whose tabs share the storage of the
// origin. Each connection to its socket is a tab (`src/bin/tab.rs`), of the page `page.ts`, which
// lives as long as the connection. What goes through it is in `src/browser.rs`.
//
// usage: node browser.mjs chromium|firefox <socket>
import { createServer } from 'node:net';
import { createRequire } from 'node:module';
import { createInterface } from 'node:readline';

const playwright = createRequire(new URL('../../../packages/zemdb/package.json', import.meta.url))('playwright');
const [kind, socket] = process.argv.slice(2);

// The CA of the proxy is of the test: a browser does not take it from the environment.
const browser = await playwright[kind].launch({ handleSIGTERM: false });
const context = await browser.newContext({ ignoreHTTPSErrors: true });
// The deadlines are those of the test.
context.setDefaultTimeout(0);

function serve(connection) {
  const say = (message) => connection.write(`${JSON.stringify(message)}\n`);
  const fail = (error) => {
    console.error(error);
    say({ Failed: String(error?.stack ?? error) });
  };
  // Of a test that kills the tab.
  let gone = false;
  connection.on('error', () => undefined);
  const tokens = [];
  const create = async () => {
    const page = await context.newPage();
    page.on('pageerror', fail);
    page.on('crash', () => fail('the page crashed'));
    page.on('console', (message) => console.log(`[${message.type()}] ${message.text()}`));
    await page.exposeFunction('token', (clientId) => new Promise((resolve) => {
      tokens.push(resolve);
      say({ Token: clientId });
    }));
    return page;
  };
  const created = create();
  connection.on('close', () => {
    gone = true;
    created.then((page) => page.close()).catch(console.error);
  });

  let setup;
  let loads = 0;
  const open = async (page, load) => {
    loads += 1;
    await load();
    return page.evaluate((given) => window.tab.start(given), setup);
  };
  const answer = async (page, ask) => {
    if (ask === 'Reload') return { Ok: await open(page, () => page.reload()) };
    const at = loads;
    try {
      return await page.evaluate((given) => window.tab.answer(given), ask);
    } catch (error) {
      // The page that wrote it is gone, and nobody has its end.
      if (at !== loads && ask.Write !== undefined) return { Err: 'OutcomeUnknown' };
      throw error;
    }
  };
  const take = async (message) => {
    if (message.Setup !== undefined) {
      setup = message.Setup;
      const page = await created;
      say({ Reply: { id: 0, answer: { Ok: await open(page, () => page.goto(`${setup.url}/page/`)) } } });
    } else if (message === 'Stop') {
      await (await created).evaluate(() => window.tab.stop());
      connection.end();
    } else if (message.Token !== undefined) {
      tokens.shift()(message.Token);
    } else {
      const { id, ask } = message.Order;
      say({ Reply: { id, answer: await answer(await created, ask) } });
    }
  };
  createInterface({ input: connection }).on('line', (line) => {
    take(JSON.parse(line)).catch((error) => {
      if (!gone) fail(error);
    });
  });
}

process.on('SIGTERM', () => browser.close().then(() => process.exit(0)));
createServer(serve).listen(socket, () => console.log('ready for tabs'));
