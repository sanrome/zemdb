// The script of the Worker of the SDK, which the page creates as a module: it loads the module of
// the client (`zemdb_bg.wasm`, next to this script) and starts its entry point, which takes each
// message of the page from then on.
//
// A message without a listener is lost, and the page may post its first commands before the
// module loads: they are kept from the first line, and given to the entry point first, in their
// order. The load waits in a function, not at the top level: a bundler may emit this script as a
// classic script (an `iife`), which has no top-level `await`.
//
// If the module does not load, or the entry point does not start, the error is thrown in a task
// of its own: a rejected promise would only reach the console of the Worker, and an uncaught
// error reaches the page as the `error` event of the Worker, which ends it there.
import init, { start } from './zemdb.js';

const early: unknown[] = [];
const keep = (event: MessageEvent): void => {
  early.push(event.data);
};
addEventListener('message', keep);

async function load(): Promise<void> {
  await init({ module_or_path: new URL('./zemdb_bg.wasm', import.meta.url) });
  // No message comes between the two: each comes in a task of its own. The entry point takes
  // them out of the list, which keeps none of them from then on.
  removeEventListener('message', keep);
  start(early.splice(0));
}

load().catch((error: unknown) => {
  setTimeout(() => {
    throw error;
  });
});
