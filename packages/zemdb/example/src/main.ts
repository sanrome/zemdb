// The page of the scenarios: it runs the scenario of its URL (`?scenario=…&run=…`) and leaves its
// outcome in `window.result`, `{ ok: true, … }` or `{ ok: false, why }`, and on the page.
import { scenarios, show } from './scenarios.js';

declare global {
  interface Window { result?: object }
}

const name = new URLSearchParams(location.search).get('scenario') ?? '';
const outcome = document.getElementById('outcome')!;

async function main(): Promise<object> {
  const scenario = scenarios[name];
  if (scenario === undefined) {
    throw new Error(`no scenario ${name}: ${Object.keys(scenarios).join(', ')}`);
  }
  outcome.textContent = `running ${name}`;
  return scenario();
}

main().then(
  (result) => { window.result = { ok: true, ...result }; },
  (error: unknown) => { window.result = { ok: false, why: String((error as Error)?.message ?? error) }; },
).finally(() => {
  outcome.textContent = show(window.result);
});
