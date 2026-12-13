// Spike: question 2 by safaridriver (WebDriver over HTTP), which can bring a tab back to the
// front: the lead tab, then the follow tab in front of it; after `hidden` s, the lead tab again.
const [mode, hidden = '420'] = process.argv.slice(2);
const base = 'http://127.0.0.1:4444';
const call = async (method, path, body) => {
  const res = await fetch(`${base}${path}`, { method, headers: { 'content-type': 'application/json' }, body: body && JSON.stringify(body) });
  const json = await res.json();
  if (!res.ok) throw new Error(`${method} ${path}: ${JSON.stringify(json)}`);
  return json.value;
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const run = `${mode}-driver-${Date.now()}`;
const { sessionId: id } = await call('POST', '/session', { capabilities: { alwaysMatch: { browserName: 'safari' } } });
const site = 'http://127.0.0.1:8090';
try {
  await call('POST', `/session/${id}/url`, { url: `${site}/tab.html?who=lead&run=${run}&mode=${mode}&after=180` });
  const lead = await call('GET', `/session/${id}/window`);
  await sleep(3000);
  const { handle: follow } = await call('POST', `/session/${id}/window/new`, { type: 'tab' });
  await call('POST', `/session/${id}/window`, { handle: follow });
  await call('POST', `/session/${id}/url`, { url: `${site}/tab.html?who=follow&run=${run}` });
  console.log(`${new Date().toISOString()} ${run}: follow in front`);
  await sleep(Number(hidden) * 1000);
  await call('POST', `/session/${id}/window`, { handle: lead });
  console.log(`${new Date().toISOString()} ${run}: lead back in front`);
  await fetch(`${site}/log`, { method: 'POST', body: JSON.stringify({ run, who: 'driver', what: 'lead to front' }) });
  await sleep(120000);
} finally {
  await call('DELETE', `/session/${id}`);
}
