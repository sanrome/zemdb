const ch = new BroadcastChannel('s2-pr');
ch.postMessage({ from: 'worker-b', t: Date.now() });
postMessage({ what: 'started', t: Date.now() });
if (self.navigator.locks) {
  navigator.locks.request('s2-pr-lock', async () => {
    postMessage({ what: 'lock granted', t: Date.now() });
    fetch('/ev', { method: 'POST', body: JSON.stringify({ kind: 'pr-worker-lock-fetch', t: Date.now() }) });
    await new Promise((r) => setTimeout(r, 60000));
  });
}
