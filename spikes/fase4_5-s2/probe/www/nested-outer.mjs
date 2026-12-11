try {
  if (typeof Worker === 'undefined') {
    postMessage({ ok: false, error: 'no Worker in a Worker' });
  } else {
    const inner = new Worker('nested-inner.mjs', { name: 'inner', type: 'module' });
    inner.onmessage = (e) => postMessage({ ok: true, inner: e.data });
    inner.onerror = (e) => postMessage({ ok: false, error: 'inner error: ' + e.message });
    inner.postMessage('ping');
  }
} catch (e) {
  postMessage({ ok: false, error: String(e) });
}
