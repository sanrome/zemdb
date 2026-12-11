// Reports what a probe page sees to the probe server (/ev), by sendBeacon. A pagehide is kept in
// sessionStorage and sent by the next document of the tab (or on pageshow from the bfcache), so
// that nothing is sent while the page goes away.
(function () {
  const page = location.pathname.split('/').pop() + location.search;
  let tab = sessionStorage.getItem('rep-tab');
  if (!tab) {
    tab = Math.random().toString(36).slice(2, 8);
    sessionStorage.setItem('rep-tab', tab);
  }
  const load = Math.random().toString(36).slice(2, 8);
  let seq = 0;
  window.rep = (o) => {
    const body = JSON.stringify(Object.assign({ page, tab, load, seq: seq++, t: Date.now() }, o));
    if (!navigator.sendBeacon('/ev', body)) {
      fetch('/ev', { method: 'POST', body, keepalive: true }).catch(() => {});
    }
  };
  const flush = () => {
    const pending = JSON.parse(sessionStorage.getItem('rep-pending') || '[]');
    sessionStorage.removeItem('rep-pending');
    for (const e of pending) {
      window.rep(Object.assign({ late: true }, e));
    }
  };
  const nav = performance.getEntriesByType('navigation')[0];
  window.rep({
    kind: 'load', navType: nav && nav.type, prerendering: document.prerendering,
    activationStart: nav && nav.activationStart, ua: navigator.userAgent,
    hasOpener: window.opener !== null, history: history.length,
  });
  flush();
  addEventListener('pageshow', (e) => {
    window.rep({ kind: 'pageshow', persisted: e.persisted });
    if (e.persisted) {
      flush();
    }
  });
  addEventListener('pagehide', (e) => {
    const pending = JSON.parse(sessionStorage.getItem('rep-pending') || '[]');
    pending.push({ kind: 'pagehide', persisted: e.persisted, ofPage: page, ofLoad: load, at: Date.now() });
    sessionStorage.setItem('rep-pending', JSON.stringify(pending));
  });
  document.addEventListener('prerenderingchange', () => window.rep({ kind: 'prerenderingchange' }));
})();
