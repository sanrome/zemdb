// Paso S2 of Fase 4.6 (never merged): the script that assemble.mjs adds to each page of the
// directory that the test server serves, first, before the scripts of the page, so that the
// driver sees what a person would see. It sends to the collector of the driver (port 9803 of the
// same host), with `navigator.sendBeacon`:
//   - `load`: each load of a document, with how it was navigated to, and whether it is being
//     prerendered;
//   - `pageshow` (and whether the page came from the bfcache), `pagehide` (with `persisted`) and
//     each change of visibility;
//   - the console of the page and its uncaught errors;
//   - what the page shows (`#outcome` and `#say`), each time it changes;
//   - its result, `window.result`, once it is set;
//   - in acceptance.html, its run id and its links.
// It adds no `unload` or `beforeunload` listener. In acceptance.html it asks the collector, every
// 500 ms, whether to click the link of the prerender, as a person would.
(() => {
  if (window.__s2probe) return;
  window.__s2probe = true;
  const collector = `${location.protocol}//${location.hostname}:9803`;
  const random = () => Math.random().toString(36).slice(2, 10);
  let tab = null;
  try {
    tab = sessionStorage.getItem('s2-tab');
    if (!tab) {
      tab = random();
      sessionStorage.setItem('s2-tab', tab);
    }
  } catch {
    tab = random();
  }
  const load = random();
  const url = location.pathname + location.search;
  let seq = 0;
  const send = (event) => {
    const body = JSON.stringify({ tab, load, url, seq: seq++, t: Date.now(), ...event });
    try {
      if (navigator.sendBeacon(`${collector}/ev`, body)) return;
    } catch {
      // Sent below.
    }
    fetch(`${collector}/ev`, { method: 'POST', body, keepalive: true, mode: 'no-cors' }).catch(() => {});
  };
  const nav = performance.getEntriesByType('navigation')[0];
  send({
    kind: 'load',
    navType: nav?.type ?? null,
    prerendering: document.prerendering ?? null,
    activationStart: nav?.activationStart ?? null,
    visibility: document.visibilityState,
    ua: navigator.userAgent,
  });
  addEventListener('pageshow', (event) => send({ kind: 'pageshow', persisted: event.persisted, visibility: document.visibilityState }));
  addEventListener('pagehide', (event) => send({ kind: 'pagehide', persisted: event.persisted }));
  document.addEventListener('visibilitychange', () => send({ kind: 'visibility', visibility: document.visibilityState }));
  document.addEventListener('prerenderingchange', () => send({ kind: 'activated', activationStart: nav?.activationStart ?? null }));
  addEventListener('error', (event) => send({ kind: 'pageerror', text: String(event.message) }));
  addEventListener('unhandledrejection', (event) => send({ kind: 'pageerror', text: `unhandled rejection: ${event.reason}` }));
  for (const level of ['log', 'info', 'warn', 'error']) {
    const original = console[level];
    console[level] = function (...args) {
      try {
        send({ kind: 'console', level, text: args.map((arg) => (typeof arg === 'string' ? arg : String(arg))).join(' ') });
      } catch {
        // The console goes on.
      }
      return original.apply(this, args);
    };
  }
  let reported = false;
  const shown = {};
  const report = () => {
    for (const id of ['outcome', 'say']) {
      const text = document.getElementById(id)?.textContent ?? null;
      if (text !== null && text !== shown[id]) {
        shown[id] = text;
        send({ kind: id, text: text.slice(0, 4000) });
      }
    }
    if (!reported && window.result !== undefined) {
      reported = true;
      let result;
      try {
        result = JSON.parse(JSON.stringify(window.result));
      } catch {
        result = { ok: window.result?.ok, why: String(window.result?.why) };
      }
      send({ kind: 'result', result });
    }
  };
  const watch = () => {
    new MutationObserver(report).observe(document.body, { childList: true, characterData: true, subtree: true });
    setInterval(report, 250);
    report();
    if (location.pathname.endsWith('/acceptance.html')) {
      send({
        kind: 'links',
        run: document.getElementById('run')?.textContent ?? null,
        rules: document.getElementById('rules')?.textContent ?? null,
        links: [...document.querySelectorAll('a')].map((a) => ({
          name: a.dataset.case ?? a.id ?? '', text: a.textContent.trim(), href: a.href,
        })),
      });
      const timer = setInterval(() => {
        fetch(`${collector}/cmd?tab=${tab}`, { cache: 'no-store' }).then((r) => r.json()).then(({ cmd }) => {
          if (cmd === 'prerender') {
            clearInterval(timer);
            send({ kind: 'console', level: 'info', text: 's2: click on the link of the prerender' });
            document.getElementById('prerender').click();
          }
        }).catch(() => {});
      }, 500);
    }
  };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', watch);
  else watch();
})();
