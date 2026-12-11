// Paso S2 of Fase 4.5 (never merged): the script that the proxy of the spike injects into each
// page of the harness (a classic script, right after `<meta charset>`), so that the driver sees
// what a person would see. It sends to the proxy, with `navigator.sendBeacon` to /__s2/ev:
//   - `load`: each load of a document, with how it was navigated to;
//   - `pageshow` (and whether the page came from the bfcache);
//   - `pagehide`, with `persisted`: kept in sessionStorage and sent by the next document of the
//     tab, or once the page comes back from the bfcache, so that nothing goes out while the page
//     goes away;
//   - the console of the page (`console.*`), and its uncaught errors;
//   - what the page shows: its status, the notes of the step in course and its list of steps;
//   - its result, `window.harnessResult`, once `data-status` is set on the body;
//   - in acceptance.html, the links of the suites with the run id of the page.
// It adds no `unload` or `beforeunload` listener, and it changes nothing of the page. In a page
// whose URL ends in #s2back it can call history.back() when the driver says so (/__s2/cmd).
(() => {
  if (window.__s2probe) {
    return;
  }
  window.__s2probe = true;
  const PENDING = 's2-pending';
  const random = () => Math.random().toString(36).slice(2, 10);
  const store = (() => {
    try {
      return window.sessionStorage;
    } catch {
      return null;
    }
  })();
  let tab = store?.getItem('s2-tab');
  if (!tab) {
    tab = random();
    store?.setItem('s2-tab', tab);
  }
  const load = random();
  const page = location.pathname.replace(/^\//, '') + location.search;
  let seq = 0;
  const send = (event) => {
    const body = JSON.stringify({ tab, load, page, seq: seq++, t: Date.now(), ...event });
    try {
      if (body.length < 60000 && navigator.sendBeacon('/__s2/ev', body)) {
        return;
      }
    } catch {
      // Sent below.
    }
    fetch('/__s2/ev', { method: 'POST', body, keepalive: body.length < 60000 }).catch(() => {});
  };
  const pending = () => {
    try {
      return JSON.parse(store?.getItem(PENDING) ?? '[]');
    } catch {
      return [];
    }
  };
  const flush = () => {
    const events = pending();
    store?.removeItem(PENDING);
    for (const event of events) {
      send({ late: true, ...event });
    }
  };
  const nav = performance.getEntriesByType('navigation')[0];
  send({
    kind: 'load',
    navType: nav?.type ?? null,
    prerendering: document.prerendering ?? null,
    activationStart: nav?.activationStart ?? null,
    hasOpener: window.opener !== null,
    windowName: window.name,
    historyLength: history.length,
    visibility: document.visibilityState,
    ua: navigator.userAgent,
  });
  flush();
  addEventListener('pageshow', (event) => {
    send({ kind: 'pageshow', persisted: event.persisted, visibility: document.visibilityState });
    if (event.persisted) {
      flush();
    }
  });
  addEventListener('pagehide', (event) => {
    try {
      const events = pending();
      events.push({ kind: 'pagehide', persisted: event.persisted, ofLoad: load, ofPage: page, at: Date.now() });
      store?.setItem(PENDING, JSON.stringify(events));
    } catch {
      // Nothing to keep it in.
    }
  });
  addEventListener('error', (event) => send({ kind: 'pageerror', text: String(event.message) }));
  addEventListener('unhandledrejection', (event) => send({ kind: 'pageerror', text: `unhandled rejection: ${event.reason}` }));
  for (const level of ['log', 'info', 'warn', 'error', 'debug']) {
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

  const watch = () => {
    const status = document.getElementById('status');
    const notes = document.getElementById('notes');
    const steps = document.getElementById('steps');
    let lastStatus = null;
    const seenSteps = new Set();
    const report = () => {
      if (status !== null && status.textContent !== lastStatus) {
        lastStatus = status.textContent;
        send({ kind: 'status', text: lastStatus });
      }
      if (steps !== null) {
        for (const item of steps.children) {
          if (!seenSteps.has(item.textContent)) {
            seenSteps.add(item.textContent);
            send({ kind: 'step', text: item.textContent });
          }
        }
      }
      if (document.body?.dataset.status !== undefined && !reportedResult) {
        reportedResult = true;
        send({ kind: 'result', status: document.body.dataset.status, result: window.harnessResult ?? null });
      }
    };
    let reportedResult = false;
    if (status !== null) {
      new MutationObserver(report).observe(status, { childList: true, characterData: true, subtree: true });
    }
    if (steps !== null) {
      new MutationObserver(report).observe(steps, { childList: true, subtree: true });
    }
    if (notes !== null) {
      new MutationObserver((records) => {
        for (const record of records) {
          for (const node of record.addedNodes) {
            send({ kind: 'note', text: node.textContent });
          }
        }
      }).observe(notes, { childList: true });
    }
    new MutationObserver(report).observe(document.body, { attributes: true, attributeFilter: ['data-status'] });
    report();
    const links = [...document.querySelectorAll('a[data-suites]')];
    if (links.length > 0) {
      send({
        kind: 'links',
        run: document.getElementById('run')?.textContent ?? null,
        links: links.map((link) => ({ suites: link.dataset.suites, href: link.href, target: link.target, rel: link.rel })),
      });
    }
  };
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', watch);
  } else {
    watch();
  }
  // Only in a page whose URL ends in #s2back (away.html, when the driver goes back by script):
  // asks the proxy every 250 ms whether to go back, and then calls history.back().
  if (location.hash === '#s2back') {
    const timer = setInterval(() => {
      fetch(`/__s2/cmd?tab=${tab}`, { cache: 'no-store' }).then((r) => r.json()).then((cmd) => {
        if (cmd.cmd === 'back') {
          clearInterval(timer);
          send({ kind: 'console', level: 'info', text: 's2 history.back()' });
          history.back();
        }
      }).catch(() => {});
    }, 250);
  }
})();
