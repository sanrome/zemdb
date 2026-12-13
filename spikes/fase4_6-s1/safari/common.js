// Spike: logging to the server, from a page or a Worker.
export const params = new URLSearchParams(self.location.search);
export const run = params.get('run') ?? 'x';
export const start = Date.now();
export function log(who, what, extra = {}) {
  const vis = typeof document !== 'undefined' ? document.visibilityState : undefined;
  fetch('/log', {
    method: 'POST', keepalive: true,
    body: JSON.stringify({ run, who, what, sinceStart: Date.now() - start, vis, ...extra }),
  }).catch(() => {});
}
// A timer every `ms` that logs how late it fired.
export function ticker(who, ms) {
  let expected = Date.now() + ms;
  const tick = () => {
    const late = Date.now() - expected;
    log(who, 'tick', { late });
    expected = Date.now() + ms;
    setTimeout(tick, ms);
  };
  setTimeout(tick, ms);
}
