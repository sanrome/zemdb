// The events of the page that terminate the Worker and open another one (DC50): `pagehide` and the
// `pageshow` of a page back from the back/forward cache; `freeze` and `resume` (Chromium); and,
// where there is no `freeze` (Safari, whose Worker stops ~240 s after its page is hidden, with the
// lock of the directory taken, and Firefox), a page hidden for `HIDDEN_MS`, until it is shown.

/** How long a page with no `freeze` stays hidden before it terminates its Worker. */
export const HIDDEN_MS = 180_000;

/** What the events do. */
export interface Lifecycle {
  /** Terminates the Worker. */
  suspend(): void;
  /** Opens another Worker, if the Worker was terminated. */
  resume(): void;
}

/**
 * Follows the events of the page, if there is one: what stops following them. The deadline of a
 * hidden page is one `setTimeout`, armed as it is hidden and cleared as it is shown: Safari delays
 * a chain of timers in a hidden page, but not one.
 */
export function follow(lifecycle: Lifecycle): () => void {
  if (typeof window === 'undefined' || typeof document === 'undefined' || document === null) {
    return () => undefined;
  }
  const page = document;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const clear = (): void => {
    clearTimeout(timer);
    timer = undefined;
  };
  const suspend = (): void => {
    clear();
    lifecycle.suspend();
  };
  const resume = (): void => lifecycle.resume();
  const shown = (event: PageTransitionEvent): void => {
    if (event.persisted) {
      resume();
    }
  };
  const visibility = (): void => {
    if (page.visibilityState === 'hidden') {
      timer ??= setTimeout(suspend, HIDDEN_MS);
    } else {
      clear();
      resume();
    }
  };
  const hides = !('onfreeze' in page);
  window.addEventListener('pagehide', suspend);
  window.addEventListener('pageshow', shown);
  page.addEventListener('freeze', suspend);
  page.addEventListener('resume', resume);
  if (hides) {
    page.addEventListener('visibilitychange', visibility);
    if (page.visibilityState === 'hidden') {
      visibility();
    }
  }
  // A deadline that comes once the client ended does nothing.
  return () => {
    window.removeEventListener('pagehide', suspend);
    window.removeEventListener('pageshow', shown);
    page.removeEventListener('freeze', suspend);
    page.removeEventListener('resume', resume);
    page.removeEventListener('visibilitychange', visibility);
  };
}
