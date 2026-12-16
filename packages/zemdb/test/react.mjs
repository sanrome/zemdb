// A component of React that shows a `watch` with `useSyncExternalStore`, for the case `react` of
// the page of the tests (`test/www/page.js`), which `run.mjs` bundles as `react.js`: the text of
// the row, `none` without one, or the status of the watch.
import { createElement, useSyncExternalStore } from 'react';
import { flushSync } from 'react-dom';
import { createRoot } from 'react-dom/client';

/** Mounts the component of `watch` in `element`: how many times it rendered, and its unmount. */
export function mount(watch, element) {
  let renders = 0;
  function Note() {
    const snapshot = useSyncExternalStore(watch.subscribe, watch.getSnapshot);
    renders += 1;
    const text = snapshot.status === 'ready' ? (snapshot.value?.text ?? 'none') : snapshot.status;
    return createElement('span', null, text);
  }
  const root = createRoot(element);
  flushSync(() => root.render(createElement(Note)));
  return { renders: () => renders, unmount: () => root.unmount() };
}
