// Spike: the page side. The Worker by the form of DC52.
export function startWorker() {
  return new Worker(new URL('./worker.js', import.meta.url), { type: 'module' });
}

// Sends `msg` to the Worker and resolves with its answer.
export function ask(worker, msg) {
  return new Promise((resolve) => {
    const on = ({ data }) => { worker.removeEventListener('message', on); resolve(data); };
    worker.addEventListener('message', on);
    worker.postMessage(msg);
  });
}
