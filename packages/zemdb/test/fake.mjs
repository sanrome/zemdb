// A fake Worker for the tests of the API of the page in Node, which records what the page posts
// and gives the page what the test sends; and `settle`, which waits until what the page does in
// reply settled.

// A Worker that records what the page posts, and gives the page what the test sends.
export class FakeWorker extends EventTarget {
  posted = [];
  terminated = false;
  listeners = 0;

  addEventListener(...args) {
    this.listeners += 1;
    super.addEventListener(...args);
  }

  removeEventListener(...args) {
    this.listeners -= 1;
    super.removeEventListener(...args);
  }

  postMessage(data) {
    if (this.terminated) throw new Error('posted to a terminated Worker');
    this.posted.push(structuredClone(data));
  }

  terminate() {
    this.terminated = true;
  }

  send(data) {
    this.dispatchEvent(new MessageEvent('message', { data }));
  }

  reply(id, outcome = {}) {
    this.send({ type: 'reply', id, ...outcome });
  }

  // The last message posted of `type`.
  last(type) {
    return this.posted.findLast((message) => message.type === type);
  }
}

export const settle = () => new Promise((resolve) => setImmediate(resolve));
