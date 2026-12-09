// The Worker of the SDK that the steps of the suite `worker` start, as a page starts it: the
// entry point of the client (`zemdb_client::dispatch::start_worker`), which the steps crate
// exports as `sdk_worker`, takes the messages of its page, each a command in the binary codec.
// The messages that come while the module loads are kept from its first line, since a message
// without a listener is lost, and given to the entry point in their order.
//
// Besides, the commands of the steps crate that the SDK does not bring, which the entry point does
// not take: `panic`, a panic in a task of the Worker, with tasks ready behind it; `allocate`, an
// allocation that fails in one; `['hold', path]`, a file of the layer over the OPFS that the
// Worker opens and holds, for a task ready behind the panic to write to, which posts `held` once
// it holds it; `start-again`, a second start of the entry point, whose outcome it posts;
// `touched`, which posts how many calls to the API of the OPFS the Worker made so far, by their
// names, as the layer below counts them; and `['busy', ms]`, which posts `busy` and keeps the
// Worker busy for `ms` milliseconds, as a long work of the CPU, during which it takes no message.
import init, {
  sdk_worker, sdk_worker_panic, sdk_worker_alloc, sdk_worker_hold,
} from './pkg/zemdb_browser_steps.js';

const early = [];
const keep = ({ data }) => early.push(data);
self.addEventListener('message', keep);

// A layer that counts each call of this Worker to the API of the OPFS, around the methods of its
// prototypes: every operation of the file layer of the client on the OPFS starts with one of them.
const touched = {};
const counted = {
  StorageManager: ['getDirectory'],
  FileSystemDirectoryHandle: [
    'getDirectoryHandle', 'getFileHandle', 'removeEntry', 'resolve', 'entries', 'keys', 'values',
  ],
  FileSystemFileHandle: ['createSyncAccessHandle', 'getFile', 'createWritable', 'move'],
  FileSystemHandle: ['isSameEntry', 'remove', 'move'],
};
for (const [type, names] of Object.entries(counted)) {
  const prototype = self[type]?.prototype;
  for (const name of names) {
    const original = prototype !== undefined && Object.hasOwn(prototype, name) ? prototype[name] : undefined;
    if (typeof original === 'function') {
      prototype[name] = function counting(...args) {
        touched[name] = (touched[name] ?? 0) + 1;
        return original.apply(this, args);
      };
    }
  }
}

// The panic hook of the steps crate gives the message of a panic here, after the hook of the
// entry point closed the Worker, which runs it; it posts it, so that the page sees it ran.
self.harnessPanic = (message) => {
  console.error(`the Worker of the SDK panicked: ${message}`);
  self.postMessage(`panicked: ${message}`);
};

await init();
self.removeEventListener('message', keep);
sdk_worker(early);
self.addEventListener('message', ({ data }) => {
  if (data === 'panic') {
    sdk_worker_panic();
  } else if (data === 'allocate') {
    sdk_worker_alloc();
  } else if (Array.isArray(data) && data[0] === 'hold') {
    sdk_worker_hold(data[1]).then(
      () => self.postMessage('held'),
      (error) => self.postMessage(`held: ${error.message}`),
    );
  } else if (Array.isArray(data) && data[0] === 'busy') {
    self.postMessage('busy');
    const end = performance.now() + data[1];
    while (performance.now() < end) {
      // Busy: no task of the Worker runs.
    }
  } else if (data === 'touched') {
    self.postMessage(`touched: ${JSON.stringify(touched)}`);
  } else if (data === 'start-again') {
    try {
      sdk_worker([]);
      self.postMessage('start-again: started');
    } catch (error) {
      self.postMessage(`start-again: ${error.message}`);
    }
  }
});
