// The Worker of the SDK that the steps of the suite `worker` start, as a page starts it: the
// entry point of the client (`zemdb_client::dispatch::start_worker`), which the steps crate
// exports as `sdk_worker`, takes the messages of its page, each a command in the binary codec.
// The messages that come while the module loads are kept from its first line, since a message
// without a listener is lost, and given to the entry point in their order.
//
// Besides, the two commands of the steps crate that the SDK does not bring, as strings, which the
// entry point does not take: `panic`, a panic in a task of the Worker, and `allocate`, an
// allocation that fails in one.
import init, { sdk_worker, sdk_worker_panic, sdk_worker_alloc } from './pkg/zemdb_browser_steps.js';

const early = [];
const keep = ({ data }) => early.push(data);
self.addEventListener('message', keep);

// The panic hook of the steps crate gives the message of a panic here, after the hook of the
// entry point closed the Worker.
self.harnessPanic = (message) => console.error(`the Worker of the SDK panicked: ${message}`);

await init();
self.removeEventListener('message', keep);
sdk_worker(early);
self.addEventListener('message', ({ data }) => {
  if (data === 'panic') {
    sdk_worker_panic();
  } else if (data === 'allocate') {
    sdk_worker_alloc();
  }
});
