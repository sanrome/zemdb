// Spike: the Worker of a tab. It asks for the lock of the directory and, while it holds it,
// answers the pings of the other tabs on the BroadcastChannel (plays the leader); every 5 s, while it does not lead, it
// sends a ping of its own (plays a follower's write) and logs when its pong comes.
import { log, ticker, params, run } from './common.js';

const who = `${params.get('who')}-worker${params.get('gen') ?? ''}`;
const channel = new BroadcastChannel(`spike-${run}`);
let leading = false;
const sent = new Map();
let n = 0;

channel.onmessage = ({ data }) => {
  if (data.ping && leading) channel.postMessage({ pong: data.ping, by: who });
  if (data.pong && sent.has(data.pong)) {
    log(who, 'pong', { id: data.pong, by: data.by, waited: Date.now() - sent.get(data.pong) });
    sent.delete(data.pong);
  }
};
navigator.locks.request(`spike-${run}`, () => {
  leading = true;
  log(who, 'leads');
  return new Promise(() => {});
});
log(who, 'started');
ticker(who, 10000);
setInterval(() => {
  n += 1;
  const id = `${who}-${n}`;
  if (leading) return;
  sent.set(id, Date.now());
  channel.postMessage({ ping: id });
}, 5000);
