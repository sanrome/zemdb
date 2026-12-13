import { startWorker, ask } from 'zemdb';

const result = {};
try {
  const worker = startWorker();
  worker.addEventListener('error', (e) => { result.workerError = String(e.message ?? e); });
  result.hello = await ask(worker, { kind: 'hello' });
  const values = {
    negZero: -0, nan: NaN, big: 9223372036854775807n, bigMin: -9223372036854775808n,
    badDate: new Date(NaN), emptyBytes: new Uint8Array(0), maxDate: new Date(8.64e15),
  };
  const echoed = await ask(worker, { kind: 'clone', values });
  const back = echoed.back;
  delete echoed.back;
  result.clone = echoed;
  result.back = {
    negZero: Object.is(back.negZero, -0), nan: Number.isNaN(back.nan),
    big: back.big === 9223372036854775807n, bigMin: back.bigMin === -9223372036854775808n,
    badDate: back.badDate instanceof Date && Number.isNaN(back.badDate.getTime()),
    emptyBytes: back.emptyBytes instanceof Uint8Array && back.emptyBytes.length === 0,
  };
  result.utf16 = await ask(worker, {
    kind: 'utf16',
    strings: {
      ok: 'héllo 😀', loneHigh: 'a\uD800b', loneLow: 'a\uDC00b', reversed: '\uDE00\uD83D',
      highAtEnd: 'x\uD83D', pair: '😀',
    },
  });
} catch (error) {
  result.error = String(error?.stack ?? error);
}
result.ua = navigator.userAgent;
document.getElementById('out').textContent = JSON.stringify(result, null, 1);
window.spikeResult = result;
fetch('/__spike_result', { method: 'POST', body: JSON.stringify(result) }).catch(() => {});
