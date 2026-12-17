// A Worker of the package that throws, as the trap of a panic of its module does, once its page
// posts `crash` (which the entry point takes as no message).
import '/dist/worker.js';

addEventListener('message', ({ data }) => {
  if (data === 'crash') {
    setTimeout(() => {
      throw new Error('unreachable');
    });
  }
});
