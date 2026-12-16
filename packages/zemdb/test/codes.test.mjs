// The codes of the errors of the type of TypeScript (`ERROR_CODES`, of which `ErrorCode` is the
// type) against the list of the codec of the client, which the module of the Worker exports
// (`errorCodes`): the same codes, in the same order. The module loads in Node from its bytes in
// dist/, without a Worker.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { initSync, errorCodes } from '../dist/zemdb.js';
import { ERROR_CODES } from '../dist/index.js';

test('the codes of the type are those of the codec, in its order', () => {
  initSync({ module: readFileSync(new URL('../dist/zemdb_bg.wasm', import.meta.url)) });
  assert.deepEqual([...ERROR_CODES], errorCodes());
});
