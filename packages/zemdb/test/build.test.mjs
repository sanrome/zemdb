// The check of build.sh, before it builds anything: the version of wasm-bindgen is the same in the
// Cargo.lock of the package, in the one of the root and in the CLI. Each case runs a copy of
// build.sh in a tree of its own, with those two locks, a `wasm-bindgen` that gives a version and a
// `cargo` that says it ran and fails, so that nothing is built.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { chmodSync, copyFileSync, existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const script = fileURLToPath(new URL('../build.sh', import.meta.url));

// A Cargo.lock with wasm-bindgen at `version`, among other packages.
const lock = (version) => [
  'version = 4', '',
  '[[package]]', 'name = "js-sys"', 'version = "0.3.106"', '',
  '[[package]]', 'name = "wasm-bindgen"', `version = "${version}"`, '',
  '[[package]]', 'name = "wasm-bindgen-futures"', 'version = "0.4.79"', '',
].join('\n');

// Runs build.sh in a tree whose root's lock has `root`, whose package's lock has `pkg`, and whose
// CLI says `cli`: its status, its standard error, and whether it went on to cargo.
function build({ root, pkg, cli }) {
  const tree = mkdtempSync(join(tmpdir(), 'zemdb-build-'));
  try {
    const dir = join(tree, 'packages', 'zemdb');
    const bin = join(tree, 'bin');
    mkdirSync(dir, { recursive: true });
    mkdirSync(bin);
    copyFileSync(script, join(dir, 'build.sh'));
    writeFileSync(join(tree, 'Cargo.lock'), lock(root));
    writeFileSync(join(dir, 'Cargo.lock'), lock(pkg));
    const tool = (name, body) => {
      writeFileSync(join(bin, name), `#!/bin/sh\n${body}\n`);
      chmodSync(join(bin, name), 0o755);
    };
    tool('wasm-bindgen', `echo "wasm-bindgen ${cli}"`);
    tool('cargo', `touch "${join(tree, 'cargo-ran')}"; exit 3`);
    const run = spawnSync('sh', [join(dir, 'build.sh')], {
      env: { ...process.env, PATH: `${bin}:${process.env.PATH}` },
      encoding: 'utf8',
    });
    return { status: run.status, stderr: run.stderr, built: existsSync(join(tree, 'cargo-ran')) };
  } finally {
    rmSync(tree, { recursive: true, force: true });
  }
}

test('the same version in the two locks and in the CLI goes on to build', () => {
  const run = build({ root: '0.2.129', pkg: '0.2.129', cli: '0.2.129' });
  assert.equal(run.built, true);
  assert.equal(run.status, 3, 'the status of the fake cargo');
});

for (const [what, versions] of [
  ['the CLI', { root: '0.2.129', pkg: '0.2.129', cli: '0.2.130' }],
  ['the lock of the package', { root: '0.2.129', pkg: '0.2.128', cli: '0.2.129' }],
  ['the lock of the root', { root: '0.2.130', pkg: '0.2.129', cli: '0.2.129' }],
]) {
  test(`another version in ${what} fails before building`, () => {
    const run = build(versions);
    assert.notEqual(run.status, 0);
    assert.equal(run.built, false);
    assert.match(run.stderr, /wasm-bindgen differs/);
  });
}
