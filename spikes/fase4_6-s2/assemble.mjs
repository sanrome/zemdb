// Paso S2 of Fase 4.6 (never merged): the directory that the test server serves, as
// `node test/run.mjs --serve` builds it (the page of test/www, the package of dist/ as /dist/, and
// the reference app built with Vite as /example/), with probe.js added first to each HTML page.
// The package must be built (npm run build) and example/ installed (npm ci).
//
// usage: node spikes/fase4_6-s2/assemble.mjs <out>
import { spawnSync } from 'node:child_process';
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = fileURLToPath(new URL('.', import.meta.url));
const pkg = join(here, '../../packages/zemdb');
const out = process.argv[2];
if (!out) {
  console.error('usage: node assemble.mjs <out>');
  process.exit(2);
}
if (!existsSync(join(pkg, 'dist/zemdb_bg.wasm'))) throw new Error('build the package first (npm run build)');
rmSync(out, { recursive: true, force: true });
mkdirSync(out, { recursive: true });
cpSync(join(pkg, 'test/www'), out, { recursive: true });
cpSync(join(pkg, 'dist'), join(out, 'dist'), { recursive: true });
const built = spawnSync('npx', ['vite', 'build', '--outDir', join(out, 'example'), '--emptyOutDir', '--logLevel', 'warn'], {
  cwd: join(pkg, 'example'), stdio: 'inherit',
});
if (built.status !== 0) throw new Error(`vite build failed (${built.status})`);
mkdirSync(join(out, '__s2'));
cpSync(join(here, 'probe.js'), join(out, '__s2/probe.js'));

const tag = '<script src="/__s2/probe.js"></script>';
const inject = (file) => {
  const html = readFileSync(file, 'utf8');
  const doctype = /^<!doctype html>/i.exec(html);
  const at = doctype === null ? 0 : doctype[0].length;
  writeFileSync(file, `${html.slice(0, at)}\n${tag}${html.slice(at)}`);
  console.log(`probe added to ${file.slice(out.length)}`);
};
const walk = (dir) => {
  for (const name of readdirSync(dir)) {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) walk(path);
    else if (name.endsWith('.html')) inject(path);
  }
};
walk(out);
