// The script of the Worker, as `npm run build` leaves it in dist/: it has no `await` outside a
// function, since a bundler may emit it as a classic script (an `iife`, the default of `vite
// build` for a Worker), where a top-level `await` fails the build.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import ts from 'typescript';

// Each `await` (or `for await`) of `source` outside a function, by its line.
function topLevelAwaits(source) {
  const file = ts.createSourceFile('worker.js', source, ts.ScriptTarget.ES2022, true, ts.ScriptKind.JS);
  const found = [];
  const visit = (node) => {
    if (ts.isFunctionLike(node) || ts.isClassStaticBlockDeclaration(node)) {
      return;
    }
    if (ts.isAwaitExpression(node) || (ts.isForOfStatement(node) && node.awaitModifier !== undefined)) {
      found.push(file.getLineAndCharacterOfPosition(node.getStart()).line + 1);
    }
    ts.forEachChild(node, visit);
  };
  visit(file);
  return found;
}

test('the finder of top-level awaits finds them, and not those in a function', () => {
  assert.deepEqual(topLevelAwaits('await a();\nfor await (const b of c) {}\n'), [1, 2]);
  assert.deepEqual(topLevelAwaits('async function f() { await a(); }\nconst g = async () => { await b; };\n'), []);
});

test('the script of the Worker has no top-level await', () => {
  const source = readFileSync(new URL('../dist/worker.js', import.meta.url), 'utf8');
  assert.deepEqual(topLevelAwaits(source), []);
});
