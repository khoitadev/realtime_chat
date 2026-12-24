import test from 'node:test';
import assert from 'node:assert/strict';
import { parsePlan, parseHunks, parseInfo } from '../lib/parse.mjs';

test('parseInfo handles lang, attrs, flags and quotes', () => {
  const r = parseInfo('bash run expect=fail match="TS2307|Cannot find" cwd=auth-service');
  assert.equal(r.lang, 'bash');
  assert.ok(r.flags.has('run'));
  assert.equal(r.attrs.expect, 'fail');
  assert.equal(r.attrs.match, 'TS2307|Cannot find');
  assert.equal(r.attrs.cwd, 'auth-service');
});

test('parsePlan extracts write, edit, delete and run steps with task numbers', () => {
  const md = [
    '<!-- replay: base=abc end=def ignore=foo/** -->',
    '# Plan',
    '```bash run',
    'echo pre',
    '```',
    '## Task 1: First',
    '```typescript file=src/a.ts',
    'export const a = 1;',
    '```',
    '```edit file=src/a.ts',
    '<<<<<<< SEARCH',
    'a = 1',
    '=======',
    'a = 2',
    '>>>>>>> REPLACE',
    '```',
    '```bash',
    'not executed',
    '```',
    '### Task 2 — Second',
    '```delete',
    'src/old.ts',
    '```',
    '```bash run expect=fail match=boom',
    'exit 3',
    '```',
  ].join('\n');
  const { meta, steps } = parsePlan(md);
  assert.deepEqual(meta, { base: 'abc', end: 'def', ignore: 'foo/**' });
  assert.deepEqual(steps.map((s) => [s.kind, s.task]), [
    ['run', 0], ['write', 1], ['edit', 1], ['delete', 2], ['run', 2],
  ]);
  assert.equal(steps[1].content, 'export const a = 1;\n');
  assert.equal(steps[2].hunks[0].replace, 'a = 2');
  assert.deepEqual(steps[3].paths, ['src/old.ts']);
  assert.equal(steps[4].expect, 'fail');
  assert.equal(steps[4].match, 'boom');
});

test('nested fences: a 4-backtick block may contain 3-backtick text', () => {
  const md = '## Task 1\n````markdown file=README.md\n```js\nx\n```\n````\n';
  const { steps } = parsePlan(md);
  assert.equal(steps.length, 1);
  assert.equal(steps[0].content, '```js\nx\n```\n');
});

test('headings inside code fences do not start a new task', () => {
  const md = '## Task 1\n```bash run\n# ## Task 9 inside a comment\ntrue\n```\n';
  const { steps } = parsePlan(md);
  assert.equal(steps[0].task, 1);
});

test('parseHunks rejects stray text and unterminated hunks', () => {
  assert.throws(() => parseHunks('hello'), /unexpected text/);
  assert.throws(() => parseHunks('<<<<<<< SEARCH\na\n=======\nb'), /unterminated/);
  assert.throws(() => parseHunks('<<<<<<< SEARCH\n=======\nb\n>>>>>>> REPLACE'), /must not be empty/);
});

test('unterminated fence is an error', () => {
  assert.throws(() => parsePlan('```bash run\necho'), /unterminated/);
});

test('noeol flag writes the block without a trailing newline', () => {
  const { steps } = parsePlan('## Task 1\n```text file=a.toml noeol\nx = 1\n```\n');
  assert.equal(steps[0].content, 'x = 1');
});

import { parseDiffHunks } from '../lib/diffhunk.mjs';
test('parseDiffHunks builds search/replace from context, - and + lines', () => {
  const hunks = parseDiffHunks('@@\n keep\n-old\n+new\n+extra\n tail\n@@\n-gone\n ctx');
  assert.deepEqual(hunks, [
    { search: 'keep\nold\ntail', replace: 'keep\nnew\nextra\ntail' },
    { search: 'gone\nctx', replace: 'ctx' },
  ]);
  assert.throws(() => parseDiffHunks('@@\n+only added'), /no context or removed/);
});
