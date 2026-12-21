import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const REPLAY = resolve(dirname(fileURLToPath(import.meta.url)), '../replay.mjs');
const git = (cwd, ...args) => execFileSync('git', args, { cwd, encoding: 'utf8' }).trim();

function makeRepo() {
  const dir = mkdtempSync(join(tmpdir(), 'replay-fixture-'));
  git(dir, 'init', '-q');
  git(dir, 'config', 'user.email', 't@example.invalid');
  git(dir, 'config', 'user.name', 't');
  writeFileSync(join(dir, 'a.txt'), 'one\n');
  writeFileSync(join(dir, 'package.json'), JSON.stringify({ dependencies: { x: '^1.0.0' } }));
  git(dir, 'add', '-A');
  git(dir, 'commit', '-qm', 'base');
  const base = git(dir, 'rev-parse', 'HEAD');
  writeFileSync(join(dir, 'a.txt'), 'two\n');
  writeFileSync(join(dir, 'b.txt'), 'new\n');
  writeFileSync(join(dir, 'package.json'), JSON.stringify({ dependencies: { x: '^1.2.3' } }));
  git(dir, 'add', '-A');
  git(dir, 'commit', '-qm', 'end');
  const end = git(dir, 'rev-parse', 'HEAD');
  return { dir, base, end };
}

function replay(repo, planText, extra = []) {
  const plan = join(repo.dir, '..', `plan-${Date.now()}-${Math.random().toString(36).slice(2)}.md`);
  writeFileSync(plan, planText);
  const workdir = join(mkdtempSync(join(tmpdir(), 'replay-work-')), 'w');
  return spawnSync('node', [REPLAY, plan, '--workdir', workdir, '--no-lock', ...extra], {
    env: { ...process.env, REPLAY_REPO: repo.dir },
    encoding: 'utf8',
  });
}

const goodPlan = (repo) => `<!-- replay: base=${repo.base} end=${repo.end} -->
## Task 1: change files
\`\`\`edit file=a.txt
<<<<<<< SEARCH
one
=======
two
>>>>>>> REPLACE
\`\`\`
\`\`\`text file=b.txt
new
\`\`\`
\`\`\`json file=package.json
{"dependencies":{"x":"1.2.3"}}
\`\`\`
\`\`\`bash run expect=fail match="no such file"
cat missing.txt 2>&1 | sed 's/No such file/no such file/'; exit 1
\`\`\`
\`\`\`bash run
test "$(cat a.txt)" = two
\`\`\`
`;

test('a correct plan replays green and matches the end commit', () => {
  const repo = makeRepo();
  const r = replay(repo, goodPlan(repo));
  assert.equal(r.status, 0, r.stdout + r.stderr);
  assert.match(r.stdout, /REPLAY OK/);
  assert.match(r.stdout, /tree matches end commit/);
});

test('a RED step that unexpectedly passes fails the replay', () => {
  const repo = makeRepo();
  const plan = goodPlan(repo).replace('cat missing.txt 2>&1 | sed \'s/No such file/no such file/\'; exit 1', 'true');
  const r = replay(repo, plan);
  assert.equal(r.status, 1);
  assert.match(r.stderr, /expected the command to FAIL/);
});

test('an edit whose SEARCH text is absent fails the replay', () => {
  const repo = makeRepo();
  const r = replay(repo, goodPlan(repo).replace('one\n=======', 'zzz\n======='));
  assert.equal(r.status, 1);
  assert.match(r.stderr + r.stdout, /matches 0 times/);
});

test('a plan that forgets a file is caught by the end-commit comparison', () => {
  const repo = makeRepo();
  const plan = goodPlan(repo).replace(/```text file=b.txt[\s\S]*?```\n/, '');
  const r = replay(repo, plan);
  assert.equal(r.status, 1);
  assert.match(r.stderr, /COMPARE: 1 file\(s\) differ/);
  assert.match(r.stderr, /D\s+b\.txt/);
});

test('--check lints a plan without running it', () => {
  const repo = makeRepo();
  const r = replay(repo, '# nothing here\n', ['--check']);
  assert.equal(r.status, 1);
  assert.match(r.stderr, /missing <!-- replay/);
});

test('--resume and --from continue in an existing workdir', () => {
  const repo = makeRepo();
  const plan = join(repo.dir, '..', `resume-${Date.now()}.md`);
  writeFileSync(plan, goodPlan(repo));
  const workdir = join(mkdtempSync(join(tmpdir(), 'replay-work-')), 'w');
  const env = { ...process.env, REPLAY_REPO: repo.dir };
  const first = spawnSync('node', [REPLAY, plan, '--workdir', workdir, '--no-lock', '--to', '0'], { env, encoding: 'utf8' });
  assert.equal(first.status, 0, first.stdout + first.stderr);
  const second = spawnSync('node', [REPLAY, plan, '--workdir', workdir, '--no-lock', '--resume', '--from', '1'], { env, encoding: 'utf8' });
  assert.equal(second.status, 0, second.stdout + second.stderr);
  assert.ok(existsSync(join(workdir, 'b.txt')));
  assert.equal(readFileSync(join(workdir, 'a.txt'), 'utf8'), 'two\n');
});
