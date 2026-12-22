#!/usr/bin/env node
// Replays an executable plan against the repository: checks out the phase's base commit into a
// scratch git worktree, applies every file/edit/delete block, runs every `run` block (checking
// RED/GREEN expectations), then compares the result with the phase's end commit.
//
//   node scripts/plan-replay/replay.mjs docs/superpowers/plans/<plan>.md [options]
//
// Options:
//   --workdir DIR     where to build the replay tree (default: <repo>/../.plan-replay/<plan-name>)
//   --base SHA        override `base=` from the plan header
//   --end SHA         override `end=` from the plan header
//   --resume          reuse the existing workdir instead of recreating it from the base commit
//   --from N          skip steps belonging to tasks < N (use with --resume; 0 = preamble)
//   --to N            stop after task N
//   --only N          shorthand for --from N --to N (and skips the end-commit comparison)
//   --no-compare      do not compare with the end commit
//   --check           parse and lint only; do not touch anything
//   --no-lock         do not take the global replay lock
//   --report FILE     write a JSON report
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync, openSync, closeSync, unlinkSync } from 'node:fs';
import { basename, dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parsePlan } from './lib/parse.mjs';
import { applyFileStep } from './lib/apply.mjs';
import { judge, runCommand } from './lib/run.mjs';
import { compareWithCommit, DEFAULT_IGNORE, diffFor } from './lib/compare.mjs';

const REPO = process.env.REPLAY_REPO ? resolve(process.env.REPLAY_REPO) : resolve(dirname(fileURLToPath(import.meta.url)), '../..');

function parseArgs(argv) {
  const opts = { compare: true, lock: true };
  const rest = [];
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--workdir') opts.workdir = argv[++i];
    else if (a === '--base') opts.base = argv[++i];
    else if (a === '--end') opts.end = argv[++i];
    else if (a === '--resume') opts.resume = true;
    else if (a === '--from') opts.from = Number(argv[++i]);
    else if (a === '--to') opts.to = Number(argv[++i]);
    else if (a === '--only') {
      opts.from = Number(argv[++i]);
      opts.to = opts.from;
    }
    else if (a === '--no-compare') opts.compare = false;
    else if (a === '--no-lock') opts.lock = false;
    else if (a === '--check') opts.check = true;
    else if (a === '--report') opts.report = argv[++i];
    else rest.push(a);
  }
  opts.plan = rest[0];
  return opts;
}

function git(cwd, args) {
  return execFileSync('git', args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
}

async function acquireLock(label) {
  const path = resolve(REPO, '.git/plan-replay.lock');
  let holder = '';
  for (;;) {
    try {
      const fd = openSync(path, 'wx');
      writeFileSync(fd, `${process.pid} ${label}`);
      closeSync(fd);
      return () => {
        try {
          unlinkSync(path);
        } catch {
          /* already removed */
        }
      };
    } catch {
      try {
        holder = readFileSync(path, 'utf8').trim();
        process.kill(Number(holder.split(' ')[0]), 0); // throws if the holder is gone
      } catch {
        try {
          unlinkSync(path);
        } catch {
          /* raced with another waiter */
        }
        continue;
      }
      process.stderr.write(`replay: waiting for the infrastructure lock held by [${holder}]\n`);
      await new Promise((r) => setTimeout(r, 5000));
    }
  }
}

function lint(steps, meta) {
  const problems = [];
  if (!meta.base) problems.push('missing <!-- replay: base=<sha> end=<sha> --> header');
  if (!meta.end) problems.push('missing end=<sha> in the replay header');
  if (steps.length === 0) problems.push('the plan contains no executable block');
  const tasks = [...new Set(steps.map((s) => s.task))].filter((t) => t > 0);
  for (let n = 1; n <= Math.max(0, ...tasks); n++) {
    if (!tasks.includes(n)) problems.push(`no executable step found in Task ${n}`);
  }
  for (const s of steps) {
    if (s.kind === 'run' && s.expect === 'fail' && s.match === undefined) {
      problems.push(`WARN line ${s.line}: RED step (expect=fail) has no match=\"...\"; it would pass for ANY failure`);
    }
    if (s.kind === 'run' && s.command.trim() === '') problems.push(`line ${s.line}: empty run block`);
    if (s.kind === 'write' && /\.\.\.\s*$/m.test(s.content) && /(^|\n)\s*(\/\/|#)\s*\.\.\.\s*(\n|$)/.test(s.content)) {
      problems.push(`line ${s.line}: file ${s.file} contains a "..." placeholder line`);
    }
  }
  return problems;
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (!opts.plan) {
    console.error('usage: replay.mjs <plan.md> [--workdir DIR] [--resume] [--from N] [--to N] [--check] ...');
    process.exit(2);
  }
  const planPath = resolve(opts.plan);
  const { meta, steps } = parsePlan(readFileSync(planPath, 'utf8'));
  const base = opts.base ?? meta.base;
  const end = opts.end ?? meta.end;
  const ignore = [...DEFAULT_IGNORE, ...(meta.ignore ? meta.ignore.split(',').map((s) => s.trim()) : [])];

  const problems = lint(steps, { ...meta, base, end });
  const counts = steps.reduce((acc, s) => ({ ...acc, [s.kind]: (acc[s.kind] ?? 0) + 1 }), {});
  console.log(`plan: ${basename(planPath)}  steps: ${JSON.stringify(counts)}  base=${base} end=${end}`);
  const hard = problems.filter((p) => !p.startsWith('WARN'));
  problems.forEach((p) => console.error(`LINT: ${p}`));
  if (opts.check && hard.length) process.exit(1);
  if (opts.check) {
    console.log('lint ok');
    return;
  }
  if (!base) throw new Error('no base commit: add <!-- replay: base=<sha> end=<sha> --> to the plan');

  const name = basename(planPath).replace(/\.md$/, '');
  const workdir = resolve(opts.workdir ?? resolve(REPO, '..', '.plan-replay', name));
  const release = opts.lock ? await acquireLock(name) : () => {};
  const report = { plan: planPath, base, end, workdir, steps: [], diffs: [] };
  let failed = false;

  try {
    if (!opts.resume) {
      if (existsSync(workdir)) {
        try {
          git(REPO, ['worktree', 'remove', '--force', workdir]);
        } catch {
          rmSync(workdir, { recursive: true, force: true });
        }
      }
      mkdirSync(dirname(workdir), { recursive: true });
      git(REPO, ['worktree', 'prune']);
      git(REPO, ['worktree', 'add', '--detach', workdir, base]);
      git(workdir, ['config', 'user.email', 'replay@example.invalid']);
      git(workdir, ['config', 'user.name', 'plan-replay']);
    } else if (!existsSync(workdir)) {
      throw new Error(`--resume but ${workdir} does not exist`);
    }

    const total = steps.length;
    const taskSeconds = {};
    for (let index = 0; index < total; index++) {
      const step = steps[index];
      if (opts.from !== undefined && step.task < opts.from) continue;
      if (opts.to !== undefined && step.task > opts.to) break;

      const label = `[${index + 1}/${total} task ${step.task} · line ${step.line}] ${step.kind}`;
      const started = Date.now();
      try {
        if (step.kind === 'run') {
          const cmdLines = step.command.split('\n');
          const more = cmdLines.length > 1 ? ` (+${cmdLines.length - 1} lines)` : '';
          process.stdout.write(`${label}: ${cmdLines[0].slice(0, 80)}${more} ... `);
          const result = await runCommand(step, workdir);
          const bad = judge(step, result);
          const seconds = ((Date.now() - started) / 1000).toFixed(1);
          if (bad.length) {
            console.log(`FAIL (${seconds}s)`);
            console.error(`  command: ${step.command}`);
            bad.forEach((b) => console.error(`  problem: ${b}`));
            console.error(`  --- last output ---\n${result.output.split('\n').slice(-60).join('\n')}`);
            report.steps.push({ label, ok: false, problems: bad });
            failed = true;
            break;
          }
          console.log(`ok (${seconds}s)`);
          taskSeconds[step.task] = (taskSeconds[step.task] ?? 0) + Number(seconds);
          report.steps.push({ label, ok: true });
        } else {
          applyFileStep(workdir, step);
          report.steps.push({ label, ok: true });
        }
      } catch (err) {
        console.log(`${label} FAIL`);
        console.error(`  ${err.message}`);
        report.steps.push({ label, ok: false, problems: [err.message] });
        failed = true;
        break;
      }
    }

    const slow = Object.entries(taskSeconds).sort((a, b) => b[1] - a[1]).slice(0, 3);
    if (slow.length) console.log(`\nslowest tasks: ${slow.map(([t, sec]) => `task ${t} ${sec.toFixed(0)}s`).join(', ')}`);

    if (!failed && opts.compare && end && opts.from === undefined && opts.to === undefined) {
      const diffs = compareWithCommit(workdir, end, ignore);
      report.diffs = diffs;
      if (diffs.length) {
        failed = true;
        console.error(`\nCOMPARE: ${diffs.length} file(s) differ from end commit ${end}:`);
        for (const d of diffs) {
          const where = { A: 'only in replay', D: 'missing in replay', M: 'content differs' }[d.status] ?? d.status;
          console.error(`  ${d.status}  ${d.path}   (${where})`);
        }
        const first = diffs.find((d) => d.status === 'M');
        if (first) console.error(`\n--- diff of ${first.path} (replay vs end) ---\n${diffFor(workdir, end, first.path)}`);
      } else {
        console.log(`\nCOMPARE: tree matches end commit ${end} (ignoring docs, lockfiles and dependency versions)`);
      }
    }
  } finally {
    release();
  }

  if (opts.report) writeFileSync(opts.report, JSON.stringify(report, null, 2));
  console.log(failed ? '\nREPLAY FAILED' : '\nREPLAY OK');
  process.exit(failed ? 1 : 0);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
