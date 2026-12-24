#!/usr/bin/env node
// Rewrites SEARCH/REPLACE `edit` blocks of a plan into readable `diff` blocks.
// Simulates the plan's file steps in a scratch worktree (run steps are skipped) to pick the smallest
// context that still matches exactly once, and proves each new block yields the same text as the old.
import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { applyFileStep } from './lib/apply.mjs';
import { diffLines, groupOps, parseDiffHunks, renderGroups } from './lib/diffhunk.mjs';
import { parsePlan } from './lib/parse.mjs';

const planPath = process.argv[2];
const dry = process.argv.includes('--dry');
const repo = execFileSync('git', ['rev-parse', '--show-toplevel']).toString().trim();
const md = readFileSync(planPath, 'utf8');
const base = /<!-- replay: base=([0-9a-f]+)/.exec(md)[1];
const lines = md.split('\n');
const { steps } = parsePlan(md);

const tmp = mkdtempSync(join(tmpdir(), 'conv-'));
const work = join(tmp, 'wt');
execFileSync('git', ['-C', repo, 'worktree', 'add', '--detach', work, base], { stdio: 'ignore' });

const applyText = (text, hunks) => {
  for (const h of hunks) {
    if (text.split(h.search).length - 1 !== 1) return null;
    text = text.replace(h.search, () => h.replace);
  }
  return text;
};

const replacements = []; // {start, end, text}
let converted = 0;
let kept = 0;
const skipped = [];
try {
  for (const step of steps) {
    if (step.kind === 'run') continue;
    if (step.kind !== 'edit' || step.hunks.some((h) => h.fromDiff)) {
      try { applyFileStep(work, step); } catch (e) { skipped.push(`line ${step.line}: ${e.message.split('\n')[0]}`); }
      continue;
    }
    const abs = join(work, step.file);
    if (!existsSync(abs)) { skipped.push(`line ${step.line}: ${step.file} missing (created by a run step)`); kept++; continue; }
    const before = readFileSync(abs, 'utf8');
    const expected = applyText(before, step.hunks);
    if (expected === null) { skipped.push(`line ${step.line}: old block does not apply here`); kept++; continue; }

    // build candidate diff body for increasing context until it is exact and unique
    let body = null;
    for (const ctx of [2, 3, 5, 8, 13, 1e9]) {
      const parts = step.hunks.map((h) => renderGroups(groupOps(diffLines(h.search.split('\n'), h.replace.split('\n')), ctx)));
      if (parts.some((p) => p === '')) continue; // hunk with no change: keep old block
      const candidate = parts.join('\n');
      let parsed;
      try { parsed = parseDiffHunks(candidate); } catch { continue; }
      if (applyText(before, parsed) === expected) { body = candidate; break; }
    }
    if (body === null) { kept++; skipped.push(`line ${step.line}: could not convert ${step.file}`); writeFileSync(abs, expected); continue; }

    // locate the fence of this block
    const start = step.line - 1;
    let end = start + 1;
    while (!/^`{3,}\s*$/.test(lines[end])) end++;
    replacements.push({ start, end, text: [`\`\`\`diff file=${step.file}`, body, '```'].join('\n') });
    writeFileSync(abs, expected);
    converted++;
  }
} finally {
  execFileSync('git', ['-C', repo, 'worktree', 'remove', '--force', work], { stdio: 'ignore' });
  rmSync(tmp, { recursive: true, force: true });
}

for (const r of replacements.reverse()) lines.splice(r.start, r.end - r.start + 1, r.text);
if (!dry) writeFileSync(planPath, lines.join('\n'));
console.log(`${planPath.split('/').pop()}: converted=${converted} kept=${kept}`);
for (const s of skipped) console.log(`  note: ${s}`);
