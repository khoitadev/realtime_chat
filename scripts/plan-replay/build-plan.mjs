#!/usr/bin/env node
// Assembles a plan from hand-written Markdown "parts" and macros that pull exact code out of git,
// so code in the plan is never retyped by hand (no typos, always equal to the real commit).
//
//   node scripts/plan-replay/build-plan.mjs <partsDir> <outFile>
//
// Every *.md file in <partsDir> is concatenated in name order. A line that is exactly one macro is
// replaced by a fenced block:
//
//   @@FILE <commit> <path> [exec|append]   full file content at <commit>  (```lang file=<path>)
//                                          (adds `noeol` automatically when the blob has no final newline)
//   @@EDIT <commit> <path>                 SEARCH/REPLACE hunks for the change <commit>^ -> <commit>
//   @@EDIT <from>..<to> <path>             hunks for the change <from> -> <to> (state in the replay must equal <from>)
//   @@PKG <project-dir> <commit>           package.json of <project-dir> at <commit> with EXACT pinned versions
//                                          (versions read from that commit's package-lock.json)
import { execFileSync } from 'node:child_process';
import { readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const REPO = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const git = (...args) => execFileSync('git', args, { cwd: REPO, encoding: 'utf8', maxBuffer: 1 << 28 });
const LANG = {
  ts: 'typescript', tsx: 'tsx', js: 'javascript', mjs: 'javascript', cjs: 'javascript', json: 'json',
  prisma: 'prisma', sql: 'sql', yml: 'yaml', yaml: 'yaml', toml: 'toml', sh: 'bash', md: 'markdown',
  css: 'css', html: 'html',
};

function fence(info, body) {
  const longest = Math.max(2, ...[...body.matchAll(/`+/g)].map((m) => m[0].length));
  const f = '`'.repeat(longest + 1);
  return `${f}${info}\n${body.replace(/\n$/, '')}\n${f}`;
}

function fileBlock(commit, path, flags = '') {
  const body = git('show', `${commit}:${path}`);
  const ext = path.split('.').pop();
  const extra = [flags, body !== '' && !body.endsWith('\n') ? 'noeol' : ''].filter(Boolean).join(' ');
  const lang = LANG[ext] ?? (path.split('/').pop().startsWith('.') ? 'bash' : 'text');
  return fence(`${lang} file=${path}${extra ? ` ${extra}` : ''}`, body);
}

function hunksBetween(from, to, path) {
  const before = git('show', `${from}:${path}`);
  for (let ctx = 3; ctx <= 31; ctx += 2) {
    const diff = git('diff', `-U${ctx}`, '--no-color', from, to, '--', path);
    const hunks = [];
    let cur = null;
    for (const l of diff.split('\n')) {
      if (l.startsWith('@@')) {
        cur = { s: [], r: [] };
        hunks.push(cur);
        continue;
      }
      if (!cur || l.startsWith('\\')) continue;
      if (/^(diff |index |--- |\+\+\+ )/.test(l)) continue;
      const t = l.slice(1);
      if (l[0] === ' ') {
        cur.s.push(t);
        cur.r.push(t);
      } else if (l[0] === '-') cur.s.push(t);
      else if (l[0] === '+') cur.r.push(t);
    }
    if (hunks.length && hunks.every((h) => before.split(h.s.join('\n')).length - 1 === 1)) return hunks;
  }
  throw new Error(`cannot build unique SEARCH hunks for ${from}..${to} ${path}`);
}

function editBlock(spec, path) {
  const [from, to] = spec.includes('..') ? spec.split('..') : [`${spec}^`, spec];
  const body = hunksBetween(from, to, path)
    .map((h) => `<<<<<<< SEARCH\n${h.s.join('\n')}\n=======\n${h.r.join('\n')}\n>>>>>>> REPLACE`)
    .join('\n');
  return fence(`edit file=${path}`, body);
}

function pkgBlock(dir, commit) {
  const prefix = dir === '.' ? '' : `${dir.replace(/\/$/, '')}/`;
  const pkg = JSON.parse(git('show', `${commit}:${prefix}package.json`));
  const pins = JSON.parse(execFileSync('node', ['scripts/plan-replay/pins.mjs', commit, dir], { cwd: REPO, encoding: 'utf8' }));
  for (const key of ['dependencies', 'devDependencies']) {
    if (pkg[key]) pkg[key] = pins[key];
  }
  return fence(`json file=${prefix}package.json`, JSON.stringify(pkg, null, 2));
}

const [partsDir, outFile] = process.argv.slice(2);
if (!partsDir || !outFile) {
  console.error('usage: build-plan.mjs <partsDir> <outFile>');
  process.exit(2);
}

let out = '';
for (const file of readdirSync(partsDir).filter((f) => f.endsWith('.md')).sort()) {
  const text = readFileSync(resolve(partsDir, file), 'utf8');
  out += text
    .split('\n')
    .map((line, i) => {
      let m;
      try {
        if ((m = /^@@FILE (\S+) (\S+)(?: (.*))?$/.exec(line))) return fileBlock(m[1], m[2], m[3] ?? '');
        if ((m = /^@@EDIT (\S+) (\S+)$/.exec(line))) return editBlock(m[1], m[2]);
        if ((m = /^@@PKG (\S+) (\S+)$/.exec(line))) return pkgBlock(m[1], m[2]);
      } catch (err) {
        throw new Error(`${file}:${i + 1}: ${err.message}`);
      }
      return line;
    })
    .join('\n');
  if (!out.endsWith('\n')) out += '\n';
}
writeFileSync(outFile, out);
console.log(`wrote ${outFile}: ${out.split('\n').length} lines`);
