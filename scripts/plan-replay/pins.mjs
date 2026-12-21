#!/usr/bin/env node
// Prints the EXACT installed versions of a project's direct dependencies at a given commit,
// read from that commit's package-lock.json. Plans pin these versions in package.json so that
// following the plan months later does not pull in a breaking release.
//
//   node scripts/plan-replay/pins.mjs <commit> [project-dir]     (project-dir '.' = repo root)
import { execFileSync } from 'node:child_process';

const [commit, dir = '.'] = process.argv.slice(2);
if (!commit) {
  console.error('usage: pins.mjs <commit> [project-dir]');
  process.exit(2);
}
const prefix = dir === '.' ? '' : `${dir.replace(/\/$/, '')}/`;
const show = (path) => JSON.parse(execFileSync('git', ['show', `${commit}:${prefix}${path}`], { encoding: 'utf8', maxBuffer: 1 << 28 }));

const pkg = show('package.json');
const lock = show('package-lock.json');
const out = {};
for (const section of ['dependencies', 'devDependencies']) {
  out[section] = {};
  for (const name of Object.keys(pkg[section] ?? {})) {
    const entry = lock.packages?.[`node_modules/${name}`];
    out[section][name] = entry?.version ?? `UNRESOLVED (range ${pkg[section][name]})`;
  }
}
console.log(JSON.stringify({ name: pkg.name, scripts: pkg.scripts, ...out }, null, 2));
