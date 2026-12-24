#!/usr/bin/env node
// Adds a visible "Tạo/Ghi đè/Sửa file `path`" label before every file/edit block of a plan.
// Docs-only: replay ignores plain text, so verified plans stay verified.
import { readFileSync, writeFileSync } from 'node:fs';
import { execFileSync } from 'node:child_process';

const [planPath] = process.argv.slice(2);
const base = /<!-- replay: base=([0-9a-f]+)/.exec(readFileSync(planPath, 'utf8'))?.[1];
if (!base) throw new Error('no replay header');
const existing = new Set(
  execFileSync('git', ['ls-tree', '-r', '--name-only', base], { maxBuffer: 1 << 28 }).toString().split('\n'),
);

const lines = readFileSync(planPath, 'utf8').split('\n');
const seen = new Set(existing);
const out = [];
let inFence = false;

for (const line of lines) {
  const fence = /^```(\S*)\s*(.*)$/.exec(line);
  if (fence) {
    if (!inFence) {
      const info = fence[2] || '';
      const lang = fence[1];
      const m = /(?:^|\s)file=(\S+)/.exec(info);
      if (m || lang === 'edit' || lang === 'diff') {
        const path = m ? m[1] : /file=(\S+)/.exec(info)?.[1];
        if (path) {
          const append = /\bappend\b/.test(info);
          const verb = lang === 'edit' || lang === 'diff' ? 'Sửa' : append ? 'Nối thêm vào' : seen.has(path) ? 'Ghi đè' : 'Tạo';
          // drop a label we already inserted on a previous run
          if (/^\*\*(Tạo|Ghi đè|Sửa|Nối thêm vào) file\*\*/.test(out[out.length - 2] ?? '')) out.splice(out.length - 2, 2);
          out.push(`**${verb} file** \`${path}\`:`, '');
          if (lang !== 'edit' && lang !== 'diff') seen.add(path);
        }
      }
    }
    inFence = !inFence;
  }
  out.push(line);
}
writeFileSync(planPath, out.join('\n'));
