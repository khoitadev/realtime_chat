import { chmodSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync, appendFileSync } from 'node:fs';
import { dirname, join, normalize, relative, resolve } from 'node:path';

function safePath(workdir, file) {
  const abs = resolve(workdir, normalize(file));
  const rel = relative(workdir, abs);
  if (rel.startsWith('..') || resolve(rel) === rel) {
    throw new Error(`path escapes the workdir: ${file}`);
  }
  return abs;
}

export function applyWrite(workdir, step) {
  const abs = safePath(workdir, step.file);
  mkdirSync(dirname(abs), { recursive: true });
  if (step.append) appendFileSync(abs, step.content);
  else writeFileSync(abs, step.content);
  if (step.exec) chmodSync(abs, 0o755);
}

export function applyEdit(workdir, step) {
  const abs = safePath(workdir, step.file);
  if (!existsSync(abs)) throw new Error(`edit target does not exist: ${step.file}`);
  let text = readFileSync(abs, 'utf8');
  step.hunks.forEach((hunk, index) => {
    const count = text.split(hunk.search).length - 1;
    if (count !== 1) {
      throw new Error(
        `${step.file}: hunk ${index + 1} SEARCH text matches ${count} times (must be exactly 1):\n${hunk.search.slice(0, 300)}`,
      );
    }
    text = text.replace(hunk.search, () => hunk.replace);
  });
  writeFileSync(abs, text);
}

export function applyDelete(workdir, step) {
  for (const p of step.paths) {
    rmSync(safePath(workdir, p), { recursive: true, force: true });
  }
}

export function applyFileStep(workdir, step) {
  if (step.kind === 'write') return applyWrite(workdir, step);
  if (step.kind === 'edit') return applyEdit(workdir, step);
  if (step.kind === 'delete') return applyDelete(workdir, step);
  throw new Error(`not a file step: ${step.kind}`);
}

export { join };
