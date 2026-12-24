// Parser for the executable plan format (see docs/superpowers/plans/README.md).
//
// A plan is ordinary Markdown. Only fenced code blocks with a machine marker are executed:
//   ```ts file=path/to/file.ts [exec|append|noeol] -> write the full file (noeol: no trailing newline)
//   ```edit file=path/to/file.ts          -> apply SEARCH/REPLACE hunks
//   ```diff file=path/to/file.ts          -> apply unified-diff style hunks (@@, ' ', '-', '+')
//   ```delete                             -> remove the listed paths (one per line)
//   ```bash run [expect=fail] [match=..]  -> run a command
// Every other fenced block is documentation and is ignored by the replay tool.

import { parseDiffHunks } from './diffhunk.mjs';

const TASK_HEADING = /^#{2,4}\s+Task\s+(\d+)\b(.*)$/i;

/** Splits an info string into tokens, honouring "double" and 'single' quotes after `=`. */
export function tokenizeInfo(info) {
  const tokens = [];
  const re = /([^\s=]+)(?:=("[^"]*"|'[^']*'|\S*))?/g;
  let m;
  while ((m = re.exec(info)) !== null) {
    let value = m[2];
    if (value !== undefined && /^(".*"|'.*')$/.test(value)) value = value.slice(1, -1);
    tokens.push({ key: m[1], value });
  }
  return tokens;
}

export function parseInfo(info) {
  const tokens = tokenizeInfo(info);
  let lang = '';
  const attrs = {};
  const flags = new Set();
  tokens.forEach((t, index) => {
    if (t.value !== undefined) attrs[t.key] = t.value;
    else if (index === 0) lang = t.key;
    else flags.add(t.key);
  });
  return { lang, attrs, flags };
}

export function parseMeta(markdown) {
  const m = /<!--\s*replay:([^>]*?)-->/s.exec(markdown);
  if (!m) return {};
  const meta = {};
  for (const { key, value } of tokenizeInfo(m[1].trim())) {
    if (value !== undefined) meta[key] = value;
  }
  return meta;
}

export function parseHunks(body, where = 'edit block') {
  const hunks = [];
  let state = 'out';
  let search = [];
  let replace = [];
  for (const line of body.split('\n')) {
    if (state === 'out') {
      if (line.startsWith('<<<<<<< SEARCH')) {
        state = 'search';
        search = [];
        replace = [];
      } else if (line.trim() !== '') {
        throw new Error(`${where}: unexpected text outside a SEARCH/REPLACE hunk: "${line}"`);
      }
    } else if (state === 'search') {
      if (line === '=======') state = 'replace';
      else search.push(line);
    } else if (line.startsWith('>>>>>>> REPLACE')) {
      if (search.join('\n') === '') throw new Error(`${where}: SEARCH must not be empty`);
      hunks.push({ search: search.join('\n'), replace: replace.join('\n') });
      state = 'out';
    } else {
      replace.push(line);
    }
  }
  if (state !== 'out') throw new Error(`${where}: unterminated SEARCH/REPLACE hunk`);
  if (hunks.length === 0) throw new Error(`${where}: no SEARCH/REPLACE hunk found`);
  return hunks;
}

/** Returns { meta, steps } where each step is write | edit | delete | run. */
export function parsePlan(markdown) {
  const lines = markdown.split('\n');
  const steps = [];
  let task = 0;
  let taskTitle = 'preamble';
  let i = 0;

  while (i < lines.length) {
    const line = lines[i];
    const fence = /^(`{3,}|~{3,})(.*)$/.exec(line);
    if (!fence) {
      const h = TASK_HEADING.exec(line);
      if (h) {
        task = Number(h[1]);
        taskTitle = h[2].replace(/^[\s:—–-]+/, '').trim();
      }
      i++;
      continue;
    }

    const marker = fence[1];
    const closing = new RegExp(`^${marker[0] === '`' ? '`' : '~'}{${marker.length},}\\s*$`);
    let j = i + 1;
    while (j < lines.length && !closing.test(lines[j])) j++;
    if (j >= lines.length) throw new Error(`plan line ${i + 1}: unterminated code fence`);

    const body = lines.slice(i + 1, j).join('\n');
    const { lang, attrs, flags } = parseInfo(fence[2].trim());
    const base = { task, taskTitle, line: i + 1 };
    const where = `plan line ${i + 1}`;

    if (lang === 'diff' && attrs.file) {
      steps.push({ ...base, kind: 'edit', file: attrs.file, hunks: parseDiffHunks(body, where) });
    } else if (lang === 'edit' && attrs.file) {
      steps.push({ ...base, kind: 'edit', file: attrs.file, hunks: parseHunks(body, where) });
    } else if (lang === 'delete') {
      const paths = body.split('\n').map((p) => p.trim()).filter(Boolean);
      steps.push({ ...base, kind: 'delete', paths });
    } else if (attrs.file) {
      const content = body === '' || flags.has('noeol') ? body : `${body}\n`;
      steps.push({
        ...base,
        kind: 'write',
        file: attrs.file,
        content,
        exec: flags.has('exec'),
        append: flags.has('append'),
      });
    } else if (flags.has('run')) {
      steps.push({
        ...base,
        kind: 'run',
        command: body,
        cwd: attrs.cwd ?? '.',
        expect: attrs.expect ?? 'pass',
        match: attrs.match,
        nomatch: attrs.nomatch,
        timeout: attrs.timeout ? Number(attrs.timeout) : 600,
      });
    }
    i = j + 1;
  }
  return { meta: parseMeta(markdown), steps };
}
