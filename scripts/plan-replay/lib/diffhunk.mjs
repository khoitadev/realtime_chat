// Human-readable edit hunks: unified-diff style (" " context, "-" removed, "+" added).
// A hunk becomes { search: context+removed, replace: context+added } and reuses the exact-match apply.

export function parseDiffHunks(body, where = 'diff block') {
  const hunks = [];
  let cur = null;
  const flush = () => {
    if (!cur) return;
    if (cur.search.length === 0) throw new Error(`${where}: hunk has no context or removed lines to anchor on`);
    hunks.push({ search: cur.search.join('\n'), replace: cur.replace.join('\n') });
    cur = null;
  };
  for (const line of body.split('\n')) {
    if (line.startsWith('@@')) {
      flush();
      cur = { search: [], replace: [] };
    } else if (!cur) {
      if (line.trim() !== '') throw new Error(`${where}: expected "@@" before hunk lines, got: "${line}"`);
    } else if (line.startsWith('+')) {
      cur.replace.push(line.slice(1));
    } else if (line.startsWith('-')) {
      cur.search.push(line.slice(1));
    } else if (line.startsWith(' ')) {
      cur.search.push(line.slice(1));
      cur.replace.push(line.slice(1));
    } else if (line === '') {
      cur.search.push('');
      cur.replace.push('');
    } else {
      throw new Error(`${where}: hunk line must start with " ", "-" or "+": "${line}"`);
    }
  }
  flush();
  if (hunks.length === 0) throw new Error(`${where}: no "@@" hunk found`);
  return hunks;
}

/** Line-level diff ops [{t:' '|'-'|'+', s}] between two string arrays (LCS). */
export function diffLines(a, b) {
  const n = a.length;
  const m = b.length;
  const lcs = Array.from({ length: n + 1 }, () => new Uint32Array(m + 1));
  for (let i = n - 1; i >= 0; i--) {
    for (let j = m - 1; j >= 0; j--) {
      lcs[i][j] = a[i] === b[j] ? lcs[i + 1][j + 1] + 1 : Math.max(lcs[i + 1][j], lcs[i][j + 1]);
    }
  }
  const ops = [];
  let i = 0;
  let j = 0;
  while (i < n || j < m) {
    if (i < n && j < m && a[i] === b[j]) ops.push({ t: ' ', s: a[i++] }), j++;
    else if (j < m && (i === n || lcs[i][j + 1] >= lcs[i + 1][j])) ops.push({ t: '+', s: b[j++] });
    else ops.push({ t: '-', s: a[i++] });
  }
  return ops;
}

/** Group ops into hunks with `ctx` lines of context. Returns arrays of ops. */
export function groupOps(ops, ctx) {
  const keep = new Array(ops.length).fill(false);
  ops.forEach((op, idx) => {
    if (op.t === ' ') return;
    for (let k = Math.max(0, idx - ctx); k <= Math.min(ops.length - 1, idx + ctx); k++) keep[k] = true;
  });
  const groups = [];
  let cur = null;
  ops.forEach((op, idx) => {
    if (keep[idx]) {
      if (!cur) groups.push((cur = []));
      cur.push(op);
    } else cur = null;
  });
  return groups;
}

export function renderGroups(groups) {
  return groups.map((g) => ['@@', ...g.map((o) => `${o.t}${o.s}`)].join('\n')).join('\n');
}
