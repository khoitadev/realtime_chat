import { execFileSync } from 'node:child_process';

export const DEFAULT_IGNORE = [
  'docs/**',
  '.superpowers/**',
  '**/package-lock.json',
  '**/*.tsbuildinfo',
  '**/dist/**',
  '**/node_modules/**',
];

export function globToRegExp(glob) {
  let re = '';
  for (let i = 0; i < glob.length; i++) {
    const c = glob[i];
    if (c === '*') {
      if (glob[i + 1] === '*') {
        i++;
        if (glob[i + 1] === '/') {
          i++;
          re += '(?:.*/)?';
        } else {
          re += '.*';
        }
      } else {
        re += '[^/]*';
      }
    } else if ('.+?^${}()|[]\\'.includes(c)) {
      re += `\\${c}`;
    } else {
      re += c;
    }
  }
  return new RegExp(`^${re}$`);
}

function git(cwd, args, opts = {}) {
  return execFileSync('git', args, { cwd, encoding: 'utf8', maxBuffer: 64 * 1024 * 1024, ...opts });
}

/** package.json files are equal when everything but the dependency VERSIONS matches. */
export function normalizePackageJson(text) {
  const json = JSON.parse(text);
  for (const key of ['dependencies', 'devDependencies', 'peerDependencies', 'optionalDependencies']) {
    if (json[key]) {
      json[key] = Object.fromEntries(Object.keys(json[key]).sort().map((name) => [name, '*']));
    }
  }
  return JSON.stringify(json, null, 2);
}

/**
 * Compares the working tree of `workdir` with the tree of commit `end`.
 * Returns an array of { status, path, detail } for every difference that is not ignored.
 */
export function compareWithCommit(workdir, end, ignore = DEFAULT_IGNORE) {
  git(workdir, ['add', '-A']);
  const raw = git(workdir, ['diff', '--cached', '--name-status', '--no-renames', end]);
  const ignores = ignore.map(globToRegExp);
  const diffs = [];
  for (const line of raw.split('\n').filter(Boolean)) {
    const [status, path] = line.split('\t');
    if (ignores.some((re) => re.test(path))) continue;

    if (status === 'M' && path.endsWith('package.json')) {
      const mine = git(workdir, ['show', `:${path}`]);
      const theirs = git(workdir, ['show', `${end}:${path}`]);
      try {
        if (normalizePackageJson(mine) === normalizePackageJson(theirs)) continue;
      } catch {
        /* fall through and report */
      }
    }
    // status: A = only in the replay result, D = only in the end commit, M = content differs
    diffs.push({ status, path });
  }
  return diffs;
}

export function diffFor(workdir, end, path) {
  try {
    return git(workdir, ['diff', '--cached', '--no-color', end, '--', path]).split('\n').slice(0, 60).join('\n');
  } catch {
    return '';
  }
}
