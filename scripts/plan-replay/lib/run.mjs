import { spawn } from 'node:child_process';
import { resolve } from 'node:path';

const MAX_OUTPUT = 400_000;

/** Runs a bash snippet; resolves with { code, output, timedOut }. Never rejects. */
export function runCommand(step, workdir, extraEnv = {}) {
  return new Promise((resolvePromise) => {
    const child = spawn('bash', ['-e', '-o', 'pipefail', '-c', step.command], {
      cwd: resolve(workdir, step.cwd),
      env: { ...process.env, REPLAY: '1', FORCE_COLOR: '0', CI: '1', ...extraEnv },
      detached: true,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let output = '';
    const onData = (chunk) => {
      output += chunk.toString();
      if (output.length > MAX_OUTPUT) output = output.slice(-MAX_OUTPUT);
    };
    child.stdout.on('data', onData);
    child.stderr.on('data', onData);

    let timedOut = false;
    const timer = setTimeout(() => {
      timedOut = true;
      try {
        process.kill(-child.pid, 'SIGKILL');
      } catch {
        /* already gone */
      }
    }, step.timeout * 1000);

    child.on('close', (code) => {
      clearTimeout(timer);
      resolvePromise({ code: code ?? 1, output, timedOut });
    });
    child.on('error', (err) => {
      clearTimeout(timer);
      resolvePromise({ code: 1, output: `${output}\nspawn error: ${err.message}`, timedOut });
    });
  });
}

/** Decides whether a finished run satisfies the step's expectations. */
export function judge(step, result) {
  const problems = [];
  if (result.timedOut) problems.push(`timed out after ${step.timeout}s`);
  if (step.expect === 'fail') {
    if (result.code === 0) problems.push('expected the command to FAIL (RED step) but it exited 0');
  } else if (result.code !== 0) {
    problems.push(`expected exit 0 but got ${result.code}`);
  }
  if (step.match !== undefined && !new RegExp(step.match, 'im').test(result.output)) {
    problems.push(`output does not match /${step.match}/`);
  }
  if (step.nomatch !== undefined && new RegExp(step.nomatch, 'im').test(result.output)) {
    problems.push(`output unexpectedly matches /${step.nomatch}/`);
  }
  return problems;
}
