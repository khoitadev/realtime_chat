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
    let finished = false;
    const finish = (code) => {
      if (finished) return;
      finished = true;
      clearTimeout(timer);
      child.stdout.destroy();
      child.stderr.destroy();
      resolvePromise({ code, output, timedOut });
    };
    const timer = setTimeout(() => {
      timedOut = true;
      try {
        process.kill(-child.pid, 'SIGKILL');
      } catch {
        /* already gone */
      }
    }, step.timeout * 1000);

    // `exit` fires when bash itself ends. Background servers started by the step may keep the
    // stdout/stderr pipes open for ever, so `close` is not awaited beyond a short grace period.
    child.on('exit', (code) => setTimeout(() => finish(code ?? 1), 1500));
    child.on('close', (code) => finish(code ?? 1));
    child.on('error', (err) => {
      output += `\nspawn error: ${err.message}`;
      finish(1);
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
