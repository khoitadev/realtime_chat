/**
 * Generic readiness primitives. Self-contained on purpose (Node only) so the same file
 * can be copied verbatim into every service; only health.module.ts is service-specific.
 */

/** A dependency probe: resolves = up, rejects (or times out) = down. */
export type HealthCheck = { name: string; run: () => Promise<void> };

export type HealthReport = {
  status: 'ok' | 'unavailable';
  checks: Record<string, 'up' | 'down'>;
};

/** DI token for the service's HealthCheck[] (provided by health.module.ts). */
export const HEALTH_CHECKS = Symbol('HEALTH_CHECKS');
/** DI token for the per-check timeout in ms (provided by health.module.ts). */
export const HEALTH_TIMEOUT_MS = Symbol('HEALTH_TIMEOUT_MS');

export const DEFAULT_HEALTH_TIMEOUT_MS = 2000;

/**
 * Reads HEALTH_CHECK_TIMEOUT_MS (positive integer). Unset or empty falls back to 2000; anything
 * else that is not a positive integer throws.
 */
export function healthTimeoutMs(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env.HEALTH_CHECK_TIMEOUT_MS;
  if (raw === undefined || raw === '') return DEFAULT_HEALTH_TIMEOUT_MS;
  const value = Number(raw);
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`HEALTH_CHECK_TIMEOUT_MS must be a positive integer, got "${raw}"`);
  }
  return value;
}

async function runOne(check: HealthCheck, timeoutMs: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new Error(`timed out after ${timeoutMs}ms`)),
      timeoutMs,
    );
  });
  try {
    // Promise.resolve().then(...) turns a synchronous throw into a rejection.
    await Promise.race([Promise.resolve().then(() => check.run()), timeout]);
  } finally {
    clearTimeout(timer);
  }
}

/** Runs all checks in parallel, each bounded by timeoutMs. Never throws. */
export async function runChecks(
  checks: HealthCheck[],
  timeoutMs: number,
  onFailure?: (name: string, err: unknown) => void,
): Promise<HealthReport> {
  const results = await Promise.all(
    checks.map(async (check): Promise<[string, 'up' | 'down']> => {
      try {
        await runOne(check, timeoutMs);
        return [check.name, 'up'];
      } catch (err) {
        try {
          onFailure?.(check.name, err);
        } catch {
          // A broken failure hook must not break the probe.
        }
        return [check.name, 'down'];
      }
    }),
  );
  const report: HealthReport = { status: 'ok', checks: {} };
  for (const [name, state] of results) {
    report.checks[name] = state;
    if (state === 'down') report.status = 'unavailable';
  }
  return report;
}
