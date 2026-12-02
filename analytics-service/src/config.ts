export const CONFIG = Symbol('ANALYTICS_CONFIG');

export interface AnalyticsConfig {
  amqpUrl: string;
  internalSecret: string;
  /** Fixed TTL of the single retry queue (ms). */
  retryTtlMs: number;
  /** Unacked messages in flight. > 1 on purpose: the handlers are order-independent. */
  prefetch: number;
  /** Processing attempts after which a failing message is parked in the DLQ. */
  maxAttempts: number;
  reconnectDelayMs: number;
}

function required(env: NodeJS.ProcessEnv, name: string): string {
  const value = env[name];
  if (!value) {
    throw new Error(`${name} is required`);
  }
  return value;
}

function positiveInt(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n <= 0) {
    throw new Error(`${name} must be a positive integer`);
  }
  return n;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): AnalyticsConfig {
  return {
    amqpUrl: required(env, 'AMQP_URL'),
    internalSecret: required(env, 'INTERNAL_SECRET'),
    retryTtlMs: positiveInt(env, 'RETRY_TTL_MS', 10000),
    prefetch: positiveInt(env, 'PREFETCH', 10),
    maxAttempts: positiveInt(env, 'MAX_ATTEMPTS', 3),
    reconnectDelayMs: positiveInt(env, 'RECONNECT_DELAY_MS', 1000),
  };
}
