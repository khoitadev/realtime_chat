export const CONFIG = Symbol('SEARCH_CONFIG');

export interface SearchConfig {
  amqpUrl: string;
  esUrl: string;
  esIndex: string;
  internalSecret: string;
  chatServiceUrl: string;
  jwksUrl: string;
  jwtIssuer: string;
  jwtAudience: string;
  /** Fixed TTL of the single retry queue (ms). */
  retryTtlMs: number;
  /** Unacked messages in flight. */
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

export function loadConfig(env: NodeJS.ProcessEnv = process.env): SearchConfig {
  return {
    amqpUrl: required(env, 'AMQP_URL'),
    esUrl: required(env, 'ES_URL'),
    esIndex: env.ES_INDEX || 'messages',
    internalSecret: required(env, 'INTERNAL_SECRET'),
    chatServiceUrl: required(env, 'CHAT_SERVICE_URL'),
    jwksUrl: required(env, 'AUTH_JWKS_URL'),
    jwtIssuer: env.JWT_ISSUER || 'auth-service',
    jwtAudience: env.JWT_AUDIENCE || 'realtime-chat',
    retryTtlMs: positiveInt(env, 'RETRY_TTL_MS', 10000),
    prefetch: positiveInt(env, 'PREFETCH', 10),
    maxAttempts: positiveInt(env, 'MAX_ATTEMPTS', 3),
    reconnectDelayMs: positiveInt(env, 'RECONNECT_DELAY_MS', 1000),
  };
}
