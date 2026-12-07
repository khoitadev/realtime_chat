import Redis from 'ioredis';

/** How often the same message may be logged again while a failure lasts. */
export const REDIS_WARN_INTERVAL_MS = 30_000;

/**
 * Returns a warn function that logs the first message at once, a changed message at once, and a
 * repeat of the last message at most once per `intervalMs`, so a long outage cannot flood the log.
 */
export function rateLimitedWarn(
  logger: { warn(message: string): void },
  intervalMs = REDIS_WARN_INTERVAL_MS,
): (message: string) => void {
  let last: string | undefined;
  let lastAt = 0;
  return (message) => {
    const now = Date.now();
    if (message === last && now - lastAt < intervalMs) return;
    last = message;
    lastAt = now;
    logger.warn(message);
  };
}

/**
 * Handles an ioredis client's 'error' events with a rate-limited one-line warn (message only, no
 * stack). Without a listener ioredis prints "[ioredis] Unhandled error event" plus the stack on
 * every failed (re)connect attempt. The client keeps reconnecting on its own either way.
 */
export function logRedisErrors(
  client: Redis,
  logger: { warn(message: string): void },
  label = 'Redis',
): Redis {
  const warn = rateLimitedWarn(logger);
  client.on('error', (err: Error) => warn(`${label} connection issue: ${err.message}`));
  return client;
}
