import Redis from 'ioredis';

/** How long a healthy-looking Redis gets to answer QUIT before the socket is dropped. */
export const REDIS_QUIT_TIMEOUT_MS = 2000;

/**
 * Closes an ioredis client without ever hanging shutdown.
 *
 * - Not `ready` (connecting/reconnecting to an unreachable or silent Redis): a QUIT would wait in
 *   the offline queue for a connection that may never come, so drop the connection at once.
 *   While `reconnecting` there is no socket, only a retry timer: `disconnect()` alone cancels the
 *   timer but leaves the client `reconnecting` forever (never 'end'). Starting the attempt and
 *   cancelling it before it opens a socket makes ioredis reject the queued commands and end the
 *   client.
 * - `ready`: QUIT and wait for the socket to actually close ('end'; quit() resolves on +OK, before
 *   that), but only up to `timeoutMs`: a Redis that accepts TCP but never answers would keep QUIT
 *   pending forever. On timeout, drop the connection.
 */
export async function closeRedis(client: Redis, timeoutMs = REDIS_QUIT_TIMEOUT_MS): Promise<void> {
  if (client.status === 'end') return;
  if (client.status !== 'ready') {
    if (client.status === 'reconnecting') client.connect().catch(() => undefined);
    client.disconnect();
    return;
  }
  const ended = new Promise<void>((resolve) => client.once('end', () => resolve()));
  const graceful = Promise.all([client.quit().catch(() => undefined), ended]).then(() => true);
  let timer: NodeJS.Timeout | undefined;
  const timedOut = new Promise<false>((resolve) => {
    timer = setTimeout(() => resolve(false), timeoutMs);
  });
  const closed = await Promise.race([graceful, timedOut]);
  clearTimeout(timer);
  if (!closed) client.disconnect();
}
