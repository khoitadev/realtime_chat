import Redis from 'ioredis';

/**
 * Records every 'error' an ioredis client emits and whether a listener handled it.
 *
 * ioredis (Redis.js silentEmit) prints "[ioredis] Unhandled error event" + stack exactly when an
 * 'error' is emitted while the client has no 'error' listener. A `console.error` spy cannot observe
 * that under Jest: the socket errors come from Node's realm, so ioredis' `error instanceof Error`
 * check is false inside the Jest sandbox and nothing is printed. This watches the same condition
 * at its source instead.
 */
export function watchRedisErrors(client: Redis): { handled: string[]; unhandled: string[] } {
  const seen = { handled: [] as string[], unhandled: [] as string[] };
  const silentEmit = client.silentEmit.bind(client);
  client.silentEmit = (eventName: string, arg?: unknown) => {
    if (eventName === 'error') {
      const message = (arg as Error)?.message ?? String(arg);
      (client.listenerCount('error') > 0 ? seen.handled : seen.unhandled).push(message);
    }
    return silentEmit(eventName, arg);
  };
  return seen;
}
