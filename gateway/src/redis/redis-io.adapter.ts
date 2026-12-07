import { INestApplicationContext, Logger } from '@nestjs/common';
import { IoAdapter } from '@nestjs/platform-socket.io';
import { createAdapter } from '@socket.io/redis-adapter';
import Redis from 'ioredis';
import { Server, ServerOptions } from 'socket.io';
import { closeRedis } from './close-redis';
import { logRedisErrors, rateLimitedWarn } from './redis-error-log';

/**
 * Socket.IO adapter backed by Redis pub/sub so that `server.to(room).emit()`
 * reaches sockets connected to any instance. pub/sub need their own
 * connections (a subscriber-mode connection cannot run normal commands).
 */
export class RedisIoAdapter extends IoAdapter {
  private readonly clients: Redis[] = [];
  private readonly logger = new Logger(RedisIoAdapter.name);
  /** Shared by pub and sub, so one outage rejecting commands on both logs once per interval. */
  private readonly warnCommandFailed = rateLimitedWarn(this.logger);

  constructor(
    app: INestApplicationContext,
    private readonly redis: Redis,
  ) {
    super(app);
  }

  createIOServer(port: number, options?: ServerOptions): Server {
    const server = super.createIOServer(port, options) as Server;
    // duplicate() does not copy listeners; with only the adapter's own 'error' handler attached,
    // it prints "missing 'error' handler on this Redis client" on every failed reconnect.
    const pub = logRedisErrors(this.redis.duplicate(), this.logger, 'Redis (adapter pub)');
    const sub = logRedisErrors(this.redis.duplicate(), this.logger, 'Redis (adapter sub)');
    markCommandsHandled(pub, this.warnCommandFailed);
    markCommandsHandled(sub, this.warnCommandFailed);
    this.clients.push(pub, sub);
    server.adapter(createAdapter(pub, sub));
    return server;
  }

  /** Called by Nest's SocketModule.close() after the servers are closed. */
  async dispose(): Promise<void> {
    await Promise.all(this.clients.splice(0).map((c) => closeRedis(c)));
  }
}

/**
 * @socket.io/redis-adapter never handles the result of its commands (SUBSCRIBE at start,
 * PUBLISH, (P)UNSUBSCRIBE in close()). When the connection is dropped (a hung Redis at shutdown,
 * or an outage) ioredis rejects the pending ones: handle every command's rejection with a
 * rate-limited warn, so a failure is visible but cannot end in an unhandled rejection. Callers
 * still receive the same promise.
 */
function markCommandsHandled(client: Redis, warn: (message: string) => void): void {
  const send = client.sendCommand.bind(client);
  client.sendCommand = ((...args: Parameters<Redis['sendCommand']>) => {
    const result = send(...args) as Promise<unknown>;
    result.catch((err: Error) => warn(`Redis adapter command failed: ${err?.message ?? String(err)}`));
    return result;
  }) as Redis['sendCommand'];
}
