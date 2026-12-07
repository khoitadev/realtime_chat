import { INestApplicationContext } from '@nestjs/common';
import { IoAdapter } from '@nestjs/platform-socket.io';
import { createAdapter } from '@socket.io/redis-adapter';
import Redis from 'ioredis';
import { Server, ServerOptions } from 'socket.io';
import { closeRedis } from './close-redis';

/**
 * Socket.IO adapter backed by Redis pub/sub so that `server.to(room).emit()`
 * reaches sockets connected to any instance. pub/sub need their own
 * connections (a subscriber-mode connection cannot run normal commands).
 */
export class RedisIoAdapter extends IoAdapter {
  private readonly clients: Redis[] = [];

  constructor(
    app: INestApplicationContext,
    private readonly redis: Redis,
  ) {
    super(app);
  }

  createIOServer(port: number, options?: ServerOptions): Server {
    const server = super.createIOServer(port, options) as Server;
    const pub = this.redis.duplicate();
    const sub = this.redis.duplicate();
    markCommandsHandled(pub);
    markCommandsHandled(sub);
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
 * or an outage) ioredis rejects the pending ones: mark every command's promise handled so that
 * cannot end in an unhandled rejection. Callers still receive the same promise.
 */
function markCommandsHandled(client: Redis): void {
  const send = client.sendCommand.bind(client);
  client.sendCommand = ((...args: Parameters<Redis['sendCommand']>) => {
    const result = send(...args) as Promise<unknown>;
    result.catch(() => undefined);
    return result;
  }) as Redis['sendCommand'];
}
