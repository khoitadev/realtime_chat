import { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { AppModule } from '../app.module';
import { REDIS } from './redis.constants';
import { RedisIoAdapter } from './redis-io.adapter';
import { TcpRelay, tcpRelay } from '../../test/tcp-faults';
import { AddressInfo } from 'net';
import { randomUUID } from 'crypto';
import { io, Socket as ClientSocket } from 'socket.io-client';
import { WsTicketService } from '../realtime/ws-ticket.service';
import { PresenceService } from '../realtime/presence.service';

/**
 * The whole gateway, wired like main.ts (Socket.IO Redis adapter with its own pub/sub connections,
 * the message subscriber's duplicate, the shared client), behind a relay so Redis can fail after boot.
 * Each of the three closing steps (subscriber onModuleDestroy, adapter dispose, RedisModule
 * shutdown) is bounded by REDIS_QUIT_TIMEOUT_MS (2000 ms), so the whole close stays under 7000 ms.
 */
describe('gateway shutdown with every Redis connection (shared, subscriber, adapter pub/sub)', () => {
  const realUrl = new URL(process.env.REDIS_URL ?? 'redis://localhost:6379');
  let savedUrl: string | undefined;
  let relay: TcpRelay;
  let app: INestApplication | undefined;

  beforeEach(async () => {
    savedUrl = process.env.REDIS_URL;
    relay = await tcpRelay(realUrl.hostname, Number(realUrl.port || 6379));
    process.env.REDIS_URL = `redis://127.0.0.1:${relay.port}${realUrl.pathname}`;
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] }).compile();
    app = moduleRef.createNestApplication({ logger: false });
    const redis = app.get<Redis>(REDIS);
    redis.on('error', () => undefined);
    app.useWebSocketAdapter(new RedisIoAdapter(app, redis));
    await app.listen(0);
    expect(await redis.ping()).toBe('PONG');
  });

  afterEach(async () => {
    process.env.REDIS_URL = savedUrl;
    await relay.kill().catch(() => undefined);
  });

  async function closeWithin(ms: number): Promise<void> {
    const started = Date.now();
    await app!.close();
    expect(Date.now() - started).toBeLessThan(ms);
  }

  it('closes cleanly while Redis is healthy', async () => {
    await closeWithin(1000);
  });

  it('closes within the bound after Redis is lost (relay killed while connected)', async () => {
    await relay.kill();
    await new Promise((r) => setTimeout(r, 300)); // every client is now reconnecting

    await closeWithin(3000);
  }, 20000);

  it('closes within the bound after Redis hangs (relay frozen while connected)', async () => {
    relay.freeze();

    await closeWithin(7000);
  }, 20000);

  it('closes within the bound after Redis hangs while a socket is connected (presence cleanup)', async () => {
    const userId = randomUUID();
    const ticket = await app!.get(WsTicketService).issue(userId);
    const port = (app!.getHttpServer().address() as AddressInfo).port;
    const socket: ClientSocket = await new Promise((resolve, reject) => {
      const s = io(`http://127.0.0.1:${port}`, {
        auth: { ticket },
        transports: ['websocket'],
        reconnection: false,
        forceNew: true,
      });
      s.on('connect', () => resolve(s));
      s.on('connect_error', reject);
    });
    try {
      const presence = app!.get(PresenceService);
      const deadline = Date.now() + 5000;
      while (!(await presence.isOnline(userId))) {
        if (Date.now() > deadline) throw new Error('socket never registered presence');
        await new Promise((r) => setTimeout(r, 25));
      }
      relay.freeze(); // the presence cleanup on shutdown now writes to a Redis that never answers

      await closeWithin(7000);
    } finally {
      socket.disconnect();
    }
  }, 20000);
});
