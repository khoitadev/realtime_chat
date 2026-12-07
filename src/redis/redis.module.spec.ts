import { Logger } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';
import { closedPort, hangingServer, TcpFault, tcpRelay } from '../../test/tcp-faults';
import { watchRedisErrors } from '../../test/redis-errors';

describe('RedisModule', () => {
  it('provides a connected ioredis client', async () => {
    const moduleRef = await Test.createTestingModule({ imports: [RedisModule] }).compile();
    const redis = moduleRef.get<Redis>(REDIS);

    expect(await redis.ping()).toBe('PONG');

    await moduleRef.close();
  });

  it('closes the connection on application shutdown', async () => {
    const moduleRef = await Test.createTestingModule({ imports: [RedisModule] }).compile();
    const redis = moduleRef.get<Redis>(REDIS);
    await redis.ping();

    await moduleRef.close();

    expect(redis.status).toBe('end');
  });

  describe('shutdown is bounded when Redis is not healthy', () => {
    const realUrl = new URL(process.env.REDIS_URL ?? 'redis://localhost:6379');
    const urlOn = (port: number) => `redis://127.0.0.1:${port}${realUrl.pathname}`;
    const faults: TcpFault[] = [];
    let savedUrl: string | undefined;

    beforeEach(() => {
      savedUrl = process.env.REDIS_URL;
    });

    afterEach(async () => {
      process.env.REDIS_URL = savedUrl;
      await Promise.all(faults.splice(0).map((f) => f.kill().catch(() => undefined)));
    });

    async function moduleOn(url: string) {
      process.env.REDIS_URL = url;
      const moduleRef = await Test.createTestingModule({ imports: [RedisModule] }).compile();
      const redis = moduleRef.get<Redis>(REDIS);
      redis.on('error', () => undefined);
      return { moduleRef, redis };
    }

    async function waitFor(fn: () => boolean, timeoutMs: number): Promise<void> {
      const deadline = Date.now() + timeoutMs;
      while (!fn()) {
        if (Date.now() > deadline) throw new Error(`condition not met within ${timeoutMs}ms`);
        await new Promise((r) => setTimeout(r, 20));
      }
    }

    /** After shutdown the client must not keep trying to reconnect in the background. */
    async function expectNoReconnect(redis: Redis): Promise<void> {
      let attempts = 0;
      redis.on('connecting', () => (attempts += 1));
      await new Promise((r) => setTimeout(r, 600));
      expect(attempts).toBe(0);
    }

    async function closeWithin(moduleRef: { close(): Promise<void> }, ms: number): Promise<number> {
      const started = Date.now();
      await moduleRef.close();
      const elapsed = Date.now() - started;
      expect(elapsed).toBeLessThan(ms);
      return elapsed;
    }

    it('logs an unreachable Redis as a deduplicated one-line warn, not as an ioredis unhandled error', async () => {
      const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
      try {
        process.env.REDIS_URL = urlOn(await closedPort());
        const moduleRef = await Test.createTestingModule({ imports: [RedisModule] }).compile();
        const errors = watchRedisErrors(moduleRef.get<Redis>(REDIS));
        await waitFor(() => errors.handled.length + errors.unhandled.length >= 3, 3000);

        await moduleRef.close();

        expect(errors.unhandled).toEqual([]);
        const redisWarns = warn.mock.calls.map((c) => String(c[0])).filter((m) => m.includes('ECONNREFUSED'));
        expect(redisWarns).toHaveLength(1); // the repeated message is not logged again
        expect(redisWarns[0]).not.toMatch(/\n/); // one line, no stack
      } finally {
        warn.mockRestore();
      }
    }, 10000);

    it('Redis unreachable from the start (closed port)', async () => {
      const { moduleRef, redis } = await moduleOn(urlOn(await closedPort()));
      await new Promise((r) => setTimeout(r, 300)); // a few reconnect attempts

      await closeWithin(moduleRef, 3000);
      await waitFor(() => redis.status === 'end', 1000);
      await expectNoReconnect(redis);
    }, 10000);

    it('Redis lost after boot (relay killed while connected)', async () => {
      const relay = await tcpRelay(realUrl.hostname, Number(realUrl.port || 6379));
      faults.push(relay);
      const { moduleRef, redis } = await moduleOn(urlOn(relay.port));
      expect(await redis.ping()).toBe('PONG');
      await relay.kill();
      await new Promise((r) => setTimeout(r, 300)); // now reconnecting

      await closeWithin(moduleRef, 3000);
      await waitFor(() => redis.status === 'end', 1000);
      await expectNoReconnect(redis);
    }, 10000);

    it('Redis hanging from the start (accepts TCP, never replies)', async () => {
      const server = await hangingServer();
      faults.push(server);
      const { moduleRef, redis } = await moduleOn(urlOn(server.port));
      await new Promise((r) => setTimeout(r, 300));

      await closeWithin(moduleRef, 3000);
      // The silent server never closes its side; ioredis destroys the socket after its
      // disconnectTimeout (2000 ms by default).
      await waitFor(() => redis.status === 'end', 3000);
    }, 10000);

    it('Redis hangs after boot (relay frozen while connected)', async () => {
      const relay = await tcpRelay(realUrl.hostname, Number(realUrl.port || 6379));
      faults.push(relay);
      const { moduleRef, redis } = await moduleOn(urlOn(relay.port));
      expect(await redis.ping()).toBe('PONG');
      relay.freeze();

      await closeWithin(moduleRef, 3000);
      // The dropped socket closes asynchronously right after.
      await waitFor(() => redis.status === 'end', 1000);
    }, 10000);
  });
});
