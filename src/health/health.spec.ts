import { INestApplication, Logger } from '@nestjs/common';
import { Test, TestingModuleBuilder } from '@nestjs/testing';
import { PrismaClient } from '@prisma/client';
import Redis from 'ioredis';
import { AddressInfo, createServer, Server, Socket } from 'net';
import { AppModule } from '../app.module';
import { MESSAGING_OPTIONS, MessagingOptions } from '../messaging/event.publisher';
import { PrismaService } from '../prisma/prisma.service';
import { REDIS } from '../redis/redis.constants';
import { HealthCheck, healthTimeoutMs, runChecks } from './health';

type Override = (builder: TestingModuleBuilder) => TestingModuleBuilder;

interface Running {
  app: INestApplication;
  url: string;
}

async function startApp(override: Override = (b) => b): Promise<Running> {
  const moduleRef = await override(Test.createTestingModule({ imports: [AppModule] })).compile();
  const app = moduleRef.createNestApplication({ logger: false });
  await app.listen(0);
  const port = (app.getHttpServer().address() as AddressInfo).port;
  return { app, url: `http://127.0.0.1:${port}` };
}

/** A port on which nothing listens. */
async function closedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

/** A TCP server that accepts connections and never replies. */
async function hangingServer(): Promise<{ port: number; close: () => Promise<void> }> {
  const sockets = new Set<Socket>();
  const server: Server = createServer((socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  return {
    port,
    close: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

function noBrokerOptions(amqpUrl?: string): MessagingOptions {
  return { amqpUrl, confirmTimeoutMs: 2000, reconnectDelayMs: 1000 };
}

function deadRedis(url: string): Redis {
  const client = new Redis(url, {
    lazyConnect: true,
    maxRetriesPerRequest: 0,
    retryStrategy: () => null,
  });
  client.on('error', () => undefined);
  return client;
}

async function getJson(url: string): Promise<{ status: number; body: any; ms: number }> {
  const started = Date.now();
  const res = await fetch(url);
  const body = await res.json();
  return { status: res.status, body, ms: Date.now() - started };
}

describe('health endpoints (chat-service)', () => {
  it('ready returns 200 and all checks up when dependencies are healthy', async () => {
    const { app, url } = await startApp();
    try {
      const res = await getJson(`${url}/health/ready`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({
        status: 'ok',
        checks: { postgres: 'up', redis: 'up', rabbitmq: 'up' },
      });
    } finally {
      await app.close();
    }
  });

  it('live returns 200 {"status":"ok"}', async () => {
    const { app, url } = await startApp();
    try {
      const res = await getJson(`${url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    } finally {
      await app.close();
    }
  });

  describe('ready returns 503 with the failing check down', () => {
    it('postgres pointed at a closed port', async () => {
      const port = await closedPort();
      const prisma = new PrismaClient({
        datasourceUrl: `postgresql://postgres:postgres@127.0.0.1:${port}/chat_test`,
      });
      const { app, url } = await startApp((b) => b.overrideProvider(PrismaService).useValue(prisma));
      try {
        const res = await getJson(`${url}/health/ready`);
        expect(res.status).toBe(503);
        expect(res.body).toEqual({
          status: 'unavailable',
          checks: { postgres: 'down', redis: 'up', rabbitmq: 'up' },
        });
      } finally {
        await app.close();
        await prisma.$disconnect();
      }
    });

    it('redis client disconnected', async () => {
      const { app, url } = await startApp();
      try {
        app.get<Redis>(REDIS).disconnect();
        const res = await getJson(`${url}/health/ready`);
        expect(res.status).toBe(503);
        expect(res.body).toEqual({
          status: 'unavailable',
          checks: { postgres: 'up', redis: 'down', rabbitmq: 'up' },
        });
      } finally {
        await app.close();
      }
    });

    it('rabbitmq publisher with no channel', async () => {
      const { app, url } = await startApp((b) =>
        b.overrideProvider(MESSAGING_OPTIONS).useValue(noBrokerOptions(undefined)),
      );
      try {
        const res = await getJson(`${url}/health/ready`);
        expect(res.status).toBe(503);
        expect(res.body).toEqual({
          status: 'unavailable',
          checks: { postgres: 'up', redis: 'up', rabbitmq: 'down' },
        });
      } finally {
        await app.close();
      }
    });
  });

  it('a dependency that hangs does not hang ready', async () => {
    const hang = await hangingServer();
    const old = process.env.HEALTH_CHECK_TIMEOUT_MS;
    process.env.HEALTH_CHECK_TIMEOUT_MS = '300';
    const redis = new Redis(`redis://127.0.0.1:${hang.port}`, { maxRetriesPerRequest: 3 });
    redis.on('error', () => undefined);
    let running: Running | undefined;
    try {
      running = await startApp((b) => b.overrideProvider(REDIS).useValue(redis));
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body.checks.redis).toBe('down');
      expect(res.ms).toBeLessThan(1500);
    } finally {
      if (old === undefined) delete process.env.HEALTH_CHECK_TIMEOUT_MS;
      else process.env.HEALTH_CHECK_TIMEOUT_MS = old;
      // The never-replying server would make quit() wait forever: end the client first
      // (destroying the server side makes its socket close promptly), then the app.
      if (redis.status !== 'end') {
        const ended = new Promise<void>((resolve) => redis.once('end', () => resolve()));
        redis.disconnect();
        await hang.close();
        await ended;
      } else {
        await hang.close();
      }
      await running?.app.close();
    }
  });

  describe('with every dependency broken', () => {
    let running: Running;
    let prisma: PrismaClient;
    let urls: string[];
    let hostPorts: string[];
    let warn: jest.SpyInstance;

    beforeAll(async () => {
      const [pgPort, redisPort, amqpPort] = [await closedPort(), await closedPort(), await closedPort()];
      const pgUrl = `postgresql://postgres:postgres@127.0.0.1:${pgPort}/chat_test`;
      const redisUrl = `redis://127.0.0.1:${redisPort}`;
      const amqpUrl = `amqp://chat:chat@127.0.0.1:${amqpPort}/chat_test`;
      urls = [pgUrl, redisUrl, amqpUrl];
      hostPorts = [pgPort, redisPort, amqpPort].map((p) => `127.0.0.1:${p}`);
      warn = jest.spyOn(Logger.prototype, 'warn');
      prisma = new PrismaClient({ datasourceUrl: pgUrl });
      running = await startApp((b) =>
        b
          .overrideProvider(PrismaService)
          .useValue(prisma)
          .overrideProvider(REDIS)
          .useValue(deadRedis(redisUrl))
          .overrideProvider(MESSAGING_OPTIONS)
          .useValue(noBrokerOptions(amqpUrl)),
      );
    });

    afterAll(async () => {
      await running.app.close();
      await prisma.$disconnect();
      warn.mockRestore();
    });

    it('live stays 200 when every dependency is down', async () => {
      const res = await getJson(`${running.url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    });

    it('ready body contains no connection string, host or error text', async () => {
      warn.mockClear();
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(Object.keys(res.body).sort()).toEqual(['checks', 'status']);
      expect(Object.keys(res.body.checks).sort()).toEqual(['postgres', 'rabbitmq', 'redis']);
      for (const v of Object.values(res.body.checks)) expect(['up', 'down']).toContain(v);
      expect(['ok', 'unavailable']).toContain(res.body.status);
      expect(res.body).toEqual({
        status: 'unavailable',
        checks: { postgres: 'down', redis: 'down', rabbitmq: 'down' },
      });

      // Every failure is logged with its message, and none of that text reaches the body.
      const failures = warn.mock.calls
        .map((c) => String(c[0]))
        .filter((m) => m.startsWith('health check '));
      expect(failures.map((m) => m.split(' ')[2]).sort()).toEqual(['postgres', 'rabbitmq', 'redis']);
      const messages = failures.map((m) => m.replace(/^health check \S+ failed: /, ''));
      for (const m of messages) expect(m.length).toBeGreaterThan(0);

      const text = JSON.stringify(res.body);
      for (const s of [...urls, ...hostPorts, ...messages]) expect(text).not.toContain(s);
    });
  });
});

describe('runChecks', () => {
  afterEach(() => jest.useRealTimers());

  it('an empty list is ok', async () => {
    expect(await runChecks([], 1000)).toEqual({ status: 'ok', checks: {} });
  });

  it('a throwing check is down and onFailure is called with its name', async () => {
    const onFailure = jest.fn();
    const boom = new Error('boom');
    const checks: HealthCheck[] = [
      { name: 'a', run: async () => undefined },
      {
        name: 'b',
        run: () => {
          throw boom;
        },
      },
      { name: 'c', run: () => Promise.reject(boom) },
    ];
    const report = await runChecks(checks, 1000, onFailure);
    expect(report).toEqual({ status: 'unavailable', checks: { a: 'up', b: 'down', c: 'down' } });
    expect(onFailure).toHaveBeenCalledWith('b', boom);
    expect(onFailure).toHaveBeenCalledWith('c', boom);
    expect(onFailure).toHaveBeenCalledTimes(2);
  });

  it('never throws, even if onFailure throws', async () => {
    const report = await runChecks([{ name: 'x', run: () => Promise.reject(new Error('x')) }], 1000, () => {
      throw new Error('logger broke');
    });
    expect(report).toEqual({ status: 'unavailable', checks: { x: 'down' } });
  });

  it('a check that never settles is down after the timeout', async () => {
    jest.useFakeTimers();
    const onFailure = jest.fn();
    const pending = runChecks([{ name: 'slow', run: () => new Promise<void>(() => undefined) }], 500, onFailure);
    await jest.advanceTimersByTimeAsync(500);
    expect(await pending).toEqual({ status: 'unavailable', checks: { slow: 'down' } });
    expect(onFailure).toHaveBeenCalledWith('slow', expect.any(Error));
    expect(jest.getTimerCount()).toBe(0);
  });

  it('runs checks in parallel', async () => {
    jest.useFakeTimers();
    const wait = () => new Promise<void>((r) => setTimeout(r, 100));
    const pending = runChecks(
      [
        { name: 'a', run: wait },
        { name: 'b', run: wait },
      ],
      150,
    );
    await jest.advanceTimersByTimeAsync(100);
    expect(await pending).toEqual({ status: 'ok', checks: { a: 'up', b: 'up' } });
  });

  it('clears its timers once every check settled (no leaked handles)', async () => {
    jest.useFakeTimers();
    await runChecks(
      [
        { name: 'a', run: async () => undefined },
        { name: 'b', run: () => Promise.reject(new Error('b')) },
      ],
      60_000,
    );
    expect(jest.getTimerCount()).toBe(0);
  });
});

describe('healthTimeoutMs', () => {
  it('defaults to 2000', () => {
    expect(healthTimeoutMs({})).toBe(2000);
  });

  it('parses a positive integer', () => {
    expect(healthTimeoutMs({ HEALTH_CHECK_TIMEOUT_MS: '300' })).toBe(300);
  });

  it.each(['0', '-5', '1.5', 'abc', '10ms', ' '])('throws on %p', (value) => {
    expect(() => healthTimeoutMs({ HEALTH_CHECK_TIMEOUT_MS: value })).toThrow(/HEALTH_CHECK_TIMEOUT_MS/);
  });
});
