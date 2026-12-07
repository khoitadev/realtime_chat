import { INestApplication, Logger } from '@nestjs/common';
import { Test, TestingModuleBuilder } from '@nestjs/testing';
import { createServer as createHttpServer, Server as HttpServer } from 'http';
import Redis from 'ioredis';
import { AddressInfo, connect, createServer, Server, Socket } from 'net';
import { AppModule } from '../app.module';
import { REDIS } from '../redis/redis.constants';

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

interface RedisProxy {
  port: number;
  /** Stop relaying Redis replies: the dependency hangs (connections stay open). */
  freeze(): void;
  /** Relay again, flushing whatever was held back. */
  thaw(): void;
  /** Stop listening and drop every connection: the dependency is gone. */
  kill(): Promise<void>;
  /** Listen again on the same port, so clients can reconnect and shut down cleanly. */
  revive(): Promise<void>;
}

/**
 * A TCP relay in front of the real test Redis, so the app can boot healthy (the gateway's
 * message subscriber needs Redis at startup) and the dependency is broken or hung afterwards.
 */
async function redisProxy(): Promise<RedisProxy> {
  const target = new URL(process.env.REDIS_URL ?? 'redis://localhost:6379');
  const upstreams = new Set<Socket>();
  const sockets = new Set<Socket>();
  let frozen = false;
  const makeServer = (): Server =>
    createServer((client) => {
      const upstream = connect(Number(target.port || 6379), target.hostname);
      sockets.add(client);
      sockets.add(upstream);
      upstreams.add(upstream);
      if (frozen) upstream.pause();
      client.pipe(upstream);
      upstream.pipe(client);
      const drop = () => {
        client.destroy();
        upstream.destroy();
        sockets.delete(client);
        sockets.delete(upstream);
        upstreams.delete(upstream);
      };
      client.on('error', drop).on('close', drop);
      upstream.on('error', drop).on('close', drop);
    });
  const listen = (srv: Server, port: number) =>
    new Promise<void>((resolve) => srv.listen(port, '127.0.0.1', resolve));
  let server = makeServer();
  await listen(server, 0);
  const port = (server.address() as AddressInfo).port;
  return {
    port,
    freeze: () => {
      frozen = true;
      for (const u of upstreams) u.pause();
    },
    thaw: () => {
      frozen = false;
      for (const u of upstreams) u.resume();
    },
    kill: async () => {
      for (const s of sockets) s.destroy();
      if (server.listening) await new Promise<void>((resolve) => server.close(() => resolve()));
    },
    revive: async () => {
      server = makeServer();
      await listen(server, port);
    },
  };
}

/** A REDIS client that goes through the proxy, on the same db as REDIS_URL. */
function proxiedRedis(proxy: RedisProxy): { client: Redis; url: string } {
  const target = new URL(process.env.REDIS_URL ?? 'redis://localhost:6379');
  const url = `redis://127.0.0.1:${proxy.port}${target.pathname}`;
  const client = new Redis(url, { maxRetriesPerRequest: 3 });
  client.on('error', () => undefined);
  return { client, url };
}

/** Ends the client without waiting on a broken/hung server, so app.close() cannot block on it. */
async function endClient(client: Redis): Promise<void> {
  if (client.status === 'end') return;
  const ended = new Promise<void>((resolve) => client.once('end', () => resolve()));
  client.disconnect();
  await ended;
}

/** An HTTP upstream that answers 200 to anything and counts what it saw. */
async function countingUpstream(): Promise<{ url: string; requests: string[]; close: () => Promise<void> }> {
  const requests: string[] = [];
  const server: HttpServer = createHttpServer((req, res) => {
    requests.push(`${req.method} ${req.url}`);
    res.setHeader('Content-Type', 'application/json');
    res.end(JSON.stringify({ status: 'ok', from: 'upstream' }));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    requests,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}

async function getJson(url: string): Promise<{ status: number; body: any; ms: number }> {
  const started = Date.now();
  const res = await fetch(url);
  const body = await res.json();
  return { status: res.status, body, ms: Date.now() - started };
}

describe('health endpoints (gateway)', () => {
  it('ready returns 200 and redis up when Redis is healthy', async () => {
    const { app, url } = await startApp();
    try {
      const res = await getJson(`${url}/health/ready`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok', checks: { redis: 'up' } });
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

  it('ready returns 503 with redis down when the redis client is disconnected', async () => {
    const { app, url } = await startApp();
    try {
      app.get<Redis>(REDIS).disconnect();
      const res = await getJson(`${url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { redis: 'down' } });
    } finally {
      await app.close();
    }
  });

  it('a Redis that hangs does not hang ready', async () => {
    const proxy = await redisProxy();
    const { client } = proxiedRedis(proxy);
    const old = process.env.HEALTH_CHECK_TIMEOUT_MS;
    process.env.HEALTH_CHECK_TIMEOUT_MS = '300';
    let running: Running | undefined;
    try {
      running = await startApp((b) => b.overrideProvider(REDIS).useValue(client));
      proxy.freeze();
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { redis: 'down' } });
      expect(res.ms).toBeLessThan(1500);
    } finally {
      if (old === undefined) delete process.env.HEALTH_CHECK_TIMEOUT_MS;
      else process.env.HEALTH_CHECK_TIMEOUT_MS = old;
      // Thaw so pending replies (and the subscriber's QUIT) can complete, then shut down.
      proxy.thaw();
      await running?.app.close();
      await endClient(client);
      await proxy.kill();
    }
  });

  describe('with Redis gone (proxy killed after boot)', () => {
    let running: Running;
    let proxy: RedisProxy;
    let client: Redis;
    let redisUrl: string;
    let warn: jest.SpyInstance;

    beforeAll(async () => {
      proxy = await redisProxy();
      ({ client, url: redisUrl } = proxiedRedis(proxy));
      running = await startApp((b) => b.overrideProvider(REDIS).useValue(client));
      await proxy.kill();
      warn = jest.spyOn(Logger.prototype, 'warn');
    });

    afterAll(async () => {
      warn.mockRestore();
      // Bring Redis back so the reconnecting clients (incl. the subscriber's) can quit cleanly.
      await proxy.revive();
      await running.app.close();
      await endClient(client);
      await proxy.kill();
    });

    it('ready returns 503 with redis down', async () => {
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { redis: 'down' } });
    });

    it('live stays 200 when Redis is down', async () => {
      const res = await getJson(`${running.url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    });

    it('ready body contains no connection string, host or error text', async () => {
      warn.mockClear();
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(Object.keys(res.body).sort()).toEqual(['checks', 'status']);
      expect(Object.keys(res.body.checks)).toEqual(['redis']);
      for (const v of Object.values(res.body.checks)) expect(['up', 'down']).toContain(v);
      expect(['ok', 'unavailable']).toContain(res.body.status);

      // The failure is logged with its message, and none of that text reaches the body.
      const failures = warn.mock.calls
        .map((c) => String(c[0]))
        .filter((m) => m.startsWith('health check '));
      expect(failures.map((m) => m.split(' ')[2])).toEqual(['redis']);
      const messages = failures.map((m) => m.replace(/^health check \S+ failed: /, ''));
      for (const m of messages) expect(m.length).toBeGreaterThan(0);

      const text = JSON.stringify(res.body);
      for (const s of [redisUrl, `127.0.0.1:${proxy.port}`, ...messages]) {
        expect(text).not.toContain(s);
      }
    });
  });

  it('GET /health/ready on the gateway is answered by the gateway, not proxied', async () => {
    const upstream = await countingUpstream();
    const keys = ['AUTH_SERVICE_URL', 'CHAT_SERVICE_URL', 'SEARCH_SERVICE_URL'] as const;
    const old = keys.map((k) => process.env[k]);
    for (const k of keys) process.env[k] = upstream.url;
    let running: Running | undefined;
    try {
      running = await startApp();
      const ready = await getJson(`${running.url}/health/ready`);
      expect(ready.status).toBe(200);
      expect(ready.body).toEqual({ status: 'ok', checks: { redis: 'up' } });
      const live = await getJson(`${running.url}/health/live`);
      expect(live.status).toBe(200);
      expect(live.body).toEqual({ status: 'ok' });
      expect(upstream.requests).toEqual([]);
    } finally {
      keys.forEach((k, i) => {
        if (old[i] === undefined) delete process.env[k];
        else process.env[k] = old[i];
      });
      await running?.app.close();
      await upstream.close();
    }
  });
});
