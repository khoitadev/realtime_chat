import { INestApplication, Logger } from '@nestjs/common';
import { Test, TestingModule, TestingModuleBuilder } from '@nestjs/testing';
import Redis from 'ioredis';
import { AddressInfo, connect, createServer, Server, Socket } from 'net';
import { AppModule } from '../app.module';
import { BrokerService } from '../broker/broker.service';
import { CONFIG, loadConfig, NotificationConfig } from '../config';
import { NotificationConsumer } from '../consumer/notification.consumer';
import { REDIS } from '../redis/redis.module';
import { queueCount, resetBroker, withChannel } from '../../test/broker';
import { makeEvent, waitFor } from '../../test/harness';
import { cleanRedis } from '../../test/redis-cleanup';
import { startWebhookSink } from '../../test/webhook-sink';

type Override = (builder: TestingModuleBuilder) => TestingModuleBuilder;

interface Running {
  app: INestApplication;
  moduleRef: TestingModule;
  url: string;
}

/** No test here publishes to the webhook unless it passes its own sink URL. */
const UNUSED_WEBHOOK = 'http://127.0.0.1:9/hook';

async function startApp(
  config: Partial<NotificationConfig> = {},
  override: Override = (b) => b,
): Promise<Running> {
  await resetBroker(process.env.AMQP_URL!);
  const full: NotificationConfig = {
    ...loadConfig({
      AMQP_URL: process.env.AMQP_URL!,
      REDIS_URL: process.env.REDIS_URL!,
      PUSH_WEBHOOK_URL: UNUSED_WEBHOOK,
    }),
    retryTtlMs: [200, 400, 600],
    webhookTimeoutMs: 1000,
    reconnectDelayMs: 200,
    ...config,
  };
  const moduleRef = await override(
    Test.createTestingModule({ imports: [AppModule] }).overrideProvider(CONFIG).useValue(full),
  ).compile();
  const app = moduleRef.createNestApplication({ logger: false });
  await app.listen(0, '127.0.0.1');
  const port = (app.getHttpServer().address() as AddressInfo).port;
  return { app, moduleRef, url: `http://127.0.0.1:${port}` };
}

async function stopApp(running: Running | undefined): Promise<void> {
  await running?.app.close();
  await resetBroker(process.env.AMQP_URL!);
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

interface RedisProxy {
  port: number;
  /** Stop listening and drop every connection: the dependency is gone. */
  kill(): Promise<void>;
  /** Listen again on the same port, so the client can reconnect and quit cleanly. */
  revive(): Promise<void>;
}

/**
 * A TCP relay in front of the real test Redis. A client that is reconnecting never emits
 * 'end' on disconnect(), so "Redis gone" is a killed relay that is revived before shutdown.
 */
async function redisProxy(): Promise<RedisProxy> {
  const target = new URL(process.env.REDIS_URL!);
  const sockets = new Set<Socket>();
  const makeServer = (): Server =>
    createServer((client) => {
      const upstream = connect(Number(target.port || 6379), target.hostname);
      sockets.add(client);
      sockets.add(upstream);
      client.pipe(upstream);
      upstream.pipe(client);
      const drop = () => {
        client.destroy();
        upstream.destroy();
        sockets.delete(client);
        sockets.delete(upstream);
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

/** A REDIS client built like the app's own (RedisModule), aimed at the given port. */
function redisAt(port: number): { client: Redis; url: string } {
  const db = new URL(process.env.REDIS_URL!).pathname;
  const url = `redis://127.0.0.1:${port}${db}`;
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

async function getJson(url: string): Promise<{ status: number; body: any; ms: number }> {
  const started = Date.now();
  const res = await fetch(url);
  const body = await res.json();
  return { status: res.status, body, ms: Date.now() - started };
}

function consumer(running: Running): NotificationConsumer {
  return running.moduleRef.get(NotificationConsumer);
}

describe('health endpoints (notification-service)', () => {
  it('ready returns 200 and all checks up when dependencies are healthy', async () => {
    const running = await startApp();
    try {
      await waitFor(() => consumer(running).isConsuming());
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok', checks: { redis: 'up', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
    }
  });

  it('live returns 200 {"status":"ok"}', async () => {
    const running = await startApp();
    try {
      const res = await getJson(`${running.url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    } finally {
      await stopApp(running);
    }
  });

  it('the only HTTP surface is /health', async () => {
    const running = await startApp();
    try {
      expect((await fetch(`${running.url}/`)).status).toBe(404);
      expect((await fetch(`${running.url}/rooms`)).status).toBe(404);
    } finally {
      await stopApp(running);
    }
  });

  it('ready returns 503 with redis down when Redis goes away', async () => {
    const proxy = await redisProxy();
    const { client } = redisAt(proxy.port);
    let running: Running | undefined;
    try {
      running = await startApp({}, (b) => b.overrideProvider(REDIS).useValue(client));
      await waitFor(() => consumer(running!).isConsuming());
      expect((await getJson(`${running.url}/health/ready`)).status).toBe(200);

      await proxy.kill();
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { redis: 'down', rabbitmq: 'up' } });
    } finally {
      // Bring Redis back so the reconnecting client can quit cleanly on shutdown.
      await proxy.revive();
      await waitFor(() => client.status === 'ready');
      await stopApp(running);
      await endClient(client);
      await proxy.kill();
    }
  });

  it('a Redis that hangs does not hang ready', async () => {
    const hang = await hangingServer();
    const { client } = redisAt(hang.port);
    const old = process.env.HEALTH_CHECK_TIMEOUT_MS;
    process.env.HEALTH_CHECK_TIMEOUT_MS = '300';
    let running: Running | undefined;
    try {
      running = await startApp({}, (b) => b.overrideProvider(REDIS).useValue(client));
      await waitFor(() => consumer(running!).isConsuming());
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { redis: 'down', rabbitmq: 'up' } });
      expect(res.ms).toBeLessThan(1500);
    } finally {
      if (old === undefined) delete process.env.HEALTH_CHECK_TIMEOUT_MS;
      else process.env.HEALTH_CHECK_TIMEOUT_MS = old;
      // Release the never-replying server and its client first, so shutdown waits on neither.
      await endClient(client);
      await hang.close();
      await stopApp(running);
    }
  });

  it('rabbitmq goes down while the broker connection is dropped and back up after reconnect', async () => {
    const running = await startApp({ reconnectDelayMs: 1500 });
    try {
      await waitFor(() => consumer(running).isConsuming());
      expect((await getJson(`${running.url}/health/ready`)).status).toBe(200);

      await running.moduleRef.get(BrokerService).restart();
      await waitFor(() => !consumer(running).isConsuming());
      const down = await getJson(`${running.url}/health/ready`);
      expect(down.status).toBe(503);
      expect(down.body).toEqual({ status: 'unavailable', checks: { redis: 'up', rabbitmq: 'down' } });

      await waitFor(async () => (await getJson(`${running.url}/health/ready`)).status === 200);
      const up = await getJson(`${running.url}/health/ready`);
      expect(up.status).toBe(200);
      expect(up.body).toEqual({ status: 'ok', checks: { redis: 'up', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
    }
  });

  it('graceful shutdown with the HTTP listener still finishes the in-flight message', async () => {
    const sink = await startWebhookSink();
    const redis = new Redis(process.env.REDIS_URL!);
    let running: Running | undefined;
    try {
      await cleanRedis(redis);
      running = await startApp({ pushWebhookUrl: sink.url });
      await waitFor(() => consumer(running!).isConsuming());
      sink.setResponder(() => ({ status: 200, delayMs: 500 }));
      const event = makeEvent({ recipientIds: ['u1'] });
      await withChannel(process.env.AMQP_URL!, async (ch) => {
        ch.publish('chat.events', 'message.created', Buffer.from(JSON.stringify(event)), {
          persistent: true,
          contentType: 'application/json',
        });
        await ch.waitForConfirms();
      });
      await waitFor(() => sink.requests.length === 1); // the handler is blocked in the webhook call

      await running.app.close();

      expect(await redis.get(`notif:${event.eventId}:u1`)).toBe('done');
      expect(sink.requests).toHaveLength(1);
      expect(await queueCount(process.env.AMQP_URL!, 'notifications.work')).toBe(0);
    } finally {
      await running?.app.close();
      await resetBroker(process.env.AMQP_URL!);
      await redis.quit();
      await sink.close();
    }
  });

  describe('with every dependency broken', () => {
    let running: Running;
    let proxy: RedisProxy;
    let client: Redis;
    let urls: string[];
    let hostPorts: string[];
    let warn: jest.SpyInstance;

    beforeAll(async () => {
      const amqpPort = await closedPort();
      const amqpUrl = `amqp://chat:chat@127.0.0.1:${amqpPort}/chat_test`;
      proxy = await redisProxy();
      let redisUrl: string;
      ({ client, url: redisUrl } = redisAt(proxy.port));
      urls = [redisUrl, amqpUrl];
      hostPorts = [proxy.port, amqpPort].map((p) => `127.0.0.1:${p}`);
      running = await startApp({ amqpUrl }, (b) => b.overrideProvider(REDIS).useValue(client));
      await proxy.kill();
      warn = jest.spyOn(Logger.prototype, 'warn');
    });

    afterAll(async () => {
      warn.mockRestore();
      // Bring Redis back so the reconnecting client can quit cleanly on shutdown.
      await proxy.revive();
      await waitFor(() => client.status === 'ready');
      await stopApp(running);
      await endClient(client);
      await proxy.kill();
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
      expect(Object.keys(res.body.checks).sort()).toEqual(['rabbitmq', 'redis']);
      for (const v of Object.values(res.body.checks)) expect(['up', 'down']).toContain(v);
      expect(['ok', 'unavailable']).toContain(res.body.status);
      expect(res.body).toEqual({ status: 'unavailable', checks: { redis: 'down', rabbitmq: 'down' } });

      // Every failure is logged with its message, and none of that text reaches the body.
      const failures = warn.mock.calls
        .map((c) => String(c[0]))
        .filter((m) => m.startsWith('health check '));
      expect(failures.map((m) => m.split(' ')[2]).sort()).toEqual(['rabbitmq', 'redis']);
      const messages = failures.map((m) => m.replace(/^health check \S+ failed: /, ''));
      for (const m of messages) expect(m.length).toBeGreaterThan(0);

      const text = JSON.stringify(res.body);
      for (const s of [...urls, ...hostPorts, ...messages]) expect(text).not.toContain(s);
    });
  });
});
