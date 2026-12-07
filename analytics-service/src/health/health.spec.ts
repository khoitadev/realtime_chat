import { INestApplication, Logger } from '@nestjs/common';
import { Test, TestingModule, TestingModuleBuilder } from '@nestjs/testing';
import { PrismaClient } from '@prisma/client';
import { AddressInfo, createServer, Server, Socket } from 'net';
import { AppModule } from '../app.module';
import { BrokerService } from '../broker/broker.service';
import { AnalyticsConfig, CONFIG, loadConfig } from '../config';
import { AnalyticsConsumer } from '../consumer/analytics.consumer';
import { PrismaService } from '../prisma/prisma.service';
import { resetBroker } from '../../test/broker';
import { waitFor } from '../../test/harness';

type Override = (builder: TestingModuleBuilder) => TestingModuleBuilder;

interface Running {
  app: INestApplication;
  moduleRef: TestingModule;
  url: string;
}

async function startApp(
  config: Partial<AnalyticsConfig> = {},
  override: Override = (b) => b,
): Promise<Running> {
  await resetBroker(process.env.AMQP_URL!);
  const full: AnalyticsConfig = { ...loadConfig(), retryTtlMs: 200, reconnectDelayMs: 200, ...config };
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

async function getJson(url: string): Promise<{ status: number; body: any; ms: number }> {
  const started = Date.now();
  const res = await fetch(url);
  const body = await res.json();
  return { status: res.status, body, ms: Date.now() - started };
}

function consumer(running: Running): AnalyticsConsumer {
  return running.moduleRef.get(AnalyticsConsumer);
}

describe('health endpoints (analytics-service)', () => {
  it('ready returns 200 and all checks up when dependencies are healthy', async () => {
    const running = await startApp();
    try {
      await waitFor(() => consumer(running).isConsuming());
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok', checks: { postgres: 'up', rabbitmq: 'up' } });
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

  it('ready returns 503 with postgres down when postgres is at a closed port', async () => {
    const port = await closedPort();
    const prisma = new PrismaClient({
      datasourceUrl: `postgresql://postgres:postgres@127.0.0.1:${port}/analytics_test`,
    });
    let running: Running | undefined;
    try {
      running = await startApp({}, (b) => b.overrideProvider(PrismaService).useValue(prisma));
      await waitFor(() => consumer(running!).isConsuming());
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { postgres: 'down', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
      await prisma.$disconnect();
    }
  });

  it('a postgres that hangs does not hang ready', async () => {
    const hang = await hangingServer();
    const old = process.env.HEALTH_CHECK_TIMEOUT_MS;
    process.env.HEALTH_CHECK_TIMEOUT_MS = '300';
    const prisma = new PrismaClient({
      datasourceUrl: `postgresql://postgres:postgres@127.0.0.1:${hang.port}/analytics_test?connect_timeout=5`,
    });
    let running: Running | undefined;
    try {
      running = await startApp({}, (b) => b.overrideProvider(PrismaService).useValue(prisma));
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body.checks.postgres).toBe('down');
      expect(res.ms).toBeLessThan(1500);
    } finally {
      if (old === undefined) delete process.env.HEALTH_CHECK_TIMEOUT_MS;
      else process.env.HEALTH_CHECK_TIMEOUT_MS = old;
      // Release the never-replying server first, so nothing waits on it during shutdown.
      await hang.close();
      await stopApp(running);
      await prisma.$disconnect();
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
      expect(down.body).toEqual({ status: 'unavailable', checks: { postgres: 'up', rabbitmq: 'down' } });

      await waitFor(async () => (await getJson(`${running.url}/health/ready`)).status === 200);
      const up = await getJson(`${running.url}/health/ready`);
      expect(up.status).toBe(200);
      expect(up.body).toEqual({ status: 'ok', checks: { postgres: 'up', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
    }
  });

  describe('with every dependency broken', () => {
    let running: Running;
    let prisma: PrismaClient;
    let urls: string[];
    let hostPorts: string[];
    let warn: jest.SpyInstance;

    beforeAll(async () => {
      const [pgPort, amqpPort] = [await closedPort(), await closedPort()];
      const pgUrl = `postgresql://postgres:postgres@127.0.0.1:${pgPort}/analytics_test`;
      const amqpUrl = `amqp://chat:chat@127.0.0.1:${amqpPort}/chat_test`;
      urls = [pgUrl, amqpUrl];
      hostPorts = [pgPort, amqpPort].map((p) => `127.0.0.1:${p}`);
      warn = jest.spyOn(Logger.prototype, 'warn');
      prisma = new PrismaClient({ datasourceUrl: pgUrl });
      running = await startApp({ amqpUrl }, (b) => b.overrideProvider(PrismaService).useValue(prisma));
    });

    afterAll(async () => {
      await stopApp(running);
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
      expect(Object.keys(res.body.checks).sort()).toEqual(['postgres', 'rabbitmq']);
      for (const v of Object.values(res.body.checks)) expect(['up', 'down']).toContain(v);
      expect(['ok', 'unavailable']).toContain(res.body.status);
      expect(res.body).toEqual({ status: 'unavailable', checks: { postgres: 'down', rabbitmq: 'down' } });

      // Every failure is logged with its message, and none of that text reaches the body.
      const failures = warn.mock.calls
        .map((c) => String(c[0]))
        .filter((m) => m.startsWith('health check '));
      expect(failures.map((m) => m.split(' ')[2]).sort()).toEqual(['postgres', 'rabbitmq']);
      const messages = failures.map((m) => m.replace(/^health check \S+ failed: /, ''));
      for (const m of messages) expect(m.length).toBeGreaterThan(0);

      const text = JSON.stringify(res.body);
      for (const s of [...urls, ...hostPorts, ...messages]) expect(text).not.toContain(s);
    });
  });
});
