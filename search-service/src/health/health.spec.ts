import { INestApplication, Logger } from '@nestjs/common';
import { Test, TestingModule } from '@nestjs/testing';
import { AddressInfo, createServer, Server, Socket } from 'net';
import { AppModule } from '../app.module';
import { BrokerService } from '../broker/broker.service';
import { CONFIG, loadConfig, SearchConfig } from '../config';
import { SearchConsumer } from '../consumer/search.consumer';
import { resetBroker } from '../../test/broker';
import { waitFor } from '../../test/harness';

interface Running {
  app: INestApplication;
  moduleRef: TestingModule;
  url: string;
}

async function startApp(config: Partial<SearchConfig> = {}): Promise<Running> {
  await resetBroker(process.env.AMQP_URL!);
  const full: SearchConfig = { ...loadConfig(), retryTtlMs: 200, reconnectDelayMs: 200, ...config };
  const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(CONFIG)
    .useValue(full)
    .compile();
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

function consumer(running: Running): SearchConsumer {
  return running.moduleRef.get(SearchConsumer);
}

describe('health endpoints (search-service)', () => {
  it('ready returns 200 and all checks up when dependencies are healthy', async () => {
    const running = await startApp();
    try {
      await waitFor(() => consumer(running).isConsuming());
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok', checks: { elasticsearch: 'up', rabbitmq: 'up' } });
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

  it('ready returns 503 with elasticsearch down when elasticsearch is at a closed port', async () => {
    const port = await closedPort();
    let running: Running | undefined;
    try {
      running = await startApp({ esUrl: `http://127.0.0.1:${port}` });
      await waitFor(() => consumer(running!).isConsuming());
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { elasticsearch: 'down', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
    }
  });

  it('an elasticsearch that hangs does not hang ready', async () => {
    const hang = await hangingServer();
    const old = process.env.HEALTH_CHECK_TIMEOUT_MS;
    process.env.HEALTH_CHECK_TIMEOUT_MS = '300';
    let running: Running | undefined;
    try {
      running = await startApp({ esUrl: `http://127.0.0.1:${hang.port}` });
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body.checks.elasticsearch).toBe('down');
      expect(res.ms).toBeLessThan(1500);
    } finally {
      if (old === undefined) delete process.env.HEALTH_CHECK_TIMEOUT_MS;
      else process.env.HEALTH_CHECK_TIMEOUT_MS = old;
      // Release the never-replying server first (the consumer's startup ensureIndex is still
      // waiting on it), so shutdown does not wait for the 5 s request timeout.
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
      expect(down.body).toEqual({ status: 'unavailable', checks: { elasticsearch: 'up', rabbitmq: 'down' } });

      await waitFor(async () => (await getJson(`${running.url}/health/ready`)).status === 200);
      const up = await getJson(`${running.url}/health/ready`);
      expect(up.status).toBe(200);
      expect(up.body).toEqual({ status: 'ok', checks: { elasticsearch: 'up', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
    }
  });

  describe('with every dependency broken', () => {
    let running: Running;
    let urls: string[];
    let hostPorts: string[];
    let warn: jest.SpyInstance;

    beforeAll(async () => {
      const [esPort, amqpPort] = [await closedPort(), await closedPort()];
      const esUrl = `http://127.0.0.1:${esPort}`;
      const amqpUrl = `amqp://chat:chat@127.0.0.1:${amqpPort}/chat_test`;
      urls = [esUrl, amqpUrl];
      hostPorts = [esPort, amqpPort].map((p) => `127.0.0.1:${p}`);
      warn = jest.spyOn(Logger.prototype, 'warn');
      running = await startApp({ esUrl, amqpUrl });
    });

    afterAll(async () => {
      await stopApp(running);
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
      expect(Object.keys(res.body.checks).sort()).toEqual(['elasticsearch', 'rabbitmq']);
      for (const v of Object.values(res.body.checks)) expect(['up', 'down']).toContain(v);
      expect(['ok', 'unavailable']).toContain(res.body.status);
      expect(res.body).toEqual({ status: 'unavailable', checks: { elasticsearch: 'down', rabbitmq: 'down' } });

      // Every failure is logged with its message, and none of that text reaches the body.
      const failures = warn.mock.calls
        .map((c) => String(c[0]))
        .filter((m) => m.startsWith('health check '));
      expect(failures.map((m) => m.split(' ')[2]).sort()).toEqual(['elasticsearch', 'rabbitmq']);
      const messages = failures.map((m) => m.replace(/^health check \S+ failed: /, ''));
      for (const m of messages) expect(m.length).toBeGreaterThan(0);

      const text = JSON.stringify(res.body);
      for (const s of [...urls, ...hostPorts, ...messages]) expect(text).not.toContain(s);
    });
  });
});
