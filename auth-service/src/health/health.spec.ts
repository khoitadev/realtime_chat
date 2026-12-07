import { INestApplication, Logger } from '@nestjs/common';
import { Test, TestingModuleBuilder } from '@nestjs/testing';
import { PrismaClient } from '@prisma/client';
import { AddressInfo, createServer } from 'net';
import { AppModule } from '../app.module';
import { PrismaService } from '../prisma/prisma.service';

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

async function getJson(url: string): Promise<{ status: number; body: any }> {
  const res = await fetch(url);
  return { status: res.status, body: await res.json() };
}

describe('health endpoints (auth-service)', () => {
  it('ready returns 200 and postgres up when the database is healthy', async () => {
    const { app, url } = await startApp();
    try {
      const res = await getJson(`${url}/health/ready`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok', checks: { postgres: 'up' } });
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

  describe('with postgres broken (closed port)', () => {
    let running: Running;
    let prisma: PrismaClient;
    let pgUrl: string;
    let hostPort: string;
    let warn: jest.SpyInstance;

    beforeAll(async () => {
      const port = await closedPort();
      pgUrl = `postgresql://postgres:postgres@127.0.0.1:${port}/auth_test`;
      hostPort = `127.0.0.1:${port}`;
      warn = jest.spyOn(Logger.prototype, 'warn');
      prisma = new PrismaClient({ datasourceUrl: pgUrl });
      running = await startApp((b) => b.overrideProvider(PrismaService).useValue(prisma));
    });

    afterAll(async () => {
      await running.app.close();
      await prisma.$disconnect();
      warn.mockRestore();
    });

    it('ready returns 503 with postgres down', async () => {
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { postgres: 'down' } });
    });

    it('live stays 200 when postgres is down', async () => {
      const res = await getJson(`${running.url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    });

    it('ready body contains no connection string, host or error text', async () => {
      warn.mockClear();
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(Object.keys(res.body).sort()).toEqual(['checks', 'status']);
      expect(Object.keys(res.body.checks)).toEqual(['postgres']);
      for (const v of Object.values(res.body.checks)) expect(['up', 'down']).toContain(v);
      expect(['ok', 'unavailable']).toContain(res.body.status);

      // The failure is logged with its message, and none of that text reaches the body.
      const failures = warn.mock.calls
        .map((c) => String(c[0]))
        .filter((m) => m.startsWith('health check '));
      expect(failures.map((m) => m.split(' ')[2])).toEqual(['postgres']);
      const messages = failures.map((m) => m.replace(/^health check \S+ failed: /, ''));
      for (const m of messages) expect(m.length).toBeGreaterThan(0);

      const text = JSON.stringify(res.body);
      for (const s of [pgUrl, hostPort, ...messages]) expect(text).not.toContain(s);
    });
  });
});
