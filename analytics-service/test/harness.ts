import * as amqp from 'amqplib';
import { randomUUID } from 'crypto';
import { INestApplication } from '@nestjs/common';
import { Test, TestingModule } from '@nestjs/testing';
import { AppModule } from '../src/app.module';
import { AnalyticsConfig, CONFIG, loadConfig } from '../src/config';
import { BrokerService } from '../src/broker/broker.service';
import { PrismaService } from '../src/prisma/prisma.service';
import { AnalyticsRepository } from '../src/analytics/analytics.repository';
import { cleanDatabase } from './db-cleanup';
import { resetBroker, withChannel } from './broker';

export const T0 = Date.parse('2026-12-01T10:00:00.000Z');
export const at = (offsetMs: number) => new Date(T0 + offsetMs).toISOString();

export function createdEvent(o: { messageId?: string; roomId?: string; senderId?: string; offsetMs?: number; eventId?: string } = {}) {
  return {
    eventId: o.eventId ?? randomUUID(),
    type: 'message.created',
    version: 1,
    occurredAt: at(o.offsetMs ?? 0),
    correlationId: 'corr-test',
    data: {
      messageId: o.messageId ?? randomUUID(),
      roomId: o.roomId ?? 'room-1',
      senderId: o.senderId ?? 'sender-1',
      createdAt: at(o.offsetMs ?? 0),
    },
  };
}

export function readEvent(o: { messageId: string; roomId?: string; userId?: string; offsetMs: number; eventId?: string }) {
  return {
    eventId: o.eventId ?? randomUUID(),
    type: 'message.read',
    version: 1,
    occurredAt: at(o.offsetMs),
    correlationId: 'corr-test',
    data: {
      roomId: o.roomId ?? 'room-1',
      userId: o.userId ?? 'reader-1',
      messageId: o.messageId,
      messageCreatedAt: at(o.offsetMs),
      readAt: at(o.offsetMs + 1000),
    },
  };
}

export async function waitFor(fn: () => boolean | Promise<boolean>, timeoutMs = 8000, intervalMs = 25): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

export interface Harness {
  app: INestApplication;
  url: string;
  config: AnalyticsConfig;
  moduleRef: TestingModule;
  prisma: PrismaService;
  repository: AnalyticsRepository;
  publish(event: { type: string }): Promise<void>;
  publishRaw(routingKey: string, content: Buffer): Promise<void>;
  counts(): Promise<Record<string, number>>;
  dlqMessages(): Promise<amqp.GetMessage[]>;
  /** True once the work queue has no ready and no unacked messages. */
  drained(): Promise<boolean>;
  close(): Promise<void>;
}

export async function createHarness(overrides: Partial<AnalyticsConfig> = {}): Promise<Harness> {
  const url = process.env.AMQP_URL!;
  await resetBroker(url);
  const config: AnalyticsConfig = {
    ...loadConfig({ AMQP_URL: url, INTERNAL_SECRET: process.env.INTERNAL_SECRET! }),
    retryTtlMs: 200,
    reconnectDelayMs: 200,
    ...overrides,
  };

  const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(CONFIG)
    .useValue(config)
    .compile();
  const app = moduleRef.createNestApplication();
  const prisma = moduleRef.get(PrismaService);
  await app.init();
  await cleanDatabase(prisma);
  await app.listen(0, '127.0.0.1');
  const address = app.getHttpServer().address() as { port: number };

  if (config.amqpUrl === url) {
    await waitFor(() => moduleRef.get(BrokerService).isReady());
  }

  const queueCount = (name: string) => withChannel(url, async (ch) => (await ch.checkQueue(name)).messageCount);

  return {
    app,
    url: `http://127.0.0.1:${address.port}`,
    config,
    moduleRef,
    prisma,
    repository: moduleRef.get(AnalyticsRepository),
    publish: (event) => harnessPublish(url, event.type, Buffer.from(JSON.stringify(event))),
    publishRaw: (key, content) => harnessPublish(url, key, content),
    counts: async () => ({
      'analytics.work': await queueCount('analytics.work'),
      'analytics.retry': await queueCount('analytics.retry'),
      'analytics.dlq': await queueCount('analytics.dlq'),
    }),
    dlqMessages: () =>
      withChannel(url, async (ch) => {
        const out: amqp.GetMessage[] = [];
        for (;;) {
          const m = await ch.get('analytics.dlq', { noAck: true });
          if (!m) break;
          out.push(m);
        }
        return out;
      }),
    drained: async () => (await queueCount('analytics.work')) === 0,
    close: async () => {
      await app.close();
      await resetBroker(url);
    },
  };
}

async function harnessPublish(url: string, routingKey: string, content: Buffer): Promise<void> {
  await withChannel(url, async (ch) => {
    await ch.assertExchange('chat.events', 'topic', { durable: true });
    ch.publish('chat.events', routingKey, content, { persistent: true, contentType: 'application/json' });
    await ch.waitForConfirms();
  });
}
