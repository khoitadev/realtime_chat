import * as amqp from 'amqplib';
import { randomUUID } from 'crypto';
import { Client } from '@elastic/elasticsearch';
import { INestApplication } from '@nestjs/common';
import { Test, TestingModule } from '@nestjs/testing';
import { AppModule } from '../src/app.module';
import { CONFIG, loadConfig, SearchConfig } from '../src/config';
import { BrokerService } from '../src/broker/broker.service';
import { MessageIndex } from '../src/search/message-index';
import { esClient, refresh, resetIndex } from './es';
import { resetBroker, withChannel } from './broker';

export const T0 = Date.parse('2026-12-01T10:00:00.000Z');
export const at = (offsetMs: number) => new Date(T0 + offsetMs).toISOString();

export function createdEvent(
  o: {
    messageId?: string;
    roomId?: string;
    senderId?: string;
    content?: string;
    recipientIds?: string[];
    offsetMs?: number;
    eventId?: string;
  } = {},
) {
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
      preview: 'preview',
      recipientIds: o.recipientIds ?? ['member-1'],
      createdAt: at(o.offsetMs ?? 0),
      content: o.content ?? 'hello world',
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
  config: SearchConfig;
  moduleRef: TestingModule;
  /** A real-ES client + index handle, independent of the app's (possibly sabotaged) one. */
  es: Client;
  index: MessageIndex;
  publish(event: { type: string }): Promise<void>;
  publishRaw(routingKey: string, content: Buffer): Promise<void>;
  counts(): Promise<Record<string, number>>;
  dlqMessages(): Promise<amqp.GetMessage[]>;
  /** Number of documents in the test index after a refresh. */
  docCount(): Promise<number>;
  /** True once the work queue has no ready messages. */
  drained(): Promise<boolean>;
  close(): Promise<void>;
}

export async function createHarness(overrides: Partial<SearchConfig> = {}): Promise<Harness> {
  const url = process.env.AMQP_URL!;
  await resetBroker(url);
  const es = esClient();
  const config: SearchConfig = {
    ...loadConfig(),
    retryTtlMs: 200,
    reconnectDelayMs: 200,
    ...overrides,
  };
  await resetIndex(es, config.esIndex);

  const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(CONFIG)
    .useValue(config)
    .compile();
  const app = moduleRef.createNestApplication();
  await app.init();
  await waitFor(() => moduleRef.get(BrokerService).isReady());

  const queueCount = (name: string) => withChannel(url, async (ch) => (await ch.checkQueue(name)).messageCount);

  return {
    app,
    config,
    moduleRef,
    es,
    index: new MessageIndex(es, config.esIndex),
    publish: (event) => harnessPublish(url, event.type, Buffer.from(JSON.stringify(event))),
    publishRaw: (key, content) => harnessPublish(url, key, content),
    counts: async () => ({
      'search.work': await queueCount('search.work'),
      'search.retry': await queueCount('search.retry'),
      'search.dlq': await queueCount('search.dlq'),
    }),
    dlqMessages: () =>
      withChannel(url, async (ch) => {
        const out: amqp.GetMessage[] = [];
        for (;;) {
          const m = await ch.get('search.dlq', { noAck: true });
          if (!m) break;
          out.push(m);
        }
        return out;
      }),
    docCount: async () => {
      if (!(await es.indices.exists({ index: config.esIndex }))) return 0;
      await refresh(es, config.esIndex);
      return (await es.count({ index: config.esIndex })).count;
    },
    drained: async () => (await queueCount('search.work')) === 0,
    close: async () => {
      await app.close();
      await resetBroker(url);
      await es.close();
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
