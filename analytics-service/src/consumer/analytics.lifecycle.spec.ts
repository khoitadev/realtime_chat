import { Test } from '@nestjs/testing';
import { AppModule } from '../app.module';
import { AnalyticsConfig, CONFIG, loadConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
import { resetBroker } from '../../test/broker';
import { AnalyticsConsumer } from './analytics.consumer';
import { createdEvent, createHarness, readEvent, waitFor } from '../../test/harness';
import { MessageRecord } from '../analytics/analytics.repository';
import * as amqp from 'amqplib';

describe('analytics-service lifecycle', () => {
  it('graceful shutdown finishes the in-flight message, acknowledges it and does not redeliver', async () => {
    const h = await createHarness();
    // Hold the handler inside its repository call until the test releases it.
    const original = h.repository.recordMessageCreated.bind(h.repository);
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    let entered = 0;
    h.repository.recordMessageCreated = async (m: MessageRecord) => {
      entered += 1;
      await gate;
      return original(m);
    };
    let appClosed = false;
    try {
      const event = createdEvent({ messageId: 'in-flight' });
      await h.publish(event);
      await waitFor(() => entered === 1); // the handler is now blocked inside the DB call

      const closing = h.app.close().then(() => (appClosed = true));
      await new Promise((r) => setTimeout(r, 300));
      expect(appClosed).toBe(false); // shutdown waits for the in-flight handler
      release();
      await closing;

      // Prisma reconnects lazily for this read; the row was written before the app closed.
      expect(await h.prisma.analyticsMessage.count({ where: { messageId: 'in-flight' } })).toBe(1);
      await h.prisma.$disconnect();
      expect(entered).toBe(1); // not redelivered while shutting down
      expect(await h.counts()).toEqual({ 'analytics.work': 0, 'analytics.retry': 0, 'analytics.dlq': 0 });
    } finally {
      release();
      if (!appClosed) await h.app.close().catch(() => undefined);
      await resetBroker(h.config.amqpUrl);
    }
  });

  it('starts without a broker and connects, then consumes, once the broker is reachable', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
    // Point at a closed port first; switch the (mutable) config to the real broker afterwards.
    const config: AnalyticsConfig = {
      ...loadConfig({ AMQP_URL: 'amqp://chat:chat@127.0.0.1:5999/chat_test', INTERNAL_SECRET: 's' }),
      reconnectDelayMs: 200,
      retryTtlMs: 200,
    };
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(CONFIG)
      .useValue(config)
      .compile();
    const app = moduleRef.createNestApplication();
    await app.init(); // must not throw or hang although the broker is unreachable
    const broker = moduleRef.get(BrokerService);
    const prisma = moduleRef.get(PrismaService);
    await cleanDatabase(prisma);

    try {
      expect(broker.isReady()).toBe(false);

      config.amqpUrl = url; // the broker "comes back"
      await waitFor(() => broker.isReady(), 8000);

      const connection = await amqp.connect(url);
      const ch = await connection.createConfirmChannel();
      const event = readEvent({ messageId: 'late', offsetMs: 1000 });
      ch.publish('chat.events', 'message.read', Buffer.from(JSON.stringify(event)), { persistent: true });
      await ch.waitForConfirms();
      await connection.close();

      await waitFor(async () => (await prisma.readState.count()) === 1);
    } finally {
      await app.close();
      await resetBroker(url);
    }
  });

  it('shuts down cleanly while idle', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
    const config = loadConfig({ AMQP_URL: url, INTERNAL_SECRET: 's' });
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(CONFIG)
      .useValue(config)
      .compile();
    const app = moduleRef.createNestApplication();
    await app.init();
    await waitFor(() => moduleRef.get(BrokerService).isReady());

    await expect(app.close()).resolves.toBeUndefined();
    await resetBroker(url);
  });

  it('isConsuming follows the connection: true, false after the connection drops, true again after reconnect', async () => {
    const h = await createHarness({ reconnectDelayMs: 1500 });
    const consumer = h.moduleRef.get(AnalyticsConsumer);
    const broker = h.moduleRef.get(BrokerService);
    try {
      await waitFor(() => consumer.isConsuming());
      expect(consumer.isConsuming()).toBe(true);

      await broker.restart();
      await waitFor(() => !consumer.isConsuming());
      expect(consumer.isConsuming()).toBe(false);

      await waitFor(() => consumer.isConsuming());
      expect(consumer.isConsuming()).toBe(true);
    } finally {
      await h.close();
    }
  });
});
