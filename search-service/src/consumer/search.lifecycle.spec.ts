import * as amqp from 'amqplib';
import { Logger } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { AppModule } from '../app.module';
import { CONFIG, loadConfig, SearchConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { SearchConsumer } from './search.consumer';
import { MessageIndex } from '../search/message-index';
import { resetBroker } from '../../test/broker';
import { esClient, refresh, resetIndex } from '../../test/es';
import { createdEvent, createHarness, waitFor } from '../../test/harness';

describe('search-service lifecycle', () => {
  it('starts without a broker and connects, then consumes, once the broker is reachable', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
    const es = esClient();
    const config: SearchConfig = {
      ...loadConfig(),
      amqpUrl: 'amqp://chat:chat@127.0.0.1:5999/chat_test',
      reconnectDelayMs: 200,
      retryTtlMs: 200,
    };
    await resetIndex(es, config.esIndex);
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(CONFIG)
      .useValue(config)
      .compile();
    const app = moduleRef.createNestApplication();
    await app.init(); // must not throw or hang although the broker is unreachable
    const broker = moduleRef.get(BrokerService);

    try {
      expect(broker.isReady()).toBe(false);

      config.amqpUrl = url; // the broker "comes back"
      await waitFor(() => broker.isReady(), 8000);

      const connection = await amqp.connect(url);
      const ch = await connection.createConfirmChannel();
      const event = createdEvent({ messageId: 'late', content: 'arrived late' });
      ch.publish('chat.events', 'message.created', Buffer.from(JSON.stringify(event)), { persistent: true });
      await ch.waitForConfirms();
      await connection.close();

      const index = new MessageIndex(es, config.esIndex);
      await waitFor(async () => {
        if (!(await es.indices.exists({ index: config.esIndex }))) return false;
        await refresh(es, config.esIndex);
        return (await index.search({ roomId: 'room-1', q: 'late', limit: 5 })).items.length === 1;
      });
    } finally {
      await app.close();
      await resetBroker(url);
      await es.close();
    }
  });

  it('shuts down cleanly while idle', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(CONFIG)
      .useValue(loadConfig())
      .compile();
    const app = moduleRef.createNestApplication();
    await app.init();
    await waitFor(() => moduleRef.get(SearchConsumer).isConsuming());

    await expect(app.close()).resolves.toBeUndefined();
    await resetBroker(url);
  });

  it('shuts down cleanly when closed right after init, while the consumer may still be starting', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(CONFIG)
      .useValue(loadConfig())
      .compile();
    const app = moduleRef.createNestApplication();
    const errors = jest.spyOn(Logger.prototype, 'error');
    const warns = jest.spyOn(Logger.prototype, 'warn');
    try {
      await app.init();
      await expect(app.close()).resolves.toBeUndefined();
      expect(errors).not.toHaveBeenCalled();
      expect(warns).not.toHaveBeenCalled();
    } finally {
      jest.restoreAllMocks();
      await resetBroker(url);
    }
  });

  it('isConsuming follows the connection: true, false after the connection drops, true again after reconnect', async () => {
    const h = await createHarness({ reconnectDelayMs: 1500 });
    const consumer = h.moduleRef.get(SearchConsumer);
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
