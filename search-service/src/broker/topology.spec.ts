import { assertTopology, DLQ, EXCHANGE, RETRY_QUEUE, WORK_QUEUE } from './topology';
import { resetBroker, withChannel } from '../../test/broker';

describe('search topology', () => {
  const url = process.env.AMQP_URL!;

  beforeEach(() => resetBroker(url));
  afterAll(() => resetBroker(url));

  it('declares every queue and is idempotent', async () => {
    await withChannel(url, async (ch) => {
      await assertTopology(ch, 500);
      await assertTopology(ch, 500);
      for (const q of [WORK_QUEUE, RETRY_QUEUE, DLQ]) {
        await expect(ch.checkQueue(q)).resolves.toBeDefined();
      }
    });
  });

  it('receives message.created and nothing else', async () => {
    await withChannel(url, async (ch) => {
      await assertTopology(ch, 500);
      for (const key of ['message.created', 'message.read', 'message.deleted']) {
        ch.publish(EXCHANGE, key, Buffer.from(key));
      }
      await ch.waitForConfirms();
      // Routing is synchronous inside the broker once the publisher confirm arrived.
      expect((await ch.checkQueue(WORK_QUEUE)).messageCount).toBe(1);
    });
  });
});
