import * as amqp from 'amqplib';
import { assertTopology, DLQ, EXCHANGE, RETRY_QUEUE, WORK_QUEUE } from './topology';
import { resetBroker, withChannel } from '../../test/broker';

describe('analytics topology', () => {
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

  it('receives message.created and message.read, nothing else', async () => {
    await withChannel(url, async (ch) => {
      await assertTopology(ch, 500);
      for (const key of ['message.created', 'message.read', 'message.deleted']) {
        ch.publish(EXCHANGE, key, Buffer.from(key));
      }
      await ch.waitForConfirms();
      await new Promise((r) => setTimeout(r, 200));
      expect((await ch.checkQueue(WORK_QUEUE)).messageCount).toBe(2);
    });
  });

  it('a retried message returns to the work queue only, never to another consumer of chat.events', async () => {
    const otherUrl = url;
    const connection = await amqp.connect(otherUrl);
    try {
      const ch = await connection.createConfirmChannel();
      await assertTopology(ch, 300);
      // Stand-in for notification-service: its own queue bound to the same routing key.
      await ch.assertQueue('probe.other-consumer', { exclusive: true, autoDelete: true });
      await ch.bindQueue('probe.other-consumer', EXCHANGE, 'message.created');

      ch.publish(EXCHANGE, 'message.created', Buffer.from('once'));
      await ch.waitForConfirms();
      const msg = await waitGet(ch, WORK_QUEUE);
      // Retry the way the consumer does: copy into the retry queue, ack the original.
      ch.sendToQueue(RETRY_QUEUE, msg.content, { persistent: true });
      await ch.waitForConfirms();
      ch.ack(msg);

      await waitGet(ch, WORK_QUEUE); // TTL expired, dead-lettered back into the work queue
      await new Promise((r) => setTimeout(r, 200));
      expect((await ch.checkQueue('probe.other-consumer')).messageCount).toBe(1); // the original only
    } finally {
      await connection.close().catch(() => undefined);
    }
  });
});

async function waitGet(ch: amqp.Channel, queue: string, timeoutMs = 5000): Promise<amqp.GetMessage> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const m = await ch.get(queue, { noAck: false });
    if (m) return m;
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error(`no message on ${queue}`);
}
