import { Channel } from 'amqplib';

export const EXCHANGE = 'chat.events';
export const ROUTING_KEY = 'message.created';
export const WORK_QUEUE = 'search.work';
export const RETRY_QUEUE = 'search.retry';
export const DLQ = 'search.dlq';

/**
 * Idempotent topology declaration. The retry queue has a fixed TTL and dead-letters through the
 * DEFAULT exchange straight back into the work queue, so other consumers bound to chat.events
 * never receive a retried duplicate.
 */
export async function assertTopology(ch: Channel, retryTtlMs: number): Promise<void> {
  await ch.assertExchange(EXCHANGE, 'topic', { durable: true });
  await ch.assertQueue(WORK_QUEUE, { durable: true });
  await ch.bindQueue(WORK_QUEUE, EXCHANGE, ROUTING_KEY);
  await ch.assertQueue(DLQ, { durable: true });
  await ch.assertQueue(RETRY_QUEUE, {
    durable: true,
    arguments: {
      'x-message-ttl': retryTtlMs,
      'x-dead-letter-exchange': '',
      'x-dead-letter-routing-key': WORK_QUEUE,
    },
  });
}
