import { Channel } from 'amqplib';

export const EXCHANGE = 'chat.events';
export const ROUTING_KEYS = ['message.created', 'message.read'] as const;
export const WORK_QUEUE = 'analytics.work';
export const RETRY_QUEUE = 'analytics.retry';
export const DLQ = 'analytics.dlq';

/**
 * Idempotent topology declaration. The retry queue has a fixed TTL and dead-letters through the
 * DEFAULT exchange straight back into the work queue, so other consumers bound to chat.events
 * (notification-service) never receive a retried duplicate.
 */
export async function assertTopology(ch: Channel, retryTtlMs: number): Promise<void> {
  await ch.assertExchange(EXCHANGE, 'topic', { durable: true });
  await ch.assertQueue(WORK_QUEUE, { durable: true });
  for (const key of ROUTING_KEYS) {
    await ch.bindQueue(WORK_QUEUE, EXCHANGE, key);
  }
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
