import * as amqp from 'amqplib';

export const QUEUES = ['analytics.work', 'analytics.retry', 'analytics.dlq'];

export async function withChannel<T>(url: string, fn: (ch: amqp.ConfirmChannel) => Promise<T>): Promise<T> {
  const connection = await amqp.connect(url);
  try {
    return await fn(await connection.createConfirmChannel());
  } finally {
    await connection.close().catch(() => undefined);
  }
}

/** Deletes this service's queues so topology is re-created from scratch. */
export async function resetBroker(url: string): Promise<void> {
  for (const q of QUEUES) {
    // A failed deleteQueue closes its channel, hence one channel per call.
    await withChannel(url, (ch) => ch.deleteQueue(q).catch(() => undefined));
  }
}
