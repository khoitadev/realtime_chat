import { BeforeApplicationShutdown, Inject, Injectable, Logger, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { AnalyticsConfig, CONFIG } from '../config';
import { BrokerService } from '../broker/broker.service';
import { DLQ, RETRY_QUEUE, WORK_QUEUE } from '../broker/topology';
import { AnalyticsEvent, parseEvent } from '../events/event.schema';
import { AnalyticsRepository } from '../analytics/analytics.repository';

@Injectable()
export class AnalyticsConsumer implements OnModuleInit, BeforeApplicationShutdown {
  private readonly logger = new Logger(AnalyticsConsumer.name);
  private current?: { channel: amqp.ConfirmChannel; tag: string };
  // A Set (not one slot): handlers run concurrently (prefetch > 1) and, after a reconnect, an
  // old handler may still be running next to a new one.
  private readonly inflight = new Set<Promise<void>>();

  constructor(
    private readonly broker: BrokerService,
    private readonly repository: AnalyticsRepository,
    @Inject(CONFIG) private readonly config: AnalyticsConfig,
  ) {}

  onModuleInit(): void {
    this.broker.onReady((channel) => this.start(channel));
  }

  /**
   * True only while the consumer is registered on the broker's current channel: false once that
   * connection drops (the stale `current` points at a dead channel) until the reconnect consumes again.
   */
  isConsuming(): boolean {
    return this.current !== undefined && this.current.channel === this.broker.currentChannel();
  }

  async beforeApplicationShutdown(): Promise<void> {
    if (this.current) {
      await this.current.channel.cancel(this.current.tag).catch(() => undefined);
      this.current = undefined;
    }
    await Promise.allSettled([...this.inflight]);
  }

  private async start(channel: amqp.ConfirmChannel): Promise<void> {
    // Several messages in flight on purpose: every handler is idempotent and order-independent
    // (see AnalyticsRepository), so concurrency is safe and is what makes the service scale.
    await channel.prefetch(this.config.prefetch);
    const { consumerTag } = await channel.consume(WORK_QUEUE, (msg) => {
      if (!msg) {
        this.logger.warn('consumer cancelled by the broker; restarting the connection');
        void this.broker.restart();
        return;
      }
      const task = this.handle(channel, msg).finally(() => this.inflight.delete(task));
      this.inflight.add(task);
    });
    this.current = { channel, tag: consumerTag };
  }

  private async handle(channel: amqp.ConfirmChannel, msg: amqp.ConsumeMessage): Promise<void> {
    try {
      const parsed = parseEvent(msg.content);
      if (!parsed.ok) {
        this.logger.warn(`dropping unprocessable event to DLQ: ${parsed.reason}`);
        await this.publishConfirmed(channel, DLQ, msg, { 'x-reason': parsed.reason });
        channel.ack(msg);
        return;
      }

      try {
        await this.apply(parsed.event);
      } catch (err) {
        await this.retryOrPark(channel, msg, parsed.event, err as Error);
      }
      channel.ack(msg);
    } catch (err) {
      // Could not even route the message onward (broker trouble): give it back, never lose it.
      this.logger.error(`could not settle message, requeueing: ${(err as Error).message}`);
      await new Promise((r) => setTimeout(r, this.config.reconnectDelayMs));
      try {
        channel.nack(msg, false, true);
      } catch {
        /* channel already gone: the broker redelivers on its own */
      }
    }
  }

  private async apply(event: AnalyticsEvent): Promise<void> {
    if (event.type === 'message.created') {
      await this.repository.recordMessageCreated(event.data);
    } else {
      await this.repository.recordRead(event.data);
    }
    this.logger.log(`[${event.correlationId}] applied ${event.type} ${event.eventId}`);
  }

  private async retryOrPark(
    channel: amqp.ConfirmChannel,
    msg: amqp.ConsumeMessage,
    event: AnalyticsEvent,
    err: Error,
  ): Promise<void> {
    const attempt = Number(msg.properties.headers?.['x-attempt'] ?? 0);
    if (attempt + 1 < this.config.maxAttempts) {
      this.logger.warn(`[${event.correlationId}] ${event.eventId} failed (${err.message}); retry ${attempt + 1}`);
      await this.publishConfirmed(channel, RETRY_QUEUE, msg, { 'x-attempt': attempt + 1 });
    } else {
      this.logger.error(`[${event.correlationId}] parking ${event.eventId} in the DLQ: ${err.message}`);
      await this.publishConfirmed(channel, DLQ, msg, { 'x-reason': 'retries-exhausted' });
    }
  }

  /** Publishes a copy of the message and waits for the broker confirm (before the caller acks). */
  private publishConfirmed(
    channel: amqp.ConfirmChannel,
    queue: string,
    msg: amqp.ConsumeMessage,
    extraHeaders: Record<string, unknown>,
  ): Promise<void> {
    const { 'x-death': _death, ...headers } = (msg.properties.headers ?? {}) as Record<string, unknown>;
    return new Promise<void>((resolve, reject) => {
      channel.sendToQueue(
        queue,
        msg.content,
        { persistent: true, contentType: 'application/json', headers: { ...headers, ...extraHeaders } },
        (err) => (err ? reject(err) : resolve()),
      );
    });
  }
}
