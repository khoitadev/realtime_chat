import { Module } from '@nestjs/common';
import { BrokerService } from '../broker/broker.service';
import { WebhookClient } from '../delivery/webhook.client';
import { IdempotencyService } from '../idempotency/idempotency.service';
import { NotificationConsumer } from './notification.consumer';

/** The broker connection and the notification consumer; exported for the health checks. */
@Module({
  providers: [BrokerService, IdempotencyService, WebhookClient, NotificationConsumer],
  exports: [NotificationConsumer],
})
export class ConsumerModule {}
