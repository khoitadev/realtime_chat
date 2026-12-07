import { Module } from '@nestjs/common';
import Redis from 'ioredis';
import { ConsumerModule } from '../consumer/consumer.module';
import { NotificationConsumer } from '../consumer/notification.consumer';
import { REDIS } from '../redis/redis.module';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, healthTimeoutMs } from './health';
import { HealthController } from './health.controller';

/** notification-service checks: redis, rabbitmq (the consumer is registered on the live channel). */
@Module({
  imports: [ConsumerModule],
  controllers: [HealthController],
  providers: [
    { provide: HEALTH_TIMEOUT_MS, useFactory: () => healthTimeoutMs() },
    {
      provide: HEALTH_CHECKS,
      inject: [REDIS, NotificationConsumer],
      useFactory: (redis: Redis, consumer: NotificationConsumer): HealthCheck[] => [
        {
          name: 'redis',
          run: async () => {
            const reply = await redis.ping();
            if (reply !== 'PONG') throw new Error(`unexpected PING reply: ${reply}`);
          },
        },
        {
          name: 'rabbitmq',
          run: async () => {
            if (!consumer.isConsuming()) throw new Error('consumer is not consuming on a live channel');
          },
        },
      ],
    },
  ],
})
export class HealthModule {}
