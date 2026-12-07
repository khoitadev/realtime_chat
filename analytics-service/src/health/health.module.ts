import { Module } from '@nestjs/common';
import { AnalyticsConsumer } from '../consumer/analytics.consumer';
import { ConsumerModule } from '../consumer/consumer.module';
import { PrismaService } from '../prisma/prisma.service';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, healthTimeoutMs } from './health';
import { HealthController } from './health.controller';

/** analytics-service checks: postgres, rabbitmq (the consumer is registered on the live channel). */
@Module({
  imports: [ConsumerModule],
  controllers: [HealthController],
  providers: [
    { provide: HEALTH_TIMEOUT_MS, useFactory: () => healthTimeoutMs() },
    {
      provide: HEALTH_CHECKS,
      inject: [PrismaService, AnalyticsConsumer],
      useFactory: (prisma: PrismaService, consumer: AnalyticsConsumer): HealthCheck[] => [
        {
          name: 'postgres',
          run: async () => {
            await prisma.$queryRaw`SELECT 1`;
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
