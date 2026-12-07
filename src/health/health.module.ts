import { Module } from '@nestjs/common';
import Redis from 'ioredis';
import { EventPublisher } from '../messaging/event.publisher';
import { PrismaService } from '../prisma/prisma.service';
import { REDIS } from '../redis/redis.constants';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, healthTimeoutMs } from './health';
import { HealthController } from './health.controller';

/** chat-service checks: postgres, redis, rabbitmq. */
@Module({
  controllers: [HealthController],
  providers: [
    { provide: HEALTH_TIMEOUT_MS, useFactory: () => healthTimeoutMs() },
    {
      provide: HEALTH_CHECKS,
      inject: [PrismaService, REDIS, EventPublisher],
      useFactory: (prisma: PrismaService, redis: Redis, publisher: EventPublisher): HealthCheck[] => [
        {
          name: 'postgres',
          run: async () => {
            await prisma.$queryRaw`SELECT 1`;
          },
        },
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
            if (!publisher.isConnected()) throw new Error('publisher has no channel');
          },
        },
      ],
    },
  ],
})
export class HealthModule {}
