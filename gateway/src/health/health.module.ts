import { Module } from '@nestjs/common';
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, healthTimeoutMs } from './health';
import { HealthController } from './health.controller';

/** gateway checks: redis. JWKS is deliberately not checked (fetched lazily, cached). */
@Module({
  controllers: [HealthController],
  providers: [
    { provide: HEALTH_TIMEOUT_MS, useFactory: () => healthTimeoutMs() },
    {
      provide: HEALTH_CHECKS,
      inject: [REDIS],
      useFactory: (redis: Redis): HealthCheck[] => [
        {
          name: 'redis',
          run: async () => {
            const reply = await redis.ping();
            if (reply !== 'PONG') throw new Error(`unexpected PING reply: ${reply}`);
          },
        },
      ],
    },
  ],
})
export class HealthModule {}
