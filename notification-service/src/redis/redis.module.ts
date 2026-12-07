import { Global, Inject, Logger, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { closeRedis } from './close-redis';
import { logRedisErrors } from './redis-error-log';
import { CONFIG, NotificationConfig } from '../config';

export const REDIS = Symbol('REDIS');

@Global()
@Module({
  providers: [
    {
      provide: REDIS,
      inject: [CONFIG],
      useFactory: (config: NotificationConfig): Redis =>
        logRedisErrors(
          new Redis(config.redisUrl, { maxRetriesPerRequest: 3 }),
          new Logger(RedisModule.name),
        ),
    },
  ],
  exports: [REDIS],
})
export class RedisModule implements OnApplicationShutdown {
  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  async onApplicationShutdown(): Promise<void> {
    await closeRedis(this.redis);
  }
}
