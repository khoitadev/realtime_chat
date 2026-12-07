import { Module } from '@nestjs/common';
import { ConfigModule } from './config.module';
import { RedisModule } from './redis/redis.module';
import { ConsumerModule } from './consumer/consumer.module';
import { HealthModule } from './health/health.module';

/** No business routes: the only HTTP surface is HealthModule's /health/live and /health/ready. */
@Module({
  imports: [ConfigModule, RedisModule, ConsumerModule, HealthModule],
})
export class AppModule {}
