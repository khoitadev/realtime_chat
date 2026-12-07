import { Module } from '@nestjs/common';
import { ConfigModule } from './config.module';
import { PrismaModule } from './prisma/prisma.module';
import { ConsumerModule } from './consumer/consumer.module';
import { HealthModule } from './health/health.module';
import { StatsController } from './stats/stats.controller';
import { InternalSecretGuard } from './stats/internal-secret.guard';

@Module({
  imports: [ConfigModule, PrismaModule, ConsumerModule, HealthModule],
  controllers: [StatsController],
  providers: [InternalSecretGuard],
})
export class AppModule {}
