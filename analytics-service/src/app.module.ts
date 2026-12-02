import { Module } from '@nestjs/common';
import { ConfigModule } from './config.module';
import { PrismaModule } from './prisma/prisma.module';
import { AnalyticsRepository } from './analytics/analytics.repository';
import { BrokerService } from './broker/broker.service';
import { AnalyticsConsumer } from './consumer/analytics.consumer';
import { StatsController } from './stats/stats.controller';
import { InternalSecretGuard } from './stats/internal-secret.guard';

@Module({
  imports: [ConfigModule, PrismaModule],
  controllers: [StatsController],
  providers: [AnalyticsRepository, BrokerService, AnalyticsConsumer, InternalSecretGuard],
})
export class AppModule {}
