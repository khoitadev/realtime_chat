import { Module } from '@nestjs/common';
import { AnalyticsRepository } from '../analytics/analytics.repository';
import { BrokerService } from '../broker/broker.service';
import { AnalyticsConsumer } from './analytics.consumer';

/** The broker connection and the event consumer; exported for the stats API and health checks. */
@Module({
  providers: [AnalyticsRepository, BrokerService, AnalyticsConsumer],
  exports: [AnalyticsRepository, AnalyticsConsumer],
})
export class ConsumerModule {}
