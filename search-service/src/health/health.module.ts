import { Module } from '@nestjs/common';
import { Client } from '@elastic/elasticsearch';
import { ConsumerModule } from '../consumer/consumer.module';
import { SearchConsumer } from '../consumer/search.consumer';
import { ES_CLIENT } from '../search/es-client';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, healthTimeoutMs } from './health';
import { HealthController } from './health.controller';

/** search-service checks: elasticsearch, rabbitmq (the consumer is registered on the live channel). */
@Module({
  imports: [ConsumerModule],
  controllers: [HealthController],
  providers: [
    { provide: HEALTH_TIMEOUT_MS, useFactory: () => healthTimeoutMs() },
    {
      provide: HEALTH_CHECKS,
      inject: [ES_CLIENT, SearchConsumer],
      useFactory: (client: Client, consumer: SearchConsumer): HealthCheck[] => [
        {
          name: 'elasticsearch',
          run: async () => {
            // The client's own requestTimeout (5 s) is longer; the health timeout bounds it.
            if (!(await client.ping())) throw new Error('ping returned false');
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
