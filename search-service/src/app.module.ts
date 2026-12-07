import { Module } from '@nestjs/common';
import { Client } from '@elastic/elasticsearch';
import { ConfigModule } from './config.module';
import { CONFIG, SearchConfig } from './config';
import { BrokerService } from './broker/broker.service';
import { SearchConsumer } from './consumer/search.consumer';
import { ES_CLIENT, EsClientCloser } from './search/es-client';
import { MessageIndex } from './search/message-index';

@Module({
  imports: [ConfigModule],
  providers: [
    {
      provide: ES_CLIENT,
      inject: [CONFIG],
      // No client-side retries: the retry queue is the single, bounded retry mechanism.
      useFactory: (c: SearchConfig) => new Client({ node: c.esUrl, maxRetries: 0 }),
    },
    {
      provide: MessageIndex,
      inject: [ES_CLIENT, CONFIG],
      useFactory: (client: Client, c: SearchConfig) => new MessageIndex(client, c.esIndex),
    },
    EsClientCloser,
    BrokerService,
    SearchConsumer,
  ],
})
export class AppModule {}
