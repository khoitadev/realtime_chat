import { Module } from '@nestjs/common';
import { Client } from '@elastic/elasticsearch';
import { CONFIG, SearchConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { ES_CLIENT, EsClientCloser } from '../search/es-client';
import { MessageIndex } from '../search/message-index';
import { SearchConsumer } from './search.consumer';

// Bounds a hung Elasticsearch so it cannot hold a search request or startup ensureIndex for 30 s.
const ES_REQUEST_TIMEOUT_MS = 5000;

/**
 * The Elasticsearch client and index, the broker connection and the event consumer; exported for
 * the search API and the health checks.
 */
@Module({
  providers: [
    {
      provide: ES_CLIENT,
      inject: [CONFIG],
      // No client-side retries: the retry queue is the single, bounded retry mechanism.
      useFactory: (c: SearchConfig) => new Client({ node: c.esUrl, maxRetries: 0, requestTimeout: ES_REQUEST_TIMEOUT_MS }),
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
  exports: [ES_CLIENT, MessageIndex, SearchConsumer],
})
export class ConsumerModule {}
