import { Module } from '@nestjs/common';
import { Client } from '@elastic/elasticsearch';
import { ConfigModule } from './config.module';
import { CONFIG, SearchConfig } from './config';
import { BrokerService } from './broker/broker.service';
import { SearchConsumer } from './consumer/search.consumer';
import { ES_CLIENT, EsClientCloser } from './search/es-client';
import { MessageIndex } from './search/message-index';
import { AuthModule } from './auth/auth.module';
import { InternalChatClient } from './chat/internal-chat.client';
import { MembershipGuard } from './chat/membership.guard';
import { SearchController } from './search/search.controller';

// Bounds a hung Elasticsearch so it cannot hold a search request or startup ensureIndex for 30 s.
const ES_REQUEST_TIMEOUT_MS = 5000;

@Module({
  imports: [ConfigModule, AuthModule],
  controllers: [SearchController],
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
    {
      provide: InternalChatClient,
      inject: [CONFIG],
      useFactory: (c: SearchConfig) => new InternalChatClient(c.chatServiceUrl, c.internalSecret),
    },
    MembershipGuard,
    EsClientCloser,
    BrokerService,
    SearchConsumer,
  ],
})
export class AppModule {}
