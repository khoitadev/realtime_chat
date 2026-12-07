import { Module } from '@nestjs/common';
import { ConfigModule } from './config.module';
import { CONFIG, SearchConfig } from './config';
import { ConsumerModule } from './consumer/consumer.module';
import { HealthModule } from './health/health.module';
import { AuthModule } from './auth/auth.module';
import { InternalChatClient } from './chat/internal-chat.client';
import { MembershipGuard } from './chat/membership.guard';
import { SearchController } from './search/search.controller';

@Module({
  imports: [ConfigModule, AuthModule, ConsumerModule, HealthModule],
  controllers: [SearchController],
  providers: [
    {
      provide: InternalChatClient,
      inject: [CONFIG],
      useFactory: (c: SearchConfig) => new InternalChatClient(c.chatServiceUrl, c.internalSecret),
    },
    MembershipGuard,
  ],
})
export class AppModule {}
