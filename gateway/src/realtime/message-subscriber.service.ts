import { Inject, Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';
import { closeRedis } from '../redis/close-redis';
import { logRedisErrors } from '../redis/redis-error-log';
import { EventsGateway } from './events.gateway';

const CHANNEL = 'chat:message:new';
const MEMBER_JOINED_CHANNEL = 'chat:room:member-joined';

interface ChatMessagePayload {
  roomId: string;
  message: unknown;
}

interface MemberJoinedPayload {
  roomId: string;
  userId: string;
}

/**
 * Sole emitter of `message:new`. Chat-service publishes here after persisting
 * (RoomsService.sendMessage), so this also covers REST-only sends with no WS
 * connection involved in the send itself.
 */
@Injectable()
export class MessageSubscriberService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(MessageSubscriberService.name);
  private readonly sub: Redis;

  constructor(
    @Inject(REDIS) redis: Redis,
    private readonly gateway: EventsGateway,
  ) {
    // Subscribe mode locks the connection to pub/sub commands only, so this
    // must never be the shared REDIS client used elsewhere for normal commands.
    // duplicate() does not copy listeners: without its own 'error' listener ioredis would print
    // "Unhandled error event" + stack on every failed reconnect.
    this.sub = logRedisErrors(redis.duplicate(), this.logger, 'Redis (message subscriber)');
  }

  async onModuleInit(): Promise<void> {
    await this.sub.subscribe(CHANNEL, MEMBER_JOINED_CHANNEL);
    this.sub.on('message', (channel: string, raw: string) => {
      try {
        if (channel === MEMBER_JOINED_CHANNEL) {
          const { roomId, userId } = JSON.parse(raw) as MemberJoinedPayload;
          this.gateway.announceMemberJoined(roomId, userId).catch((err: Error) =>
            this.logger.error(`failed to announce member join: ${err.message}`),
          );
          return;
        }
        const { roomId, message } = JSON.parse(raw) as ChatMessagePayload;
        this.gateway.server.local.to(roomId).emit('message:new', message);
      } catch (err) {
        this.logger.error(`failed to handle ${channel} payload: ${(err as Error).message}`);
      }
    });
  }

  async onModuleDestroy(): Promise<void> {
    // Closing the connection ends the subscription; no UNSUBSCRIBE first, which would wait
    // forever on a Redis that hangs.
    await closeRedis(this.sub);
  }
}
