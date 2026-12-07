import { randomUUID } from 'crypto';
import { ForbiddenException, Inject, Injectable, Logger, NotFoundException } from '@nestjs/common';
import { Message, Room, RoomMember } from '@prisma/client';
import Redis from 'ioredis';
import { PrismaService } from '../prisma/prisma.service';
import { REDIS } from '../redis/redis.constants';
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';
import { EventPublisher } from '../messaging/event.publisher';
import { MessagePageCache } from './message-page-cache';
import { buildMessageCreatedEvent, buildMessageReadEvent } from '../messaging/events';

@Injectable()
export class RoomsService {
  private readonly logger = new Logger(RoomsService.name);

  constructor(
    private readonly prisma: PrismaService,
    @Inject(REDIS) private readonly redis: Redis,
    private readonly events: EventPublisher,
    private readonly pageCache: MessagePageCache,
  ) {}

  async createRoom(userId: string, dto: CreateRoomDto): Promise<Room> {
    return this.prisma.room.create({
      data: {
        name: dto.name,
        createdBy: userId,
        members: { create: { userId } },
      },
    });
  }

  async joinRoom(userId: string, roomId: string): Promise<RoomMember> {
    const room = await this.prisma.room.findUnique({ where: { id: roomId } });
    if (!room) {
      throw new NotFoundException('Room not found');
    }

    const membership = await this.prisma.roomMember.upsert({
      where: { roomId_userId: { roomId, userId } },
      create: { roomId, userId },
      update: {},
    });
    // Lets the gateway tell the room's open sockets that an (already online) user is now a
    // member, since joining involves no socket connect that would broadcast presence.
    // Best-effort: a Redis failure must not fail the join.
    try {
      await this.redis.publish('chat:room:member-joined', JSON.stringify({ roomId, userId }));
    } catch (err) {
      this.logger.warn(`could not publish chat:room:member-joined for room ${roomId}: ${(err as Error).message}`);
    }
    return membership;
  }

  async listRooms(userId: string): Promise<Room[]> {
    const memberships = await this.prisma.roomMember.findMany({
      where: { userId },
      include: { room: true },
    });
    return memberships.map((m) => m.room);
  }

  async listMemberIds(roomId: string): Promise<string[]> {
    const rows = await this.prisma.roomMember.findMany({
      where: { roomId },
      select: { userId: true },
    });
    return rows.map((r) => r.userId);
  }

  async listRoomIdsOf(userId: string): Promise<string[]> {
    const rows = await this.prisma.roomMember.findMany({
      where: { userId },
      select: { roomId: true },
    });
    return rows.map((r) => r.roomId);
  }

  async isMember(userId: string, roomId: string): Promise<boolean> {
    const membership = await this.prisma.roomMember.findUnique({
      where: { roomId_userId: { roomId, userId } },
    });
    return membership !== null;
  }

  async assertMember(userId: string, roomId: string): Promise<void> {
    if (!(await this.isMember(userId, roomId))) {
      throw new ForbiddenException('Not a member of this room');
    }
  }

  async sendMessage(
    userId: string,
    roomId: string,
    dto: SendMessageDto,
    correlationId?: string,
  ): Promise<Message> {
    await this.assertMember(userId, roomId);
    const message = await this.prisma.message.create({
      data: { roomId, senderId: userId, content: dto.content },
    });
    await this.pageCache.invalidate(roomId);
    try {
      await this.redis.publish('chat:message:new', JSON.stringify({ roomId, message }));
    } catch (err) {
      this.logger.warn(`could not publish chat:message:new for room ${roomId}: ${(err as Error).message}`);
    }
    await this.announceMessageCreated(message, correlationId);
    return message;
  }

  /**
   * Best-effort `message.created` event for notification-service. Never fails the send and is
   * not awaited by the caller beyond preparing the event (the publish itself runs in the
   * background and swallows its own errors).
   */
  private async announceMessageCreated(message: Message, correlationId?: string): Promise<void> {
    try {
      const memberIds = await this.listMemberIds(message.roomId);
      const recipientIds = memberIds.filter((id) => id !== message.senderId);

      const event = buildMessageCreatedEvent({
        message,
        recipientIds,
        correlationId: correlationId ?? randomUUID(),
      });
      void this.events.publishMessageCreated(event);
    } catch (err) {
      this.logger.warn(`could not prepare message.created for ${message.id}: ${(err as Error).message}`);
    }
  }

  /**
   * "I have read this room up to message X". Chat-service keeps no read state: it validates the
   * request and emits `message.read`; analytics-service owns the (monotonic) read pointer.
   * Best-effort publish, same as message.created.
   */
  async markRead(
    userId: string,
    roomId: string,
    messageId: string,
    correlationId?: string,
  ): Promise<{ roomId: string; messageId: string; readAt: string }> {
    await this.assertMember(userId, roomId);
    const message = await this.prisma.message.findFirst({
      where: { id: messageId, roomId },
      select: { id: true, createdAt: true },
    });
    if (!message) {
      throw new NotFoundException('Message not found in this room');
    }

    const readAt = new Date();
    const event = buildMessageReadEvent({
      roomId,
      userId,
      message,
      readAt,
      correlationId: correlationId ?? randomUUID(),
    });
    void this.events.publishMessageRead(event);
    return { roomId, messageId, readAt: readAt.toISOString() };
  }

  async getMessages(
    userId: string,
    roomId: string,
    cursor?: string,
    limit = 20,
  ): Promise<{ items: Message[]; nextCursor: string | null }> {
    await this.assertMember(userId, roomId);

    const cacheable = !cursor && Number.isInteger(limit) && limit >= 1 && limit <= 50;
    if (!cacheable) {
      return this.queryMessages(roomId, cursor, limit);
    }

    // On both the hit and the miss path the returned page is the JSON round-tripped copy, so
    // createdAt is a string at runtime although typed Message[]; the only caller
    // (rooms.controller.ts) serialises it straight to HTTP.
    const cached = await this.pageCache.lookup(roomId, limit);
    if ('hit' in cached) {
      return cached.hit;
    }
    const page = await this.queryMessages(roomId, cursor, limit);
    // Round-trip through JSON so a hit and a miss return identical bodies (dates as strings).
    const plain = JSON.parse(JSON.stringify(page)) as typeof page;
    await this.pageCache.store(cached.miss, plain);
    return plain;
  }

  private async queryMessages(
    roomId: string,
    cursor: string | undefined,
    limit: number,
  ): Promise<{ items: Message[]; nextCursor: string | null }> {
    const where: {
      roomId: string;
      OR?: Array<{ createdAt: { lt: Date } } | { createdAt: Date; id: { lt: string } }>;
    } = { roomId };

    if (cursor) {
      const separatorIndex = cursor.lastIndexOf('|');
      const cursorCreatedAt = new Date(cursor.slice(0, separatorIndex));
      const cursorId = cursor.slice(separatorIndex + 1);
      where.OR = [
        { createdAt: { lt: cursorCreatedAt } },
        { createdAt: cursorCreatedAt, id: { lt: cursorId } },
      ];
    }

    const rows = await this.prisma.message.findMany({
      where,
      orderBy: [{ createdAt: 'desc' }, { id: 'desc' }],
      take: limit + 1,
    });

    const hasMore = rows.length > limit;
    const page = hasMore ? rows.slice(0, limit) : rows;
    const last = page[page.length - 1];
    const nextCursor = hasMore ? `${last.createdAt.toISOString()}|${last.id}` : null;

    return { items: page.reverse(), nextCursor };
  }
}
