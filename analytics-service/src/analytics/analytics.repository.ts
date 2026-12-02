import { Injectable } from '@nestjs/common';
import { PrismaService } from '../prisma/prisma.service';

export interface MessageRecord {
  messageId: string;
  roomId: string;
  senderId: string;
  /** ISO-8601 UTC (Date#toISOString). */
  createdAt: string;
}

export interface ReadRecord {
  roomId: string;
  userId: string;
  messageId: string;
  /** Position of the message that was read. This, not readAt, orders reads. */
  messageCreatedAt: string;
  readAt: string;
}

export interface RoomStats {
  roomId: string;
  messageCount: number;
  lastMessageAt: string | null;
  readers: Array<{ userId: string; lastReadMessageId: string; readAt: string; unreadCount: number }>;
}

/**
 * Every write here is idempotent AND order-independent, so the consumer may process events
 * concurrently, out of order, and more than once. No dedupe table, no application-side locks.
 *
 * Timestamps cross the SQL boundary as ISO strings cast to `timestamp(3)`: the column stores
 * the UTC wall time (as Prisma does), and the cast drops the trailing Z instead of applying
 * the session time zone.
 */
@Injectable()
export class AnalyticsRepository {
  constructor(private readonly prisma: PrismaService) {}

  /** Insert-if-absent: a replayed message.created changes nothing. */
  async recordMessageCreated(m: MessageRecord): Promise<void> {
    await this.prisma.$executeRaw`
      INSERT INTO "AnalyticsMessage" ("messageId", "roomId", "senderId", "createdAt")
      VALUES (${m.messageId}, ${m.roomId}, ${m.senderId}, ${m.createdAt}::timestamp(3))
      ON CONFLICT ("messageId") DO NOTHING`;
  }

  /**
   * Moves the member's "read up to" pointer forward, never back. One atomic statement: the
   * WHERE of the DO UPDATE is evaluated against the row version the statement holds the lock
   * on, so two concurrent reads cannot overwrite each other with the older one. Equal
   * positions are a no-op (the first readAt is kept), which also makes replays harmless.
   */
  async recordRead(r: ReadRecord): Promise<void> {
    await this.prisma.$executeRaw`
      INSERT INTO "ReadState"
        ("roomId", "userId", "lastReadMessageId", "lastReadMessageCreatedAt", "readAt")
      VALUES
        (${r.roomId}, ${r.userId}, ${r.messageId}, ${r.messageCreatedAt}::timestamp(3), ${r.readAt}::timestamp(3))
      ON CONFLICT ("roomId", "userId") DO UPDATE SET
        "lastReadMessageId" = EXCLUDED."lastReadMessageId",
        "lastReadMessageCreatedAt" = EXCLUDED."lastReadMessageCreatedAt",
        "readAt" = EXCLUDED."readAt"
      WHERE ("ReadState"."lastReadMessageCreatedAt", "ReadState"."lastReadMessageId")
          < (EXCLUDED."lastReadMessageCreatedAt", EXCLUDED."lastReadMessageId")`;
  }

  async getRoomStats(roomId: string): Promise<RoomStats> {
    const [messageCount, newest, states] = await Promise.all([
      this.prisma.analyticsMessage.count({ where: { roomId } }),
      this.prisma.analyticsMessage.aggregate({ where: { roomId }, _max: { createdAt: true } }),
      this.prisma.readState.findMany({ where: { roomId }, orderBy: { userId: 'asc' } }),
    ]);

    const readers = await Promise.all(
      states.map(async (s) => ({
        userId: s.userId,
        lastReadMessageId: s.lastReadMessageId,
        readAt: s.readAt.toISOString(),
        // Messages from other people that sit after the pointer, same ordering as recordRead.
        unreadCount: await this.prisma.analyticsMessage.count({
          where: {
            roomId,
            senderId: { not: s.userId },
            OR: [
              { createdAt: { gt: s.lastReadMessageCreatedAt } },
              { createdAt: s.lastReadMessageCreatedAt, messageId: { gt: s.lastReadMessageId } },
            ],
          },
        }),
      })),
    );

    return {
      roomId,
      messageCount,
      lastMessageAt: newest._max.createdAt?.toISOString() ?? null,
      readers,
    };
  }
}
