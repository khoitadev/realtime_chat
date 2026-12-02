import { Test, TestingModule } from '@nestjs/testing';
import { PrismaService } from '../prisma/prisma.service';
import { AnalyticsRepository } from './analytics.repository';
import { cleanDatabase } from '../../test/db-cleanup';

const T0 = Date.parse('2026-12-01T10:00:00.000Z');
const at = (offsetMs: number) => new Date(T0 + offsetMs).toISOString();

describe('AnalyticsRepository', () => {
  let moduleRef: TestingModule;
  let prisma: PrismaService;
  let repo: AnalyticsRepository;

  beforeAll(async () => {
    moduleRef = await Test.createTestingModule({ providers: [PrismaService, AnalyticsRepository] }).compile();
    await moduleRef.init();
    prisma = moduleRef.get(PrismaService);
    repo = moduleRef.get(AnalyticsRepository);
  });

  afterAll(async () => {
    await moduleRef.close();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });

  const msg = (id: string, offsetMs: number, senderId = 'sender', roomId = 'r1') => ({
    messageId: id,
    roomId,
    senderId,
    createdAt: at(offsetMs),
  });
  const read = (id: string, offsetMs: number, readAtOffsetMs = offsetMs + 1000, userId = 'u1', roomId = 'r1') => ({
    roomId,
    userId,
    messageId: id,
    messageCreatedAt: at(offsetMs),
    readAt: at(readAtOffsetMs),
  });
  const state = (userId = 'u1', roomId = 'r1') =>
    prisma.readState.findUnique({ where: { roomId_userId: { roomId, userId } } });

  describe('recordMessageCreated', () => {
    it('stores the message once even when the same event is replayed', async () => {
      await repo.recordMessageCreated(msg('m1', 0));
      await repo.recordMessageCreated(msg('m1', 0));
      await Promise.all([repo.recordMessageCreated(msg('m1', 0)), repo.recordMessageCreated(msg('m1', 0))]);

      expect(await prisma.analyticsMessage.count()).toBe(1);
      const row = await prisma.analyticsMessage.findUniqueOrThrow({ where: { messageId: 'm1' } });
      expect(row.createdAt.toISOString()).toBe(at(0));
    });
  });

  describe('recordRead: the pointer only moves forward', () => {
    it('creates the pointer on the first read', async () => {
      await repo.recordRead(read('m5', 5000));

      const row = await state();
      expect(row?.lastReadMessageId).toBe('m5');
      expect(row?.lastReadMessageCreatedAt.toISOString()).toBe(at(5000));
      expect(row?.readAt.toISOString()).toBe(at(6000));
    });

    it('advances to a later message', async () => {
      await repo.recordRead(read('m1', 1000));
      await repo.recordRead(read('m2', 2000));

      expect((await state())?.lastReadMessageId).toBe('m2');
    });

    it('ignores an earlier message arriving late (the classic last-write-wins bug)', async () => {
      await repo.recordRead(read('m9', 9000));
      await repo.recordRead(read('m3', 3000));

      const row = await state();
      expect(row?.lastReadMessageId).toBe('m9');
      expect(row?.readAt.toISOString()).toBe(at(10000));
    });

    it('does not let a later readAt of an older message win: ordering is by message position', async () => {
      await repo.recordRead(read('m9', 9000, 9100));
      // Read of an OLDER message that happens to carry a LATER readAt (clock skew, slow client).
      await repo.recordRead(read('m3', 3000, 99000));

      expect((await state())?.lastReadMessageId).toBe('m9');
    });

    it('is a no-op for a replay of the same position and keeps the first readAt', async () => {
      await repo.recordRead(read('m4', 4000, 4100));
      await repo.recordRead(read('m4', 4000, 8800));

      expect((await state())?.readAt.toISOString()).toBe(at(4100));
    });

    it('breaks a tie on identical createdAt by message id', async () => {
      await repo.recordRead(read('a', 7000));
      await repo.recordRead(read('b', 7000));
      expect((await state())?.lastReadMessageId).toBe('b');

      await repo.recordRead(read('a', 7000));
      expect((await state())?.lastReadMessageId).toBe('b');
    });

    it('keeps one pointer per user and per room', async () => {
      await repo.recordRead(read('m1', 1000, 1100, 'u1', 'r1'));
      await repo.recordRead(read('m2', 2000, 2100, 'u2', 'r1'));
      await repo.recordRead(read('m3', 3000, 3100, 'u1', 'r2'));

      expect((await state('u1', 'r1'))?.lastReadMessageId).toBe('m1');
      expect((await state('u2', 'r1'))?.lastReadMessageId).toBe('m2');
      expect((await state('u1', 'r2'))?.lastReadMessageId).toBe('m3');
    });

    it('ends at the newest position when many reads are processed concurrently in any order', async () => {
      const ids = Array.from({ length: 40 }, (_, i) => i);
      const shuffled = [...ids].sort(() => Math.random() - 0.5);

      await Promise.all(shuffled.map((i) => repo.recordRead(read(`m${String(i).padStart(2, '0')}`, i * 1000))));

      const row = await state();
      expect(row?.lastReadMessageId).toBe('m39');
      expect(row?.lastReadMessageCreatedAt.toISOString()).toBe(at(39000));
    });
  });

  describe('getRoomStats', () => {
    it('returns zeros for an unknown room', async () => {
      expect(await repo.getRoomStats('nope')).toEqual({
        roomId: 'nope',
        messageCount: 0,
        lastMessageAt: null,
        readers: [],
      });
    });

    it('counts messages and computes unread per reader, excluding their own messages', async () => {
      // u1 sent m1 and m4; u2 sent m2 and m3.
      await repo.recordMessageCreated(msg('m1', 1000, 'u1'));
      await repo.recordMessageCreated(msg('m2', 2000, 'u2'));
      await repo.recordMessageCreated(msg('m3', 3000, 'u2'));
      await repo.recordMessageCreated(msg('m4', 4000, 'u1'));
      await repo.recordMessageCreated(msg('x', 500, 'u2', 'other-room'));
      await repo.recordRead(read('m2', 2000, 2500, 'u1')); // u1 read up to m2 -> unread from others: m3
      await repo.recordRead(read('m4', 4000, 4500, 'u2')); // u2 read everything

      const stats = await repo.getRoomStats('r1');

      expect(stats.messageCount).toBe(4);
      expect(stats.lastMessageAt).toBe(at(4000));
      const byUser = Object.fromEntries(stats.readers.map((r) => [r.userId, r]));
      expect(byUser.u1).toEqual({ userId: 'u1', lastReadMessageId: 'm2', readAt: at(2500), unreadCount: 1 });
      expect(byUser.u2).toEqual({ userId: 'u2', lastReadMessageId: 'm4', readAt: at(4500), unreadCount: 0 });
    });

    it('counts a message with the same createdAt but a greater id as unread', async () => {
      await repo.recordMessageCreated(msg('a', 1000, 'other'));
      await repo.recordMessageCreated(msg('b', 1000, 'other'));
      await repo.recordRead(read('a', 1000, 1100, 'u1'));

      expect((await repo.getRoomStats('r1')).readers[0].unreadCount).toBe(1);
    });
  });
});
