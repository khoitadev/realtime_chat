import { randomUUID } from 'crypto';
import { Test, TestingModule } from '@nestjs/testing';
import { ForbiddenException, Logger, NotFoundException } from '@nestjs/common';
import Redis from 'ioredis';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { REDIS } from '../redis/redis.constants';
import { cleanDatabase } from '../../test/db-cleanup';
import { MessagingModule } from '../messaging/messaging.module';
import { EventPublisher } from '../messaging/event.publisher';
import { listenForEvents, resetExchange, EventListener } from '../../test/amqp';
import { waitFor } from '../../test/helpers';
import { cleanRedis } from '../../test/redis-cleanup';
import { MessagePageCache } from './message-page-cache';

/** Drops the publisher's channel so it behaves as if the broker were down; returns an undo. */
function simulateBrokerDown(publisher: EventPublisher): () => void {
  const holder = publisher as unknown as { channel: unknown };
  const saved = holder.channel;
  holder.channel = undefined;
  return () => {
    holder.channel = saved;
  };
}

describe('RoomsService', () => {
  let roomsService: RoomsService;
  let prisma: PrismaService;
  let injectedRedis: Redis;
  let publisher: EventPublisher;
  let moduleRef: TestingModule;

  beforeAll(async () => {
    moduleRef = await Test.createTestingModule({
      imports: [MessagingModule],
      providers: [
        RoomsService,
        MessagePageCache,
        PrismaService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
      ],
    }).compile();
    await moduleRef.init();
    publisher = moduleRef.get(EventPublisher);

    roomsService = moduleRef.get(RoomsService);
    prisma = moduleRef.get(PrismaService);
    injectedRedis = moduleRef.get(REDIS);
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await injectedRedis.quit();
    await moduleRef.close();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });

  async function createUser(email: string) {
    return { id: randomUUID(), email, displayName: email };
  }

  describe('createRoom', () => {
    it('creates a room and makes the creator a member', async () => {
      const user = await createUser('owner@example.com');

      const room = await roomsService.createRoom(user.id, { name: 'General' });

      expect(room.name).toBe('General');
      expect(room.createdBy).toBe(user.id);

      const membership = await prisma.roomMember.findUnique({
        where: { roomId_userId: { roomId: room.id, userId: user.id } },
      });
      expect(membership).not.toBeNull();
    });
  });

  describe('joinRoom', () => {
    it('adds the user as a member of an existing room', async () => {
      const owner = await createUser('owner2@example.com');
      const joiner = await createUser('joiner@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'Random' });

      await roomsService.joinRoom(joiner.id, room.id);

      const membership = await prisma.roomMember.findUnique({
        where: { roomId_userId: { roomId: room.id, userId: joiner.id } },
      });
      expect(membership).not.toBeNull();
    });

    it('throws NotFoundException for a non-existent room', async () => {
      const user = await createUser('lonely@example.com');

      await expect(roomsService.joinRoom(user.id, 'does-not-exist')).rejects.toThrow(
        NotFoundException,
      );
    });

    it('is idempotent when the user is already a member', async () => {
      const owner = await createUser('owner3@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'Dup' });

      await expect(roomsService.joinRoom(owner.id, room.id)).resolves.toBeDefined();
    });
  });

  describe('listRooms', () => {
    it('returns only rooms the user has joined', async () => {
      const user = await createUser('lister@example.com');
      const outsider = await createUser('outsider@example.com');

      const roomA = await roomsService.createRoom(user.id, { name: 'A' });
      await roomsService.createRoom(outsider.id, { name: 'B' });
      await roomsService.joinRoom(user.id, roomA.id); // already a member, no-op

      const rooms = await roomsService.listRooms(user.id);

      expect(rooms.map((r) => r.id)).toEqual([roomA.id]);
    });
  });

  describe('sendMessage', () => {
    it('creates a message when the sender is a room member', async () => {
      const user = await createUser('sender@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Chat' });

      const message = await roomsService.sendMessage(user.id, room.id, { content: 'hello' });

      expect(message.content).toBe('hello');
      expect(message.senderId).toBe(user.id);
      expect(message.roomId).toBe(room.id);
    });

    it('throws ForbiddenException when the sender is not a room member', async () => {
      const owner = await createUser('owner4@example.com');
      const outsider = await createUser('outsider2@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'Private' });

      await expect(
        roomsService.sendMessage(outsider.id, room.id, { content: 'intruder' }),
      ).rejects.toThrow(ForbiddenException);
    });
  });

  describe('getMessages', () => {
    async function seedMessages(
      roomId: string,
      senderId: string,
      count: number,
      startMs = Date.now(),
    ) {
      const messages = [];
      for (let i = 0; i < count; i++) {
        const message = await prisma.message.create({
          data: {
            roomId,
            senderId,
            content: `message-${i}`,
            createdAt: new Date(startMs + i * 1000), // strictly increasing
          },
        });
        messages.push(message);
      }
      return messages;
    }

    it('throws ForbiddenException when the caller is not a member', async () => {
      const owner = await createUser('msgowner@example.com');
      const outsider = await createUser('msgoutsider@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'Secret' });

      await expect(roomsService.getMessages(outsider.id, room.id)).rejects.toThrow(
        ForbiddenException,
      );
    });

    it('paginates in newest-first pages but returns each page oldest-to-newest, with a nextCursor while more remain', async () => {
      const user = await createUser('paginator@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Paged' });
      await seedMessages(room.id, user.id, 5); // oldest..newest

      const page1 = await roomsService.getMessages(user.id, room.id, undefined, 2);
      expect(page1.items.map((m) => m.content)).toEqual(['message-3', 'message-4']);
      expect(page1.nextCursor).not.toBeNull();

      const page2 = await roomsService.getMessages(user.id, room.id, page1.nextCursor!, 2);
      expect(page2.items.map((m) => m.content)).toEqual(['message-1', 'message-2']);
      expect(page2.nextCursor).not.toBeNull();

      const page3 = await roomsService.getMessages(user.id, room.id, page2.nextCursor!, 2);
      expect(page3.items.map((m) => m.content)).toEqual(['message-0']);
      expect(page3.nextCursor).toBeNull();
    });

    it('tie-breaks by id when two messages share the exact same createdAt', async () => {
      const user = await createUser('tiebreak@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Tied' });
      const sameInstant = new Date();

      const [msgA, msgB] = await Promise.all([
        prisma.message.create({
          data: { roomId: room.id, senderId: user.id, content: 'tied-a', createdAt: sameInstant },
        }),
        prisma.message.create({
          data: { roomId: room.id, senderId: user.id, content: 'tied-b', createdAt: sameInstant },
        }),
      ]);
      const [lower, higher] = [msgA, msgB].sort((a, b) => (a.id < b.id ? -1 : 1));

      const page1 = await roomsService.getMessages(user.id, room.id, undefined, 1);
      expect(page1.items[0].id).toBe(higher.id);
      expect(page1.nextCursor).toBe(`${higher.createdAt.toISOString()}|${higher.id}`);

      const page2 = await roomsService.getMessages(user.id, room.id, page1.nextCursor!, 1);
      expect(page2.items[0].id).toBe(lower.id);
      expect(page2.nextCursor).toBeNull();
    });

    it('is not affected by a new message inserted between two paginated calls', async () => {
      const user = await createUser('midinsert@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'MidInsert' });
      await seedMessages(room.id, user.id, 4); // message-0..message-3, oldest..newest

      const page1 = await roomsService.getMessages(user.id, room.id, undefined, 2);
      expect(page1.items.map((m) => m.content)).toEqual(['message-2', 'message-3']);

      // simulate a new message arriving after page1 was fetched but before page2
      await prisma.message.create({
        data: {
          roomId: room.id,
          senderId: user.id,
          content: 'message-new',
          createdAt: new Date(Date.now() + 10_000), // newer than everything seeded
        },
      });

      const page2 = await roomsService.getMessages(user.id, room.id, page1.nextCursor!, 2);
      expect(page2.items.map((m) => m.content)).toEqual(['message-0', 'message-1']);
    });

    describe('first-page cache', () => {
      let redisClient: Redis;
      let findMany: jest.SpyInstance;

      async function cacheKeys(): Promise<string[]> {
        return redisClient.keys('chat:msgs:*');
      }

      beforeEach(async () => {
        redisClient = injectedRedis;
        await cleanRedis(redisClient);
        findMany = jest.spyOn(prisma.message, 'findMany');
      });

      afterEach(() => {
        findMany.mockRestore();
      });

      it('serves a repeat call from the cache with an identical body and no second query', async () => {
        const user = await createUser('cachehit@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'Cached' });
        await seedMessages(room.id, user.id, 3);

        const first = await roomsService.getMessages(user.id, room.id);
        const second = await roomsService.getMessages(user.id, room.id);

        expect(second).toEqual(first);
        expect(JSON.stringify(second)).toBe(JSON.stringify(first));
        expect(findMany).toHaveBeenCalledTimes(1);
      });

      it('shows a newly sent message at the end of the page (invalidation)', async () => {
        const user = await createUser('cacheinv@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'Inv' });
        await seedMessages(room.id, user.id, 2, Date.now() - 60_000);
        await roomsService.getMessages(user.id, room.id); // warm

        const sent = await roomsService.sendMessage(user.id, room.id, { content: 'fresh' });
        const page = await roomsService.getMessages(user.id, room.id);

        expect(page.items[page.items.length - 1].id).toBe(sent.id);
      });

      it('still rejects a non-member when the cache is warm', async () => {
        const owner = await createUser('cacheowner@example.com');
        const outsider = await createUser('cacheoutsider@example.com');
        const room = await roomsService.createRoom(owner.id, { name: 'Warm' });
        await roomsService.getMessages(owner.id, room.id);

        await expect(roomsService.getMessages(outsider.id, room.id)).rejects.toThrow(
          ForbiddenException,
        );
      });

      it('does not cache when a cursor is given or the limit exceeds 50', async () => {
        const user = await createUser('cachebypass@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'Bypass' });
        await seedMessages(room.id, user.id, 3);

        await roomsService.getMessages(user.id, room.id, '2999-01-01T00:00:00.000Z|zzz', 2);
        await roomsService.getMessages(user.id, room.id, undefined, 51);

        expect(await cacheKeys()).toEqual([]);
      });

      it('shares one entry between the default limit and an explicit limit of 20', async () => {
        const user = await createUser('cachelimit@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'Limit' });
        await seedMessages(room.id, user.id, 2);

        await roomsService.getMessages(user.id, room.id);
        await roomsService.getMessages(user.id, room.id, undefined, 20);

        expect(findMany).toHaveBeenCalledTimes(1);
        const dataKeys = (await cacheKeys()).filter((k) => !k.includes(':ver:'));
        expect(dataKeys).toEqual([`chat:msgs:${room.id}:v0:first:20`]);
      });

      it('getMessages falls back to the DB page when only get fails', async () => {
        const user = await createUser('getfail@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'GetFail' });
        await seedMessages(room.id, user.id, 2, Date.now() - 60_000);
        const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation();
        const spy = jest.spyOn(redisClient, 'get').mockRejectedValue(new Error('boom'));
        try {
          const page = await roomsService.getMessages(user.id, room.id);
          expect(page.items.map((m) => m.content)).toEqual(['message-0', 'message-1']);
        } finally {
          spy.mockRestore();
          warn.mockRestore();
        }
      });

      it('sendMessage still succeeds when only incr fails', async () => {
        const user = await createUser('incrfail@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'IncrFail' });
        const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation();
        const spy = jest.spyOn(redisClient, 'incr').mockRejectedValue(new Error('boom'));
        try {
          const sent = await roomsService.sendMessage(user.id, room.id, { content: 'ok' });
          expect(sent.content).toBe('ok');
        } finally {
          spy.mockRestore();
          warn.mockRestore();
        }
      });

      it('keeps getMessages and sendMessage working when Redis commands fail', async () => {
        const user = await createUser('cachefail@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'Down' });
        await seedMessages(room.id, user.id, 2, Date.now() - 60_000);
        const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation();

        const reject = () => Promise.reject(new Error('redis down'));
        const spies = (['get', 'incr', 'set', 'expire', 'publish'] as const).map((cmd) =>
          jest.spyOn(redisClient, cmd).mockImplementation(reject as never),
        );
        try {
          const before = await roomsService.getMessages(user.id, room.id);
          expect(before.items).toHaveLength(2);

          const sent = await roomsService.sendMessage(user.id, room.id, { content: 'still ok' });
          expect(sent.content).toBe('still ok');
          expect(await prisma.message.findUnique({ where: { id: sent.id } })).not.toBeNull();
          const after = await roomsService.getMessages(user.id, room.id);
          expect(after.items[after.items.length - 1].id).toBe(sent.id);
        } finally {
          spies.forEach((s) => s.mockRestore());
          warn.mockRestore();
        }
      });
    });
  });

  describe('assertMember', () => {
    it('resolves when the user is a member', async () => {
      const user = await createUser('member@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'X' });

      await expect(roomsService.assertMember(user.id, room.id)).resolves.toBeUndefined();
    });

    it('throws ForbiddenException when the user is not a member', async () => {
      const owner = await createUser('owner5@example.com');
      const outsider = await createUser('outsider3@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'Y' });

      await expect(roomsService.assertMember(outsider.id, room.id)).rejects.toThrow(
        ForbiddenException,
      );
      await expect(roomsService.assertMember(outsider.id, room.id)).rejects.toThrow(
        'Not a member of this room',
      );
    });
  });

  describe('isMember', () => {
    it('returns true for a member and false for a non-member', async () => {
      const owner = await createUser('im-owner@example.com');
      const outsider = await createUser('im-outsider@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'IsMember' });

      expect(await roomsService.isMember(owner.id, room.id)).toBe(true);
      expect(await roomsService.isMember(outsider.id, room.id)).toBe(false);
    });

    it('returns false for a non-existent room', async () => {
      const user = await createUser('im-lonely@example.com');

      expect(await roomsService.isMember(user.id, 'does-not-exist')).toBe(false);
    });
  });

  describe('member lookups', () => {
    it('listMemberIds returns the userIds of every member of the room', async () => {
      const a = await createUser('lm-a@example.com');
      const b = await createUser('lm-b@example.com');
      const c = await createUser('lm-c@example.com');
      const room = await roomsService.createRoom(a.id, { name: 'LM' });
      await roomsService.joinRoom(b.id, room.id);

      const ids = await roomsService.listMemberIds(room.id);

      expect(ids.sort()).toEqual([a.id, b.id].sort());
      expect(ids).not.toContain(c.id);
    });

    it('listRoomIdsOf returns the ids of every room the user belongs to', async () => {
      const a = await createUser('lr-a@example.com');
      const b = await createUser('lr-b@example.com');
      const r1 = await roomsService.createRoom(a.id, { name: 'R1' });
      const r2 = await roomsService.createRoom(a.id, { name: 'R2' });
      await roomsService.createRoom(b.id, { name: 'Other' });

      const ids = await roomsService.listRoomIdsOf(a.id);

      expect(ids.sort()).toEqual([r1.id, r2.id].sort());
    });

    it('returns empty arrays for unknown ids', async () => {
      expect(await roomsService.listMemberIds('00000000-0000-0000-0000-000000000000')).toEqual([]);
      expect(await roomsService.listRoomIdsOf('00000000-0000-0000-0000-000000000000')).toEqual([]);
    });
  });

  describe('message.created event', () => {
    let listener: EventListener;

    beforeEach(async () => {
      await resetExchange();
      await new Promise((r) => setTimeout(r, 50));
      listener = await listenForEvents();
    });

    afterEach(async () => {
      await listener.close();
    });

    it('publishes one event with the other members as recipients and the given correlation id', async () => {
      const sender = await createUser('ev-sender@example.com');
      const a = await createUser('ev-a@example.com');
      const b = await createUser('ev-b@example.com');
      const room = await roomsService.createRoom(sender.id, { name: 'Ev' });
      await roomsService.joinRoom(a.id, room.id);
      await roomsService.joinRoom(b.id, room.id);

      const message = await roomsService.sendMessage(
        sender.id,
        room.id,
        { content: 'hi everyone' },
        'corr-abc',
      );

      await waitFor(() => listener.messages.length === 1);
      const event = JSON.parse(listener.messages[0].content.toString());
      expect(event).toMatchObject({
        type: 'message.created',
        version: 1,
        correlationId: 'corr-abc',
        data: { messageId: message.id, roomId: room.id, senderId: sender.id, preview: 'hi everyone' },
      });
      expect(event.data.recipientIds.sort()).toEqual([a.id, b.id].sort());
      expect(event.data.recipientIds).not.toContain(sender.id);
    });

    it('generates a correlation id when none is given', async () => {
      const sender = await createUser('ev-gen@example.com');
      const other = await createUser('ev-gen2@example.com');
      const room = await roomsService.createRoom(sender.id, { name: 'Gen' });
      await roomsService.joinRoom(other.id, room.id);

      await roomsService.sendMessage(sender.id, room.id, { content: 'x' });

      await waitFor(() => listener.messages.length === 1);
      const event = JSON.parse(listener.messages[0].content.toString());
      expect(event.correlationId).toMatch(/^[0-9a-f-]{36}$/);
    });

    it('cuts a long message preview at 100 characters', async () => {
      const sender = await createUser('ev-long@example.com');
      const other = await createUser('ev-long2@example.com');
      const room = await roomsService.createRoom(sender.id, { name: 'Long' });
      await roomsService.joinRoom(other.id, room.id);

      await roomsService.sendMessage(sender.id, room.id, { content: 'a'.repeat(300) });

      await waitFor(() => listener.messages.length === 1);
      const event = JSON.parse(listener.messages[0].content.toString());
      expect(event.data.preview).toBe('a'.repeat(100));
    });

    it('publishes message.created with empty recipientIds when the sender is the only member', async () => {
      const sender = await createUser('ev-solo@example.com');
      const room = await roomsService.createRoom(sender.id, { name: 'Solo' });

      await roomsService.sendMessage(sender.id, room.id, { content: 'alone' });

      await waitFor(() => listener.messages.length === 1);
      const event = JSON.parse(listener.messages[0].content.toString());
      expect(event.data.recipientIds).toEqual([]);
      expect(event.data.content).toBe('alone');
    });

    it('does not publish when the sender is not a member (send is rejected)', async () => {
      const owner = await createUser('ev-owner@example.com');
      const outsider = await createUser('ev-out@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'Closed' });

      await expect(
        roomsService.sendMessage(outsider.id, room.id, { content: 'nope' }),
      ).rejects.toThrow(ForbiddenException);

      await new Promise((r) => setTimeout(r, 300));
      expect(listener.messages).toHaveLength(0);
    });

    it('still saves and returns the message when the broker is unavailable', async () => {
      const sender = await createUser('ev-down@example.com');
      const other = await createUser('ev-down2@example.com');
      const room = await roomsService.createRoom(sender.id, { name: 'Down' });
      await roomsService.joinRoom(other.id, room.id);
      const before = { ...publisher.stats };
      // Simulate an unavailable broker: the publisher has no channel (restored afterwards).
      const restore = simulateBrokerDown(publisher);
      try {
        const message = await roomsService.sendMessage(sender.id, room.id, { content: 'offline' });

        expect(message.content).toBe('offline');
        expect(await prisma.message.findUnique({ where: { id: message.id } })).not.toBeNull();
        await waitFor(() => publisher.stats.skipped === before.skipped + 1);
      } finally {
        restore();
      }
    });
  });

  describe('markRead (message.read event)', () => {
    let listener: EventListener;

    beforeEach(async () => {
      await resetExchange();
      await new Promise((r) => setTimeout(r, 50));
      listener = await listenForEvents(['message.read']);
    });

    afterEach(async () => {
      await listener.close();
    });

    async function roomWithMessage() {
      const sender = await createUser('rd-sender@example.com');
      const reader = await createUser('rd-reader@example.com');
      const room = await roomsService.createRoom(sender.id, { name: 'Read' });
      await roomsService.joinRoom(reader.id, room.id);
      const message = await roomsService.sendMessage(sender.id, room.id, { content: 'read me' });
      return { sender, reader, room, message };
    }

    it('publishes message.read with the message position and returns the receipt', async () => {
      const { reader, room, message } = await roomWithMessage();

      const receipt = await roomsService.markRead(reader.id, room.id, message.id, 'corr-read');

      expect(receipt).toMatchObject({ roomId: room.id, messageId: message.id });
      expect(new Date(receipt.readAt).toString()).not.toBe('Invalid Date');
      await waitFor(() => listener.messages.length === 1);
      const event = JSON.parse(listener.messages[0].content.toString());
      expect(event).toMatchObject({
        type: 'message.read',
        version: 1,
        correlationId: 'corr-read',
        data: {
          roomId: room.id,
          userId: reader.id,
          messageId: message.id,
          messageCreatedAt: message.createdAt.toISOString(),
          readAt: receipt.readAt,
        },
      });
      expect(listener.messages[0].fields.routingKey).toBe('message.read');
    });

    it('throws ForbiddenException for a non-member and publishes nothing', async () => {
      const { room, message } = await roomWithMessage();
      const outsider = await createUser('rd-out@example.com');

      await expect(roomsService.markRead(outsider.id, room.id, message.id)).rejects.toThrow(
        ForbiddenException,
      );
      await new Promise((r) => setTimeout(r, 300));
      expect(listener.messages).toHaveLength(0);
    });

    it('throws NotFoundException for an unknown message', async () => {
      const { reader, room } = await roomWithMessage();

      await expect(roomsService.markRead(reader.id, room.id, randomUUID())).rejects.toThrow(
        NotFoundException,
      );
    });

    it('throws NotFoundException for a message that belongs to another room', async () => {
      const { reader, room } = await roomWithMessage();
      const other = await roomsService.createRoom(reader.id, { name: 'Other' });
      const foreign = await roomsService.sendMessage(reader.id, other.id, { content: 'elsewhere' });

      await expect(roomsService.markRead(reader.id, room.id, foreign.id)).rejects.toThrow(
        NotFoundException,
      );
      await new Promise((r) => setTimeout(r, 300));
      expect(listener.messages).toHaveLength(0);
    });

    it('still succeeds when the broker is unavailable', async () => {
      const { reader, room, message } = await roomWithMessage();
      const before = { ...publisher.stats };
      const restore = simulateBrokerDown(publisher);
      try {
        const receipt = await roomsService.markRead(reader.id, room.id, message.id);

        expect(receipt.messageId).toBe(message.id);
        await waitFor(() => publisher.stats.skipped === before.skipped + 1);
      } finally {
        restore();
      }
    });
  });
});

describe('sendMessage Redis publish', () => {
  let service: RoomsService;
  let prisma: PrismaService;
  let injectedRedis: Redis;
  let redis: Redis;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [MessagingModule],
      providers: [
        RoomsService,
        MessagePageCache,
        PrismaService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
      ],
    }).compile();

    service = moduleRef.get(RoomsService);
    prisma = moduleRef.get(PrismaService);
    injectedRedis = moduleRef.get(REDIS);
    await prisma.$connect();

    redis = new Redis(process.env.REDIS_URL!);
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await injectedRedis.quit();
    await redis.quit();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });

  it('publishes {roomId, message} on chat:message:new after persisting', async () => {
    const owner = randomUUID();
    const room = await service.createRoom(owner, { name: 'PubSub' });

    const sub = redis.duplicate();
    await sub.subscribe('chat:message:new');
    const received = new Promise<{ roomId: string; message: { content: string } }>((resolve) => {
      sub.on('message', (_channel, raw) => resolve(JSON.parse(raw)));
    });

    const message = await service.sendMessage(owner, room.id, { content: 'hello pubsub' });

    const payload = await received;
    expect(payload.roomId).toBe(room.id);
    expect(payload.message.content).toBe('hello pubsub');
    expect(payload.message).toMatchObject({ id: message.id });

    await sub.unsubscribe('chat:message:new');
    await sub.quit();
  });

  it('publishes {roomId, userId} on chat:room:member-joined after a join', async () => {
    const owner = randomUUID();
    const joiner = randomUUID();
    const room = await service.createRoom(owner, { name: 'JoinPubSub' });

    const sub = redis.duplicate();
    await sub.subscribe('chat:room:member-joined');
    const received = new Promise<{ roomId: string; userId: string }>((resolve) => {
      sub.on('message', (_channel, raw) => resolve(JSON.parse(raw)));
    });

    await service.joinRoom(joiner, room.id);

    expect(await received).toEqual({ roomId: room.id, userId: joiner });
    await sub.unsubscribe('chat:room:member-joined');
    await sub.quit();
  });

  it('still joins when the member-joined publish fails', async () => {
    const owner = randomUUID();
    const joiner = randomUUID();
    const room = await service.createRoom(owner, { name: 'JoinPubSubDown' });
    const spy = jest.spyOn(injectedRedis, 'publish').mockRejectedValueOnce(new Error('redis down'));

    await expect(service.joinRoom(joiner, room.id)).resolves.toMatchObject({ userId: joiner });
    spy.mockRestore();
  });
});
