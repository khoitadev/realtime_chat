import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { INestApplication, Logger } from '@nestjs/common';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { io, Socket as ClientSocket } from 'socket.io-client';
import { RedisModule } from '../redis/redis.module';
import { REDIS } from '../redis/redis.constants';
import { RedisIoAdapter } from '../redis/redis-io.adapter';
import { EventsGateway } from './events.gateway';
import { WsTicketService } from './ws-ticket.service';
import { PRESENCE_OPTIONS, DEFAULT_PRESENCE_OPTIONS, PresenceService } from './presence.service';
import { InternalChatClient } from './internal-chat.client';
import { MessageSubscriberService } from './message-subscriber.service';
import { startChatStub, ChatStub } from '../../test/chat-stub';
import { closedPort } from '../../test/tcp-faults';
import { watchRedisErrors } from '../../test/redis-errors';
import { waitFor } from '../../test/helpers';

describe('MessageSubscriberService', () => {
  let app: INestApplication;
  let redis: Redis;
  let wsTicketService: WsTicketService;
  let stub: ChatStub;
  let baseUrl: string;

  beforeAll(async () => {
    stub = await startChatStub();
    process.env.CHAT_SERVICE_URL = stub.url;
    process.env.INTERNAL_SECRET = 'test-internal-secret';

    const moduleRef = await Test.createTestingModule({
      imports: [RedisModule],
      providers: [
        EventsGateway,
        WsTicketService,
        PresenceService,
        { provide: PRESENCE_OPTIONS, useValue: DEFAULT_PRESENCE_OPTIONS },
        InternalChatClient,
        MessageSubscriberService,
      ],
    }).compile();

    app = moduleRef.createNestApplication();
    redis = app.get<Redis>(REDIS);
    app.useWebSocketAdapter(new RedisIoAdapter(app, redis));
    await app.init();
    await app.listen(0);
    baseUrl = `http://localhost:${(app.getHttpServer().address() as AddressInfo).port}`;
    wsTicketService = moduleRef.get(WsTicketService);
  });

  afterAll(async () => {
    await app.close();
    await stub.close();
  });

  function connectWithTicket(ticket: string): Promise<ClientSocket> {
    return new Promise((resolve, reject) => {
      const socket = io(baseUrl, {
        auth: { ticket },
        transports: ['websocket'],
        reconnection: false,
        forceNew: true,
      });
      socket.on('connect', () => resolve(socket));
      socket.on('connect_error', reject);
    });
  }

  it('emits message:new to every socket in the room when chat:message:new is published', async () => {
    const userId = randomUUID();
    const roomId = randomUUID();
    stub.setMember(roomId, userId, true);

    const socket = await connectWithTicket(await wsTicketService.issue(userId));
    await new Promise<void>((resolve) => socket.emit('room:subscribe', { roomId }, () => resolve()));

    const received = new Promise((resolve) => socket.once('message:new', resolve));

    const message = {
      id: randomUUID(),
      roomId,
      senderId: randomUUID(),
      content: 'pub/sub hello',
      createdAt: new Date().toISOString(),
    };
    await redis.publish('chat:message:new', JSON.stringify({ roomId, message }));

    expect(await received).toEqual(message);
    socket.disconnect();
  });

  it('emits presence:update to the room when an online user joins it (chat:room:member-joined)', async () => {
    const watcherId = randomUUID();
    const joinerId = randomUUID();
    const roomId = randomUUID();
    stub.setMember(roomId, watcherId, true);

    const watcher = await connectWithTicket(await wsTicketService.issue(watcherId));
    await new Promise<void>((resolve) => watcher.emit('room:subscribe', { roomId }, () => resolve()));
    // The joiner is online (connected) but not yet a member of this room.
    const joiner = await connectWithTicket(await wsTicketService.issue(joinerId));

    const received = new Promise((resolve) => watcher.once('presence:update', resolve));
    await redis.publish('chat:room:member-joined', JSON.stringify({ roomId, userId: joinerId }));

    expect(await received).toEqual({ userId: joinerId, online: true });
    watcher.disconnect();
    joiner.disconnect();
  });

  it('does not emit presence:update when the joining user is offline', async () => {
    const watcherId = randomUUID();
    const roomId = randomUUID();
    stub.setMember(roomId, watcherId, true);

    const watcher = await connectWithTicket(await wsTicketService.issue(watcherId));
    await new Promise<void>((resolve) => watcher.emit('room:subscribe', { roomId }, () => resolve()));

    const events: unknown[] = [];
    watcher.on('presence:update', (e) => events.push(e));
    await redis.publish('chat:room:member-joined', JSON.stringify({ roomId, userId: randomUUID() }));
    await new Promise((r) => setTimeout(r, 500));

    expect(events).toEqual([]);
    watcher.disconnect();
  });
});

describe('MessageSubscriberService with Redis unreachable', () => {
  it("logs its subscriber connection's errors as a deduplicated one-line warn, not as an ioredis unhandled error", async () => {
    const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
    const redis = new Redis(`redis://127.0.0.1:${await closedPort()}`, { maxRetriesPerRequest: 3 });
    redis.on('error', () => undefined);
    const service = new MessageSubscriberService(redis, {} as EventsGateway);
    try {
      const errors = watchRedisErrors((service as unknown as { sub: Redis }).sub);
      await waitFor(() => errors.handled.length + errors.unhandled.length >= 3, 3000);

      expect(errors.unhandled).toEqual([]);
      const subWarns = warn.mock.calls.map((c) => String(c[0])).filter((m) => m.includes('ECONNREFUSED'));
      expect(subWarns).toHaveLength(1);
      expect(subWarns[0]).not.toMatch(/\n/);
    } finally {
      await service.onModuleDestroy();
      redis.disconnect();
      warn.mockRestore();
    }
  }, 10000);
});
