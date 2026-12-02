import { createdEvent, createHarness, Harness, readEvent, waitFor } from '../../test/harness';

describe('GET /rooms/:roomId/stats (internal)', () => {
  let h: Harness;

  beforeAll(async () => {
    h = await createHarness();
  });
  afterAll(async () => {
    await h.close();
  });

  const get = (path: string, secret?: string) =>
    fetch(`${h.url}${path}`, { headers: secret ? { 'x-internal-secret': secret } : {} });

  it('rejects a request without or with a wrong internal secret', async () => {
    expect((await get('/rooms/r1/stats')).status).toBe(401);
    expect((await get('/rooms/r1/stats', 'wrong')).status).toBe(401);
    expect((await get('/rooms/r1/stats', 'test-internal-secret-but-longer')).status).toBe(401);
  });

  it('end to end: events from the broker show up in the stats with unread counts', async () => {
    const room = 'stats-room';
    await h.publish(createdEvent({ roomId: room, messageId: 'a', senderId: 'alice', offsetMs: 1000 }));
    await h.publish(createdEvent({ roomId: room, messageId: 'b', senderId: 'alice', offsetMs: 2000 }));
    await h.publish(createdEvent({ roomId: room, messageId: 'c', senderId: 'alice', offsetMs: 3000 }));
    await h.publish(readEvent({ roomId: room, userId: 'bob', messageId: 'a', offsetMs: 1000 }));

    await waitFor(async () => {
      const body = (await (await get(`/rooms/${room}/stats`, 'test-internal-secret')).json()) as {
        messageCount: number;
        readers: unknown[];
      };
      return body.messageCount === 3 && body.readers.length === 1;
    });

    const res = await get(`/rooms/${room}/stats`, 'test-internal-secret');
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({
      roomId: room,
      messageCount: 3,
      lastMessageAt: '2026-12-01T10:00:03.000Z',
      readers: [{ userId: 'bob', lastReadMessageId: 'a', unreadCount: 2 }],
    });

    await h.publish(readEvent({ roomId: room, userId: 'bob', messageId: 'c', offsetMs: 3000 }));
    await waitFor(async () => {
      const body = (await (await get(`/rooms/${room}/stats`, 'test-internal-secret')).json()) as {
        readers: Array<{ unreadCount: number }>;
      };
      return body.readers[0]?.unreadCount === 0;
    });
  });
});
