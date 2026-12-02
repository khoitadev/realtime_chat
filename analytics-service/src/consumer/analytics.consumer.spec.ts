import { createdEvent, createHarness, Harness, readEvent, waitFor, at } from '../../test/harness';

describe('AnalyticsConsumer (real RabbitMQ + Postgres)', () => {
  let h: Harness;

  afterEach(async () => {
    jest.restoreAllMocks();
    await h?.close();
  });

  const pointer = async (userId = 'reader-1', roomId = 'room-1') =>
    (await h.prisma.readState.findUnique({ where: { roomId_userId: { roomId, userId } } }))?.lastReadMessageId;

  it('stores message.created and the read pointer from the broker', async () => {
    h = await createHarness();
    await h.publish(createdEvent({ messageId: 'm1', offsetMs: 1000 }));
    await h.publish(readEvent({ messageId: 'm1', offsetMs: 1000 }));

    await waitFor(async () => (await pointer()) === 'm1');
    expect(await h.prisma.analyticsMessage.count()).toBe(1);
  });

  it('ends at the newest read when reads arrive in reverse order and are processed concurrently', async () => {
    h = await createHarness({ prefetch: 10 });
    // Newest first, oldest last: a last-write-wins consumer would end at m00.
    const order = Array.from({ length: 30 }, (_, i) => 29 - i);
    await Promise.all(
      order.map((i) => h.publish(readEvent({ messageId: `m${String(i).padStart(2, '0')}`, offsetMs: i * 1000 }))),
    );

    await waitFor(() => h.drained());
    await waitFor(async () => (await pointer()) === 'm29');
    await new Promise((r) => setTimeout(r, 300)); // let any late, older write land
    expect(await pointer()).toBe('m29');
  });

  it('is unaffected when every event is delivered several times', async () => {
    h = await createHarness();
    const created = createdEvent({ messageId: 'm1', offsetMs: 1000, senderId: 'other' });
    const read = readEvent({ messageId: 'm1', offsetMs: 1000 });
    for (let i = 0; i < 3; i++) {
      await h.publish(created);
      await h.publish(read);
    }

    await waitFor(async () => (await pointer()) === 'm1');
    await waitFor(() => h.drained());
    await new Promise((r) => setTimeout(r, 300));
    expect(await h.prisma.analyticsMessage.count()).toBe(1);
    const state = await h.prisma.readState.findFirstOrThrow();
    expect(state.readAt.toISOString()).toBe(at(2000)); // first readAt kept
  });

  it('parks an event that fails the schema in the DLQ without retrying', async () => {
    h = await createHarness();
    await h.publishRaw('message.read', Buffer.from('{"type":"message.read","version":1}'));
    await h.publishRaw('message.created', Buffer.from('not json'));

    await waitFor(async () => (await h.counts())['analytics.dlq'] === 2);
    const reasons = (await h.dlqMessages()).map((m) => m.properties.headers?.['x-reason']).sort();
    expect(reasons).toEqual(['invalid-json', 'invalid-schema']);
    expect((await h.counts())['analytics.retry']).toBe(0);
  });

  it('retries a transient database failure through the retry queue and then succeeds', async () => {
    h = await createHarness({ maxAttempts: 3, retryTtlMs: 200 });
    const real = h.repository.recordRead.bind(h.repository);
    let calls = 0;
    jest.spyOn(h.repository, 'recordRead').mockImplementation(async (r) => {
      calls++;
      if (calls <= 2) throw new Error('db blip');
      return real(r);
    });

    await h.publish(readEvent({ messageId: 'm7', offsetMs: 7000 }));

    await waitFor(async () => (await pointer()) === 'm7');
    expect(calls).toBe(3);
    expect((await h.counts())['analytics.dlq']).toBe(0);
  });

  it('parks a persistently failing event in the DLQ after maxAttempts', async () => {
    h = await createHarness({ maxAttempts: 2, retryTtlMs: 150 });
    const spy = jest.spyOn(h.repository, 'recordMessageCreated').mockRejectedValue(new Error('db down'));

    await h.publish(createdEvent({ messageId: 'm1' }));

    await waitFor(async () => (await h.counts())['analytics.dlq'] === 1);
    expect(spy).toHaveBeenCalledTimes(2);
    const [dead] = await h.dlqMessages();
    expect(dead.properties.headers?.['x-reason']).toBe('retries-exhausted');
    expect(await h.prisma.analyticsMessage.count()).toBe(0);
  });
});
