import { parseEvent } from './event.schema';

const iso = '2026-12-01T10:00:00.123Z';

const created = () => ({
  eventId: 'e1',
  type: 'message.created',
  version: 1,
  occurredAt: iso,
  correlationId: 'corr-1',
  data: { messageId: 'm1', roomId: 'r1', senderId: 's1', createdAt: iso },
});

const read = () => ({
  eventId: 'e2',
  type: 'message.read',
  version: 1,
  occurredAt: iso,
  correlationId: 'corr-2',
  data: { roomId: 'r1', userId: 'u1', messageId: 'm1', messageCreatedAt: iso, readAt: iso },
});

const buf = (v: unknown) => Buffer.from(JSON.stringify(v));

describe('parseEvent', () => {
  it('accepts message.created and message.read', () => {
    expect(parseEvent(buf(created()))).toMatchObject({ ok: true, event: { type: 'message.created' } });
    expect(parseEvent(buf(read()))).toMatchObject({ ok: true, event: { type: 'message.read' } });
  });

  it('ignores extra fields (producers may add data additively)', () => {
    const e = created();
    (e.data as Record<string, unknown>).preview = 'hello';
    (e.data as Record<string, unknown>).recipientIds = ['u1'];
    expect(parseEvent(buf(e)).ok).toBe(true);
  });

  it('rejects invalid json', () => {
    expect(parseEvent(Buffer.from('{nope'))).toEqual({ ok: false, reason: 'invalid-json' });
  });

  it.each([null, 'x', 42, []])('rejects a non-object payload %p', (v) => {
    expect(parseEvent(buf(v))).toEqual({ ok: false, reason: 'invalid-schema' });
  });

  it('rejects an unknown type', () => {
    expect(parseEvent(buf({ ...created(), type: 'message.deleted' }))).toEqual({
      ok: false,
      reason: 'invalid-schema',
    });
  });

  it('distinguishes an unsupported numeric version from a missing one', () => {
    expect(parseEvent(buf({ ...created(), version: 2 }))).toEqual({ ok: false, reason: 'unsupported-version' });
    expect(parseEvent(buf({ ...created(), version: '1' }))).toEqual({ ok: false, reason: 'invalid-schema' });
  });

  it.each([
    ['eventId', (e: any) => delete e.eventId],
    ['correlationId charset', (e: any) => (e.correlationId = 'bad id\n')],
    ['data.messageId', (e: any) => delete e.data.messageId],
    ['data.createdAt not ISO', (e: any) => (e.data.createdAt = '2026-12-01 10:00:00')],
    ['data.createdAt with offset', (e: any) => (e.data.createdAt = '2026-12-01T10:00:00.123+07:00')],
    ['data missing', (e: any) => delete e.data],
  ])('rejects message.created with bad %s', (_name, mutate) => {
    const e: any = created();
    mutate(e);
    expect(parseEvent(buf(e))).toEqual({ ok: false, reason: 'invalid-schema' });
  });

  it.each([
    ['data.userId', (e: any) => delete e.data.userId],
    ['data.messageCreatedAt', (e: any) => (e.data.messageCreatedAt = 'yesterday')],
    ['data.readAt', (e: any) => (e.data.readAt = 123)],
  ])('rejects message.read with bad %s', (_name, mutate) => {
    const e: any = read();
    mutate(e);
    expect(parseEvent(buf(e))).toEqual({ ok: false, reason: 'invalid-schema' });
  });
});
