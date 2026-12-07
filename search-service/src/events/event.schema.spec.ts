import { parseEvent } from './event.schema';

const iso = '2026-12-01T10:00:00.123Z';

const created = () => ({
  eventId: 'e1',
  type: 'message.created',
  version: 1,
  occurredAt: iso,
  correlationId: 'corr-1',
  data: { messageId: 'm1', roomId: 'r1', senderId: 's1', createdAt: iso, content: 'hello' },
});

const buf = (v: unknown) => Buffer.from(JSON.stringify(v));
const withData = (patch: Record<string, unknown>) => {
  const e = created();
  return { ...e, data: { ...e.data, ...patch } };
};

describe('parseEvent', () => {
  it('accepts message.created without recipientIds or preview', () => {
    expect(parseEvent(buf(created()))).toMatchObject({ ok: true, event: { type: 'message.created' } });
  });

  it('ignores extra fields', () => {
    expect(parseEvent(buf(withData({ preview: 'p', recipientIds: [] }))).ok).toBe(true);
  });

  it('rejects invalid json', () => {
    expect(parseEvent(Buffer.from('{nope'))).toEqual({ ok: false, reason: 'invalid-json' });
  });

  it.each([
    ['empty content', withData({ content: '' })],
    ['missing content', withData({ content: undefined })],
    ['non-string content', withData({ content: 5 })],
    ['non-ISO createdAt', withData({ createdAt: '2026-12-01 10:00:00' })],
    ['ISO createdAt without milliseconds', withData({ createdAt: '2026-12-01T10:00:00Z' })],
    ['missing messageId', withData({ messageId: '' })],
    ['message.read type', { ...created(), type: 'message.read' }],
    ['bad correlationId', { ...created(), correlationId: 'has space' }],
    ['missing data', { ...created(), data: undefined }],
  ])('rejects %s as invalid-schema', (_name, event) => {
    expect(parseEvent(buf(event))).toEqual({ ok: false, reason: 'invalid-schema' });
  });

  it('rejects a non-object payload as invalid-schema', () => {
    expect(parseEvent(buf('str'))).toEqual({ ok: false, reason: 'invalid-schema' });
  });

  it('rejects an unsupported version', () => {
    expect(parseEvent(buf({ ...created(), version: 2 }))).toEqual({ ok: false, reason: 'unsupported-version' });
  });
});
