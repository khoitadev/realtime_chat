import { buildMessageCreatedEvent, buildMessageReadEvent } from './events';

const createdAt = new Date('2026-12-01T10:00:00.123Z');
const message = { id: 'm1', roomId: 'r1', senderId: 's1', content: 'hello', createdAt };

describe('buildMessageCreatedEvent', () => {
  it('builds a v1 event', () => {
    const e = buildMessageCreatedEvent({ message, recipientIds: ['u1', 'u2'], correlationId: 'c1' });

    expect(e).toMatchObject({
      type: 'message.created',
      version: 1,
      correlationId: 'c1',
      data: {
        messageId: 'm1',
        roomId: 'r1',
        senderId: 's1',
        preview: 'hello',
        content: 'hello',
        recipientIds: ['u1', 'u2'],
        createdAt: '2026-12-01T10:00:00.123Z',
      },
    });
    expect(e.eventId).toMatch(/^[0-9a-f-]{36}$/);
    expect(new Date(e.occurredAt).toString()).not.toBe('Invalid Date');
  });

  it('carries the full content, cut at 4000 code points', () => {
    const build = (content: string) =>
      buildMessageCreatedEvent({ message: { ...message, content }, recipientIds: [], correlationId: 'c' });

    expect(build('hello').data.content).toBe('hello');
    expect(Array.from(build('a'.repeat(5000)).data.content)).toHaveLength(4000);

    const emoji = build('😀'.repeat(4001)).data.content;
    expect(emoji).toBe('😀'.repeat(4000));
    expect(emoji).not.toMatch(/[\uD800-\uDBFF](?![\uDC00-\uDFFF])/);
  });

  it('generates a new eventId every time', () => {
    const a = buildMessageCreatedEvent({ message, recipientIds: ['u1'], correlationId: 'c' });
    const b = buildMessageCreatedEvent({ message, recipientIds: ['u1'], correlationId: 'c' });
    expect(a.eventId).not.toBe(b.eventId);
  });

  it('cuts the preview at 100 characters without splitting surrogate pairs', () => {
    const long = '😀'.repeat(150);
    const e = buildMessageCreatedEvent({
      message: { ...message, content: long },
      recipientIds: ['u1'],
      correlationId: 'c',
    });

    expect(Array.from(e.data.preview)).toHaveLength(100);
    expect(e.data.preview).toBe('😀'.repeat(100));
  });
});

describe('buildMessageReadEvent', () => {
  const readAt = new Date('2026-12-01T10:05:00.000Z');

  it('builds a v1 message.read event carrying the message position', () => {
    const e = buildMessageReadEvent({
      roomId: 'r1',
      userId: 'u1',
      message: { id: 'm1', createdAt },
      readAt,
      correlationId: 'c9',
    });

    expect(e).toMatchObject({
      type: 'message.read',
      version: 1,
      correlationId: 'c9',
      data: {
        roomId: 'r1',
        userId: 'u1',
        messageId: 'm1',
        messageCreatedAt: '2026-12-01T10:00:00.123Z',
        readAt: '2026-12-01T10:05:00.000Z',
      },
    });
    expect(e.eventId).toMatch(/^[0-9a-f-]{36}$/);
  });
});
