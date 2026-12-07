import { randomUUID } from 'crypto';

export interface MessageCreatedEvent {
  eventId: string;
  type: 'message.created';
  version: 1;
  occurredAt: string;
  correlationId: string;
  data: {
    messageId: string;
    roomId: string;
    senderId: string;
    preview: string;
    /** The message text, cut at CONTENT_CHARS code points. Lets search-service index without a lookup. */
    content: string;
    recipientIds: string[];
    /** When the message was stored (ISO). Lets consumers order messages without a lookup. */
    createdAt: string;
  };
}

export interface MessageReadEvent {
  eventId: string;
  type: 'message.read';
  version: 1;
  occurredAt: string;
  correlationId: string;
  data: {
    roomId: string;
    userId: string;
    /** The member has read the room up to and including this message. */
    messageId: string;
    /** Position of that message (ISO), so consumers need not have seen message.created. */
    messageCreatedAt: string;
    /** Server time of the read request. Informational: never used to order reads. */
    readAt: string;
  };
}

export type ChatEvent = MessageCreatedEvent | MessageReadEvent;

const PREVIEW_CHARS = 100;
const CONTENT_CHARS = 4000;

/** Code points, not UTF-16 units: never cut a surrogate pair in half. */
function cutCodePoints(text: string, max: number): string {
  return Array.from(text).slice(0, max).join('');
}

export function buildMessageCreatedEvent(input: {
  message: { id: string; roomId: string; senderId: string; content: string; createdAt: Date };
  recipientIds: string[];
  correlationId: string;
}): MessageCreatedEvent {
  const { message, recipientIds, correlationId } = input;
  return {
    eventId: randomUUID(),
    type: 'message.created',
    version: 1,
    occurredAt: new Date().toISOString(),
    correlationId,
    data: {
      messageId: message.id,
      roomId: message.roomId,
      senderId: message.senderId,
      preview: cutCodePoints(message.content, PREVIEW_CHARS),
      content: cutCodePoints(message.content, CONTENT_CHARS),
      recipientIds,
      createdAt: message.createdAt.toISOString(),
    },
  };
}

export function buildMessageReadEvent(input: {
  roomId: string;
  userId: string;
  message: { id: string; createdAt: Date };
  readAt: Date;
  correlationId: string;
}): MessageReadEvent {
  const { roomId, userId, message, readAt, correlationId } = input;
  return {
    eventId: randomUUID(),
    type: 'message.read',
    version: 1,
    occurredAt: new Date().toISOString(),
    correlationId,
    data: {
      roomId,
      userId,
      messageId: message.id,
      messageCreatedAt: message.createdAt.toISOString(),
      readAt: readAt.toISOString(),
    },
  };
}
