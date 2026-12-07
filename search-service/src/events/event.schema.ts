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
    createdAt: string;
    content: string;
  };
}

export type ParseResult =
  | { ok: true; event: MessageCreatedEvent }
  | { ok: false; reason: 'invalid-json' | 'invalid-schema' | 'unsupported-version' };

const isNonEmptyString = (v: unknown): v is string => typeof v === 'string' && v.length > 0;
// Strict ISO-8601 UTC with milliseconds, i.e. what Date#toISOString() produces. Anything else
// could be interpreted differently by Elasticsearch than by JS and corrupt the ordering.
const ISO_UTC = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;
const isIsoDate = (v: unknown): v is string =>
  typeof v === 'string' && ISO_UTC.test(v) && !Number.isNaN(Date.parse(v));
const isCorrelationId = (v: unknown): v is string =>
  typeof v === 'string' && /^[A-Za-z0-9._-]{1,128}$/.test(v);

export function parseEvent(content: Buffer): ParseResult {
  let raw: unknown;
  try {
    raw = JSON.parse(content.toString('utf8'));
  } catch {
    return { ok: false, reason: 'invalid-json' };
  }
  if (typeof raw !== 'object' || raw === null) {
    return { ok: false, reason: 'invalid-schema' };
  }
  const e = raw as Record<string, unknown>;

  if (e.type !== 'message.created') {
    return { ok: false, reason: 'invalid-schema' };
  }
  if (e.version !== 1) {
    return { ok: false, reason: typeof e.version === 'number' ? 'unsupported-version' : 'invalid-schema' };
  }

  const data = e.data as Record<string, unknown> | undefined;
  const envelopeOk =
    isNonEmptyString(e.eventId) &&
    typeof e.occurredAt === 'string' &&
    isCorrelationId(e.correlationId) &&
    typeof data === 'object' &&
    data !== null;
  if (!envelopeOk || !data) {
    return { ok: false, reason: 'invalid-schema' };
  }

  const dataOk =
    isNonEmptyString(data.messageId) &&
    isNonEmptyString(data.roomId) &&
    isNonEmptyString(data.senderId) &&
    isIsoDate(data.createdAt) &&
    isNonEmptyString(data.content);

  return dataOk ? { ok: true, event: raw as MessageCreatedEvent } : { ok: false, reason: 'invalid-schema' };
}
