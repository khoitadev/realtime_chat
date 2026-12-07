import { Client, errors } from '@elastic/elasticsearch';
import { decodeCursor, encodeCursor, InvalidCursorError } from './cursor';

export interface IndexedMessage {
  messageId: string;
  roomId: string;
  senderId: string;
  content: string;
  /** ISO-8601 */
  createdAt: string;
}

export type SearchHit = IndexedMessage & { highlight: string[] };

export interface SearchInput {
  roomId: string;
  q: string;
  limit: number;
  cursor?: string;
}

export class MessageIndex {
  constructor(
    private readonly client: Client,
    private readonly index: string,
  ) {}

  async ensureIndex(): Promise<void> {
    if (await this.client.indices.exists({ index: this.index })) return;
    try {
      await this.client.indices.create({
        index: this.index,
        settings: {
          analysis: {
            analyzer: {
              chat_text: {
                type: 'custom',
                tokenizer: 'standard',
                filter: ['lowercase', 'asciifolding'],
              },
            },
          },
        },
        mappings: {
          properties: {
            messageId: { type: 'keyword' },
            roomId: { type: 'keyword' },
            senderId: { type: 'keyword' },
            content: { type: 'text', analyzer: 'chat_text' },
            createdAt: { type: 'date' },
          },
        },
      });
    } catch (err) {
      const type = (err as { meta?: { body?: { error?: { type?: string } } } }).meta?.body?.error
        ?.type;
      if (type !== 'resource_already_exists_exception') throw err;
    }
  }

  async indexMessage(m: IndexedMessage): Promise<void> {
    await this.client.index({ index: this.index, id: m.messageId, document: m });
  }

  async search(input: SearchInput): Promise<{ items: SearchHit[]; nextCursor: string | null }> {
    const searchAfter = input.cursor ? decodeCursor(input.cursor) : undefined;
    let res;
    try {
      res = await this.client.search<IndexedMessage>({
        index: this.index,
        size: input.limit + 1,
        query: {
          bool: {
            must: [{ match: { content: input.q } }],
            filter: [{ term: { roomId: input.roomId } }],
          },
        },
        sort: [
          { _score: { order: 'desc' } },
          { createdAt: 'desc' },
          { messageId: 'desc' },
        ],
        ...(searchAfter ? { search_after: searchAfter as (number | string)[] } : {}),
        // `highlight` is HTML-safe (encoded, only <em> is added) while `content` is plain text.
        highlight: { encoder: 'html', fields: { content: {} } },
      });
    } catch (err) {
      // Defensive: a cursor the codec accepts but Elasticsearch refuses as search_after.
      if (searchAfter && err instanceof errors.ResponseError && err.statusCode === 400) {
        throw new InvalidCursorError();
      }
      throw err;
    }
    const hits = res.hits.hits;
    const page = hits.slice(0, input.limit);
    const items = page.map((h) => ({
      ...(h._source as IndexedMessage),
      highlight: h.highlight?.content ?? [],
    }));
    const nextCursor =
      hits.length > input.limit ? encodeCursor(page[page.length - 1].sort as unknown[]) : null;
    return { items, nextCursor };
  }
}
