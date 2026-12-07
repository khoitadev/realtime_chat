import { Client } from '@elastic/elasticsearch';
import { esClient, refresh, resetIndex } from '../../test/es';
import { InvalidCursorError } from './cursor';
import { IndexedMessage, MessageIndex } from './message-index';

const INDEX = process.env.ES_INDEX as string;

function msg(over: Partial<IndexedMessage> & { messageId: string }): IndexedMessage {
  return {
    roomId: 'A',
    senderId: 'u1',
    content: 'xin chào',
    createdAt: '2026-01-01T00:00:00.000Z',
    ...over,
  };
}

describe('MessageIndex (real Elasticsearch)', () => {
  let client: Client;
  let index: MessageIndex;

  beforeAll(() => {
    client = esClient();
  });
  afterAll(async () => {
    await client.close();
  });
  beforeEach(async () => {
    await resetIndex(client, INDEX);
    index = new MessageIndex(client, INDEX);
    await index.ensureIndex();
  });

  async function seed(...docs: IndexedMessage[]): Promise<void> {
    for (const d of docs) await index.indexMessage(d);
    await refresh(client, INDEX);
  }

  it('ensureIndex twice does not throw', async () => {
    await expect(index.ensureIndex()).resolves.toBeUndefined();
  });

  it('indexing the same messageId twice leaves one document', async () => {
    await seed(msg({ messageId: 'm1' }), msg({ messageId: 'm1', content: 'xin chào lại' }));
    const count = await client.count({ index: INDEX });
    expect(count.count).toBe(1);
  });

  it('matches case- and diacritic-insensitively', async () => {
    await seed(msg({ messageId: 'm1', content: 'hôm nay đi học' }));
    for (const q of ['hom nay', 'HÔM NAY']) {
      const r = await index.search({ roomId: 'A', q, limit: 10 });
      expect(r.items.map((i) => i.messageId)).toEqual(['m1']);
    }
  });

  it('isolates rooms', async () => {
    await seed(msg({ messageId: 'a1' }), msg({ messageId: 'b1', roomId: 'B' }));
    const r = await index.search({ roomId: 'A', q: 'xin chào', limit: 10 });
    expect(r.items.map((i) => i.messageId)).toEqual(['a1']);
  });

  it.each(['a OR roomId:B', '*', '"unbalanced'])('treats %s literally', async (q) => {
    await seed(
      msg({ messageId: 'a1', content: 'a b' }),
      msg({ messageId: 'b1', roomId: 'B', content: 'a b' }),
    );
    const r = await index.search({ roomId: 'A', q, limit: 10 });
    expect(r.items.map((i) => i.roomId).every((id) => id === 'A')).toBe(true);
  });

  it('paginates every hit exactly once with deterministic tie order', async () => {
    const docs = [1, 2, 3, 4, 5].map((n) =>
      msg({
        messageId: `m${n}`,
        content: 'same text',
        createdAt: `2026-01-01T00:00:0${n === 5 ? 4 : n}.000Z`, // m4 and m5 tie on createdAt
      }),
    );
    await seed(...docs);
    const seen: string[] = [];
    let cursor: string | undefined;
    let pages = 0;
    do {
      const r = await index.search({ roomId: 'A', q: 'same text', limit: 2, cursor });
      if (pages === 0) expect(r.items).toHaveLength(2);
      seen.push(...r.items.map((i) => i.messageId));
      cursor = r.nextCursor ?? undefined;
      pages++;
    } while (cursor);
    expect(pages).toBe(3);
    expect(seen).toEqual(['m5', 'm4', 'm3', 'm2', 'm1']);
  });

  it('returns highlight fragments', async () => {
    await seed(msg({ messageId: 'm1', content: 'hôm nay đi học' }));
    const r = await index.search({ roomId: 'A', q: 'hom', limit: 10 });
    expect(r.items[0].highlight.join('')).toContain('<em>');
  });

  it('throws InvalidCursorError for a garbage cursor', async () => {
    await expect(
      index.search({ roomId: 'A', q: 'x', limit: 2, cursor: '!!!' }),
    ).rejects.toThrow(InvalidCursorError);
  });
});
