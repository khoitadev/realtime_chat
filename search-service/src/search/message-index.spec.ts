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

  it('returns HTML-encoded highlight fragments so message markup cannot execute', async () => {
    await seed(msg({ messageId: 'm1', content: '<b>hi</b> hello' }));
    const r = await index.search({ roomId: 'A', q: 'hello', limit: 10 });
    const fragments = r.items[0].highlight.join(' ');
    expect(fragments).toContain('&lt;b&gt;');
    expect(fragments).toContain('<em>hello</em>');
    expect(fragments).not.toContain('<b>');
  });

  it('isolates rooms', async () => {
    await seed(msg({ messageId: 'a1' }), msg({ messageId: 'b1', roomId: 'B' }));
    const r = await index.search({ roomId: 'A', q: 'xin chào', limit: 10 });
    expect(r.items.map((i) => i.messageId)).toEqual(['a1']);
  });

  describe('query text is matched literally and scoped to the room', () => {
    beforeEach(async () => {
      await seed(
        msg({ messageId: 'a1', content: 'a b unbalanced' }),
        msg({ messageId: 'b1', roomId: 'B', content: 'a b unbalanced' }),
      );
    });

    it('does not interpret OR / field syntax', async () => {
      const r = await index.search({ roomId: 'A', q: 'a OR roomId:B', limit: 10 });
      expect(r.items.map((i) => i.messageId)).toEqual(['a1']);
    });

    it('treats a lone * as no token (matches nothing, not everything)', async () => {
      const r = await index.search({ roomId: 'A', q: '*', limit: 10 });
      expect(r.items).toEqual([]);
    });

    it('survives an unbalanced quote and still honours the room filter', async () => {
      const r = await index.search({ roomId: 'A', q: '"unbalanced', limit: 10 });
      expect(r.items.map((i) => i.messageId)).toEqual(['a1']);
    });
  });

  it('paginates every hit exactly once, resuming across a tied sort key', async () => {
    // m3 and m4 tie on createdAt and straddle the page boundary (limit 2),
    // so the messageId tiebreaker is exercised on search_after resume.
    const at = (n: number) => `2026-01-01T00:00:0${n}.000Z`;
    await seed(
      msg({ messageId: 'm1', content: 'same text', createdAt: at(1) }),
      msg({ messageId: 'm2', content: 'same text', createdAt: at(2) }),
      msg({ messageId: 'm3', content: 'same text', createdAt: at(3) }),
      msg({ messageId: 'm4', content: 'same text', createdAt: at(3) }),
      msg({ messageId: 'm5', content: 'same text', createdAt: at(5) }),
    );
    const pages: string[][] = [];
    let cursor: string | undefined;
    let last: string | null = 'start';
    do {
      const r = await index.search({ roomId: 'A', q: 'same text', limit: 2, cursor });
      pages.push(r.items.map((i) => i.messageId));
      last = r.nextCursor;
      cursor = r.nextCursor ?? undefined;
    } while (cursor);
    expect(pages).toEqual([['m5', 'm4'], ['m3', 'm2'], ['m1']]);
    expect(last).toBeNull();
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
