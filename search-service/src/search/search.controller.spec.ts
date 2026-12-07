import { Client } from '@elastic/elasticsearch';
import { INestApplication, Logger } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { AppModule } from '../app.module';
import { CONFIG, loadConfig } from '../config';
import { InternalChatClient } from '../chat/internal-chat.client';
import { acquireJwksServer, releaseJwksServer, signHs256WithPublicKey, signToken, unsignedToken } from '../../test/jwt';
import { ChatStub, startChatStub } from '../../test/chat-stub';
import { esClient, refresh, resetIndex } from '../../test/es';
import { MessageIndex } from './message-index';

const INDEX = process.env.ES_INDEX as string;

describe('GET /rooms/:roomId/search (real ES, JWKS server, chat stub)', () => {
  let app: INestApplication;
  let base: string;
  let stub: ChatStub;
  let es: Client;
  let index: MessageIndex;

  const USER = 'user-1';
  const auth = (sub = USER) => ({ authorization: `Bearer ${signToken(sub)}` });
  const get = (path: string, headers: Record<string, string> = auth()) => fetch(`${base}${path}`, { headers });
  const search = (qs: string, room = 'A') => get(`/rooms/${encodeURIComponent(room)}/search${qs}`);

  async function seed(n: number, roomId: string, content: string) {
    for (let i = 0; i < n; i++) {
      await index.indexMessage({
        messageId: `${roomId}-${content.replace(/\W/g, '')}-${String(i).padStart(3, '0')}`,
        roomId,
        senderId: 's',
        content,
        createdAt: new Date(Date.UTC(2026, 0, 1, 0, 0, i)).toISOString(),
      });
    }
  }

  beforeAll(async () => {
    await acquireJwksServer();
    stub = await startChatStub();
    es = esClient();
    await resetIndex(es, INDEX);
    const config = { ...loadConfig(), chatServiceUrl: stub.url };
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(CONFIG)
      .useValue(config)
      .overrideProvider(InternalChatClient)
      .useValue(new InternalChatClient(stub.url, config.internalSecret, 300))
      .compile();
    app = moduleRef.createNestApplication();
    await app.listen(0, '127.0.0.1');
    base = await app.getUrl();
    index = moduleRef.get(MessageIndex);
    await index.ensureIndex();
    await seed(3, 'A', 'hello world');
    await seed(2, 'B', 'hello foreign');
    await seed(60, 'A', 'paging target');
    await refresh(es, INDEX);
    stub.setMember('A', USER, true);
  });
  afterAll(async () => {
    await app.close();
    await es.close();
    await stub.close();
    await releaseJwksServer();
  });
  beforeEach(() => stub.setDown('ok'));
  afterEach(() => jest.restoreAllMocks());

  describe('authentication', () => {
    it('401 without a token', async () => {
      expect((await get('/rooms/A/search?q=hello', {})).status).toBe(401);
    });
    it('401 for an HS256 token signed with the public key', async () => {
      const res = await get('/rooms/A/search?q=hello', {
        authorization: `Bearer ${signHs256WithPublicKey(USER)}`,
      });
      expect(res.status).toBe(401);
    });
    it('401 for an alg:none token', async () => {
      const res = await get('/rooms/A/search?q=hello', { authorization: `Bearer ${unsignedToken(USER)}` });
      expect(res.status).toBe(401);
    });
  });

  describe('membership', () => {
    it('403 for a non-member and Elasticsearch is not queried', async () => {
      const spy = jest.spyOn(index, 'search');
      const res = await search('?q=hello', 'B');
      expect(res.status).toBe(403);
      expect(spy).not.toHaveBeenCalled();
    });

    it.each(['error500', 'hang'] as const)('503 when chat-service is down (%s)', async (mode) => {
      stub.setDown(mode);
      const spy = jest.spyOn(index, 'search');
      expect((await search('?q=hello')).status).toBe(503);
      expect(spy).not.toHaveBeenCalled();
    });

    it('503 and no search when chat-service answers a non-boolean isMember', async () => {
      stub.setRaw(200, '{"isMember":"true"}');
      const spy = jest.spyOn(index, 'search');
      expect((await search('?q=hello')).status).toBe(503);
      expect(spy).not.toHaveBeenCalled();
    });

    it('logs a warning with the reason when chat-service is unavailable', async () => {
      const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
      stub.setDown('error500');
      expect((await search('?q=hello')).status).toBe(503);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining('responded 500'));
    });

    it('does not let an encoded roomId reach another stub path', async () => {
      const res = await search('?q=hello', 'a/b');
      expect(res.status).toBe(403);
      expect(stub.lastPath()).toBe(`/internal/rooms/a%2Fb/members/${USER}`);
    });
  });

  describe('search', () => {
    it('200 with hits only from the requested room; chat-service saw the JWT sub', async () => {
      stub.setMember('A', 'someone-else', true);
      const res = await search('?q=hello', 'A');
      expect(res.status).toBe(200);
      const body = await res.json();
      expect(body.items).toHaveLength(3);
      for (const it of body.items) {
        expect(it.roomId).toBe('A');
        expect(Object.keys(it).sort()).toEqual(
          ['content', 'createdAt', 'highlight', 'messageId', 'roomId', 'senderId'],
        );
        expect(it.highlight.length).toBeGreaterThan(0);
      }
      expect(body.nextCursor).toBeNull();
      expect(stub.lastUserId()).toBe(USER);

      const other = await get('/rooms/A/search?q=hello', auth('someone-else'));
      expect(other.status).toBe(200);
      expect(stub.lastUserId()).toBe('someone-else');
    });

    it('trims q before searching', async () => {
      const spy = jest.spyOn(index, 'search');
      expect((await search('?q=%20%20hello%20%20')).status).toBe(200);
      expect(spy).toHaveBeenCalledWith(expect.objectContaining({ q: 'hello', limit: 20 }));
    });

    it.each([
      ['missing q', ''],
      ['empty q', '?q='],
      ['blank q', '?q=%20%20%20'],
      ['201-char q', `?q=${'a'.repeat(201)}`],
      ['limit 51', '?q=hello&limit=51'],
      ['limit 0', '?q=hello&limit=0'],
      ['limit non-integer', '?q=hello&limit=2.5'],
      ['limit text', '?q=hello&limit=abc'],
      ['garbage cursor', '?q=hello&cursor=garbage'],
    ])('400 for %s', async (_name, qs) => {
      expect((await search(qs)).status).toBe(400);
    });

    it('accepts a 200-char q and limit 50', async () => {
      expect((await search(`?q=${'a'.repeat(200)}&limit=50`)).status).toBe(200);
    });

    it.each(['*', '"x" OR roomId:B', '\\', '"', 'hello AND NOT foreign', 'roomId:B'])(
      'operator-looking q %p never returns foreign-room hits',
      async (q) => {
        const res = await search(`?q=${encodeURIComponent(q)}`);
        expect(res.status).toBe(200);
        const body = await res.json();
        for (const it of body.items) expect(it.roomId).toBe('A');
      },
    );

    it('pages through nextCursor returning every hit exactly once', async () => {
      const seen: string[] = [];
      let cursor: string | null = null;
      let pages = 0;
      do {
        const res = await search(`?q=paging&limit=25${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ''}`);
        expect(res.status).toBe(200);
        const body: { items: { messageId: string }[]; nextCursor: string | null } = await res.json();
        seen.push(...body.items.map((i) => i.messageId));
        cursor = body.nextCursor;
        pages++;
      } while (cursor);
      expect(pages).toBe(3);
      expect(seen).toHaveLength(60);
      expect(new Set(seen).size).toBe(60);
    });

    it('503, not 500, when Elasticsearch is unreachable', async () => {
      const dead = new Client({ node: 'http://127.0.0.1:1', maxRetries: 0 });
      jest
        .spyOn(index, 'search')
        .mockImplementation((input) => new MessageIndex(dead, INDEX).search(input));
      const res = await search('?q=hello');
      expect(res.status).toBe(503);
      await dead.close();
    });

    it('logs a warning when Elasticsearch is unavailable', async () => {
      const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
      const wrong = new MessageIndex(es, 'index_that_does_not_exist');
      jest.spyOn(index, 'search').mockImplementation((input) => wrong.search(input));
      expect((await search('?q=hello')).status).toBe(503);
      expect(warn).toHaveBeenCalledTimes(1);
    });

    it('logs an error and still answers 503 on an unexpected (non-ES) failure', async () => {
      const error = jest.spyOn(Logger.prototype, 'error').mockImplementation(() => undefined);
      jest.spyOn(index, 'search').mockRejectedValue(new TypeError('boom internal'));
      expect((await search('?q=hello')).status).toBe(503);
      expect(error).toHaveBeenCalledWith(expect.stringContaining('boom internal'));
    });

    it('503 when Elasticsearch answers with an error status', async () => {
      const wrong = new MessageIndex(es, 'index_that_does_not_exist');
      jest.spyOn(index, 'search').mockImplementation((input) => wrong.search(input));
      expect((await search('?q=hello')).status).toBe(503);
    });
  });
});
