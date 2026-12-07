import { randomUUID } from 'crypto';
import { Logger } from '@nestjs/common';
import Redis from 'ioredis';
import { cleanRedis } from '../../test/redis-cleanup';
import { CACHE_REDIS_TIMEOUT_MS, MessagePage, MessagePageCache } from './message-page-cache';

function pageOf(content: string): MessagePage {
  return {
    items: [
      {
        id: randomUUID(),
        roomId: 'r',
        senderId: 's',
        content,
        createdAt: new Date('2026-01-01T00:00:00.000Z').toISOString(),
      },
    ] as unknown as MessagePage['items'],
    nextCursor: null,
  };
}

describe('MessagePageCache', () => {
  let redis: Redis;
  let cache: MessagePageCache;

  beforeAll(() => {
    redis = new Redis(process.env.REDIS_URL!);
    cache = new MessagePageCache(redis);
  });

  afterAll(async () => {
    await redis.quit();
  });

  beforeEach(async () => {
    await cleanRedis(redis);
  });

  it('misses on an empty cache', async () => {
    const result = await cache.lookup(randomUUID(), 20);
    expect(result).toHaveProperty('miss');
  });

  it('serves the stored page on the next lookup', async () => {
    const roomId = randomUUID();
    const page = pageOf('hello');
    const first = await cache.lookup(roomId, 20);
    if (!('miss' in first)) throw new Error('expected miss');
    await cache.store(first.miss, page);

    const second = await cache.lookup(roomId, 20);
    expect(second).toEqual({ hit: page });
  });

  it('keeps entries for different limits separate', async () => {
    const roomId = randomUUID();
    const first = await cache.lookup(roomId, 20);
    if (!('miss' in first)) throw new Error('expected miss');
    await cache.store(first.miss, pageOf('twenty'));

    expect(await cache.lookup(roomId, 10)).toHaveProperty('miss');
  });

  it('stores under the versioned key with a TTL of at most 60 seconds', async () => {
    const roomId = randomUUID();
    const first = await cache.lookup(roomId, 20);
    if (!('miss' in first)) throw new Error('expected miss');
    await cache.store(first.miss, pageOf('ttl'));

    const ttl = await redis.ttl(`chat:msgs:${roomId}:v0:first:20`);
    expect(ttl).toBeGreaterThan(0);
    expect(ttl).toBeLessThanOrEqual(60);
  });

  it('invalidate bumps the version key and gives it a TTL of at most one day', async () => {
    const roomId = randomUUID();
    await cache.invalidate(roomId);

    expect(await redis.get(`chat:msgs:ver:${roomId}`)).toBe('1');
    const ttl = await redis.ttl(`chat:msgs:ver:${roomId}`);
    expect(ttl).toBeGreaterThan(0);
    expect(ttl).toBeLessThanOrEqual(86_400);
  });

  it('never serves a page stored before an invalidation (stale-writer race)', async () => {
    const roomId = randomUUID();
    const reader = await cache.lookup(roomId, 20); // reader misses, goes to the DB...
    if (!('miss' in reader)) throw new Error('expected miss');

    await cache.invalidate(roomId); // ...a message is sent meanwhile...
    await cache.store(reader.miss, pageOf('stale')); // ...reader writes its old page back

    expect(await cache.lookup(roomId, 20)).toHaveProperty('miss');
  });

  it('invalidating one room does not affect another', async () => {
    const roomA = randomUUID();
    const roomB = randomUUID();
    const page = pageOf('b');
    const ticketB = await cache.lookup(roomB, 20);
    if (!('miss' in ticketB)) throw new Error('expected miss');
    await cache.store(ticketB.miss, page);

    await cache.invalidate(roomA);

    expect(await cache.lookup(roomB, 20)).toEqual({ hit: page });
  });

  describe('when Redis fails', () => {
    function failingRedis(): Redis {
      const reject = () => Promise.reject(new Error('redis down'));
      return { get: reject, incr: reject, set: reject, expire: reject } as unknown as Redis;
    }

    it('never throws; lookup returns a miss whose store is a no-op', async () => {
      const broken = new MessagePageCache(failingRedis());

      const result = await broken.lookup('room', 20);
      if (!('miss' in result)) throw new Error('expected miss');
      await expect(broken.store(result.miss, pageOf('x'))).resolves.toBeUndefined();
      await expect(broken.invalidate('room')).resolves.toBeUndefined();
    });
  });

  describe('single failing command (real Redis)', () => {
    let warn: jest.SpyInstance;
    beforeEach(() => {
      warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation();
    });
    afterEach(() => {
      jest.restoreAllMocks();
    });

    it('get failing: lookup returns a miss and store is a no-op', async () => {
      const roomId = randomUUID();
      jest.spyOn(redis, 'get').mockRejectedValue(new Error('boom'));
      const result = await cache.lookup(roomId, 20);
      if (!('miss' in result)) throw new Error('expected miss');
      await cache.store(result.miss, pageOf('x'));
      jest.restoreAllMocks();
      expect(await redis.keys(`chat:msgs:${roomId}:*`)).toEqual([]);
      expect(warn).toHaveBeenCalled();
    });

    it('set failing: store does not throw and the next lookup misses', async () => {
      const roomId = randomUUID();
      const first = await cache.lookup(roomId, 20);
      if (!('miss' in first)) throw new Error('expected miss');
      jest.spyOn(redis, 'set').mockRejectedValue(new Error('boom'));
      await expect(cache.store(first.miss, pageOf('x'))).resolves.toBeUndefined();
      jest.restoreAllMocks();
      expect(await cache.lookup(roomId, 20)).toHaveProperty('miss');
    });

    it('incr failing: invalidate does not throw and the version is unchanged', async () => {
      const roomId = randomUUID();
      jest.spyOn(redis, 'incr').mockRejectedValue(new Error('boom'));
      await expect(cache.invalidate(roomId)).resolves.toBeUndefined();
      jest.restoreAllMocks();
      expect(await redis.get(`chat:msgs:ver:${roomId}`)).toBeNull();
    });

    it('expire failing: invalidate does not throw and the version WAS bumped', async () => {
      const roomId = randomUUID();
      const reader = await cache.lookup(roomId, 20);
      if (!('miss' in reader)) throw new Error('expected miss');
      jest.spyOn(redis, 'expire').mockRejectedValue(new Error('boom'));
      await expect(cache.invalidate(roomId)).resolves.toBeUndefined();
      jest.restoreAllMocks();
      expect(await redis.get(`chat:msgs:ver:${roomId}`)).toBe('1');
      await cache.store(reader.miss, pageOf('stale'));
      expect(await cache.lookup(roomId, 20)).toHaveProperty('miss');
    });
  });

  describe('hung Redis', () => {
    beforeEach(() => {
      jest.spyOn(Logger.prototype, 'warn').mockImplementation();
    });
    afterEach(() => {
      jest.restoreAllMocks();
    });
    const never = () => new Promise<never>(() => undefined);

    it('exports a 250 ms timeout', () => {
      expect(CACHE_REDIS_TIMEOUT_MS).toBe(250);
    });

    it('lookup resolves to a miss quickly when get never resolves', async () => {
      const hung = new MessagePageCache({ get: never } as unknown as Redis);
      const started = Date.now();
      const result = await hung.lookup('room', 20);
      expect(Date.now() - started).toBeLessThan(1000);
      expect(result).toHaveProperty('miss');
    });

    it('invalidate resolves quickly when incr never resolves', async () => {
      const hung = new MessagePageCache({ incr: never, expire: never } as unknown as Redis);
      const started = Date.now();
      await expect(hung.invalidate('room')).resolves.toBeUndefined();
      expect(Date.now() - started).toBeLessThan(1000);
    });
  });
});
