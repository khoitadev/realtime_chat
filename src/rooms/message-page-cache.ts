import { Inject, Injectable, Logger } from '@nestjs/common';
import { Message } from '@prisma/client';
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';

export type MessagePage = { items: Message[]; nextCursor: string | null };

/** Opaque handle from a cache miss; carries the versioned key the page must be stored under. */
export type CacheTicket = { readonly key: string | null };

/** Upper bound on any single cache Redis call, so a dead or hung Redis never stalls requests. */
export const CACHE_REDIS_TIMEOUT_MS = 250;

const PAGE_TTL_SECONDS = 60;
const VERSION_TTL_SECONDS = 24 * 60 * 60;

/**
 * Cache-aside for the first page of a room's messages. Entries are keyed by a per-room version
 * that `invalidate` bumps, so a reader that loaded the page before a send can never overwrite
 * the cache with its stale page under the new version (a plain DEL would allow that race).
 * No method ever throws: cache trouble degrades to a DB read.
 */
@Injectable()
export class MessagePageCache {
  private readonly logger = new Logger(MessagePageCache.name);

  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  private async withTimeout<T>(call: Promise<T>): Promise<T> {
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(
        () => reject(new Error(`redis call timed out after ${CACHE_REDIS_TIMEOUT_MS}ms`)),
        CACHE_REDIS_TIMEOUT_MS,
      );
    });
    try {
      return await Promise.race([call, timeout]);
    } finally {
      clearTimeout(timer);
    }
  }

  private versionKey(roomId: string): string {
    return `chat:msgs:ver:${roomId}`;
  }

  async lookup(roomId: string, limit: number): Promise<{ hit: MessagePage } | { miss: CacheTicket }> {
    try {
      const version = (await this.withTimeout(this.redis.get(this.versionKey(roomId)))) ?? '0';
      const key = `chat:msgs:${roomId}:v${version}:first:${limit}`;
      const raw = await this.withTimeout(this.redis.get(key));
      if (raw !== null) {
        return { hit: JSON.parse(raw) as MessagePage };
      }
      return { miss: { key } };
    } catch (err) {
      this.logger.warn(`cache lookup failed for room ${roomId}: ${(err as Error).message}`);
      return { miss: { key: null } };
    }
  }

  async store(ticket: CacheTicket, page: MessagePage): Promise<void> {
    if (ticket.key === null) return;
    try {
      await this.withTimeout(
        this.redis.set(ticket.key, JSON.stringify(page), 'EX', PAGE_TTL_SECONDS),
      );
    } catch (err) {
      this.logger.warn(`cache store failed for ${ticket.key}: ${(err as Error).message}`);
    }
  }

  /**
   * If INCR fails (or times out) the page may be stale for up to the 60 s data-key TTL, which is
   * the upper bound of staleness; the failure is logged and deliberately not retried.
   */
  async invalidate(roomId: string): Promise<void> {
    const key = this.versionKey(roomId);
    try {
      await this.withTimeout(this.redis.incr(key));
      // Under TTL expiry alone a version key that restarts at 0 cannot resurrect an old page (data
      // keys live 60s). Redis evicting the version key (eviction policy) while data keys from the
      // last 60s are still alive could.
      await this.withTimeout(this.redis.expire(key, VERSION_TTL_SECONDS));
    } catch (err) {
      this.logger.warn(`cache invalidate failed for room ${roomId}: ${(err as Error).message}`);
    }
  }
}
