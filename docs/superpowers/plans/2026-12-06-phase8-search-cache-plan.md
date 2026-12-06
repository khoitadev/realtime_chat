# Phase 8 — search-service (Elasticsearch) + cache-aside thật cho trang đầu message — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Tách `search-service` (Elasticsearch, consumer thứ ba trên `chat.events`) và sửa đúng bug "cache write-only" (Fix #6) bằng cache-aside thật cho trang đầu message trong `chat-service`.

**Architecture:** `chat-service` thêm field `content` đầy đủ vào event `message.created` (additive, version vẫn 1), xoá cache trang đầu Redis ngay sau khi ghi Postgres thành công, và tra cache trước khi query Postgres khi `getMessages` gọi không cursor. `search-service` là một project NestJS mới (scaffold giống `analytics-service`, không Prisma): một consumer RabbitMQ riêng (queue/retry/DLQ riêng, bind đúng 1 routing key `message.created`) index message vào Elasticsearch với `_id = messageId` (idempotent), và một REST endpoint `GET /rooms/:roomId/search` (JWT qua JWKS, giống chat-service) gọi ngược về endpoint nội bộ có sẵn của chat-service để kiểm tra quyền thành viên. `gateway` thêm 1 route mới, đăng ký trước route `rooms/*` hiện có.

**Tech Stack:** NestJS 10, TypeScript 5.6, `@elastic/elasticsearch` (search-service), `amqplib` (RabbitMQ), `ioredis` (chat-service cache), Jest + `ts-jest` (test thật, không mock), Docker Compose (Elasticsearch single-node, security tắt cho dev/test).

**Spec:** `docs/superpowers/specs/2026-12-06-phase8-search-cache-design.md`

## Global Constraints

- Test thật, không mock: Elasticsearch/RabbitMQ/Redis thật trong mọi test; HTTP stub thật (như `gateway/test/chat-stub.ts`) khi cần giả lập một service khác, không `jest.mock`.
- Mỗi project con (`search-service/`) tự chứa `package.json`/`tsconfig.json`/`jest.config.js`/`nest-cli.json` riêng, mirror đúng cấu trúc `analytics-service/`.
- `jest.config.js` của `search-service` dùng `maxWorkers: 1` (specs share một RabbitMQ vhost và một Elasticsearch index).
- Idempotency khi index vào Elasticsearch: luôn dùng `_id = messageId`, không có bảng/cơ chế dedupe riêng.
- Xoá cache trang đầu chỉ cho `limit=20` (giá trị client luôn dùng) — giới hạn đã biết, không mở rộng trong Phase 8.
- Lỗi Redis (đọc/viết/xoá cache) không bao giờ làm fail `getMessages`/`sendMessage` — luôn best-effort, log cảnh báo, rơi xuống hành vi an toàn.
- Lỗi Elasticsearch khi search → `503 ServiceUnavailableException` rõ ràng, có timeout (không treo request).
- Không thêm bảng/field quyền hạn duplicate trong Elasticsearch — mọi membership check đi qua `GET /internal/rooms/:roomId/members/:userId` có sẵn của chat-service.

---

## File Structure

```
src/messaging/events.ts                         [MODIFY] thêm field content vào MessageCreatedEvent
src/messaging/events.spec.ts                    [MODIFY] test content field
src/rooms/rooms.service.ts                      [MODIFY] cache-aside getMessages + invalidate trong sendMessage
src/rooms/rooms.service.spec.ts                 [MODIFY] test cache hit/miss/invalidate

search-service/package.json                     [CREATE]
search-service/tsconfig.json                    [CREATE]
search-service/tsconfig.build.json              [CREATE]
search-service/jest.config.js                   [CREATE]
search-service/nest-cli.json                    [CREATE]
search-service/test/jest.env.ts                 [CREATE]
search-service/test/broker.ts                   [CREATE]
search-service/test/chat-stub.ts                [CREATE]
search-service/test/jwt.ts                      [CREATE] (copy of gateway/test/jwt.ts)
search-service/test/harness.ts                  [CREATE]
search-service/src/config.ts                    [CREATE]
search-service/src/config.module.ts              [CREATE]
search-service/src/main.ts                      [CREATE]
search-service/src/app.module.ts                 [CREATE]
search-service/src/elasticsearch/elasticsearch.service.ts        [CREATE]
search-service/src/elasticsearch/elasticsearch.service.spec.ts   [CREATE]
search-service/src/elasticsearch/elasticsearch.module.ts         [CREATE]
search-service/src/broker/topology.ts            [CREATE]
search-service/src/broker/broker.service.ts      [CREATE]
search-service/src/events/event.schema.ts        [CREATE]
search-service/src/events/event.schema.spec.ts   [CREATE]
search-service/src/consumer/search.consumer.ts   [CREATE]
search-service/src/consumer/search.consumer.spec.ts [CREATE]
search-service/src/auth/jwks.service.ts          [CREATE] (copy of src/auth/jwks.service.ts)
search-service/src/auth/jwt.strategy.ts          [CREATE] (copy of src/auth/jwt.strategy.ts)
search-service/src/auth/jwt-auth.guard.ts        [CREATE] (copy of src/auth/jwt-auth.guard.ts)
search-service/src/auth/auth.module.ts           [CREATE] (copy of src/auth/auth.module.ts)
search-service/src/membership/membership.client.ts        [CREATE]
search-service/src/membership/membership.client.spec.ts   [CREATE]
search-service/src/search/search.controller.ts   [CREATE]
search-service/src/search/search.controller.spec.ts [CREATE]
search-service/src/backfill/backfill-messages.ts [CREATE]
search-service/src/backfill/backfill-messages.spec.ts [CREATE]
search-service/.gitignore                        [CREATE]

gateway/src/proxy/proxy.controller.ts            [MODIFY] route rooms/:roomId/search trước rooms/*
gateway/src/proxy/proxy.controller.spec.ts       [MODIFY] test route mới

docker-compose.yml                                [MODIFY] thêm elasticsearch-dev/elasticsearch-test
scripts/test-infra.sh                             [MODIFY] thêm search-service/.env.test
tsconfig.json                                     [MODIFY] exclude search-service
tsconfig.build.json                               [MODIFY] exclude search-service
scripts/smoke-phase8.sh                           [CREATE]
```

---

### Task 1: `message.created` — thêm field `content` (chat-service)

**Files:**
- Modify: `src/messaging/events.ts`
- Modify: `src/messaging/events.spec.ts`

**Interfaces:**
- Produces: `MessageCreatedEvent.data.content: string` — dùng ở Task 2 (sendMessage không đổi cách gọi `buildMessageCreatedEvent`, vẫn truyền `message: {..., content}`).

- [ ] **Step 1: Sửa test trước (RED)**

Thêm assertion `content` vào test đã có trong `src/messaging/events.spec.ts` (sau dòng `preview: 'hello',`):

```typescript
      data: {
        messageId: 'm1',
        roomId: 'r1',
        senderId: 's1',
        preview: 'hello',
        content: 'hello',
        recipientIds: ['u1', 'u2'],
        createdAt: '2026-12-01T10:00:00.123Z',
      },
```

Và thêm một test mới ngay sau test `'cuts the preview at 100 characters...'`:

```typescript
  it('carries the full content even past the 100-char preview cutoff', () => {
    const long = '😀'.repeat(150);
    const e = buildMessageCreatedEvent({
      message: { ...message, content: long },
      recipientIds: ['u1'],
      correlationId: 'c',
    });

    expect(Array.from(e.data.content)).toHaveLength(150);
    expect(e.data.content).toBe(long);
  });
```

- [ ] **Step 2: Run test to verify it fails**

Run: `npx jest src/messaging/events.spec.ts`
Expected: FAIL — `Property 'content' is missing` / `e.data.content` is `undefined`.

- [ ] **Step 3: Implement**

In `src/messaging/events.ts`, add `content: string;` to `MessageCreatedEvent['data']` right after `preview: string;`:

```typescript
  data: {
    messageId: string;
    roomId: string;
    senderId: string;
    preview: string;
    /** Full message content (unlike preview, never truncated) — consumed by search-service. */
    content: string;
    recipientIds: string[];
    createdAt: string;
  };
```

And in `buildMessageCreatedEvent`, add `content: message.content,` right after the `preview` line:

```typescript
    data: {
      messageId: message.id,
      roomId: message.roomId,
      senderId: message.senderId,
      preview: Array.from(message.content).slice(0, PREVIEW_CHARS).join(''),
      content: message.content,
      recipientIds,
      createdAt: message.createdAt.toISOString(),
    },
```

- [ ] **Step 4: Run test to verify it passes**

Run: `npx jest src/messaging/events.spec.ts`
Expected: PASS.

- [ ] **Step 5: Run the full chat-service + notification-service + analytics-service suites to confirm the additive field breaks nothing**

Run: `npx jest` (root), then `cd notification-service && npx jest`, then `cd analytics-service && npx jest`.
Expected: all PASS — both sibling services ignore the unknown `content` field in `data` (already verified at Phase 7, P7-R8).

- [ ] **Step 6: Commit**

```bash
git add src/messaging/events.ts src/messaging/events.spec.ts
git commit -m "feat(chat-service): add full content field to message.created event"
```

---

### Task 2: Cache-aside thật cho `getMessages` trang đầu + invalidate trong `sendMessage` (chat-service)

**Files:**
- Modify: `src/rooms/rooms.service.ts`
- Modify: `src/rooms/rooms.service.spec.ts`

**Interfaces:**
- Consumes: `REDIS` injection token (`src/redis/redis.constants.ts`), already injected into `RoomsService` as `this.redis: Redis` (ioredis).
- Produces: cache key pattern `messages:firstpage:{roomId}:{limit}` — no other task depends on this key format directly (search-service is independent of chat-service's cache).

- [ ] **Step 1: Write failing tests (RED)**

Add to `src/rooms/rooms.service.spec.ts`, inside a new `describe('getMessages cache-aside', ...)` block (place it after the existing `describe('getMessages', ...)` block — find it by searching the file for `describe('getMessages'`):

```typescript
  describe('getMessages cache-aside', () => {
    it('caches the first page and serves the second read from cache without hitting Postgres', async () => {
      const user = await createUser('cache1@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Cache room' });
      await roomsService.sendMessage(user.id, room.id, { content: 'first' });

      const first = await roomsService.getMessages(user.id, room.id);
      const cached = await injectedRedis.get(`messages:firstpage:${room.id}:20`);
      expect(cached).not.toBeNull();
      expect(JSON.parse(cached as string)).toEqual(first);

      const findManySpy = jest.spyOn(prisma.message, 'findMany');
      const second = await roomsService.getMessages(user.id, room.id);
      expect(second).toEqual(first);
      expect(findManySpy).not.toHaveBeenCalled();
      findManySpy.mockRestore();
    });

    it('does not use the cache when a cursor is given', async () => {
      const user = await createUser('cache2@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Cache room 2' });
      await roomsService.sendMessage(user.id, room.id, { content: 'm1' });
      await roomsService.getMessages(user.id, room.id); // populate the first-page cache

      const findManySpy = jest.spyOn(prisma.message, 'findMany');
      await roomsService.getMessages(user.id, room.id, '2026-01-01T00:00:00.000Z|00000000-0000-0000-0000-000000000000');
      expect(findManySpy).toHaveBeenCalled();
      findManySpy.mockRestore();
    });

    it('invalidates the first-page cache as soon as a new message is sent', async () => {
      const user = await createUser('cache3@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Cache room 3' });
      await roomsService.sendMessage(user.id, room.id, { content: 'one' });
      const before = await roomsService.getMessages(user.id, room.id); // populates cache
      expect(before.items).toHaveLength(1);

      await roomsService.sendMessage(user.id, room.id, { content: 'two' });

      expect(await injectedRedis.get(`messages:firstpage:${room.id}:20`)).toBeNull();
      const after = await roomsService.getMessages(user.id, room.id);
      expect(after.items).toHaveLength(2);
    });

    it('falls back to Postgres and still returns messages when the cache read fails', async () => {
      const user = await createUser('cache4@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Cache room 4' });
      await roomsService.sendMessage(user.id, room.id, { content: 'resilient' });

      const getSpy = jest.spyOn(injectedRedis, 'get').mockRejectedValueOnce(new Error('redis down'));
      const result = await roomsService.getMessages(user.id, room.id);
      expect(result.items).toHaveLength(1);
      getSpy.mockRestore();
    });

    it('does not fail sendMessage when the cache invalidation fails', async () => {
      const user = await createUser('cache5@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Cache room 5' });

      const delSpy = jest.spyOn(injectedRedis, 'del').mockRejectedValueOnce(new Error('redis down'));
      await expect(roomsService.sendMessage(user.id, room.id, { content: 'still works' })).resolves.toMatchObject({
        content: 'still works',
      });
      delSpy.mockRestore();
    });
  });
```

- [ ] **Step 2: Run test to verify it fails**

Run: `npx jest src/rooms/rooms.service.spec.ts -t "cache-aside"`
Expected: FAIL — first test fails because nothing writes the `messages:firstpage:*` key yet (`cached` is `null`).

- [ ] **Step 3: Implement**

Replace the body of `getMessages` in `src/rooms/rooms.service.ts` with the cache-aside version:

```typescript
  async getMessages(
    userId: string,
    roomId: string,
    cursor?: string,
    limit = 20,
  ): Promise<{ items: Message[]; nextCursor: string | null }> {
    await this.assertMember(userId, roomId);

    const cacheKey = cursor ? undefined : `messages:firstpage:${roomId}:${limit}`;
    if (cacheKey) {
      try {
        const cached = await this.redis.get(cacheKey);
        if (cached) {
          return JSON.parse(cached) as { items: Message[]; nextCursor: string | null };
        }
      } catch (err) {
        this.logger.warn(`cache read failed for ${cacheKey}: ${(err as Error).message}`);
      }
    }

    const where: {
      roomId: string;
      OR?: Array<{ createdAt: { lt: Date } } | { createdAt: Date; id: { lt: string } }>;
    } = { roomId };

    if (cursor) {
      const separatorIndex = cursor.lastIndexOf('|');
      const cursorCreatedAt = new Date(cursor.slice(0, separatorIndex));
      const cursorId = cursor.slice(separatorIndex + 1);
      where.OR = [
        { createdAt: { lt: cursorCreatedAt } },
        { createdAt: cursorCreatedAt, id: { lt: cursorId } },
      ];
    }

    const rows = await this.prisma.message.findMany({
      where,
      orderBy: [{ createdAt: 'desc' }, { id: 'desc' }],
      take: limit + 1,
    });

    const hasMore = rows.length > limit;
    const page = hasMore ? rows.slice(0, limit) : rows;
    const last = page[page.length - 1];
    const nextCursor = hasMore ? `${last.createdAt.toISOString()}|${last.id}` : null;
    const result = { items: page.reverse(), nextCursor };

    if (cacheKey) {
      try {
        await this.redis.set(cacheKey, JSON.stringify(result), 'EX', 30);
      } catch (err) {
        this.logger.warn(`cache write failed for ${cacheKey}: ${(err as Error).message}`);
      }
    }

    return result;
  }
```

Then add cache invalidation to `sendMessage`, right after the Postgres insert (before the existing `redis.publish` line):

```typescript
  async sendMessage(
    userId: string,
    roomId: string,
    dto: SendMessageDto,
    correlationId?: string,
  ): Promise<Message> {
    await this.assertMember(userId, roomId);
    const message = await this.prisma.message.create({
      data: { roomId, senderId: userId, content: dto.content },
    });
    await this.redis.del(`messages:firstpage:${roomId}:20`).catch((err: Error) => {
      this.logger.warn(`cache invalidate failed for room ${roomId}: ${err.message}`);
    });
    await this.redis.publish('chat:message:new', JSON.stringify({ roomId, message }));
    await this.announceMessageCreated(message, correlationId);
    return message;
  }
```

- [ ] **Step 4: Run test to verify it passes**

Run: `npx jest src/rooms/rooms.service.spec.ts`
Expected: PASS — all `getMessages`/`sendMessage`/cache-aside tests green.

- [ ] **Step 5: Run the full chat-service suite and typecheck**

Run: `npx jest && npx tsc --noEmit`
Expected: PASS, no type errors.

- [ ] **Step 6: Commit**

```bash
git add src/rooms/rooms.service.ts src/rooms/rooms.service.spec.ts
git commit -m "fix(chat-service): real cache-aside for the first message page (Fix #6)"
```

---

### Task 3: `search-service` project scaffold

**Files:**
- Create: `search-service/package.json`
- Create: `search-service/tsconfig.json`
- Create: `search-service/tsconfig.build.json`
- Create: `search-service/jest.config.js`
- Create: `search-service/nest-cli.json`
- Create: `search-service/.gitignore`
- Create: `search-service/test/jest.env.ts`
- Create: `search-service/src/config.ts`
- Create: `search-service/src/config.module.ts`
- Create: `search-service/src/main.ts`
- Modify: `tsconfig.json` (root)
- Modify: `tsconfig.build.json` (root)

**Interfaces:**
- Produces: `CONFIG` symbol + `SearchConfig` interface + `loadConfig(env?)` from `search-service/src/config.ts` — every later search-service task injects `@Inject(CONFIG) config: SearchConfig`.

- [ ] **Step 1: Create `search-service/package.json`**

```json
{
  "name": "realtime-chat-search-service",
  "version": "0.1.0",
  "private": true,
  "scripts": {
    "build": "nest build",
    "start": "node dist/main.js",
    "start:dev": "nest start --watch",
    "test": "jest",
    "typecheck": "tsc --noEmit"
  },
  "dependencies": {
    "@elastic/elasticsearch": "^8.15.0",
    "@nestjs/common": "^10.4.0",
    "@nestjs/core": "^10.4.0",
    "@nestjs/passport": "^10.0.3",
    "@nestjs/platform-express": "^10.4.0",
    "amqplib": "^0.10.9",
    "passport-jwt": "^4.0.1",
    "pg": "^8.13.0",
    "reflect-metadata": "^0.2.2",
    "rxjs": "^7.8.1"
  },
  "devDependencies": {
    "@nestjs/cli": "^10.4.5",
    "@nestjs/testing": "^10.4.0",
    "@types/amqplib": "^0.10.8",
    "@types/express": "^4.17.21",
    "@types/jest": "^29.5.13",
    "@types/node": "^20.16.0",
    "@types/passport-jwt": "^4.0.1",
    "@types/pg": "^8.11.10",
    "jest": "^29.7.0",
    "ts-jest": "^29.2.5",
    "ts-node": "^10.9.2",
    "typescript": "^5.6.2"
  }
}
```

- [ ] **Step 2: Create `search-service/tsconfig.json`**

```json
{
  "compilerOptions": {
    "module": "commonjs",
    "declaration": false,
    "removeComments": true,
    "emitDecoratorMetadata": true,
    "experimentalDecorators": true,
    "allowSyntheticDefaultImports": true,
    "target": "ES2021",
    "sourceMap": true,
    "outDir": "./dist",
    "baseUrl": "./",
    "incremental": true,
    "skipLibCheck": true,
    "strictNullChecks": true,
    "noImplicitAny": true,
    "strictBindCallApply": true,
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true
  },
  "exclude": ["node_modules", "dist"]
}
```

- [ ] **Step 3: Create `search-service/tsconfig.build.json`**

```json
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "**/*spec.ts", "test", "scripts"]
}
```

- [ ] **Step 4: Create `search-service/nest-cli.json`**

```json
{
  "$schema": "https://json.schemastore.org/nest-cli",
  "collection": "@nestjs/schematics",
  "sourceRoot": "src"
}
```

- [ ] **Step 5: Create `search-service/jest.config.js`**

```javascript
module.exports = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  rootDir: '.',
  roots: ['<rootDir>/src'],
  testRegex: '.*\\.spec\\.ts$',
  setupFiles: ['<rootDir>/test/jest.env.ts'],
  testTimeout: 20000,
  // Specs share one RabbitMQ vhost and one Elasticsearch index; run files serially.
  maxWorkers: 1,
};
```

- [ ] **Step 6: Create `search-service/.gitignore`**

```
node_modules/
dist/
.env
.env.test
```

- [ ] **Step 7: Create `search-service/test/jest.env.ts`**

```typescript
import { config } from 'dotenv';
import { resolve } from 'path';

config({ path: resolve(__dirname, '../.env.test') });

process.env.AMQP_URL ??= 'amqp://chat:chat@localhost:5672/chat_test';
process.env.INTERNAL_SECRET ??= 'test-internal-secret';
process.env.ES_URL ??= 'http://localhost:9201';
process.env.ES_INDEX ??= 'messages_test';
```

(`dotenv` is a transitive dependency already present via other services' `node_modules`; `search-service` additionally needs it listed — add `"dotenv": "^16.4.5"` and `"dotenv-cli": "^7.4.2"` to `search-service/package.json` devDependencies, same as `analytics-service`.)

- [ ] **Step 8: Create `search-service/src/config.ts`**

```typescript
export const CONFIG = Symbol('SEARCH_CONFIG');

export interface SearchConfig {
  amqpUrl: string;
  internalSecret: string;
  chatServiceUrl: string;
  esUrl: string;
  esIndex: string;
  /** Fixed TTL of the single retry queue (ms). */
  retryTtlMs: number;
  /** Unacked messages in flight. > 1 on purpose: indexing is order-independent. */
  prefetch: number;
  /** Processing attempts after which a failing message is parked in the DLQ. */
  maxAttempts: number;
  reconnectDelayMs: number;
}

function required(env: NodeJS.ProcessEnv, name: string): string {
  const value = env[name];
  if (!value) {
    throw new Error(`${name} is required`);
  }
  return value;
}

function positiveInt(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n <= 0) {
    throw new Error(`${name} must be a positive integer`);
  }
  return n;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): SearchConfig {
  return {
    amqpUrl: required(env, 'AMQP_URL'),
    internalSecret: required(env, 'INTERNAL_SECRET'),
    chatServiceUrl: env.CHAT_SERVICE_URL ?? 'http://localhost:3000',
    esUrl: env.ES_URL ?? 'http://localhost:9200',
    esIndex: env.ES_INDEX ?? 'messages',
    retryTtlMs: positiveInt(env, 'RETRY_TTL_MS', 10000),
    prefetch: positiveInt(env, 'PREFETCH', 10),
    maxAttempts: positiveInt(env, 'MAX_ATTEMPTS', 3),
    reconnectDelayMs: positiveInt(env, 'RECONNECT_DELAY_MS', 1000),
  };
}
```

- [ ] **Step 9: Create `search-service/src/config.module.ts`**

```typescript
import { Global, Module } from '@nestjs/common';
import { CONFIG, loadConfig } from './config';

@Global()
@Module({
  providers: [{ provide: CONFIG, useFactory: () => loadConfig() }],
  exports: [CONFIG],
})
export class ConfigModule {}
```

- [ ] **Step 10: Create `search-service/src/main.ts`**

```typescript
import 'reflect-metadata';
import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  app.enableShutdownHooks();
  const port = Number(process.env.PORT ?? 3040);
  await app.listen(port);
  new Logger('Bootstrap').log(`search-service listening on ${port}`);
}

bootstrap().catch((err) => {
  new Logger('Bootstrap').error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
```

(`AppModule` is created in Task 7 once the other pieces exist — `main.ts` will not compile until then; that is expected mid-plan.)

- [ ] **Step 11: Exclude `search-service` from root TypeScript configs**

In `tsconfig.json` (root), change:
```json
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service", "analytics-service"]
```
to:
```json
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service", "analytics-service", "search-service"]
```

In `tsconfig.build.json` (root), change:
```json
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service", "analytics-service", "**/*spec.ts", "test"]
```
to:
```json
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service", "analytics-service", "search-service", "**/*spec.ts", "test"]
```

- [ ] **Step 12: Install dependencies**

Run: `cd search-service && npm install`
Expected: installs cleanly, creates `search-service/node_modules` and `package-lock.json`.

- [ ] **Step 13: Commit**

```bash
git add search-service/package.json search-service/package-lock.json search-service/tsconfig.json search-service/tsconfig.build.json search-service/jest.config.js search-service/nest-cli.json search-service/.gitignore search-service/test/jest.env.ts search-service/src/config.ts search-service/src/config.module.ts search-service/src/main.ts tsconfig.json tsconfig.build.json
git commit -m "chore(search-service): scaffold project (config, jest, tsconfig)"
```

---

### Task 4: Elasticsearch module/service

**Files:**
- Create: `search-service/src/elasticsearch/elasticsearch.service.ts`
- Create: `search-service/src/elasticsearch/elasticsearch.service.spec.ts`
- Create: `search-service/src/elasticsearch/elasticsearch.module.ts`

**Interfaces:**
- Consumes: `CONFIG`/`SearchConfig` from Task 3 (`esUrl`, `esIndex`).
- Produces: `ElasticsearchService` with `ensureIndex()`, `indexMessage(messageId, doc)`, `search(roomId, query, limit)`, and `IndexedMessage`/`SearchHit` types — consumed by Task 5 (consumer) and Task 6 (controller).

**Note:** these tests need a real Elasticsearch reachable at `ES_URL` (default `http://localhost:9201` from `jest.env.ts`). Task 10 adds the Docker service; until then, run a temporary one: `docker run -d --rm -p 9201:9200 -e discovery.type=single-node -e xpack.security.enabled=false docker.elastic.co/elasticsearch/elasticsearch:8.15.0` before running this task's tests.

- [ ] **Step 1: Write failing test (RED)**

Create `search-service/src/elasticsearch/elasticsearch.service.spec.ts`:

```typescript
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { CONFIG, loadConfig } from '../config';
import { ElasticsearchService } from './elasticsearch.service';

describe('ElasticsearchService', () => {
  let service: ElasticsearchService;
  const index = `messages_test_${randomUUID().slice(0, 8)}`;

  beforeAll(async () => {
    const config = { ...loadConfig(), esIndex: index };
    const moduleRef = await Test.createTestingModule({
      providers: [{ provide: CONFIG, useValue: config }, ElasticsearchService],
    }).compile();
    service = moduleRef.get(ElasticsearchService);
    await service.ensureIndex();
  });

  afterAll(async () => {
    await service.client.indices.delete({ index }).catch(() => undefined);
  });

  it('ensureIndex is idempotent (safe to call twice)', async () => {
    await expect(service.ensureIndex()).resolves.toBeUndefined();
  });

  it('indexes a message and finds it by content within the given room', async () => {
    const roomId = randomUUID();
    const messageId = randomUUID();
    await service.indexMessage(messageId, {
      roomId,
      senderId: 'sender-1',
      content: 'the quick brown fox jumps',
      createdAt: '2026-12-01T10:00:00.000Z',
    });
    await service.client.indices.refresh({ index });

    const hits = await service.search(roomId, 'quick fox', 20);
    expect(hits).toHaveLength(1);
    expect(hits[0]).toEqual({
      messageId,
      roomId,
      senderId: 'sender-1',
      content: 'the quick brown fox jumps',
      createdAt: '2026-12-01T10:00:00.000Z',
    });
  });

  it('does not return hits from a different room', async () => {
    const otherRoomId = randomUUID();
    const hits = await service.search(otherRoomId, 'quick', 20);
    expect(hits).toHaveLength(0);
  });

  it('re-indexing the same messageId overwrites instead of duplicating (idempotency)', async () => {
    const roomId = randomUUID();
    const messageId = randomUUID();
    const doc = { roomId, senderId: 's1', content: 'version one', createdAt: '2026-12-01T10:00:00.000Z' };
    await service.indexMessage(messageId, doc);
    await service.indexMessage(messageId, { ...doc, content: 'version two' });
    await service.client.indices.refresh({ index });

    const hits = await service.search(roomId, 'version', 20);
    expect(hits).toHaveLength(1);
    expect(hits[0].content).toBe('version two');
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd search-service && npx jest src/elasticsearch/elasticsearch.service.spec.ts`
Expected: FAIL — `Cannot find module './elasticsearch.service'`.

- [ ] **Step 3: Implement `search-service/src/elasticsearch/elasticsearch.service.ts`**

```typescript
import { Client } from '@elastic/elasticsearch';
import { Inject, Injectable, OnModuleInit } from '@nestjs/common';
import { CONFIG, SearchConfig } from '../config';

export interface IndexedMessage {
  roomId: string;
  senderId: string;
  content: string;
  createdAt: string;
}

export interface SearchHit extends IndexedMessage {
  messageId: string;
}

@Injectable()
export class ElasticsearchService implements OnModuleInit {
  readonly client: Client;

  constructor(@Inject(CONFIG) private readonly config: SearchConfig) {
    this.client = new Client({ node: config.esUrl });
  }

  async onModuleInit(): Promise<void> {
    await this.ensureIndex();
  }

  /** Idempotent: safe to call on every boot. */
  async ensureIndex(): Promise<void> {
    const exists = await this.client.indices.exists({ index: this.config.esIndex });
    if (!exists) {
      await this.client.indices.create({
        index: this.config.esIndex,
        mappings: {
          properties: {
            roomId: { type: 'keyword' },
            senderId: { type: 'keyword' },
            content: { type: 'text' },
            createdAt: { type: 'date' },
          },
        },
      });
    }
  }

  /** `_id = messageId`: re-indexing the same message overwrites, never duplicates. */
  async indexMessage(messageId: string, doc: IndexedMessage): Promise<void> {
    await this.client.index({ index: this.config.esIndex, id: messageId, document: doc });
  }

  async search(roomId: string, query: string, limit: number): Promise<SearchHit[]> {
    const result = await this.client.search<IndexedMessage>({
      index: this.config.esIndex,
      size: limit,
      query: {
        bool: {
          filter: [{ term: { roomId } }],
          must: [{ match: { content: query } }],
        },
      },
      sort: [{ createdAt: 'desc' }],
    });
    return result.hits.hits.map((hit) => ({ messageId: hit._id as string, ...(hit._source as IndexedMessage) }));
  }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd search-service && npx jest src/elasticsearch/elasticsearch.service.spec.ts`
Expected: PASS. (The "different room" test relies on `refresh` already having happened in the previous test — Jest files run `maxWorkers: 1` and tests within a file run in declared order, so this is safe.)

- [ ] **Step 5: Create `search-service/src/elasticsearch/elasticsearch.module.ts`**

```typescript
import { Global, Module } from '@nestjs/common';
import { ElasticsearchService } from './elasticsearch.service';

@Global()
@Module({
  providers: [ElasticsearchService],
  exports: [ElasticsearchService],
})
export class ElasticsearchModule {}
```

- [ ] **Step 6: Commit**

```bash
git add search-service/src/elasticsearch
git commit -m "feat(search-service): add Elasticsearch service (idempotent index + room-scoped search)"
```

---

### Task 5: RabbitMQ topology + broker + consumer (search-service)

**Files:**
- Create: `search-service/src/broker/topology.ts`
- Create: `search-service/src/broker/broker.service.ts`
- Create: `search-service/src/events/event.schema.ts`
- Create: `search-service/src/events/event.schema.spec.ts`
- Create: `search-service/src/consumer/search.consumer.ts`
- Create: `search-service/src/consumer/search.consumer.spec.ts`
- Create: `search-service/test/broker.ts`

**Interfaces:**
- Consumes: `CONFIG`/`SearchConfig` (Task 3), `ElasticsearchService.indexMessage` (Task 4).
- Produces: `BrokerService` (same public shape as `analytics-service`'s: `onReady`, `isReady`, `restart`), `SearchConsumer`, `parseEvent`/`MessageCreatedEvent` — consumed by Task 7 (`AppModule`) and the harness in Task 6.

- [ ] **Step 1: Create `search-service/test/broker.ts`**

```typescript
import * as amqp from 'amqplib';

export const QUEUES = ['search.work', 'search.retry', 'search.dlq'];

export async function withChannel<T>(url: string, fn: (ch: amqp.ConfirmChannel) => Promise<T>): Promise<T> {
  const connection = await amqp.connect(url);
  try {
    return await fn(await connection.createConfirmChannel());
  } finally {
    await connection.close().catch(() => undefined);
  }
}

/** Deletes this service's queues so topology is re-created from scratch. */
export async function resetBroker(url: string): Promise<void> {
  for (const q of QUEUES) {
    await withChannel(url, (ch) => ch.deleteQueue(q).catch(() => undefined));
  }
}
```

- [ ] **Step 2: Create `search-service/src/broker/topology.ts`**

```typescript
import { Channel } from 'amqplib';

export const EXCHANGE = 'chat.events';
// Only message.created: search indexes content, it never needs read-receipt events.
export const ROUTING_KEYS = ['message.created'] as const;
export const WORK_QUEUE = 'search.work';
export const RETRY_QUEUE = 'search.retry';
export const DLQ = 'search.dlq';

/**
 * Idempotent topology declaration. The retry queue has a fixed TTL and dead-letters through the
 * DEFAULT exchange straight back into the work queue, so other consumers bound to chat.events
 * (notification-service, analytics-service) never receive a retried duplicate.
 */
export async function assertTopology(ch: Channel, retryTtlMs: number): Promise<void> {
  await ch.assertExchange(EXCHANGE, 'topic', { durable: true });
  await ch.assertQueue(WORK_QUEUE, { durable: true });
  for (const key of ROUTING_KEYS) {
    await ch.bindQueue(WORK_QUEUE, EXCHANGE, key);
  }
  await ch.assertQueue(DLQ, { durable: true });
  await ch.assertQueue(RETRY_QUEUE, {
    durable: true,
    arguments: {
      'x-message-ttl': retryTtlMs,
      'x-dead-letter-exchange': '',
      'x-dead-letter-routing-key': WORK_QUEUE,
    },
  });
}
```

- [ ] **Step 3: Create `search-service/src/broker/broker.service.ts`** (identical shape to `analytics-service`'s, importing `SearchConfig`)

```typescript
import { Inject, Injectable, Logger, OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { CONFIG, SearchConfig } from '../config';
import { assertTopology } from './topology';

export type ReadyHandler = (channel: amqp.ConfirmChannel) => Promise<void>;

@Injectable()
export class BrokerService implements OnModuleInit, OnApplicationShutdown {
  private readonly logger = new Logger(BrokerService.name);
  private connection?: amqp.ChannelModel;
  private channel?: amqp.ConfirmChannel;
  private readonly handlers: ReadyHandler[] = [];
  private closing = false;
  private reconnectTimer?: NodeJS.Timeout;

  constructor(@Inject(CONFIG) private readonly config: SearchConfig) {}

  onReady(handler: ReadyHandler): void {
    this.handlers.push(handler);
    if (this.channel) {
      const channel = this.channel;
      handler(channel).catch((err) => this.logger.error(`ready handler failed: ${err.message}`));
    }
  }

  isReady(): boolean {
    return this.channel !== undefined;
  }

  async onModuleInit(): Promise<void> {
    await this.connect();
  }

  async restart(): Promise<void> {
    await this.connection?.close().catch(() => undefined);
  }

  async onApplicationShutdown(): Promise<void> {
    this.closing = true;
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    const { channel, connection } = this;
    this.channel = undefined;
    this.connection = undefined;
    await channel?.close().catch(() => undefined);
    await connection?.close().catch(() => undefined);
  }

  private async connect(): Promise<void> {
    if (this.closing) return;
    let connection: amqp.ChannelModel | undefined;
    try {
      connection = await amqp.connect(this.config.amqpUrl);
      const conn = connection;
      conn.on('error', (err: Error) => this.logger.warn(`AMQP connection error: ${err.message}`));
      conn.on('close', () => this.onClosed(conn));

      const channel = await conn.createConfirmChannel();
      channel.on('error', (err: Error) => this.logger.warn(`AMQP channel error: ${err.message}`));
      channel.on('close', () => {
        conn.close().catch(() => undefined);
      });

      await assertTopology(channel, this.config.retryTtlMs);
      this.connection = conn;
      this.channel = channel;
      for (const handler of this.handlers) {
        await handler(channel);
      }
      this.logger.log('AMQP ready');
    } catch (err) {
      this.logger.warn(`AMQP connect failed: ${(err as Error).message}`);
      if (connection) await connection.close().catch(() => undefined);
      this.channel = undefined;
      this.connection = undefined;
      this.scheduleReconnect();
    }
  }

  private onClosed(connection: amqp.ChannelModel): void {
    if (this.connection === connection) {
      this.connection = undefined;
      this.channel = undefined;
    }
    if (!this.closing) {
      this.logger.warn('AMQP connection closed; reconnecting');
      this.scheduleReconnect();
    }
  }

  private scheduleReconnect(): void {
    if (this.closing || this.reconnectTimer) return;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined;
      void this.connect();
    }, this.config.reconnectDelayMs);
  }
}
```

- [ ] **Step 4: Write failing test for `event.schema.ts` (RED)**

Create `search-service/src/events/event.schema.spec.ts`:

```typescript
import { parseEvent } from './event.schema';

function buf(obj: unknown): Buffer {
  return Buffer.from(JSON.stringify(obj));
}

const valid = {
  eventId: 'e1',
  type: 'message.created',
  version: 1,
  occurredAt: '2026-12-01T10:00:00.000Z',
  correlationId: 'corr-1',
  data: {
    messageId: 'm1',
    roomId: 'r1',
    senderId: 's1',
    content: 'hello world',
    createdAt: '2026-12-01T10:00:00.000Z',
  },
};

describe('parseEvent', () => {
  it('accepts a valid message.created event', () => {
    const result = parseEvent(buf(valid));
    expect(result).toEqual({ ok: true, event: valid });
  });

  it('rejects invalid JSON', () => {
    expect(parseEvent(Buffer.from('{not json'))).toEqual({ ok: false, reason: 'invalid-json' });
  });

  it('rejects an unknown type', () => {
    expect(parseEvent(buf({ ...valid, type: 'message.read' }))).toEqual({
      ok: false,
      reason: 'invalid-schema',
    });
  });

  it('rejects an unsupported version', () => {
    expect(parseEvent(buf({ ...valid, version: 2 }))).toEqual({
      ok: false,
      reason: 'unsupported-version',
    });
  });

  it('rejects a missing content field', () => {
    const { content: _content, ...dataWithoutContent } = valid.data;
    expect(parseEvent(buf({ ...valid, data: dataWithoutContent }))).toEqual({
      ok: false,
      reason: 'invalid-schema',
    });
  });
});
```

- [ ] **Step 5: Run test to verify it fails**

Run: `cd search-service && npx jest src/events/event.schema.spec.ts`
Expected: FAIL — `Cannot find module './event.schema'`.

- [ ] **Step 6: Implement `search-service/src/events/event.schema.ts`**

```typescript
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
    content: string;
    createdAt: string;
  };
}

export type ParseResult =
  | { ok: true; event: MessageCreatedEvent }
  | { ok: false; reason: 'invalid-json' | 'invalid-schema' | 'unsupported-version' };

const isNonEmptyString = (v: unknown): v is string => typeof v === 'string' && v.length > 0;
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
    isNonEmptyString(data.content) &&
    isIsoDate(data.createdAt);

  return dataOk ? { ok: true, event: raw as MessageCreatedEvent } : { ok: false, reason: 'invalid-schema' };
}
```

- [ ] **Step 7: Run test to verify it passes**

Run: `cd search-service && npx jest src/events/event.schema.spec.ts`
Expected: PASS.

- [ ] **Step 8: Write failing test for `search.consumer.ts` (RED)**

Create `search-service/src/consumer/search.consumer.spec.ts`:

```typescript
import { randomUUID } from 'crypto';
import * as amqp from 'amqplib';
import { Test } from '@nestjs/testing';
import { CONFIG, loadConfig, SearchConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { DLQ, RETRY_QUEUE, WORK_QUEUE } from '../broker/topology';
import { ElasticsearchService } from '../elasticsearch/elasticsearch.service';
import { SearchConsumer } from './search.consumer';
import { resetBroker, withChannel } from '../../test/broker';

const AMQP_URL = process.env.AMQP_URL!;

function createdEvent(o: { messageId?: string; roomId?: string; content?: string } = {}) {
  return {
    eventId: randomUUID(),
    type: 'message.created',
    version: 1,
    occurredAt: '2026-12-01T10:00:00.000Z',
    correlationId: 'corr-test',
    data: {
      messageId: o.messageId ?? randomUUID(),
      roomId: o.roomId ?? 'room-1',
      senderId: 'sender-1',
      content: o.content ?? 'hello world',
      createdAt: '2026-12-01T10:00:00.000Z',
    },
  };
}

async function waitFor(fn: () => boolean | Promise<boolean>, timeoutMs = 8000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

async function publish(routingKey: string, content: Buffer): Promise<void> {
  await withChannel(AMQP_URL, async (ch) => {
    await ch.assertExchange('chat.events', 'topic', { durable: true });
    ch.publish('chat.events', routingKey, content, { persistent: true, contentType: 'application/json' });
    await ch.waitForConfirms();
  });
}

const queueCount = (name: string) =>
  withChannel(AMQP_URL, async (ch) => (await ch.checkQueue(name)).messageCount);

describe('SearchConsumer', () => {
  let es: ElasticsearchService;
  let broker: BrokerService;
  const index = `messages_test_consumer_${randomUUID().slice(0, 8)}`;

  beforeAll(async () => {
    await resetBroker(AMQP_URL);
    const config: SearchConfig = { ...loadConfig(), esIndex: index, retryTtlMs: 200, reconnectDelayMs: 200 };
    const moduleRef = await Test.createTestingModule({
      providers: [
        { provide: CONFIG, useValue: config },
        BrokerService,
        ElasticsearchService,
        SearchConsumer,
      ],
    }).compile();
    await moduleRef.init();
    es = moduleRef.get(ElasticsearchService);
    broker = moduleRef.get(BrokerService);
    await es.ensureIndex();
    await waitFor(() => broker.isReady());
  });

  afterAll(async () => {
    await es.client.indices.delete({ index }).catch(() => undefined);
    await resetBroker(AMQP_URL);
  });

  it('indexes a message.created event published on chat.events', async () => {
    const roomId = randomUUID();
    const messageId = randomUUID();
    await publish('message.created', Buffer.from(JSON.stringify(createdEvent({ roomId, messageId, content: 'searchable text' }))));

    await waitFor(async () => {
      await es.client.indices.refresh({ index });
      const hits = await es.search(roomId, 'searchable', 20);
      return hits.length === 1 && hits[0].messageId === messageId;
    });
  });

  it('re-delivering the same event does not create a duplicate document', async () => {
    const roomId = randomUUID();
    const messageId = randomUUID();
    const event = createdEvent({ roomId, messageId, content: 'duplicate check' });
    await publish('message.created', Buffer.from(JSON.stringify(event)));
    await publish('message.created', Buffer.from(JSON.stringify(event)));

    await waitFor(async () => {
      await es.client.indices.refresh({ index });
      const hits = await es.search(roomId, 'duplicate', 20);
      return hits.length === 1;
    });
  });

  it('routes an unparseable message straight to the DLQ', async () => {
    await publish('message.created', Buffer.from('{not json'));
    await waitFor(async () => (await queueCount(DLQ)) >= 1);
  });

  it('retries a transient Elasticsearch failure then succeeds once the index is reachable', async () => {
    const roomId = randomUUID();
    const messageId = randomUUID();
    const badIndexSpy = jest.spyOn(es, 'indexMessage').mockRejectedValueOnce(new Error('ES temporarily down'));

    await publish('message.created', Buffer.from(JSON.stringify(createdEvent({ roomId, messageId, content: 'retry me' }))));

    await waitFor(async () => (await queueCount(RETRY_QUEUE)) >= 1 || (await queueCount(WORK_QUEUE)) === 0);
    badIndexSpy.mockRestore();

    await waitFor(async () => {
      await es.client.indices.refresh({ index });
      const hits = await es.search(roomId, 'retry', 20);
      return hits.length === 1;
    }, 12000);
  });
});
```

- [ ] **Step 9: Run test to verify it fails**

Run: `cd search-service && npx jest src/consumer/search.consumer.spec.ts`
Expected: FAIL — `Cannot find module './search.consumer'`.

- [ ] **Step 10: Implement `search-service/src/consumer/search.consumer.ts`**

```typescript
import { BeforeApplicationShutdown, Inject, Injectable, Logger, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { CONFIG, SearchConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { DLQ, RETRY_QUEUE, WORK_QUEUE } from '../broker/topology';
import { MessageCreatedEvent, parseEvent } from '../events/event.schema';
import { ElasticsearchService } from '../elasticsearch/elasticsearch.service';

@Injectable()
export class SearchConsumer implements OnModuleInit, BeforeApplicationShutdown {
  private readonly logger = new Logger(SearchConsumer.name);
  private current?: { channel: amqp.ConfirmChannel; tag: string };
  private readonly inflight = new Set<Promise<void>>();

  constructor(
    private readonly broker: BrokerService,
    private readonly es: ElasticsearchService,
    @Inject(CONFIG) private readonly config: SearchConfig,
  ) {}

  onModuleInit(): void {
    this.broker.onReady((channel) => this.start(channel));
  }

  async beforeApplicationShutdown(): Promise<void> {
    if (this.current) {
      await this.current.channel.cancel(this.current.tag).catch(() => undefined);
      this.current = undefined;
    }
    await Promise.allSettled([...this.inflight]);
  }

  private async start(channel: amqp.ConfirmChannel): Promise<void> {
    await channel.prefetch(this.config.prefetch);
    const { consumerTag } = await channel.consume(WORK_QUEUE, (msg) => {
      if (!msg) {
        this.logger.warn('consumer cancelled by the broker; restarting the connection');
        void this.broker.restart();
        return;
      }
      const task = this.handle(channel, msg).finally(() => this.inflight.delete(task));
      this.inflight.add(task);
    });
    this.current = { channel, tag: consumerTag };
  }

  private async handle(channel: amqp.ConfirmChannel, msg: amqp.ConsumeMessage): Promise<void> {
    try {
      const parsed = parseEvent(msg.content);
      if (!parsed.ok) {
        this.logger.warn(`dropping unprocessable event to DLQ: ${parsed.reason}`);
        await this.publishConfirmed(channel, DLQ, msg, { 'x-reason': parsed.reason });
        channel.ack(msg);
        return;
      }

      try {
        await this.apply(parsed.event);
      } catch (err) {
        await this.retryOrPark(channel, msg, parsed.event, err as Error);
      }
      channel.ack(msg);
    } catch (err) {
      this.logger.error(`could not settle message, requeueing: ${(err as Error).message}`);
      await new Promise((r) => setTimeout(r, this.config.reconnectDelayMs));
      try {
        channel.nack(msg, false, true);
      } catch {
        /* channel already gone: the broker redelivers on its own */
      }
    }
  }

  private async apply(event: MessageCreatedEvent): Promise<void> {
    await this.es.indexMessage(event.data.messageId, {
      roomId: event.data.roomId,
      senderId: event.data.senderId,
      content: event.data.content,
      createdAt: event.data.createdAt,
    });
    this.logger.log(`[${event.correlationId}] indexed ${event.eventId}`);
  }

  private async retryOrPark(
    channel: amqp.ConfirmChannel,
    msg: amqp.ConsumeMessage,
    event: MessageCreatedEvent,
    err: Error,
  ): Promise<void> {
    const attempt = Number(msg.properties.headers?.['x-attempt'] ?? 0);
    if (attempt + 1 < this.config.maxAttempts) {
      this.logger.warn(`[${event.correlationId}] ${event.eventId} failed (${err.message}); retry ${attempt + 1}`);
      await this.publishConfirmed(channel, RETRY_QUEUE, msg, { 'x-attempt': attempt + 1 });
    } else {
      this.logger.error(`[${event.correlationId}] parking ${event.eventId} in the DLQ: ${err.message}`);
      await this.publishConfirmed(channel, DLQ, msg, { 'x-reason': 'retries-exhausted' });
    }
  }

  private publishConfirmed(
    channel: amqp.ConfirmChannel,
    queue: string,
    msg: amqp.ConsumeMessage,
    extraHeaders: Record<string, unknown>,
  ): Promise<void> {
    const { 'x-death': _death, ...headers } = (msg.properties.headers ?? {}) as Record<string, unknown>;
    return new Promise<void>((resolve, reject) => {
      channel.sendToQueue(
        queue,
        msg.content,
        { persistent: true, contentType: 'application/json', headers: { ...headers, ...extraHeaders } },
        (err) => (err ? reject(err) : resolve()),
      );
    });
  }
}
```

- [ ] **Step 11: Run test to verify it passes**

Run: `cd search-service && npx jest src/consumer/search.consumer.spec.ts`
Expected: PASS.

- [ ] **Step 12: Commit**

```bash
git add search-service/src/broker search-service/src/events search-service/src/consumer search-service/test/broker.ts
git commit -m "feat(search-service): RabbitMQ consumer indexing message.created into Elasticsearch"
```

---

### Task 6: JWT auth (copied) + membership client + search controller

**Files:**
- Create: `search-service/src/auth/jwks.service.ts` (copy of `src/auth/jwks.service.ts`, unchanged)
- Create: `search-service/src/auth/jwt.strategy.ts` (copy of `src/auth/jwt.strategy.ts`, unchanged)
- Create: `search-service/src/auth/jwt-auth.guard.ts` (copy of `src/auth/jwt-auth.guard.ts`, unchanged)
- Create: `search-service/src/auth/auth.module.ts` (copy of `src/auth/auth.module.ts`, unchanged)
- Create: `search-service/src/membership/membership.client.ts`
- Create: `search-service/src/membership/membership.client.spec.ts`
- Create: `search-service/src/search/search.controller.ts`
- Create: `search-service/src/search/search.controller.spec.ts`
- Create: `search-service/test/chat-stub.ts`
- Create: `search-service/test/jwt.ts` (copy of `gateway/test/jwt.ts`, unchanged)

**Interfaces:**
- Consumes: `CONFIG`/`SearchConfig` (Task 3), `ElasticsearchService.search` (Task 4).
- Produces: `SearchController` (`GET /rooms/:roomId/search`), `MembershipClient.checkMembership` — consumed by Task 7 (`AppModule`).

- [ ] **Step 1: Copy the 4 auth files verbatim**

Copy `src/auth/jwks.service.ts` → `search-service/src/auth/jwks.service.ts` (byte-identical — same `JWKS_OPTIONS`/`JwksOptions`/`JwksService`).
Copy `src/auth/jwt.strategy.ts` → `search-service/src/auth/jwt.strategy.ts` (byte-identical).
Copy `src/auth/jwt-auth.guard.ts` → `search-service/src/auth/jwt-auth.guard.ts` (byte-identical).
Copy `src/auth/auth.module.ts` → `search-service/src/auth/auth.module.ts` (byte-identical — reads `AUTH_JWKS_URL`/`JWT_ISSUER`/`JWT_AUDIENCE` from `process.env` directly, same defaults as chat-service).

- [ ] **Step 2: Copy the JWKS test harness**

Copy `gateway/test/jwt.ts` → `search-service/test/jwt.ts` (byte-identical — `generateTestKey`/`signToken`/`startJwksServer`/`acquireJwksServer`/`releaseJwksServer`).

- [ ] **Step 3: Create `search-service/test/chat-stub.ts`** (trimmed: only the membership endpoint `search-service` actually calls)

```typescript
import { createServer, IncomingMessage, ServerResponse } from 'http';
import { AddressInfo } from 'net';

export interface ChatStub {
  url: string;
  setMember(roomId: string, userId: string, isMember: boolean): void;
  lastSecret(): string | undefined;
  close(): Promise<void>;
}

export async function startChatStub(): Promise<ChatStub> {
  const members = new Map<string, boolean>(); // `${roomId}:${userId}` -> isMember
  let lastSecret: string | undefined;

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    lastSecret = req.headers['x-internal-secret'] as string | undefined;
    const url = new URL(req.url ?? '/', 'http://stub');
    const match = url.pathname.match(/^\/internal\/rooms\/([^/]+)\/members\/([^/]+)$/);
    if (match) {
      const [, roomId, userId] = match;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ isMember: members.get(`${roomId}:${userId}`) ?? false }));
      return;
    }
    res.statusCode = 404;
    res.end();
  });

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;

  return {
    url: `http://127.0.0.1:${port}`,
    setMember: (roomId, userId, isMember) => members.set(`${roomId}:${userId}`, isMember),
    lastSecret: () => lastSecret,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}
```

- [ ] **Step 4: Write failing test for `membership.client.ts` (RED)**

Create `search-service/src/membership/membership.client.spec.ts`:

```typescript
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { CONFIG, loadConfig } from '../config';
import { MembershipClient } from './membership.client';
import { startChatStub, ChatStub } from '../../test/chat-stub';

describe('MembershipClient', () => {
  let stub: ChatStub;
  let client: MembershipClient;

  beforeAll(async () => {
    stub = await startChatStub();
    const config = { ...loadConfig(), chatServiceUrl: stub.url, internalSecret: 'test-internal-secret' };
    const moduleRef = await Test.createTestingModule({
      providers: [{ provide: CONFIG, useValue: config }, MembershipClient],
    }).compile();
    client = moduleRef.get(MembershipClient);
  });

  afterAll(() => stub.close());

  it('returns true/false per the stub and sends the internal secret', async () => {
    const roomId = randomUUID();
    const userId = randomUUID();
    stub.setMember(roomId, userId, true);

    expect(await client.checkMembership(roomId, userId)).toBe(true);
    expect(stub.lastSecret()).toBe('test-internal-secret');

    stub.setMember(roomId, userId, false);
    expect(await client.checkMembership(roomId, userId)).toBe(false);
  });

  it('throws a clear error when chat-service responds with a non-2xx status', async () => {
    const config = { ...loadConfig(), chatServiceUrl: 'http://127.0.0.1:1', internalSecret: 'x' };
    const badModuleRef = await Test.createTestingModule({
      providers: [{ provide: CONFIG, useValue: config }, MembershipClient],
    }).compile();
    const badClient = badModuleRef.get(MembershipClient);

    await expect(badClient.checkMembership(randomUUID(), randomUUID())).rejects.toThrow();
  });
});
```

- [ ] **Step 5: Run test to verify it fails**

Run: `cd search-service && npx jest src/membership/membership.client.spec.ts`
Expected: FAIL — `Cannot find module './membership.client'`.

- [ ] **Step 6: Implement `search-service/src/membership/membership.client.ts`**

```typescript
import { Inject, Injectable } from '@nestjs/common';
import { CONFIG, SearchConfig } from '../config';

const INTERNAL_REQUEST_TIMEOUT_MS = 5000;

@Injectable()
export class MembershipClient {
  constructor(@Inject(CONFIG) private readonly config: SearchConfig) {}

  async checkMembership(roomId: string, userId: string): Promise<boolean> {
    const res = await fetch(
      `${this.config.chatServiceUrl}/internal/rooms/${encodeURIComponent(roomId)}/members/${encodeURIComponent(userId)}`,
      {
        headers: { 'x-internal-secret': this.config.internalSecret },
        signal: AbortSignal.timeout(INTERNAL_REQUEST_TIMEOUT_MS),
      },
    );
    if (!res.ok) {
      throw new Error(`checkMembership failed: chat-service responded ${res.status}`);
    }
    const body = (await res.json()) as { isMember: boolean };
    return body.isMember;
  }
}
```

- [ ] **Step 7: Run test to verify it passes**

Run: `cd search-service && npx jest src/membership/membership.client.spec.ts`
Expected: PASS.

- [ ] **Step 8: Write failing test for `search.controller.ts` (RED)**

Create `search-service/src/search/search.controller.spec.ts`:

```typescript
import { randomUUID } from 'crypto';
import { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import * as request from 'supertest';
import { PassportModule } from '@nestjs/passport';
import { CONFIG, loadConfig } from '../config';
import { ElasticsearchService } from '../elasticsearch/elasticsearch.service';
import { MembershipClient } from '../membership/membership.client';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { JWT_VERIFY_OPTIONS, JwtStrategy } from '../auth/jwt.strategy';
import { JWKS_OPTIONS, JwksService } from '../auth/jwks.service';
import { SearchController } from './search.controller';
import { acquireJwksServer, releaseJwksServer, signToken, JwksServer } from '../../test/jwt';
import { startChatStub, ChatStub } from '../../test/chat-stub';

describe('SearchController', () => {
  let app: INestApplication;
  let es: ElasticsearchService;
  let chatStub: ChatStub;
  let jwks: JwksServer;
  const index = `messages_test_controller_${randomUUID().slice(0, 8)}`;
  const userId = randomUUID();
  const roomId = randomUUID();
  let token: string;

  beforeAll(async () => {
    jwks = await acquireJwksServer();
    chatStub = await startChatStub();
    token = signToken(userId);

    const config = {
      ...loadConfig(),
      esIndex: index,
      chatServiceUrl: chatStub.url,
      internalSecret: 'test-internal-secret',
    };

    const moduleRef = await Test.createTestingModule({
      imports: [PassportModule],
      controllers: [SearchController],
      providers: [
        { provide: CONFIG, useValue: config },
        { provide: JWKS_OPTIONS, useValue: { url: jwks.url, ttlMs: 60_000, minRefetchMs: 100 } },
        { provide: JWT_VERIFY_OPTIONS, useValue: { issuer: 'auth-service', audience: 'realtime-chat' } },
        JwksService,
        JwtStrategy,
        JwtAuthGuard,
        ElasticsearchService,
        MembershipClient,
      ],
    }).compile();

    app = moduleRef.createNestApplication();
    await app.init();
    es = moduleRef.get(ElasticsearchService);
    await es.ensureIndex();
    await es.indexMessage(randomUUID(), {
      roomId,
      senderId: userId,
      content: 'hello searchable world',
      createdAt: '2026-12-01T10:00:00.000Z',
    });
    await es.client.indices.refresh({ index });
  });

  afterAll(async () => {
    await app.close();
    await es.client.indices.delete({ index }).catch(() => undefined);
    await chatStub.close();
    await releaseJwksServer();
  });

  it('returns matching messages for a member of the room', async () => {
    chatStub.setMember(roomId, userId, true);

    const res = await request(app.getHttpServer())
      .get(`/rooms/${roomId}/search?q=searchable`)
      .set('Authorization', `Bearer ${token}`);

    expect(res.status).toBe(200);
    expect(res.body.items).toHaveLength(1);
    expect(res.body.items[0].content).toBe('hello searchable world');
  });

  it('returns 403 when the caller is not a member of the room', async () => {
    chatStub.setMember(roomId, userId, false);

    const res = await request(app.getHttpServer())
      .get(`/rooms/${roomId}/search?q=searchable`)
      .set('Authorization', `Bearer ${token}`);

    expect(res.status).toBe(403);
  });

  it('returns 400 when q is missing or blank', async () => {
    chatStub.setMember(roomId, userId, true);

    const missing = await request(app.getHttpServer())
      .get(`/rooms/${roomId}/search`)
      .set('Authorization', `Bearer ${token}`);
    expect(missing.status).toBe(400);

    const blank = await request(app.getHttpServer())
      .get(`/rooms/${roomId}/search?q=%20%20`)
      .set('Authorization', `Bearer ${token}`);
    expect(blank.status).toBe(400);
  });

  it('returns 401 without a valid JWT', async () => {
    const res = await request(app.getHttpServer()).get(`/rooms/${roomId}/search?q=searchable`);
    expect(res.status).toBe(401);
  });
});
```

(`supertest` and `@types/supertest` are already present transitively; add `"supertest": "^6.3.4"` and `"@types/supertest": "^6.0.2"` to `search-service/package.json` devDependencies — same versions as `gateway/package.json`.)

- [ ] **Step 9: Run test to verify it fails**

Run: `cd search-service && npx jest src/search/search.controller.spec.ts`
Expected: FAIL — `Cannot find module './search.controller'`.

- [ ] **Step 10: Implement `search-service/src/search/search.controller.ts`**

```typescript
import {
  BadRequestException,
  Controller,
  ForbiddenException,
  Get,
  Param,
  Query,
  Req,
  ServiceUnavailableException,
  UseGuards,
} from '@nestjs/common';
import { ElasticsearchService, SearchHit } from '../elasticsearch/elasticsearch.service';
import { MembershipClient } from '../membership/membership.client';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';

const DEFAULT_LIMIT = 20;

@Controller('rooms')
@UseGuards(JwtAuthGuard)
export class SearchController {
  constructor(
    private readonly es: ElasticsearchService,
    private readonly membership: MembershipClient,
  ) {}

  @Get(':roomId/search')
  async search(
    @Param('roomId') roomId: string,
    @Query('q') q: string | undefined,
    @Query('limit') limitRaw: string | undefined,
    @Req() req: { user: { id: string } },
  ): Promise<{ items: SearchHit[] }> {
    if (!q || !q.trim()) {
      throw new BadRequestException('q is required');
    }

    let isMember: boolean;
    try {
      isMember = await this.membership.checkMembership(roomId, req.user.id);
    } catch {
      throw new ServiceUnavailableException('Could not verify room membership');
    }
    if (!isMember) {
      throw new ForbiddenException('Not a member of this room');
    }

    const parsedLimit = Number(limitRaw);
    const limit = Number.isFinite(parsedLimit) && parsedLimit > 0 ? parsedLimit : DEFAULT_LIMIT;

    try {
      const items = await this.es.search(roomId, q, limit);
      return { items };
    } catch {
      throw new ServiceUnavailableException('Search is temporarily unavailable');
    }
  }
}
```

- [ ] **Step 11: Run test to verify it passes**

Run: `cd search-service && npx jest src/search/search.controller.spec.ts`
Expected: PASS.

- [ ] **Step 12: Commit**

```bash
git add search-service/src/auth search-service/src/membership search-service/src/search search-service/test/chat-stub.ts search-service/test/jwt.ts search-service/package.json
git commit -m "feat(search-service): JWT-authenticated search endpoint with membership check"
```

---

### Task 7: `AppModule` wiring + end-to-end harness

**Files:**
- Create: `search-service/src/app.module.ts`
- Create: `search-service/test/harness.ts`

**Interfaces:**
- Consumes: every provider/controller from Tasks 3–6.
- Produces: `createHarness()` — not consumed elsewhere in this plan, but is the pattern future search-service specs (and the backfill spec in Task 8) use to boot the whole app against real infra.

- [ ] **Step 1: Create `search-service/src/app.module.ts`**

```typescript
import { Module } from '@nestjs/common';
import { ConfigModule } from './config.module';
import { ElasticsearchModule } from './elasticsearch/elasticsearch.module';
import { AuthModule } from './auth/auth.module';
import { BrokerService } from './broker/broker.service';
import { SearchConsumer } from './consumer/search.consumer';
import { MembershipClient } from './membership/membership.client';
import { SearchController } from './search/search.controller';

@Module({
  imports: [ConfigModule, ElasticsearchModule, AuthModule],
  controllers: [SearchController],
  providers: [BrokerService, SearchConsumer, MembershipClient],
})
export class AppModule {}
```

- [ ] **Step 2: Run the typecheck to confirm `main.ts` (Task 3) now compiles**

Run: `cd search-service && npx tsc --noEmit`
Expected: PASS, no errors.

- [ ] **Step 3: Create `search-service/test/harness.ts`**

```typescript
import { randomUUID } from 'crypto';
import { INestApplication } from '@nestjs/common';
import { Test, TestingModule } from '@nestjs/testing';
import { AppModule } from '../src/app.module';
import { CONFIG, loadConfig, SearchConfig } from '../src/config';
import { BrokerService } from '../src/broker/broker.service';
import { ElasticsearchService } from '../src/elasticsearch/elasticsearch.service';
import { resetBroker } from './broker';

async function waitFor(fn: () => boolean | Promise<boolean>, timeoutMs = 8000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

export interface Harness {
  app: INestApplication;
  url: string;
  config: SearchConfig;
  moduleRef: TestingModule;
  es: ElasticsearchService;
  close(): Promise<void>;
}

export async function createHarness(overrides: Partial<SearchConfig> = {}): Promise<Harness> {
  const amqpUrl = process.env.AMQP_URL!;
  await resetBroker(amqpUrl);
  const config: SearchConfig = {
    ...loadConfig(),
    esIndex: `messages_test_${randomUUID().slice(0, 8)}`,
    retryTtlMs: 200,
    reconnectDelayMs: 200,
    ...overrides,
  };

  const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(CONFIG)
    .useValue(config)
    .compile();
  const app = moduleRef.createNestApplication();
  const es = moduleRef.get(ElasticsearchService);
  await app.init();
  await app.listen(0, '127.0.0.1');
  const address = app.getHttpServer().address() as { port: number };

  await waitFor(() => moduleRef.get(BrokerService).isReady());

  return {
    app,
    url: `http://127.0.0.1:${address.port}`,
    config,
    moduleRef,
    es,
    close: async () => {
      await es.client.indices.delete({ index: config.esIndex }).catch(() => undefined);
      await app.close();
      await resetBroker(amqpUrl);
    },
  };
}
```

- [ ] **Step 4: Commit**

```bash
git add search-service/src/app.module.ts search-service/test/harness.ts
git commit -m "feat(search-service): wire AppModule and add end-to-end test harness"
```

---

### Task 8: Backfill script

**Files:**
- Create: `search-service/src/backfill/backfill-messages.ts`
- Create: `search-service/src/backfill/backfill-messages.spec.ts`

**Interfaces:**
- Consumes: `ElasticsearchService` shape (`indexMessage`), a raw Postgres connection string to chat-service's database (read-only).
- Produces: `backfillMessages(sourceUrl, es, opts?)` — a standalone, re-runnable function; `main()` CLI entrypoint guarded by `require.main === module`.

- [ ] **Step 1: Write failing test (RED)**

Create `search-service/src/backfill/backfill-messages.spec.ts`:

```typescript
import { randomUUID } from 'crypto';
import { Client } from 'pg';
import { Test } from '@nestjs/testing';
import { CONFIG, loadConfig } from '../config';
import { ElasticsearchService } from '../elasticsearch/elasticsearch.service';
import { backfillMessages } from './backfill-messages';

const CHAT_DATABASE_URL = process.env.CHAT_DATABASE_URL ?? process.env.DATABASE_URL!;

describe('backfillMessages', () => {
  let es: ElasticsearchService;
  let pg: Client;
  const index = `messages_test_backfill_${randomUUID().slice(0, 8)}`;
  const roomId = randomUUID();

  beforeAll(async () => {
    const config = { ...loadConfig(), esIndex: index };
    const moduleRef = await Test.createTestingModule({
      providers: [{ provide: CONFIG, useValue: config }, ElasticsearchService],
    }).compile();
    es = moduleRef.get(ElasticsearchService);
    await es.ensureIndex();

    pg = new Client({ connectionString: CHAT_DATABASE_URL });
    await pg.connect();
    await pg.query('DELETE FROM "Message" WHERE "roomId" = $1', [roomId]);
    await pg.query(
      'INSERT INTO "Room" ("id","name","createdBy") VALUES ($1,$2,$3) ON CONFLICT DO NOTHING',
      [roomId, 'backfill-room', randomUUID()],
    );
    for (let i = 0; i < 3; i++) {
      await pg.query(
        'INSERT INTO "Message" ("id","roomId","senderId","content") VALUES ($1,$2,$3,$4)',
        [randomUUID(), roomId, randomUUID(), `backfill message ${i}`],
      );
    }
  });

  afterAll(async () => {
    await pg.query('DELETE FROM "Message" WHERE "roomId" = $1', [roomId]);
    await pg.end();
    await es.client.indices.delete({ index }).catch(() => undefined);
  });

  it('indexes every existing message and is safe to run twice', async () => {
    const first = await backfillMessages(CHAT_DATABASE_URL, es, { batchSize: 2 });
    expect(first.indexed).toBe(3);

    await es.client.indices.refresh({ index });
    const hits = await es.search(roomId, 'backfill', 20);
    expect(hits).toHaveLength(3);

    const second = await backfillMessages(CHAT_DATABASE_URL, es, { batchSize: 2 });
    expect(second.indexed).toBe(3);

    await es.client.indices.refresh({ index });
    const hitsAfterRerun = await es.search(roomId, 'backfill', 20);
    expect(hitsAfterRerun).toHaveLength(3); // no duplicates
  });
});
```

Note: this test needs `CHAT_DATABASE_URL` (or `DATABASE_URL`) pointing at the chat-service test database — set it when running (`CHAT_DATABASE_URL="postgresql://postgres:postgres@localhost:5433/chat_test"`).

- [ ] **Step 2: Run test to verify it fails**

Run: `cd search-service && CHAT_DATABASE_URL="postgresql://postgres:postgres@localhost:5433/chat_test" npx jest src/backfill/backfill-messages.spec.ts`
Expected: FAIL — `Cannot find module './backfill-messages'`.

- [ ] **Step 3: Implement `search-service/src/backfill/backfill-messages.ts`**

```typescript
import { Client } from 'pg';
import { ElasticsearchService } from '../elasticsearch/elasticsearch.service';

export interface BackfillResult {
  indexed: number;
}

interface MessageRow {
  id: string;
  roomId: string;
  senderId: string;
  content: string;
  createdAt: Date;
}

/**
 * One-time (re-runnable) copy of every existing Postgres message into Elasticsearch.
 * Read-only against the source: never writes to chat-service's database. Idempotent:
 * ElasticsearchService.indexMessage always uses `_id = messageId`, so re-running never
 * creates duplicates.
 */
export async function backfillMessages(
  sourceUrl: string,
  es: ElasticsearchService,
  opts: { batchSize?: number } = {},
): Promise<BackfillResult> {
  const batchSize = opts.batchSize ?? 500;
  const source = new Client({ connectionString: sourceUrl });
  await source.connect();
  try {
    let lastId = '';
    let indexed = 0;
    for (;;) {
      const { rows } = await source.query<MessageRow>(
        'SELECT "id","roomId","senderId","content","createdAt" FROM "Message" WHERE "id" > $1 ORDER BY "id" ASC LIMIT $2',
        [lastId, batchSize],
      );
      if (rows.length === 0) break;

      for (const row of rows) {
        await es.indexMessage(row.id, {
          roomId: row.roomId,
          senderId: row.senderId,
          content: row.content,
          createdAt: row.createdAt.toISOString(),
        });
        indexed++;
      }
      lastId = rows[rows.length - 1].id;
      if (rows.length < batchSize) break;
    }
    return { indexed };
  } finally {
    await source.end();
  }
}

/* eslint-disable no-console */
async function main(): Promise<void> {
  const { Client: EsHttpClient } = await import('@elastic/elasticsearch');
  const esUrl = process.env.ES_URL ?? 'http://localhost:9200';
  const esIndex = process.env.ES_INDEX ?? 'messages';
  const chatDatabaseUrl = process.env.CHAT_DATABASE_URL;
  if (!chatDatabaseUrl) {
    throw new Error('CHAT_DATABASE_URL is required');
  }

  const es = new (await import('../elasticsearch/elasticsearch.service')).ElasticsearchService({
    esUrl,
    esIndex,
  } as never);
  await es.ensureIndex();
  const result = await backfillMessages(chatDatabaseUrl, es);
  console.log(`backfill-messages: indexed ${result.indexed} message(s) into "${esIndex}"`);
  void EsHttpClient; // referenced to keep the dynamic import above from being tree-shaken in dist
}

if (require.main === module) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd search-service && CHAT_DATABASE_URL="postgresql://postgres:postgres@localhost:5433/chat_test" npx jest src/backfill/backfill-messages.spec.ts`
Expected: PASS.

- [ ] **Step 5: Add `pg` typings check and full typecheck**

Run: `cd search-service && npx tsc --noEmit`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add search-service/src/backfill
git commit -m "feat(search-service): add one-time, idempotent backfill script for pre-existing messages"
```

---

### Task 9: Gateway route `rooms/:roomId/search`

**Files:**
- Modify: `gateway/src/proxy/proxy.controller.ts`
- Modify: `gateway/src/proxy/proxy.controller.spec.ts`

**Interfaces:**
- Produces: forwards to `process.env.SEARCH_SERVICE_URL ?? 'http://localhost:3040'` — matches `search-service`'s default `PORT` from Task 3.

- [ ] **Step 1: Inspect the existing proxy spec to match its style**

Run: `cat gateway/src/proxy/proxy.controller.spec.ts` (read it before writing the new test, to reuse its existing stub-server helper pattern — add the new test alongside the existing `rooms/*` ones, following the same `startStub`/`SEARCH_SERVICE_URL` override style already used there for `CHAT_SERVICE_URL`/`AUTH_SERVICE_URL`).

Add a test asserting: a request to `GET /rooms/:roomId/search?q=x` is forwarded to `SEARCH_SERVICE_URL`, NOT to `CHAT_SERVICE_URL` — mirror whatever stub-server helper the existing spec file already uses for its own `rooms/*` test (reuse it with a third env var/base URL instead of writing a new one).

- [ ] **Step 2: Run test to verify it fails**

Run: `cd gateway && npx jest src/proxy/proxy.controller.spec.ts`
Expected: FAIL — the new route does not exist yet, so the request still lands on the `rooms/*` catch-all (reaches the chat stub, not the search stub).

- [ ] **Step 3: Implement — add the new route before the existing catch-all**

In `gateway/src/proxy/proxy.controller.ts`, insert a new `@All` handler between `proxyAuth` and `proxyRooms` (order matters: NestJS matches the first route whose pattern fits, and `rooms/:roomId/search` is more specific than `rooms/*`):

```typescript
  @All('auth/*')
  proxyAuth(@Req() req: Request, @Res() res: Response) {
    return this.forward(req, res, process.env.AUTH_SERVICE_URL ?? 'http://localhost:3010');
  }

  @All('rooms/:roomId/search')
  proxySearch(@Req() req: Request, @Res() res: Response) {
    return this.forward(req, res, process.env.SEARCH_SERVICE_URL ?? 'http://localhost:3040');
  }

  @All(['rooms', 'rooms/*'])
  proxyRooms(@Req() req: Request, @Res() res: Response) {
    return this.forward(req, res, process.env.CHAT_SERVICE_URL ?? 'http://localhost:3000');
  }
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd gateway && npx jest src/proxy/proxy.controller.spec.ts`
Expected: PASS.

- [ ] **Step 5: Run the full gateway suite and typecheck**

Run: `cd gateway && npx jest && npx tsc --noEmit`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add gateway/src/proxy/proxy.controller.ts gateway/src/proxy/proxy.controller.spec.ts
git commit -m "feat(gateway): route rooms/:roomId/search to search-service, before the rooms/* catch-all"
```

---

### Task 10: Docker Compose + test-infra Elasticsearch

**Files:**
- Modify: `docker-compose.yml`
- Modify: `scripts/test-infra.sh`

**Interfaces:**
- Produces: `elasticsearch-dev` (port 9200), `elasticsearch-test` (port 9201) — these are the `ES_URL` values `search-service`'s dev/test configs point at (Task 3's `jest.env.ts` already defaults `ES_URL` to `http://localhost:9201`).

- [ ] **Step 1: Add Elasticsearch services to `docker-compose.yml`**

Add after the existing `rabbitmq:` service block, before `volumes:`:

```yaml
  elasticsearch-dev:
    image: docker.elastic.co/elasticsearch/elasticsearch:8.15.0
    environment:
      discovery.type: single-node
      xpack.security.enabled: "false"
      ES_JAVA_OPTS: "-Xms256m -Xmx256m"
    ports:
      - "9200:9200"
    volumes:
      - esdata_dev:/usr/share/elasticsearch/data
    healthcheck:
      test: ["CMD-SHELL", "curl -sf http://localhost:9200/_cluster/health || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 10
  elasticsearch-test:
    image: docker.elastic.co/elasticsearch/elasticsearch:8.15.0
    environment:
      discovery.type: single-node
      xpack.security.enabled: "false"
      ES_JAVA_OPTS: "-Xms256m -Xmx256m"
    ports:
      - "9201:9200"
    healthcheck:
      test: ["CMD-SHELL", "curl -sf http://localhost:9200/_cluster/health || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 10
```

And add to the `volumes:` section at the bottom:

```yaml
  esdata_dev:
```

(No `esdata_test` volume: the test index is thrown away constantly across test runs, so it should start empty every container restart, matching `postgres-test` conceptually but even more disposable — no volume needed at all.)

- [ ] **Step 2: Add `search-service/.env.test` generation to `scripts/test-infra.sh`**

Add, right after the existing `analytics-service/.env.test` block (before the final `echo` line):

```bash
mkdir -p "$ROOT/search-service"
if [ ! -f "$ROOT/search-service/.env.test" ]; then
  cat > "$ROOT/search-service/.env.test" <<ENV
AMQP_URL="amqp://chat:chat@localhost:5672/chat_test"
INTERNAL_SECRET="test-internal-secret"
ES_URL="http://localhost:9201"
ES_INDEX="messages_test"
CHAT_SERVICE_URL="http://localhost:3000"
ENV
fi
```

- [ ] **Step 3: Bring up the infra and verify Elasticsearch is reachable**

Run (requires Docker Desktop running): `docker compose up -d elasticsearch-dev elasticsearch-test`
Then: `curl -sf http://localhost:9200/_cluster/health && curl -sf http://localhost:9201/_cluster/health`
Expected: both return `200` with `"status":"green"` or `"yellow"` (single-node clusters are never fully `"green"` depending on replica settings, `"yellow"` is normal and acceptable here).

- [ ] **Step 4: Re-run the full `search-service` suite against the real Docker Elasticsearch/RabbitMQ, now that compose Task 10 superseded the manual `docker run` from Task 4**

Run: `cd search-service && npx jest`
Expected: PASS (same tests as Tasks 4–8, now against the Compose-managed Elasticsearch instance).

- [ ] **Step 5: Commit**

```bash
git add docker-compose.yml scripts/test-infra.sh
git commit -m "chore: add Elasticsearch (dev/test) to docker-compose and test-infra.sh"
```

---

### Task 11: `scripts/smoke-phase8.sh`

**Files:**
- Create: `scripts/smoke-phase8.sh`

**Interfaces:**
- Consumes: built `dist/main.js` of `auth-service`, root chat-service, `gateway`, and `search-service` (mirrors `scripts/smoke-phase7.sh`'s boot pattern, with `search-service` added and `analytics-service` dropped since Phase 8 does not touch it).

- [ ] **Step 1: Create `scripts/smoke-phase8.sh`**

```bash
#!/usr/bin/env bash
# Boots auth-service(3010), chat-service(3000), gateway(3020) and search-service(3040) against
# the test infra; walks send -> search sees content -> non-member gets 403 -> new message
# invalidates the first-page cache immediately.
# Requires: ./scripts/test-infra.sh, `docker compose up -d elasticsearch-test`, and all
# projects built (npm run build in each, including search-service).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
TMP="$(mktemp -d)"

set -a; . ./.env.test; set +a
CHAT_DB="$DATABASE_URL"; unset DATABASE_URL
AUTH_DB="$(grep '^DATABASE_URL=' auth-service/.env.test | cut -d'"' -f2)"
KEY="$(./scripts/gen-jwt-keys.sh | cut -d'"' -f2)"
JWKS="http://localhost:3010/.well-known/jwks.json"
export INTERNAL_SECRET=smoke-internal-secret
FAIL=0; pids=()
cleanup() { for p in "${pids[@]:-}"; do kill -TERM "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

(cd auth-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >/dev/null)

PORT=3010 DATABASE_URL="$AUTH_DB" JWT_PRIVATE_KEY="$KEY" node auth-service/dist/main.js >"$TMP/auth.log" 2>&1 & pids+=($!)
PORT=3000 DATABASE_URL="$CHAT_DB" AUTH_JWKS_URL="$JWKS" AMQP_URL="$AMQP_URL" node dist/main.js >"$TMP/chat.log" 2>&1 & pids+=($!)
(cd gateway && PORT=3020 AUTH_JWKS_URL="$JWKS" AUTH_SERVICE_URL=http://localhost:3010 CHAT_SERVICE_URL=http://localhost:3000 SEARCH_SERVICE_URL=http://localhost:3040 exec node dist/main.js >"$TMP/gw.log" 2>&1) & pids+=($!)
(cd search-service && PORT=3040 AMQP_URL="$AMQP_URL" ES_URL=http://localhost:9201 ES_INDEX=messages_smoke8 AUTH_JWKS_URL="$JWKS" CHAT_SERVICE_URL=http://localhost:3000 exec node dist/main.js >"$TMP/search.log" 2>&1) & pids+=($!)

for _ in $(seq 1 30); do
  curl -sf localhost:3010/.well-known/jwks.json >/dev/null && curl -s -o /dev/null localhost:3020/rooms \
    && curl -sf localhost:9201/_cluster/health >/dev/null && break
  sleep 1
done
sleep 3

check() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1 (expected $2, got $3)"; FAIL=1; fi; }
json() { node -pe "JSON.parse(require('fs').readFileSync(0)).$1"; }
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
wait_search() { for _ in $(seq 1 40); do [ "$(curl -s "localhost:3020/rooms/$ROOM/search?q=$1" -H "Authorization: Bearer $TA" | json 'items.length')" = "$2" ] && return 0; sleep 0.5; done; return 1; }

STAMP=$(date +%s)
reg() { curl -s -X POST localhost:3020/auth/register -H 'Content-Type: application/json' -d "{\"email\":\"$1$STAMP@x.com\",\"password\":\"password123\",\"displayName\":\"$1\"}"; }
A=$(reg a); C=$(reg c)
TA=$(printf '%s' "$A" | json accessToken); TC=$(printf '%s' "$C" | json accessToken)
ROOM=$(curl -s -X POST localhost:3020/rooms -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -d '{"name":"smoke8"}' | json id)

send() { curl -s -X POST "localhost:3020/rooms/$ROOM/messages" -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -d "{\"content\":\"$1\"}" | json id; }

# 1. Send a message, wait for the consumer to index it, then search for it (through the gateway).
send "the quick brown fox jumps" >/dev/null
check "search finds the new message within a few seconds" 0 "$(wait_search quick 1 && echo 0 || echo 1)"

# 2. A non-member of the room gets 403 on search.
check "non-member search is 403" 403 "$(code "localhost:3020/rooms/$ROOM/search?q=quick" -H "Authorization: Bearer $TC")"

# 3. First-page cache: hit twice, then a new message must be visible immediately (not stale).
FIRST=$(curl -s "localhost:3020/rooms/$ROOM/messages" -H "Authorization: Bearer $TA" | json 'items.length')
check "first page has 1 message before the second send" 1 "$FIRST"
send "second message" >/dev/null
AFTER=$(curl -s "localhost:3020/rooms/$ROOM/messages" -H "Authorization: Bearer $TA" | json 'items.length')
check "first page shows 2 messages immediately after the second send (cache invalidated)" 2 "$AFTER"

# 4. Validation on the search endpoint.
check "missing q is 400" 400 "$(code "localhost:3020/rooms/$ROOM/search" -H "Authorization: Bearer $TA")"
check "missing auth is 401" 401 "$(code "localhost:3020/rooms/$ROOM/search?q=x")"

grep -ciE "error|exception" "$TMP"/*.log | grep -v ":0" || echo "ok   no errors in service logs (see $TMP)"
exit $FAIL
```

- [ ] **Step 2: Build every project and run the smoke test**

Run:
```bash
npm run build
(cd auth-service && npm run build)
(cd gateway && npm run build)
(cd search-service && npm run build)
docker compose up -d elasticsearch-test
./scripts/test-infra.sh
chmod +x scripts/smoke-phase8.sh
./scripts/smoke-phase8.sh
```
Expected: every `check` line prints `ok`, script exits `0`.

- [ ] **Step 3: Commit**

```bash
git add scripts/smoke-phase8.sh
git commit -m "test: add scripts/smoke-phase8.sh end-to-end verification for Phase 8"
```

---

## Self-Review

**1. Spec coverage:**
- "Thêm field `data.content`" → Task 1. ✓
- "Phạm vi search 1 room" → Task 6 (`GET /rooms/:roomId/search`). ✓
- "Membership check qua endpoint nội bộ có sẵn" → Task 6 (`MembershipClient` calling `/internal/rooms/:roomId/members/:userId`, no new chat-service endpoint). ✓
- "Idempotency `_id = messageId`" → Task 4 (`indexMessage`) + Task 5 test ("re-delivering ... does not create a duplicate"). ✓
- "Xoá cache ngay khi có tin nhắn mới" → Task 2 (`sendMessage` `redis.del`). ✓
- "Graceful khi Redis/ES lỗi" → Task 2 (cache read/write try/catch) + Task 6 (`ServiceUnavailableException` on ES/membership failure). ✓
- "Gateway route trước `rooms/*`" → Task 9. ✓
- "Script backfill" → Task 8. ✓
- "docker-compose + test-infra Elasticsearch" → Task 10. ✓
- "scripts/smoke-phase8.sh" → Task 11. ✓
- "notification-service/analytics-service không bị ảnh hưởng" → Task 1, Step 5 (runs both suites). ✓
- "`npx tsc --noEmit` sạch ở chat-service, gateway, search-service" → covered across Tasks 2/9/8 typecheck steps; add an explicit final pass below.
- [ ] **Added:** final verification step — run `npx tsc --noEmit` in root, `gateway/`, and `search-service/` once all tasks are merged, before declaring Phase 8 complete (this belongs in the final whole-branch review, not a single task).

**2. Placeholder scan:** No "TBD"/"add error handling"/"similar to Task N" found — every step has complete code. `main()` in Task 8's backfill script intentionally uses a dynamic import for the CLI-only path (keeps `ElasticsearchService` test-covered via DI while the CLI entrypoint stays a thin wrapper); this is real code, not a placeholder.

**3. Type consistency check:**
- `SearchConfig` (Task 3) fields (`amqpUrl`, `internalSecret`, `chatServiceUrl`, `esUrl`, `esIndex`, `retryTtlMs`, `prefetch`, `maxAttempts`, `reconnectDelayMs`) are used identically by `BrokerService` (Task 5), `ElasticsearchService` (Task 4), `MembershipClient` (Task 6), `SearchConsumer` (Task 5) — no renames found.
- `IndexedMessage`/`SearchHit` (Task 4) field names (`roomId`, `senderId`, `content`, `createdAt`, `messageId`) match what `SearchConsumer.apply` (Task 5) passes to `indexMessage` and what `SearchController.search` (Task 6) returns.
- `MessageCreatedEvent.data.content` (Task 5's `event.schema.ts`, search-service-local) matches `MessageCreatedEvent.data.content` added in Task 1 (chat-service's `events.ts`) — both are `string`, additive, version `1`.
- `checkMembership(roomId, userId): Promise<boolean>` signature is identical between Task 6's `MembershipClient` and the existing `gateway`'s `InternalChatClient.checkMembership` it mirrors.

---

## Execution Handoff

Plan complete and saved to `docs/superpowers/plans/2026-12-06-phase8-search-cache-plan.md`. Two execution options:

**1. Subagent-Driven (recommended)** - I dispatch a fresh subagent per task, review between tasks, fast iteration

**2. Inline Execution** - Execute tasks in this session using executing-plans, batch execution with checkpoints

**Which approach?**
