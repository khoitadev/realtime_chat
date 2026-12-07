# Phase 8 — search-service (Elasticsearch) + cache-aside Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let a room member search the messages of that one room (`GET /rooms/:roomId/search`) through a new `search-service` backed by Elasticsearch, and make the first page of `getMessages()` a real cache-aside read.

**Architecture:** chat-service puts the full (truncated) `content` into `message.created` and now always publishes it. `search-service/` (NestJS) is the third consumer of `chat.events`: it indexes each message idempotently (`_id = messageId`). Its HTTP API verifies the RS256 JWT through JWKS, asks chat-service's existing internal endpoint whether the caller is a member (fail closed), then runs a `match` query filtered by `roomId`. The gateway gets a new upstream for `GET rooms/:roomId/search`. In chat-service the first page is cached under a per-room *versioned* key; `sendMessage` bumps the version, so a slow reader can never resurrect a stale page.

**Tech Stack:** NestJS 10, `@elastic/elasticsearch` 8, Elasticsearch 8 (single node), `amqplib`, `ioredis`, `passport-jwt`, Jest (real ES, Redis, RabbitMQ, HTTP).

**Spec:** `docs/superpowers/specs/2026-12-07-phase8-search-service-cache-aside-design.md`

## Global Constraints

- Work on branch `phase-8-search-service-cache-aside` (from `master`). Never push to `master`.
- **Never add a `Co-Authored-By` line (or any Claude/AI attribution) to a git commit message or PR description.**
- TDD with real I/O: real Elasticsearch, Redis, RabbitMQ, HTTP. No mocks, except fault injection (making one dependency fail on purpose).
- Tests run serially (`maxWorkers: 1`); RabbitMQ vhost `chat_test`; Redis db 1; search tests use their own ES index (`messages_test`), cleaned between tests. Never `sleep` a fixed time to wait for ES: use `refresh` explicitly or `waitFor` polling.
- `message.created` stays `version: 1`; `data.content` is additive, cut to **4000 code points** with `Array.from(...).slice(0, 4000).join('')` in `buildMessageCreatedEvent`. `SendMessageDto` is unchanged. The event is published even when `recipientIds` is `[]`.
- Send is never failed by cache, Elasticsearch, RabbitMQ or chat-service errors (publish stays best-effort, `void`).
- search-service topology: queue `search.work` bound to `message.created`; `search.retry` (fixed TTL, dead-letters through the default exchange `''` to `search.work`); `search.dlq`. `prefetch=10`, `MAX_ATTEMPTS=3`. Schema-invalid or ES 4xx (except 429) → DLQ at once; unreachable / 5xx / 429 → retry, then DLQ.
- Index fields: `roomId`, `senderId` = `keyword`; `content` = `text` with analyzer `lowercase + asciifolding` (standard tokenizer); `createdAt` = `date`. Write with `_id = messageId`.
- Search API: `q` required, trimmed length 1–200; `limit` default 20, **>50 → 400**; sort `_score desc, createdAt desc, messageId desc`; `cursor` = opaque base64url of the sort values; query type is `match` (never `query_string`) inside `bool.filter: term roomId`. Response `{ items: [{ messageId, roomId, senderId, content, createdAt, highlight: string[] }], nextCursor: string | null }`.
- Auth: JWT RS256 via JWKS (issuer `auth-service`, audience `realtime-chat`, alg-confusion and `alg:none` rejected); `userId` = JWT `sub`. Membership: `GET {CHAT_SERVICE_URL}/internal/rooms/:roomId/members/:userId` with `x-internal-secret`; `isMember:false` → 403; timeout, network error or non-2xx → 503; `encodeURIComponent` on path segments, 5 s timeout, no redirect following. No membership cache.
- Cache: `chat:msgs:ver:{roomId}` (missing = 0) and `chat:msgs:{roomId}:v{ver}:first:{limit}` (JSON `{items,nextCursor}`, TTL 60 s). Only when there is no `cursor` and `limit <= 50`; limit is keyed *after* defaulting to 20; `assertMember` runs before the cache is touched; Redis errors are logged and fall back to the DB; `sendMessage` calls `INCR` after `message.create` and before returning.
- Default ports: chat 3000, auth 3010, gateway 3020, analytics 3030, **search 3040**.
- Out of scope: cross-room search, backfill of old messages, edit/delete sync, outbox, health (Phase 9), web UI, membership cache.

## Review Focus

Failure modes the spec implies that no task's headline tests cover; each has a pinning test in the task named in brackets.

1. `q` containing Elasticsearch syntax (`*`, `"x" OR roomId:other`, `\`, an unbalanced `"`) is matched literally: 200 or empty result, never 500, never another room's data. [Task 5]
2. A tampered, truncated or non-base64 `cursor` returns 400, not 500. [Task 3, Task 5]
3. A `q` that is only whitespace (or empty) returns 400 after trimming. [Task 5]
4. Emoji / non-BMP characters in a message longer than 4000 code points are cut without splitting a surrogate pair, and the message is still searchable. [Task 2]
5. Redis down: `getMessages` and `sendMessage` still work. [Task 7]

---

## File Structure

```
search-service/                                  # NEW
├── package.json  tsconfig.json  tsconfig.build.json  nest-cli.json  jest.config.js  .env.test
├── test/{jest.env.ts, es.ts, broker.ts, harness.ts, jwt.ts, chat-stub.ts}
└── src/
    ├── main.ts  app.module.ts  config.ts(+spec)  config.module.ts
    ├── search/{message-index.ts, cursor.ts, search.controller.ts, search.dto.ts} (+specs)
    ├── events/{event.schema.ts}(+spec)
    ├── broker/{topology.ts, broker.service.ts}(+spec)
    ├── consumer/{search.consumer.ts, classify-error.ts}(+specs)
    ├── auth/{jwks.service.ts, jwt.strategy.ts, jwt-auth.guard.ts, auth.module.ts}
    └── chat/{internal-chat.client.ts, membership.guard.ts}(+specs)
src/rooms/message-page-cache.ts (+spec)           # NEW (chat-service)
src/messaging/events.ts, src/rooms/rooms.service.ts   # MODIFY
gateway/src/proxy/proxy.controller.ts (+spec)     # MODIFY
notification-service/src/consumer/notification.consumer.spec.ts   # MODIFY (test only)
docker-compose.yml, scripts/test-infra.sh, scripts/smoke-phase8.sh   # infra
```

---

### Task 1: Infra and search-service scaffold

**Files:**
- Modify: `docker-compose.yml`, `scripts/test-infra.sh`
- Create: everything under `search-service/` except `src/**` other than `main.ts`, `config*.ts`, `app.module.ts`; plus `test/jest.env.ts`, `test/es.ts`

**Interfaces:**
- Produces: `SearchConfig` + `loadConfig(env?: NodeJS.ProcessEnv): SearchConfig` in `src/config.ts` with fields `amqpUrl, esUrl, esIndex, internalSecret, chatServiceUrl, jwksUrl, jwtIssuer, jwtAudience, retryTtlMs, prefetch, maxAttempts, reconnectDelayMs` (required: `AMQP_URL, ES_URL, INTERNAL_SECRET, CHAT_SERVICE_URL, AUTH_JWKS_URL`; defaults: `ES_INDEX=messages`, issuer `auth-service`, audience `realtime-chat`, `RETRY_TTL_MS=10000`, `PREFETCH=10`, `MAX_ATTEMPTS=3`, `RECONNECT_DELAY_MS=1000`; positive-int validation as in `analytics-service/src/config.ts`); the `CONFIG` symbol; global `ConfigModule`.
- Produces: `test/es.ts`: `esClient(): Client`, `resetIndex(client, index): Promise<void>` (delete if exists), `refresh(client, index): Promise<void>`.

- [ ] **Step 1: Write failing `config.spec.ts`** (mirror `analytics-service/src/config.spec.ts`): missing each required var throws `"<NAME> is required"`; defaults applied; `PREFETCH=0` and `MAX_ATTEMPTS=x` throw `"<NAME> must be a positive integer"`.
- [ ] **Step 2: Scaffold the project** by copying `analytics-service`'s `package.json`/tsconfigs/nest-cli/jest config (rename, drop Prisma, add `@elastic/elasticsearch@^8`, `@nestjs/passport`, `passport`, `passport-jwt`, dev `@nestjs/jwt`, `@types/passport-jwt`); `main.ts` listens on `PORT ?? 3040` with `enableShutdownHooks()`. `.env.test`: `AMQP_URL` (vhost `chat_test`), `ES_URL=http://localhost:9200`, `ES_INDEX=messages_test`, `INTERNAL_SECRET=test-internal-secret`, `CHAT_SERVICE_URL=http://localhost:3000`, `AUTH_JWKS_URL=http://localhost:3010/.well-known/jwks.json`. Run `npm install` in `search-service/`.
- [ ] **Step 3: Elasticsearch infra.** Add service `elasticsearch` to `docker-compose.yml` (`elasticsearch:8.15.0`, `discovery.type=single-node`, `xpack.security.enabled=false`, `ES_JAVA_OPTS=-Xms512m -Xmx512m`, port 9200, healthcheck on `_cluster/health`). Extend `scripts/test-infra.sh`: if `localhost:9200` does not answer, start it with `docker compose up -d elasticsearch` and wait up to 120 s; if Docker is unavailable and nothing is listening, **exit non-zero with a clear message** (the ES specs must fail loudly, not skip). Write the chosen fallback (e.g. local tarball) in the commit message if Docker is unusable in this environment.
- [ ] **Step 4: Write `test/es.ts` and a failing `src/search/es.connection.spec.ts`**: `resetIndex` then `client.indices.exists` is false; ping succeeds.
- [ ] **Step 5: Implement `config.ts`, `config.module.ts`, `app.module.ts` (imports `ConfigModule` only for now), `test/es.ts`.**
- [ ] **Step 6: Run `./scripts/test-infra.sh && (cd search-service && npx jest)`** — Expected: config + connection specs PASS.
- [ ] **Step 7: Commit** `chore(search-service): scaffold service and add Elasticsearch to test infra`.

---

### Task 2: Event carries `content`; always published (chat-service + notification test)

**Files:**
- Modify: `src/messaging/events.ts`, `src/messaging/events.spec.ts`, `src/rooms/rooms.service.ts`, `src/rooms/rooms.service.spec.ts`, `notification-service/src/consumer/notification.consumer.spec.ts`

**Interfaces:**
- Produces: `MessageCreatedEvent.data.content: string` (≤ 4000 code points). `announceMessageCreated` publishes even when `recipientIds` is empty.

- [ ] **Step 1: Failing tests.** In `events.spec.ts`: `buildMessageCreatedEvent` sets `data.content` to the full text; a 5000-code-point string comes out as exactly 4000 code points; a string of 4001 `'😀'` (surrogate pairs) is cut to 4000 emoji with no lone surrogate (`/[\uD800-\uDBFF](?![\uDC00-\uDFFF])/` does not match). In `rooms.service.spec.ts` replace `'publishes nothing when the sender is the only member'` with `'publishes message.created with empty recipientIds when the sender is the only member'` (one event, `recipientIds` equals `[]`, `content` equals the sent text). In the notification consumer spec add `'acks an event with empty recipientIds and delivers nothing'` (nothing in DLQ/retry, no notification written).
- [ ] **Step 2: Run** `npx jest src/messaging src/rooms/rooms.service.spec.ts` and `(cd notification-service && npx jest consumer)` — Expected: the new tests FAIL.
- [ ] **Step 3: Implement.** `buildMessageCreatedEvent` adds `content` using the same code-point cut as `preview` with limit 4000 (extract a shared `cutCodePoints(text, max)`). Remove the `if (recipientIds.length === 0) return;` branch in `announceMessageCreated`. If the notification test fails, make `NotificationConsumer`/`event.schema.ts` skip delivery for `[]` without error.
- [ ] **Step 4: Run the same commands; then root `npx jest` and notification-service `npx jest`** — Expected: all PASS.
- [ ] **Step 5: Commit** `feat(chat-service): add content to message.created and publish it for single-member rooms`.

---

### Task 3: `MessageIndex` (Elasticsearch) and cursor codec

**Files:**
- Create: `search-service/src/search/message-index.ts`, `message-index.spec.ts`, `cursor.ts`, `cursor.spec.ts`

**Interfaces:**
- Produces:
  - `interface IndexedMessage { messageId: string; roomId: string; senderId: string; content: string; createdAt: string /* ISO */ }`
  - `class MessageIndex { constructor(client: Client, index: string); ensureIndex(): Promise<void>; indexMessage(m: IndexedMessage): Promise<void>; search(input: { roomId: string; q: string; limit: number; cursor?: string }): Promise<{ items: SearchHit[]; nextCursor: string | null }> }` where `SearchHit = IndexedMessage & { highlight: string[] }`.
  - `encodeCursor(sort: unknown[]): string`, `decodeCursor(raw: string): unknown[]` (throws `InvalidCursorError` for non-base64url, non-JSON, non-array, wrong length ≠ 3, or wrong element types).
  - `class InvalidCursorError extends Error`.
- Consumes: `test/es.ts` helpers.

- [ ] **Step 1: Failing `cursor.spec.ts`**: round-trip; `decodeCursor('!!!')`, `decodeCursor(base64url('{"a":1}'))`, `decodeCursor(base64url('[1,2]'))` all throw `InvalidCursorError`.
- [ ] **Step 2: Failing `message-index.spec.ts`** (real ES, `beforeEach` reset index + `ensureIndex`; helper indexes docs then `refresh`):
  - `ensureIndex` twice does not throw.
  - indexing the same `messageId` twice leaves one document.
  - `search` finds "hôm nay đi học" with `q: 'hom nay'` (asciifolding) and `q: 'HÔM NAY'`.
  - isolation: docs in room A and B contain "xin chào"; search room A returns only A's ids.
  - `q: 'a OR roomId:B'` and `q: '*'` and `q: '"unbalanced'` return without throwing and never include room B docs (matched literally).
  - pagination: 5 matching docs, `limit: 2` → 2 hits + `nextCursor`; following cursors yields all 5 exactly once, last `nextCursor` is `null`; equal-score ties ordered by `createdAt desc` then `messageId desc`.
  - `highlight` contains the matched fragment (e.g. contains `<em>`).
  - a garbage cursor makes `search` throw `InvalidCursorError`.
- [ ] **Step 3: Run** `npx jest src/search` — Expected: FAIL (modules missing).
- [ ] **Step 4: Implement.** `ensureIndex`: create index with the analyzer and mappings from Global Constraints if `indices.exists` is false (swallow the "already exists" race). `search`: `bool.must: match content`, `bool.filter: term roomId`, `size: limit + 1`, `search_after` from the decoded cursor, `highlight` on `content`; `nextCursor` = encoded `sort` of the last returned hit when an extra hit exists.
- [ ] **Step 5: Run** `npx jest src/search` — Expected: PASS.
- [ ] **Step 6: Commit** `feat(search-service): add Elasticsearch message index and cursor codec`.

---

### Task 4: Event schema, topology, broker, consumer

**Files:**
- Create: `search-service/src/events/event.schema.ts`(+spec), `src/broker/topology.ts`(+spec), `src/broker/broker.service.ts`, `src/consumer/classify-error.ts`(+spec), `src/consumer/search.consumer.ts`, `src/consumer/search.consumer.spec.ts`, `src/consumer/search.lifecycle.spec.ts`, `test/broker.ts`, `test/harness.ts`
- Modify: `search-service/src/app.module.ts`

**Interfaces:**
- Produces: `parseEvent(content: Buffer): { ok: true; event: MessageCreatedEvent } | { ok: false; reason: 'invalid-json' | 'invalid-schema' | 'unsupported-version' }` (only `message.created`; requires non-empty string `data.content`; `createdAt` strict ISO-UTC like analytics' `isIsoDate`); `EXCHANGE`, `WORK_QUEUE='search.work'`, `RETRY_QUEUE='search.retry'`, `DLQ='search.dlq'`, `assertTopology(ch, retryTtlMs)`; `classifyError(err: unknown): 'retry' | 'poison'` (ES `ResponseError` with `statusCode` 4xx other than 429 → `'poison'`; everything else → `'retry'`); `ES_CLIENT` injection token providing `Client`; providers `MessageIndex`, `BrokerService`, `SearchConsumer`.
- Consumes: `MessageIndex` (Task 3), `SearchConfig`/`CONFIG` (Task 1).

- [ ] **Step 1: Failing unit specs.** `event.schema.spec.ts`: valid event parses; empty/missing `content`, `message.read` type, `version: 2`, non-ISO `createdAt`, bad JSON → the matching `reason`. `topology.spec.ts` (real broker): after `assertTopology`, publishing `message.created` to `chat.events` lands in `search.work`; `message.read` does not. `classify-error.spec.ts`: 400/404 `ResponseError` → `'poison'`; 429, 503, `ConnectionError`, plain `Error` → `'retry'`.
- [ ] **Step 2: Failing `search.consumer.spec.ts`** with the harness (copy `analytics-service/test/harness.ts`, replace Prisma with `MessageIndex` + the test index; `createdEvent` includes `content`): published event becomes searchable (`waitFor` + `refresh`); the same event published twice leaves one document; an invalid event goes to `search.dlq` with header `x-reason`; with the ES client pointed at a closed port, a valid event is retried through `search.retry` and parked in `search.dlq` with header `x-reason: retries-exhausted` after `maxAttempts`; a message in a room with `recipientIds: []` is indexed.
- [ ] **Step 3: Failing `search.lifecycle.spec.ts`** (copy analytics' lifecycle spec): app starts with the broker unreachable, connects and consumes once reachable; clean shutdown while idle.
- [ ] **Step 4: Run** `npx jest src/events src/broker src/consumer` — Expected: FAIL.
- [ ] **Step 5: Implement** by copying `analytics-service`'s `broker.service.ts` and `analytics.consumer.ts` and changing only: queue names, `parseEvent`, `apply` → `index.indexMessage(...)`, and `retryOrPark` to park immediately (header `x-reason: poison`) when `classifyError(err) === 'poison'`. `app.module.ts` registers `ES_CLIENT` (`new Client({ node: config.esUrl })`, closed on shutdown), calls `MessageIndex.ensureIndex()` in `OnModuleInit` before the consumer starts consuming (index creation failure must not stop startup: log and retry on first index attempt).
- [ ] **Step 6: Run** `npx jest` in `search-service/` — Expected: PASS.
- [ ] **Step 7: Commit** `feat(search-service): consume message.created and index it with retry/DLQ`.

---

### Task 5: Search API — JWT, membership, controller

**Files:**
- Create: `search-service/src/auth/{jwks.service.ts, jwt.strategy.ts, jwt-auth.guard.ts, auth.module.ts}` (copy from `gateway/src/auth`, options from `SearchConfig`), `src/chat/internal-chat.client.ts`, `src/chat/membership.guard.ts`, `src/search/search.dto.ts`, `src/search/search.controller.ts`, `src/search/search.controller.spec.ts`, `src/chat/internal-chat.client.spec.ts`, `test/jwt.ts` and `test/chat-stub.ts` (copy from `gateway/test`, keep only the members route in the stub, add `setDown(mode: 'ok' | 'error500' | 'hang')`)
- Modify: `search-service/src/app.module.ts`

**Interfaces:**
- Produces: `InternalChatClient.checkMembership(roomId: string, userId: string): Promise<boolean>` (throws `ChatUnavailableError` on timeout, network error, non-2xx, malformed body); `MembershipGuard` (reads `req.user.id` and `req.params.roomId`; `false` → `ForbiddenException`; `ChatUnavailableError` → `ServiceUnavailableException`); controller `GET /rooms/:roomId/search` guarded by `JwtAuthGuard` then `MembershipGuard`, query DTO `{ q: string (trim, 1–200); limit?: number (int 1–50, default 20); cursor?: string }`, body per Global Constraints; `InvalidCursorError` → 400. Enable `ValidationPipe({ transform: true })` and the trim transform on `q`.
- Consumes: `MessageIndex.search`, `InvalidCursorError` (Task 3).

- [ ] **Step 1: Failing `internal-chat.client.spec.ts`** against the real HTTP stub: member true/false; sends `x-internal-secret`; roomId/userId with `/`, `..`, `?` are percent-encoded (stub sees one path segment, `lastPath()` helper); stub 500 → `ChatUnavailableError`; stub `hang` with a 200 ms test timeout → `ChatUnavailableError`; stub answering `302` is not followed → `ChatUnavailableError`.
- [ ] **Step 2: Failing `search.controller.spec.ts`** (Nest app with real ES index, JWKS test server, chat stub; seed docs then `refresh`): no token 401; `signHs256WithPublicKey` and `unsignedToken` 401; non-member 403 and ES not queried (index `search` spy not called); stub down (`error500` and `hang`) 503; member gets 200 with hits only from the requested room and the `userId` the stub saw equals the JWT `sub`; `q` missing, `''`, `'   '`, 201 chars → 400; `limit=51` → 400; `limit=0` → 400; `cursor=garbage` → 400; `q` with `*`, `"x" OR roomId:other`, `\`, `"` unbalanced → 200 with no foreign-room hits; pagination through `nextCursor` over HTTP returns every hit once; `roomId` `a%2Fb` does not reach another stub path.
- [ ] **Step 3: Run** `npx jest src/chat src/search/search.controller.spec.ts` — Expected: FAIL.
- [ ] **Step 4: Implement** the files above. `InternalChatClient` uses `fetch` with `AbortSignal.timeout(5000)` and `redirect: 'manual'` (any 3xx counts as unavailable); timeout is overridable via the constructor for the test.
- [ ] **Step 5: Run** `npx jest` in `search-service/` — Expected: PASS.
- [ ] **Step 6: Commit** `feat(search-service): add JWT + membership guarded room search API`.

---

### Task 6: Gateway route to search-service

**Files:**
- Modify: `gateway/src/proxy/proxy.controller.ts`, `gateway/src/proxy/proxy.controller.spec.ts`

**Interfaces:**
- Produces: `GET rooms/:roomId/search` → `process.env.SEARCH_SERVICE_URL ?? 'http://localhost:3040'` via the existing `forward()`, declared **above** `proxyRooms` (Nest matches in declaration order).

- [ ] **Step 1: Failing tests** in `proxy.controller.spec.ts` (add a third `startFakeBackend`): `GET /rooms/r1/search?q=hello&limit=5` reaches the search backend with the same `Authorization` and the exact query string, and the search backend's body/status is returned; `GET /rooms/r1/messages` still reaches the chat backend; `POST /rooms/r1/search` goes to the chat backend (not search); the `X-Correlation-Id` header is forwarded to the search backend (extend the fake backend to record it).
- [ ] **Step 2: Run** `(cd gateway && npx jest src/proxy)` — Expected: FAIL.
- [ ] **Step 3: Implement** `@Get('rooms/:roomId/search') proxySearch(...)` above `proxyRooms`.
- [ ] **Step 4: Run** `(cd gateway && npx jest)` — Expected: PASS.
- [ ] **Step 5: Commit** `feat(gateway): route GET rooms/:roomId/search to search-service`.

---

### Task 7: Cache-aside for the first page of `getMessages()` (chat-service)

**Files:**
- Create: `src/rooms/message-page-cache.ts`, `src/rooms/message-page-cache.spec.ts`
- Modify: `src/rooms/rooms.service.ts`, `src/rooms/rooms.service.spec.ts`

**Interfaces:**
- Produces:
  - `type MessagePage = { items: Message[]; nextCursor: string | null }` (items as plain JSON-able objects).
  - `class MessagePageCache { constructor(redis: Redis); lookup(roomId: string, limit: number): Promise<{ hit: MessagePage } | { miss: CacheTicket }>; store(ticket: CacheTicket, page: MessagePage): Promise<void>; invalidate(roomId: string): Promise<void> }`. `CacheTicket` is opaque and carries the versioned key. All three methods never throw: on Redis error they log a warning and `lookup` returns a miss whose `store` is a no-op.
  - `RoomsService.getMessages` uses the cache only when `!cursor && limit <= 50`; both hit and miss return the JSON round-tripped page (`JSON.parse(JSON.stringify(page))`) so the bodies are identical.
- Consumes: `REDIS` provider.

- [ ] **Step 1: Failing `message-page-cache.spec.ts`** (real Redis, `cleanRedis` first): `lookup` on empty → miss; `store` then `lookup` → the same page; keys have TTL ≤ 60 and > 0; **stale-writer race**: `t = lookup(r, 20)` (miss), `invalidate(r)`, `store(t, oldPage)`, `lookup(r, 20)` → miss (the old page is never served); `invalidate` of room A does not affect room B; with a Redis client whose `get`/`incr`/`set` reject (fault injection) none of the three methods throws.
- [ ] **Step 2: Failing `rooms.service.spec.ts` cases** in `describe('getMessages')`: second call for the same room/limit returns a body deep-equal to the first and does **not** query Prisma (spy on `prisma.message.findMany`, called once in total); `sendMessage` then `getMessages` returns the new message at the end of the page (invalidation); a non-member with a warm cache gets `ForbiddenException`; a call with `cursor` or `limit` 51 creates no `chat:msgs:*` keys; default limit and explicit `limit=20` share one cache entry; with Redis failing (fault injection) `getMessages` and `sendMessage` still succeed and return correct data.
- [ ] **Step 3: Run** `npx jest src/rooms` — Expected: FAIL.
- [ ] **Step 4: Implement.** `lookup`: `GET chat:msgs:ver:{roomId}` → `GET` data key for that version; miss returns a ticket for `chat:msgs:{roomId}:v{ver}:first:{limit}`. `store`: `SET key json EX 60`. `invalidate`: `INCR chat:msgs:ver:{roomId}`, then `EXPIRE` that key to 1 day so idle rooms do not leave version keys forever (safe: data keys live 60 s, so by the time a version key expires and restarts at 0, no data key under an old version is left). Register `MessagePageCache` as a provider in `RoomsModule`; in `sendMessage` call `await this.pageCache.invalidate(roomId)` right after `message.create` and before the Redis publish.
- [ ] **Step 5: Run** `npx jest` at the repo root — Expected: PASS (all existing specs too).
- [ ] **Step 6: Commit** `feat(chat-service): cache-aside the first page of getMessages with versioned keys`.

---

### Task 8: Smoke test and final verification

**Files:**
- Create: `scripts/smoke-phase8.sh`

- [ ] **Step 1: Write `scripts/smoke-phase8.sh`** modelled on `scripts/smoke-phase7.sh`: boot auth(3010), chat(3000), gateway(3020, `SEARCH_SERVICE_URL=http://localhost:3040`), notification if the phase-6 smoke does, and search-service(3040, `ES_INDEX=messages_smoke`, `ES_URL`, `CHAT_SERVICE_URL`, `AUTH_JWKS_URL`); register A and B; A creates a room, B joins; checks (each via `check`, polling with a bounded loop, no fixed sleeps): (1) A sends "xin chào buổi sáng" → `GET /rooms/$ROOM/search?q=chao%20buoi` through the gateway finds it for A (accent-insensitive); (2) a **solo room** message is searchable (single-member room); (3) C (non-member) gets 403; (4) no token gets 401; (5) `q=` empty gets 400; (6) `getMessages` first page twice, then `redis-cli -n 0 --scan --pattern 'chat:msgs:*'` shows a data key; sending a new message makes the next first page contain it.
- [ ] **Step 2: Build everything:** `npm run build` at root and in `gateway`, `auth-service`, `notification-service`, `analytics-service`, `search-service`.
- [ ] **Step 3: Run all suites:** `npx jest` at root and in each service (`gateway`, `auth-service`, `notification-service`, `analytics-service`, `search-service`); `npm run typecheck` where defined — Expected: all PASS.
- [ ] **Step 4: Run** `./scripts/test-infra.sh && ./scripts/smoke-phase8.sh` — Expected: every line `ok`, exit 0.
- [ ] **Step 5: Commit** `chore: add Phase 8 smoke test`.
