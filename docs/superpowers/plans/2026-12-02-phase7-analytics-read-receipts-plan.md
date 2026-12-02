# Phase 7 — analytics-service + read receipts Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

> **Note (written after the fact):** the implementation was done before this plan existed; the
> plan was added afterwards to match the branch-per-phase convention. Every task below is
> marked with what was actually built and how it was verified.

**Goal:** Add a "read up to message X" receipt to chat-service (`POST /rooms/:roomId/read` → `message.read` event) and a second consumer, `analytics-service`, whose read pointer is **monotonic**: concurrent, out-of-order or replayed events can never move it backwards.

**Architecture:** chat-service validates the request (member, message belongs to room) and publishes `message.read` best-effort through a generalized `EventPublisher` (routing key = event type). `analytics-service/` is a NestJS app (internal HTTP + AMQP consumer + Prisma `analytics_db`). All writes are idempotent and order-independent: `AnalyticsMessage` insert is `ON CONFLICT DO NOTHING`; the `ReadState` upsert is a single SQL statement whose `DO UPDATE ... WHERE (old position) < (new position)` compares `(messageCreatedAt, messageId)`. The consumer therefore runs with `prefetch=10`. Retry = one TTL queue dead-lettering through the default exchange back to `analytics.work`, then a DLQ.

**Tech Stack:** NestJS 10, Prisma 5 (raw SQL for the conditional upsert), `amqplib`, Postgres 16, RabbitMQ 3.12, Jest (real Postgres + real RabbitMQ).

**Spec:** `docs/superpowers/specs/2026-12-02-phase7-analytics-read-receipts-design.md`

## Global Constraints

- Work on branch `phase-7-analytics-read-receipts` (from `master`). Never push to `master`.
- TDD with real I/O: real Postgres, real RabbitMQ, real HTTP. Never mock the broker or Prisma. (The consumer specs spy on the repository only to inject a database failure.)
- **Never add a `Co-Authored-By` line (or any Claude/AI attribution) to a git commit message.**
- `message.read` v1: `{ eventId, type, version: 1, occurredAt, correlationId, data: { roomId, userId, messageId, messageCreatedAt, readAt } }`. `message.created` gains `data.createdAt` (additive, still v1).
- Ordering key is the message position `(createdAt, id)`, never `readAt`. `readAt` is server time, informational.
- Timestamps cross the SQL boundary as strict ISO-UTC strings cast to `timestamp(3)` (parser rejects anything else).
- analytics-service topology: queue `analytics.work` bound to `message.created` + `message.read`; `analytics.retry` (TTL, dead-letter via default exchange); `analytics.dlq`. Schema-invalid → DLQ immediately; processing error → retry up to `MAX_ATTEMPTS` (3) then DLQ.
- The stats API is internal (`x-internal-secret`), not routed by the gateway.
- Tests run serially (`maxWorkers: 1`); RabbitMQ vhost `chat_test`; Postgres DBs `chat_test`, `analytics_test`.
- Out of scope: web UI, unread for never-read members, health/metrics (Phase 9), outbox, `message.created` for single-member rooms.

---

## File Structure

```
analytics-service/                           # NEW
├── package.json  tsconfig*.json  nest-cli.json  jest.config.js
├── prisma/{schema.prisma, migrations/20261202000000_init/migration.sql}
├── src/{main.ts, app.module.ts, config.ts(+spec), config.module.ts}
│   ├── prisma/{prisma.service.ts, prisma.module.ts}
│   ├── events/{event.schema.ts, event.schema.spec.ts}
│   ├── analytics/{analytics.repository.ts, analytics.repository.spec.ts}
│   ├── broker/{topology.ts, topology.spec.ts, broker.service.ts}
│   ├── consumer/{analytics.consumer.ts, analytics.consumer.spec.ts, analytics.lifecycle.spec.ts}
│   └── stats/{stats.controller.ts, stats.controller.spec.ts, internal-secret.guard.ts}
└── test/{jest.env.ts, db-cleanup.ts, broker.ts, harness.ts}

src/messaging/{events.ts, event.publisher.ts}   (+ specs)   # MODIFY
src/rooms/{rooms.service.ts, rooms.controller.ts, dto/mark-read.dto.ts}  (+ specs)   # MODIFY/NEW
test/amqp.ts  tsconfig.json  tsconfig.build.json  docker-compose.yml
scripts/test-infra.sh  scripts/smoke-phase7.sh
```

---

### Task 1: Event contract and generalized publisher (chat-service)

- [x] **Step 1:** Tests first in `src/messaging/events.spec.ts`: `message.created` carries `data.createdAt`; `buildMessageReadEvent` builds a v1 event with `messageCreatedAt`/`readAt`.
- [x] **Step 2:** Implement `MessageReadEvent`, `ChatEvent`, `buildMessageReadEvent`; `EventPublisher.publish()` uses `event.type` as routing key; keep `publishMessageCreated`, add `publishMessageRead`. `test/amqp.ts#listenForEvents` takes routing keys.
- [x] **Step 3:** `npx jest src/messaging` — pass.

### Task 2: `POST /rooms/:roomId/read` (chat-service)

- [x] **Step 1:** Tests first: `RoomsService.markRead` (publishes with message position; 403 non-member; 404 unknown message; 404 message of another room, nothing published; still succeeds with broker down) and controller (201 with JWT, 400 without `messageId`, 401 with internal headers only).
- [x] **Step 2:** `MarkReadDto`, `RoomsService.markRead`, controller route (JWT only, sanitized `X-Correlation-Id`).
- [x] **Step 3:** Fix the shared-state test bug: `simulateBrokerDown` restores the publisher channel (an older spec left it `undefined`).
- [x] **Step 4:** `npx jest` (root) — 105 pass; `npx tsc --noEmit` clean. Root tsconfigs exclude `analytics-service`.

### Task 3: Scaffold analytics-service, config, Prisma schema

- [x] **Step 1:** `package.json`, tsconfig, jest config, `test/jest.env.ts`; `config.ts` + `config.spec.ts` (defaults, overrides, required, bad values).
- [x] **Step 2:** `schema.prisma` (`AnalyticsMessage`, `ReadState`) and hand-written migration; verified with `prisma migrate diff` (no difference).

### Task 4: Event schema validation

- [x] Tests then `parseEvent` for both event types: ignores extra fields, rejects bad JSON/type/version/correlation id/non-strict-ISO dates.

### Task 5: `AnalyticsRepository` — the monotonic pointer

- [x] **Step 1:** Tests first against real Postgres: idempotent insert; first read; advance; **late older read ignored**; later `readAt` of an older message does not win; replay keeps the first `readAt`; tie on equal `createdAt` broken by id; per-user/per-room isolation; 40 reads shuffled and run concurrently end at the newest; `getRoomStats` unread counts (own messages excluded, id tie-break).
- [x] **Step 2:** Implement `recordMessageCreated`, `recordRead` (single conditional upsert), `getRoomStats`.
- [x] **Step 3:** Mutation check: removing the `WHERE` of the upsert turns 6 tests red; restored.

### Task 6: Topology, `BrokerService`, `AnalyticsConsumer`, app wiring and internal stats API (real RabbitMQ)

- [x] **Step 1:** `topology.spec` — queues declared idempotently; only `message.created`/`message.read` routed; a retried message returns to the work queue only (a second consumer of `chat.events` gets no duplicate).
- [x] **Step 2:** `analytics.consumer.spec` — applies both events; 30 reads published newest-first with `prefetch=10` end at the newest; triple delivery is a no-op and keeps the first `readAt`; invalid events → DLQ with `x-reason`; transient DB failure → retry then success; persistent failure → DLQ after `MAX_ATTEMPTS`.
- [x] **Step 3:** `analytics.lifecycle.spec` — starts with no broker, connects when it appears and consumes; clean shutdown while idle.
- [x] **Step 4 (stats API, wired in `AppModule`/`main.ts`):** `InternalSecretGuard` (timing-safe) + `GET /rooms/:roomId/stats`; spec covers 401 variants and an end-to-end broker → stats flow with unread dropping to 0.

### Task 7: Infrastructure, smoke test and final verification

- [x] **Step 1:** `scripts/test-infra.sh` creates `analytics_dev/analytics_test` and `analytics-service/.env.test`; `docker-compose.yml` gains two analytics Postgres services.
- [x] **Step 2:** `scripts/smoke-phase7.sh` boots auth, chat, gateway and analytics; read via the gateway; unread 2 → 0; stale read keeps pointer; 403/404/400/401; correlation id reaches analytics.
- [x] **Step 3:** Full runs: root 105, analytics-service 51, notification-service 75 (2 skipped) — all green; smoke all `ok`.
- [x] **Step 4:** Spec completion criteria ticked.
