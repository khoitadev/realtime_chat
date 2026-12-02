# Phase 7 — Execution Ledger

Plan: `2026-12-02-phase7-analytics-read-receipts-plan.md` · Spec: `../specs/2026-12-02-phase7-analytics-read-receipts-design.md`

Rulings = technical decisions made without asking (allowed by the task brief). Every Ruling records the reason.

## Rulings

| # | Ruling | Reason |
|---|---|---|
| P7-R1 | Phase 7 is developed on branch `phase-7-analytics-read-receipts`, created from `master`. | Branch-per-phase convention. The work was first done uncommitted on `master` and moved to the branch before any commit; the plan was written after the code (noted in the plan). |
| P7-R2 | The roadmap's Phase 7 ("compare `readAt` before overwriting") presumes read receipts, which did not exist. Phase 7 therefore also adds `POST /rooms/:id/read` and the `message.read` event in chat-service, with "read up to message X" semantics. | User decision (option 1 + "read up to X"). |
| P7-R3 | The read pointer is ordered by message position `(createdAt, id)`, not by `readAt`. `readAt` is server time and informational. | `readAt` depends on clocks of several instances, and reading an older message after a newer one would still move the pointer back. |
| P7-R4 | The conditional write is one SQL statement (`INSERT ... ON CONFLICT DO UPDATE ... WHERE old < new`) via `$executeRaw`; Prisma's `upsert` cannot express the condition. | Atomic at the database; no read-compare-write race, no locks, no dedupe table. |
| P7-R5 | analytics-service keeps no processed-events table: the message insert is `ON CONFLICT DO NOTHING` and the pointer write is monotonic, so both are idempotent and order-independent. | A dedupe table could drift from the side-effect and adds nothing here. |
| P7-R6 | Consumer `prefetch` is 10 (config `PREFETCH`), unlike notification-service's 1. | The handlers are safe under concurrency on purpose; `prefetch=1` would hide the problem instead of solving it. |
| P7-R7 | Timestamps are passed to SQL as strict ISO-UTC strings cast to `timestamp(3)`, and `parseEvent` rejects any other date format. | The cast drops the `Z` instead of applying the session time zone; offsets or formats Postgres reads differently would corrupt the ordering. |
| P7-R8 | `message.read` carries `messageCreatedAt`; `message.created` gains `data.createdAt` (additive, still v1). | The consumer must not depend on having seen `message.created` first (events can be reordered or lost). notification-service ignores the extra field (its 75 tests pass). |
| P7-R9 | analytics-service has its own retry topology: one TTL queue + DLQ, max 3 attempts, dead-lettering via the default exchange. | Idempotent side-effects do not need notification's three tiers; the default-exchange trick (P6-R3) is kept so notification-service never gets retried duplicates (tested). |
| P7-R10 | The stats API is internal (`x-internal-secret`, timing-safe compare) and not routed by the gateway. | A public route would need cross-service membership checks. `POST /rooms/:id/read` already goes through the existing gateway `rooms/*` proxy. |
| P7-R11 | Test infrastructure for this session ran in Docker (postgres:16, redis:7, rabbitmq:3.12 on the default ports); the repo's native-install `test-infra.sh` was extended (analytics DBs and `.env.test`) but not run. | This machine has Docker and no native Postgres/Redis/RabbitMQ. Real services, no mocks. |
| P7-R12 | Root `tsconfig.json` / `tsconfig.build.json` exclude `analytics-service`. | With its `node_modules` present TypeScript loaded two copies of `@nestjs/common` and the chat-service specs failed to compile. |
| P7-R13 | `rooms.service.spec`: the older "broker unavailable" test now uses `simulateBrokerDown`, which restores the publisher channel. | It left `channel = undefined` for later tests; it only went unnoticed because it was the last test. |
| P7-R14 | The ordering guarantee was verified with a mutation: removing the `WHERE` of the upsert makes 6 tests fail. | Proves the tests actually guard the behaviour. |
| P7-R15 | Known limitations accepted (not fixed): members who never read are absent from `readers` (no `unreadCount`); `message.created` is not published for single-member rooms (Phase 6), so analytics does not count those messages; no web UI for read receipts; no health/metrics (Phase 9). | Scope of this phase; documented in the spec. |

## Task status

| Task | Status | Notes |
|---|---|---|
| 1 Event contract + generalized publisher | done | |
| 2 `POST /rooms/:id/read` | done | |
| 3 Scaffold analytics-service, config, Prisma schema | done | |
| 4 Event schema validation | done | |
| 5 `AnalyticsRepository` (monotonic pointer) | done | |
| 6 Topology, broker, consumer, app wiring, stats API | done | Former Task 7 (stats API) merged: the consumer specs need `AppModule`. |
| 7 Infrastructure, smoke test, final verification | done | root 105, analytics-service 51, notification-service 75 (2 skipped); smoke all ok |
