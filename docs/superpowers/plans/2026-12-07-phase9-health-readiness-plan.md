# Phase 9 — Health/readiness for all 6 services Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every service exposes `GET /health/live` and `GET /health/ready`; `/ready` really pings the dependencies the service uses and returns `503` when one is down or hangs. Consumer "is consuming" state becomes truthful across reconnects. Shutdown and correlation-id behaviour are pinned by tests, and the docs that describe the old state are corrected.

**Architecture:** Each service gets a small self-contained `health/` module (copied per service, per the repo's "services are independent" convention, no `@nestjs/terminus`): a `runChecks()` runner that runs named checks in parallel, each raced against a timeout, plus a controller. A consumer is "consuming" only when its consume handle belongs to the broker's *current* channel, so a lost connection flips it to `false` with no extra bookkeeping. notification-service (currently no HTTP) gains a tiny HTTP listener used only for health.

**Tech Stack:** NestJS 10, Prisma, `ioredis`, `amqplib`, `@elastic/elasticsearch` 8, Jest (real Postgres, Redis, RabbitMQ, ES; fault injection only to break a dependency).

**Spec:** `docs/superpowers/specs/2026-12-07-phase9-health-readiness-design.md`

## Global Constraints

- Endpoints: `GET /health/live` → `200 {"status":"ok"}`; `GET /health/ready` → `200` when all checks pass, else `503`; body is always `{"status":"ok"|"unavailable","checks":{"<name>":"up"|"down"}}` — only `up`/`down`, **never** error messages, URLs or secrets (details go to the log).
- Checks run in parallel; each has its own timeout, default **2000 ms**, env `HEALTH_CHECK_TIMEOUT_MS` (positive integer). A timed-out check is `down`.
- `/live` checks nothing but that the process answers. No auth on either endpoint.
- Checks per service (names are exact): chat `postgres`,`redis`,`rabbitmq`; auth `postgres`; gateway `redis`; analytics `postgres`,`rabbitmq`; search `elasticsearch`,`rabbitmq`; notification `redis`,`rabbitmq`. Gateway does **not** check JWKS.
- For consumers, `rabbitmq` = the broker has a channel **and** `channel.consume` has returned on that same channel.
- notification-service HTTP listener: env `HEALTH_PORT`, default **3050**; no business routes.
- No `Co-Authored-By` or any AI attribution in commits (user's standing rule).
- Real services in tests; the only allowed fault injection is breaking/hanging a dependency. Never delete or stop containers the test did not start itself, outside the smoke script's named ones.
- Service ports: chat 3000, auth 3010, gateway 3020, analytics 3030, search 3040, notification health 3050.

## Review Focus

- A hung dependency (accepts the TCP connection, never replies) must not hang `/ready`: expect `503` within roughly the timeout. Pinned in Task 2.
- `/live` stays `200` while every dependency is down. Pinned in Task 2.
- Body never contains the connection string, host, or raw error text. Pinned in Task 2.
- After the broker connection drops, `isConsuming()` is `false` immediately and `true` again only once consuming resumes (the old `SearchConsumer.current` bug). Pinned in Task 1.
- `/health/*` on the gateway is answered by the gateway, not proxied upstream. Pinned in Task 3.
- A message being processed when SIGTERM arrives is finished and acked, not lost. Pinned in Task 6.

## File Structure

Per service (path prefix is `src/` for chat-service, `<service>/src/` for the others):

- `health/health.ts` — `HealthCheck`, `runChecks`, `HEALTH_CHECK_TIMEOUT_MS` parsing.
- `health/health.controller.ts` — the two routes.
- `health/health.module.ts` — wires the service-specific checks.
- `health/health.spec.ts` — real-dependency tests.
- chat-service only also needs nothing else; consumer services touch `broker/broker.service.ts` and `consumer/*.consumer.ts` (Task 1).
- notification-service: `src/main.ts` switches from `createApplicationContext` to `create` + `listen`.
- `scripts/smoke-phase9.sh`.

---

### Task 1: Truthful consume state (search, analytics, notification)

**Files:**
- Modify: `search-service/src/broker/broker.service.ts`, `analytics-service/src/broker/broker.service.ts`, `notification-service/src/broker/broker.service.ts`
- Modify: `search-service/src/consumer/search.consumer.ts`, `analytics-service/src/consumer/analytics.consumer.ts`, `notification-service/src/consumer/notification.consumer.ts`
- Test: the three `*.lifecycle.spec.ts` files

**Interfaces:**
- Produces, on each `BrokerService`: `currentChannel(): amqp.ConfirmChannel | undefined` (the channel currently held, `undefined` while disconnected).
- Produces, on each consumer: `isConsuming(): boolean` — `true` iff `this.current` is set **and** `this.current.channel === this.broker.currentChannel()`. (Search already has `isConsuming()`; analytics and notification gain it; all three share this definition.)

- [ ] **Step 1: Write the failing tests** (one per service, in its `*.lifecycle.spec.ts`), named `isConsuming follows the connection: true, false after the connection drops, true again after reconnect`. Use a harness with a long enough `reconnectDelayMs` (e.g. 1500) so the `false` window is observable. Steps in the test: wait until `isConsuming()` is `true`; call `broker.restart()`; `waitFor(() => !consumer.isConsuming())`; then `waitFor(() => consumer.isConsuming())`. Assert each transition; the middle `false` is the regression for the stale-`current` bug.
- [ ] **Step 2: Run** the three specs (`npx jest <file>` in each service); expect FAIL (analytics/notification: `isConsuming` not a function; search: stays `true`).
- [ ] **Step 3: Implement** `currentChannel()` in the three broker services (returns the private `channel`) and `isConsuming()` in the three consumers per the Interfaces block. Inject `BrokerService` where not already injected (all three already have it). Do not change shutdown behaviour.
- [ ] **Step 4: Run** the three specs plus each service's full suite; expect all PASS.
- [ ] **Step 5: Commit** — `fix: make isConsuming follow the broker channel in all consumers`.

---

### Task 2: chat-service health (defines the pattern)

**Files:**
- Create: `src/health/health.ts`, `src/health/health.controller.ts`, `src/health/health.module.ts`, `src/health/health.spec.ts`
- Modify: `src/app.module.ts` (import `HealthModule`)

**Interfaces:**
- Produces in `health.ts`:
  - `type HealthCheck = { name: string; run: () => Promise<void> }` (resolves = up; rejects = down).
  - `type HealthReport = { status: 'ok' | 'unavailable'; checks: Record<string, 'up' | 'down'> }`.
  - `runChecks(checks: HealthCheck[], timeoutMs: number, onFailure?: (name: string, err: unknown) => void): Promise<HealthReport>` — parallel, per-check timeout (clears its timer), never throws.
  - `healthTimeoutMs(env = process.env): number` — parses `HEALTH_CHECK_TIMEOUT_MS`, default 2000, throws on a non-positive-integer value.
- Produces `HealthController`: `GET health/live`, `GET health/ready` (503 via `ServiceUnavailableException`-style response that still returns the report body — the body must be the `HealthReport`, not Nest's default error shape).
- chat checks: `postgres` = `prisma.$queryRaw\`SELECT 1\``; `redis` = `redis.ping()` expecting `'PONG'`; `rabbitmq` = rejects unless `EventPublisher.isConnected()`.

- [ ] **Step 1: Write failing tests in `health.spec.ts`** (Nest app with the real `AppModule`-style wiring, real Postgres/Redis/RabbitMQ from `.env.test`, HTTP via supertest):
  - `ready returns 200 and all checks up when dependencies are healthy`.
  - `ready returns 503 with the failing check down` — three cases: Prisma pointed at a closed port; Redis client `.disconnect()`ed; RabbitMQ publisher with no channel. Assert only that check is `down` and `status` is `unavailable`.
  - `a dependency that hangs does not hang ready`: point Redis at a local TCP server that accepts and never replies, `HEALTH_CHECK_TIMEOUT_MS=300`; assert `503` and elapsed < 1500 ms.
  - `live stays 200 when every dependency is down`.
  - `ready body contains no connection string, host or error text`: break each dependency, `JSON.stringify(body)` must not match `/localhost|redis:\/\/|postgres|ECONN|Error/i` except the literal check names `postgres`, `redis`, `rabbitmq` (assert on the values, and that keys are exactly the three names).
  - `runChecks` unit cases: empty list → `ok`; a throwing check is `down` and `onFailure` is called with its name; timers do not leak (use `--detectOpenHandles` clean run).
- [ ] **Step 2: Run** `npx jest src/health` ; expect FAIL (module missing).
- [ ] **Step 3: Implement** the files per Interfaces. The controller logs each failure at `warn` (`health check <name> failed: <message>`) via `onFailure`; the response never includes the message.
- [ ] **Step 4: Run** `npx jest src/health` then the full root suite; expect PASS.
- [ ] **Step 5: Commit** — `feat(chat-service): add live and ready health endpoints`.

---

### Task 3: auth-service and gateway health

**Files:**
- Create: `auth-service/src/health/*`, `gateway/src/health/*` (same four files as Task 2, copied; adjust checks)
- Modify: `auth-service/src/app.module.ts`, `gateway/src/app.module.ts` (HealthController registered **before** `ProxyController` in `controllers`/imports)

**Interfaces:**
- Consumes: the `health.ts` contract from Task 2 (copy verbatim; no cross-package import).
- auth checks: `postgres`. Gateway checks: `redis` (`REDIS` token).

- [ ] **Step 1: Write failing tests** mirroring Task 2 for the dependencies each service has (healthy → 200; each dependency broken → 503 with that check `down`; hung Redis in gateway → 503 within timeout; `live` 200 with dependencies down; body leaks nothing). Plus gateway-only: `GET /health/ready on the gateway is answered by the gateway, not proxied` — start a stub upstream for chat/auth that records requests; after calling `/health/ready` and `/health/live` the stub saw **zero** requests.
- [ ] **Step 2: Run** each service's health spec; expect FAIL.
- [ ] **Step 3: Implement** per Task 2's pattern.
- [ ] **Step 4: Run** the two services' full suites; expect PASS.
- [ ] **Step 5: Commit** — `feat(auth-service,gateway): add live and ready health endpoints`.

---

### Task 4: analytics-service and search-service health

**Files:**
- Create: `analytics-service/src/health/*`, `search-service/src/health/*`
- Modify: both `app.module.ts`

**Interfaces:**
- Consumes: `health.ts` contract (Task 2), `consumer.isConsuming()` (Task 1).
- analytics checks: `postgres` (`$queryRaw SELECT 1`), `rabbitmq` (rejects unless `AnalyticsConsumer.isConsuming()`).
- search checks: `elasticsearch` (`client.ping()`; a `false` or throw = down; the client already has `requestTimeout` 5000 — the health timeout still bounds it), `rabbitmq` (rejects unless `SearchConsumer.isConsuming()`).

- [ ] **Step 1: Write failing tests**: as Task 2 for each dependency; RabbitMQ case = `broker.restart()` with long `reconnectDelayMs`, expect `rabbitmq` `down` while disconnected and back to `up` (poll with `waitFor`) after reconnect, overall `200` again; ES case = client pointed at a closed port, and a hung ES (accepts, never replies); `live` stays 200; no leakage.
- [ ] **Step 2: Run**; expect FAIL.
- [ ] **Step 3: Implement** per pattern.
- [ ] **Step 4: Run** both full suites; expect PASS.
- [ ] **Step 5: Commit** — `feat(analytics-service,search-service): add live and ready health endpoints`.

---

### Task 5: notification-service health with a health-only HTTP listener

**Files:**
- Create: `notification-service/src/health/*`
- Modify: `notification-service/src/main.ts` (use `NestFactory.create`, `enableShutdownHooks()`, `listen(Number(process.env.HEALTH_PORT ?? 3050))`, keep the `bootstrap().catch(...)` exit-on-failure), `notification-service/src/app.module.ts`, `notification-service/src/config.ts` (add `healthPort`, positive integer, default 3050, only if config is where ports are read; otherwise read env in `main.ts` and say so in the commit)

**Interfaces:**
- Consumes: `health.ts` contract, `NotificationConsumer.isConsuming()` (Task 1).
- checks: `redis` (`REDIS` token `.ping()`), `rabbitmq` (rejects unless `isConsuming()`).

- [ ] **Step 1: Write failing tests**: as Task 4 (Redis broken / hung, RabbitMQ drop and recovery, `live` 200, no leakage). Add `the only HTTP surface is /health`: `GET /` and `GET /rooms` return `404`.
- [ ] **Step 2: Run**; expect FAIL.
- [ ] **Step 3: Implement.** Verify the existing lifecycle specs (graceful shutdown finishing the in-flight message) still pass with the HTTP listener present.
- [ ] **Step 4: Run** the full notification-service suite (2 tests needing `rabbitmqctl` stay skipped as before); expect PASS.
- [ ] **Step 5: Commit** — `feat(notification-service): add health endpoints on a health-only HTTP listener`.

---

### Task 6: Pin graceful shutdown and correlation-id end to end

**Files:**
- Test: `analytics-service/src/consumer/analytics.lifecycle.spec.ts`, `search-service/src/consumer/search.lifecycle.spec.ts` (add the in-flight case already present in `notification.lifecycle.spec.ts`), and `scripts/smoke-phase9.sh` (correlation check, Task 7)
- Modify: only if the audit finds cleanup outside Nest lifecycle hooks (record it in the commit message).

- [ ] **Step 1: Audit** all six services: confirm each cleans up only through Nest hooks (`OnApplicationShutdown`/`beforeApplicationShutdown`/`OnModuleDestroy`) and each `main.ts` calls `enableShutdownHooks()`. List findings in the task report; fix any deviation.
- [ ] **Step 2: Write failing/new tests** for analytics and search, modelled on `notification.lifecycle.spec.ts` ("graceful shutdown finishes the in-flight message, acknowledges it and does not redeliver"): hold a message in the handler (slow ES/DB via a controllable stub of the *call*, e.g. an index/repository wrapper that waits on a promise), call `app.close()`, release it, assert the effect is persisted, the message is acked, and the queue is empty after restart.
- [ ] **Step 3: Run**; expect the new tests to PASS if behaviour already holds (that is the point of a pin) — to prove they bite, temporarily remove the `await Promise.allSettled([...this.inflight])` line in each consumer, confirm the test FAILS, then restore it. Record this mutation check in the report.
- [ ] **Step 4: Run** both suites in full; expect PASS.
- [ ] **Step 5: Commit** — `test: pin graceful shutdown of the analytics and search consumers`.

---

### Task 7: Smoke test (`scripts/smoke-phase9.sh`)

**Files:**
- Create: `scripts/smoke-phase9.sh` (same style as `smoke-phase8.sh`: boots services, `check()` helper, ports from Global Constraints, cleanup trap)

- [ ] **Step 1: Write the script.** Boot auth, chat, gateway, analytics, search, notification (notification with `PUSH_WEBHOOK_URL` pointing at `scripts/smoke-sink.js`, as in smoke-phase6). Checks:
  - `live` and `ready` are `200` on all six ports (poll up to 30 s for ready).
  - Correlation: register/login, create a room with a second member, send a message through the gateway with `x-correlation-id: smoke9-corr`; assert that string appears in chat, search, analytics and notification logs (poll, no fixed sleep).
  - Fault: require env `REDIS_CONTAINER` and `RABBITMQ_CONTAINER` (fail loudly with a usage message if unset — do not silently skip). `docker stop $REDIS_CONTAINER`: gateway and notification `ready` become `503` (poll), and **every** service's `live` stays `200`; `docker start` it: back to `200`. Repeat with `RABBITMQ_CONTAINER` for chat, analytics, search, notification. Always restart containers in the `cleanup` trap.
  - Final: no `error|exception` lines other than the expected connection warnings (grep with a documented allowlist).
- [ ] **Step 2: Run** it against the Docker dev infra with the two container names; expect all `ok`. Fix script bugs only; if a service bug appears, stop and report.
- [ ] **Step 3: Commit** — `chore: add Phase 9 smoke test`.

---

### Task 8: Correct the affected docs and write the Phase 9 explain

**Files:**
- Modify: `docs/superpowers/specs/2026-10-10-realtime-chat-v2-roadmap-design.md` (row 9 and "Ngoài phạm vi": record the real scope — health/readiness, shutdown pin, correlation pin done; deploy-with-rollback deferred, and replace "Chưa xác định quy mô Phase 9")
- Modify: `docs/superpowers/explain/2026-12-02-phase7-analytics-read-receipts-explain.md` (limit #4: health/readiness now done in Phase 9; DLQ metrics still open)
- Modify: `docs/superpowers/explain/2026-12-07-phase8-search-service-cache-aside-explain.md` (limit #6 `SearchConsumer.current` fixed in Phase 9; limit #13 health done, DLQ metrics open)
- Modify: `docs/superpowers/specs/2026-12-02-phase7-analytics-read-receipts-design.md` line ~50 and `docs/superpowers/specs/2026-12-07-phase8-search-service-cache-aside-design.md` line ~41 (the "Health/readiness (Phase 9)" non-goal gets a one-line "done in Phase 9" note)
- Modify: `docs/superpowers/explain/2026-11-08-phase6-rabbitmq-notification-explain.md` (the consumer section: note that notification-service now has a health-only HTTP listener; keep the application-context explanation correct for what the service does)
- Create: `docs/superpowers/explain/2026-12-07-phase9-health-readiness-explain.md` — Vietnamese, same structure as `phase8-explain` (problem, concepts, overview, one section per task, decision table, failure scenarios, known limits, self-test), based on the **real code**.

- [ ] **Step 1:** Grep `docs/` for other mentions (`health`, `readiness`, `isConsuming`, `Phase 9`, `createApplicationContext`) and list every hit; edit only where the statement is now false or has a forward pointer to Phase 9. Do not rewrite history in plans/ledgers (they record what was true then).
- [ ] **Step 2:** Edit the files above; each edit is a short, dated note (`(Phase 9: …)`), not a rewrite.
- [ ] **Step 3:** Write the explain doc. Known limits to list: no DLQ metrics; no deploy/rollback; gateway ready ignores JWKS (cold-start window); chat `rabbitmq` check can pull chat out of rotation when only RabbitMQ is down; ES/Redis fault injection in tests is by breaking the client, the real stop/start is only in the smoke script.
- [ ] **Step 4:** Check that every relative link in the edited and new docs resolves (`ls` each target).
- [ ] **Step 5: Commit** — `docs: record Phase 9 scope and update statements it makes obsolete`, then a second commit `docs: add Phase 9 explain (Vietnamese)`.
