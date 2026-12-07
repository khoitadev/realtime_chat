# Phase 9 — Giải thích chi tiết: health/readiness cho cả 6 service, chốt shutdown và correlation-id

> Bản đọc hiểu của plan
> [`2026-12-07-phase9-health-readiness-plan.md`](../plans/2026-12-07-phase9-health-readiness-plan.md)
> (spec: [`design`](../specs/2026-12-07-phase9-health-readiness-design.md)).
>
> Tài liệu này giải thích dựa trên **code thật** trên nhánh `phase-9-health-readiness`: `*/src/health/*`,
> `*/src/consumer/consumer.module.ts`, `isConsuming()` của ba consumer, `currentChannel()` của ba
> `BrokerService`, `*/src/redis/close-redis.ts`, `gateway/src/realtime/events.gateway.ts` và
> `scripts/smoke-phase9.sh`.
>
> Phase 9 chạm vào cả sáu service, nên nên đọc trước
> [`phase6-explain`](./2026-11-08-phase6-rabbitmq-notification-explain.md) (BrokerService, consumer, shutdown),
> [`phase7-explain`](./2026-12-02-phase7-analytics-read-receipts-explain.md) và
> [`phase8-explain`](./2026-12-07-phase8-search-service-cache-aside-explain.md) (consumer song song, `isConsuming()`).
> Ở đây chỉ giải thích **phần mới**.

---

## Mục lục

0. [Bài toán Phase 9 giải quyết](#0-bài-toán-phase-9-giải-quyết)
1. [Khái niệm cần nắm](#1-khái-niệm-cần-nắm)
2. [Bức tranh tổng thể](#2-bức-tranh-tổng-thể)
3. [Task 1 — `isConsuming()` nói thật](#task-1--isconsuming-nói-thật)
4. [Task 2 — chat-service: khuôn mẫu health](#task-2--chat-service-khuôn-mẫu-health)
5. [Task 3 — auth-service và gateway](#task-3--auth-service-và-gateway)
6. [Task 4 — analytics-service và search-service](#task-4--analytics-service-và-search-service)
7. [Task 5 — notification-service: listener HTTP chỉ cho health](#task-5--notification-service-listener-http-chỉ-cho-health)
8. [Task 6 — Rà soát shutdown: một lỗi treo thật](#task-6--rà-soát-shutdown-một-lỗi-treo-thật)
9. [Task 7 — Smoke test](#task-7--smoke-test)
10. [Bảng so sánh sáu service](#bảng-so-sánh-sáu-service)
11. [Bảng quyết định thiết kế](#bảng-quyết-định-thiết-kế)
12. [Chuyện gì xảy ra khi… (kịch bản lỗi)](#chuyện-gì-xảy-ra-khi-kịch-bản-lỗi)
13. [Giới hạn đã biết](#giới-hạn-đã-biết)
14. [Tự kiểm tra](#tự-kiểm-tra)

---

## 0. Bài toán Phase 9 giải quyết

Roadmap ghi Phase 9 gồm bốn mục cross-cutting. Phase 9 làm **ba mục đầu** và **hoãn mục thứ tư**
(deploy có rollback — repo chưa có Dockerfile/CI để deploy):

1. `/health` thành **readiness check thật** ở cả sáu service.
2. **Graceful shutdown** nhất quán — xác nhận bằng test.
3. **Correlation-id** xuyên suốt — khoá bằng kiểm tra đầu-cuối.

Trước Phase 9, **không service nào có endpoint health**. Một orchestrator (Kubernetes, load balancer…)
không có cách nào hỏi "service này còn sống không?" và "service này có nhận việc được không?".

| Lỗi bản gốc (Fix #7, #8) | Cách làm đúng ở Phase 9 |
|---|---|
| `/health` luôn trả 200 dù Postgres/Redis/RabbitMQ chết | `/health/ready` ping thật từng dependency, có timeout, trả **503** kèm trạng thái từng check |
| Liveness và readiness lẫn nhau: dependency chết làm orchestrator **restart** cả service | `/health/live` không ping gì; chỉ `/health/ready` phụ thuộc dependency |
| Abstraction shutdown chết (`ShutdownService`) | Cleanup chỉ nằm trong hook của Nest + `enableShutdownHooks()`; khoá bằng test |

Các **anti-goal** (thất bại dù test xanh):

- `/ready` báo 200 trong khi một dependency bắt buộc đã chết.
- Một dependency **treo** làm `/ready` treo theo.
- `/live` phụ thuộc dependency.
- Body health lộ chuỗi kết nối, mật khẩu, hay message lỗi thô.
- Mất message vì shutdown giữa lúc đang xử lý.

Trong lúc làm, Phase 9 còn tìm ra và sửa **hai lỗi thật** mà không ai yêu cầu trước: `isConsuming()` báo sai
sau reconnect (Task 1) và **shutdown treo vĩnh viễn khi Redis chết/treo** (Task 6).

---

## 1. Khái niệm cần nắm

| Thuật ngữ | Giải thích |
|---|---|
| **Liveness** (`/health/live`) | "Process còn trả lời không?" Sai → orchestrator **giết và khởi động lại** process. Vì vậy **không được** phụ thuộc dependency: Redis chết mà restart chat-service thì không chữa được gì |
| **Readiness** (`/health/ready`) | "Có nên gửi request tới instance này không?" Sai → orchestrator **rút khỏi cân bằng tải**, không giết. Đây là chỗ đúng để phản ánh dependency chết |
| **Probe / check** | Một hàm kiểm một dependency: resolve = `up`, reject hoặc quá giờ = `down` |
| **Timeout cho mỗi check** | Dependency *treo* (nhận TCP nhưng không trả lời) nguy hiểm hơn dependency *chết* (từ chối kết nối ngay): không có timeout thì `/ready` treo theo, và chính probe trở thành sự cố |
| **503 Service Unavailable** | Mã HTTP orchestrator hiểu là "chưa sẵn sàng". Body vẫn là báo cáo, để người vận hành biết check nào hỏng |
| **Graceful shutdown** | Khi nhận SIGTERM: ngừng nhận việc mới, làm xong việc đang dở, đóng kết nối, rồi thoát. Phải **có giới hạn thời gian** — orchestrator sẽ SIGKILL nếu quá lâu, và một shutdown treo là một process "zombie" |
| **Nest lifecycle hooks** | `onModuleDestroy` → `beforeApplicationShutdown` → (đóng HTTP/WebSocket) → `onApplicationShutdown`. `app.enableShutdownHooks()` nối SIGTERM/SIGINT vào chuỗi này |
| **ioredis status** | `connecting`, `ready`, `reconnecting`, `end`… Chỉ khi `ready` mới có socket đang nói chuyện được với Redis |
| **Offline queue** (ioredis) | Lệnh gửi khi chưa `ready` được xếp hàng chờ kết nối, không bị từ chối ngay |
| **Correlation-id** | Một id đi theo request qua mọi service (header `x-correlation-id`, field `correlationId` trong event), để nối log của cùng một thao tác |

---

## 2. Bức tranh tổng thể

```
                      orchestrator / load balancer / smoke script
           GET /health/live (không kiểm gì)     GET /health/ready (kiểm dependency, song song, mỗi check ≤ 2000 ms)
                 │                                         │
   ┌─────────────┼─────────────────────────────────────────┼───────────────────────────────┐
   │ chat-service :3000        postgres  redis  rabbitmq (EventPublisher có channel)        │
   │ auth-service :3010        postgres                                                     │
   │ gateway      :3020        redis                       (cố ý KHÔNG kiểm JWKS)           │
   │ analytics    :3030        postgres         rabbitmq (consumer đang consume)            │
   │ search       :3040        elasticsearch    rabbitmq (consumer đang consume)            │
   │ notification :3050*       redis            rabbitmq (consumer đang consume)            │
   └────────────────────────────────────────────────────────────────────────────────────────┘
   * notification-service: listener HTTP chỉ có /health (HEALTH_PORT, mặc định 3050)

   Mỗi service:
     health.ts             ← giống hệt nhau ở 6 service (runChecks, healthTimeoutMs, token DI)
     health.controller.ts  ← giống hệt nhau ở 6 service (GET live, GET ready → 200 | 503)
     health.module.ts      ← RIÊNG từng service: cung cấp HEALTH_CHECKS và HEALTH_TIMEOUT_MS

   Body /health/ready (cả 200 lẫn 503):
     { "status": "ok" | "unavailable", "checks": { "<tên>": "up" | "down" } }
   Lý do lỗi chỉ vào log (warn):  health check redis failed: <message>
```

Ba điểm đáng chú ý:

1. **Chỉ một file khác nhau giữa các service** (`health.module.ts`). Hai file còn lại giống từng byte —
   kiểm bằng `md5sum`. Đây là nếp "copy, không package chung" của repo.
2. **"rabbitmq" có hai nghĩa**: ở chat-service (publisher) là "có channel để publish"; ở ba consumer là
   "consumer đang thật sự đăng ký trên channel hiện tại" — mạnh hơn "broker có kết nối".
3. Readiness của consumer **chỉ đúng khi `isConsuming()` nói thật** → Task 1 phải làm trước.

Các commit của Phase 9 (`git log --oneline master..HEAD`):

| Commit | Nội dung |
|---|---|
| `7f99bc2`, `d8eb08f` | spec, plan |
| `9dd8bd1` | Task 1 — `isConsuming()` theo channel của broker |
| `5a106f8` | Task 2 — chat-service health |
| `f3d9f92` | Task 3 — auth-service, gateway |
| `a0bd7c1` | Task 4 — analytics-service, search-service |
| `8231215` | Task 5 — notification-service, listener chỉ cho health |
| `4c9c079` | Task 6 — `closeRedis()`: shutdown không còn treo khi Redis chết/treo |
| `9c548eb` | Task 6 — test khoá shutdown của consumer analytics/search |
| `52e3085` | Task 6 — giới hạn thời gian dọn presence ở gateway |
| `9acafef` | analytics-service: cổng mặc định 3020 → 3030 |
| `90070c5`, `0c6076e` | Task 7 — smoke test và gia cố phần dọn dẹp |
| `a8ddbfa` | Sau review cuối — listener `'error'` cho mọi client Redis, log lỗi lệnh của adapter (warn có giới hạn tần suất) |

---

## Task 1 — `isConsuming()` nói thật

### 1.1 Lỗi

Cả ba consumer giữ `current = { channel, tag }` — channel đang consume và consumer tag (để hủy lúc
shutdown). `current` được gán khi `channel.consume` trả về, nhưng **không ai xoá nó khi kết nối rớt**.
Search-service (Phase 8) có `isConsuming() { return this.current !== undefined; }`:

```
t0  consume xong         current = {ch1, tag}       isConsuming() = true   ✔
t1  RabbitMQ rớt         ch1 chết, broker.channel = undefined
                         current vẫn = {ch1, tag}   isConsuming() = true   ✘ (sai!)
t2  reconnect, consume   current = {ch2, tag'}      isConsuming() = true   ✔
```

Trong khoảng t1–t2, readiness sẽ báo `rabbitmq: up` cho một consumer **không nhận được message nào**.
Analytics và notification thì chưa có `isConsuming()`.

### 1.2 Cách sửa (commit `9dd8bd1`)

```ts
// BrokerService (cả ba service)
currentChannel(): amqp.ConfirmChannel | undefined { return this.channel; }

// Consumer (cả ba service)
isConsuming(): boolean {
  return this.current !== undefined && this.current.channel === this.broker.currentChannel();
}
```

| Chi tiết | Vì sao |
|---|---|
| So **danh tính** channel (`===`) chứ không chỉ "broker có channel" | Sau reconnect, broker có channel mới **trước** khi consumer kịp `consume` trên nó. Chỉ khi `current.channel` *chính là* channel hiện tại thì consumer mới thật sự đăng ký |
| Không xoá `current` trong handler `close` | Không cần thêm trạng thái hay listener mới: `BrokerService.onClosed` đã đặt `channel = undefined`, phép so sánh tự thành `false`. Ít trạng thái hơn = ít chỗ lệch hơn |
| `current` vẫn giữ channel cũ | Shutdown vẫn dùng `current` để `cancel` (đã có `.catch`), hành vi shutdown không đổi |
| Test bằng `broker.restart()` (đóng kết nối thật) | `isConsuming()` true → false → tự reconnect → true, với RabbitMQ thật trong `*.lifecycle.spec.ts` |

---

## Task 2 — chat-service: khuôn mẫu health

Task này định nghĩa khuôn cho cả năm service còn lại.

### 2.1 `health.ts` — phần lõi, không phụ thuộc Nest

```ts
export type HealthCheck = { name: string; run: () => Promise<void> };
export type HealthReport = { status: 'ok' | 'unavailable'; checks: Record<string, 'up' | 'down'> };
export const HEALTH_CHECKS = Symbol('HEALTH_CHECKS');
export const HEALTH_TIMEOUT_MS = Symbol('HEALTH_TIMEOUT_MS');
export const DEFAULT_HEALTH_TIMEOUT_MS = 2000;
```

**`runOne(check, timeoutMs)`** — `Promise.race` giữa `check.run()` và một timer reject sau `timeoutMs`;
`finally` luôn `clearTimeout`.

**`runChecks(checks, timeoutMs, onFailure)`** — chạy **song song** (`Promise.all`), mỗi check bọc
`try/catch` riêng, **không bao giờ ném**.

| Chi tiết | Vì sao |
|---|---|
| `Promise.resolve().then(() => check.run())` | Một check viết sai ném **đồng bộ** cũng thành rejection → `down`, không làm hỏng cả endpoint |
| Chạy song song | Thời gian `/ready` ≈ check chậm nhất (≤ timeout), không phải tổng các check |
| Timeout **mỗi check** | Một dependency treo chỉ làm check đó `down`; các check khác vẫn báo đúng |
| `clearTimeout` trong `finally` | Không rò timer (có test "no leaked handles"); không giữ event loop sống lúc shutdown |
| `onFailure` bọc `try/catch` | Hàm log hỏng không được phá probe |
| Không bao giờ ném | Controller luôn có một báo cáo để trả |

**`healthTimeoutMs(env)`** — đọc `HEALTH_CHECK_TIMEOUT_MS`:

| Giá trị env | Kết quả |
|---|---|
| không đặt, hoặc chuỗi rỗng | `2000` |
| số nguyên dương (`/^\d+$/`, safe integer, > 0) | giá trị đó |
| khác (`abc`, `-5`, `1.5`, `0`) | **ném** → `useFactory` lỗi → app **không khởi động** (fail-fast) |

Chuỗi rỗng được coi như không đặt — nhất quán với các helper đọc env khác trong repo (ví dụ `positiveInt` của notification-service).

### 2.2 `health.controller.ts`

```ts
@Controller('health')
export class HealthController {
  private readonly logger = new Logger(HealthController.name);

  constructor(
    @Inject(HEALTH_CHECKS) private readonly checks: HealthCheck[],
    @Inject(HEALTH_TIMEOUT_MS) private readonly timeoutMs: number,
  ) {}

  @Get('live')  live() { return { status: 'ok' }; }

  @Get('ready') async ready() {
    const report = await runChecks(this.checks, this.timeoutMs, (name, err) =>
      this.logger.warn(`health check ${name} failed: ${err instanceof Error ? err.message : String(err)}`));
    if (report.status !== 'ok') throw new ServiceUnavailableException(report);
    return report;
  }
}
```

| Chi tiết | Vì sao |
|---|---|
| `live()` không inject gì để dùng | Liveness không được phụ thuộc dependency |
| `throw new ServiceUnavailableException(report)` | Truyền **object** cho `HttpException` thì Nest dùng nó **nguyên vẹn** làm body → 503 có cùng hình dạng với 200. Không cần `@Res()` hay set status tay |
| Chỉ `up`/`down` trong body | Message lỗi (có thể chứa host, cổng, chuỗi kết nối) chỉ vào log ở mức **warn** — có test khẳng định body không chứa |
| Không guard xác thực | Orchestrator gọi không có JWT; endpoint không lộ gì nhạy cảm nên không cần |
| Token DI thay vì inject trực tiếp Prisma/Redis | Controller **giống hệt** ở 6 service; chỉ module biết service này có dependency gì |

### 2.3 `health.module.ts` của chat-service

| Check | Cách kiểm | Ghi chú |
|---|---|---|
| `postgres` | `prisma.$queryRaw\`SELECT 1\`` | Đi đúng đường của request thật (pool Prisma) |
| `redis` | `redis.ping()`, phải bằng `'PONG'` | Client `REDIS` dùng chung |
| `rabbitmq` | `publisher.isConnected()` (= `channel !== undefined`) | Không gửi gì lên broker; `onClosed` của publisher đặt `channel = undefined` khi kết nối rớt |

`PrismaService`, `REDIS`, `EventPublisher` đều đến từ module `@Global()`, nên `HealthModule` không cần
`imports`.

### 2.4 Test với lỗi thật

| Test | Cách gây lỗi |
|---|---|
| postgres down | `PrismaClient` trỏ vào **cổng đóng** (mở server cổng 0, lấy số cổng, đóng lại) |
| redis down | `disconnect()` client thật |
| rabbitmq down | publisher không có `AMQP_URL` → không bao giờ có channel |
| dependency treo | `hangingServer()` — server TCP nhận kết nối nhưng **không bao giờ trả lời**; `HEALTH_CHECK_TIMEOUT_MS=300` → 503 trong < 1500 ms |
| mọi dependency hỏng | `/live` vẫn 200; body `/ready` không chứa host/cổng/chuỗi lỗi; log có đúng ba dòng warn |
| `runChecks` đơn vị | rỗng = ok; ném = down; `onFailure` ném vẫn không sao; check không bao giờ settle = down sau timeout; chạy song song; không rò timer |

---

## Task 3 — auth-service và gateway

- **auth-service**: một check `postgres` (`SELECT 1`). Test: Prisma ở cổng đóng.
- **gateway**: một check `redis` (`PING`). Test có cả "relay bị giết sau khi boot" — `tcpRelay()` là
  một proxy TCP nhỏ đặt giữa gateway và Redis thật, có thể `kill()` (đóng mọi kết nối) hoặc `freeze()`
  (giữ kết nối nhưng ngừng chuyển dữ liệu = Redis treo).

### 3.1 Vì sao gateway không kiểm JWKS

Gateway verify JWT bằng khoá công khai lấy từ JWKS của auth-service, **có cache** (Phase 4–5). Khi
auth-service tạm chết, gateway vẫn verify được token nhờ khoá đã cache. Nếu đưa JWKS vào readiness,
auth-service chết sẽ kéo gateway ra khỏi cân bằng tải — tức là **cả hệ thống** — trong khi phần lớn
request (đã có token) vẫn phục vụ được.

Cái giá: lúc **khởi động lạnh**, trước khi tải được JWKS lần đầu, gateway báo ready nhưng từ chối token
cho tới khi tải xong (xem Giới hạn).

### 3.2 `/health/*` không bị proxy nuốt

Gateway có route proxy catch-all (bài học thứ tự route ở Phase 8). `HealthModule` là controller riêng
của gateway; test `GET /health/ready on the gateway is answered by the gateway, not proxied` khoá điều này.

---

## Task 4 — analytics-service và search-service

| Service | Check |
|---|---|
| analytics | `postgres` (`SELECT 1`), `rabbitmq` (`consumer.isConsuming()`) |
| search | `elasticsearch` (`client.ping()` phải trả `true`), `rabbitmq` (`consumer.isConsuming()`) |

### 4.1 Vì sao phải thêm `ConsumerModule`

Trước Phase 9, `BrokerService` và consumer được khai báo thẳng trong `providers` của `AppModule`.
`HealthModule` là module con, **không thấy** provider của `AppModule` (Nest chỉ chia sẻ provider qua
`exports`/`imports`, và `HealthModule` không thể import ngược `AppModule`). Nếu `HealthModule` tự khai báo
`AnalyticsConsumer` trong `providers` của nó, Nest sẽ tạo **instance thứ hai** — một consumer thứ hai,
`isConsuming()` của nó nói về một kết nối khác, và có hai consumer cùng ăn queue.

Cách làm: chuyển các provider đó vào `consumer/consumer.module.ts`, `exports` consumer; `AppModule` và
`HealthModule` cùng `imports: [ConsumerModule]`. Nest chỉ khởi tạo một module **một lần**, nên cả hai
thấy **cùng một instance**.

```
analytics:  ConsumerModule { providers: [AnalyticsRepository, BrokerService, AnalyticsConsumer],
                             exports:   [AnalyticsRepository, AnalyticsConsumer] }
search:     ConsumerModule { providers: [ES_CLIENT, MessageIndex, EsClientCloser, BrokerService, SearchConsumer],
                             exports:   [ES_CLIENT, MessageIndex, SearchConsumer] }
```

### 4.2 Vì sao `rabbitmq` = `isConsuming()` chứ không phải `broker.isReady()`

Với một consumer, "broker có kết nối" chưa đủ: điều orchestrator cần biết là **message có đang được
xử lý không**. `isConsuming()` (Task 1) đã bao luôn "broker có channel", vì nó so với
`broker.currentChannel()`.

### 4.3 Elasticsearch và timeout

Client ES có `requestTimeout` 5000 ms; health timeout (2000 ms) **ngắn hơn** nên chính `runOne` giới hạn
check. Test: ES ở cổng đóng → `elasticsearch: down, rabbitmq: up`; ES treo (`hangingServer`) → 503 trong
< 1500 ms với timeout 300; `broker.restart()` → `rabbitmq: down` → tự về `up`.

---

## Task 5 — notification-service: listener HTTP chỉ cho health

Notification-service (Phase 6) chạy bằng `NestFactory.createApplicationContext` — **không có HTTP**.
Orchestrator không có gì để gọi. Ba phương án:

| Phương án | Kết quả |
|---|---|
| Bỏ notification khỏi health | Loại: đây chính là service **dễ chết âm thầm nhất** (không ai gọi nó) |
| Health qua file/exec probe | Không cùng hợp đồng với 5 service kia |
| **Thêm listener HTTP chỉ cho health** | Chọn |

```ts
// main.ts
const app = await NestFactory.create(AppModule);
app.enableShutdownHooks();
const { healthPort } = app.get<NotificationConfig>(CONFIG);
await app.listen(healthPort);
```

| Chi tiết | Vì sao |
|---|---|
| `HEALTH_PORT` (mặc định **3050**), đọc qua `loadConfig` (`positiveInt`) | Cùng nếp cấu hình fail-fast của service; 3050 tiếp dãy 3000/3010/…/3040 |
| `AppModule` không có controller nghiệp vụ | Bề mặt HTTP duy nhất là `/health/*`; test `the only HTTP surface is /health` (`/` và `/rooms` → 404) |
| Thêm dependency `@nestjs/platform-express` | `NestFactory.create` cần một HTTP adapter |
| `ConsumerModule` (như Task 4) | `HealthModule` inject đúng `NotificationConsumer` duy nhất |
| Check: `redis` (`PING`), `rabbitmq` (`isConsuming()`) | Redis là kho idempotency (Phase 6), thiếu nó thì không xử lý được message |
| Test `graceful shutdown with the HTTP listener still finishes the in-flight message` | Thêm HTTP không được làm hỏng chuỗi shutdown đã có |

---

## Task 6 — Rà soát shutdown: một lỗi treo thật

### 6.1 Kết quả rà soát

Cả sáu `main.ts` gọi `enableShutdownHooks()`; mọi cleanup nằm trong hook của Nest. Không còn
`ShutdownService`. **Kiến trúc không cần đổi.**

Thêm test khoá hành vi (commit `9c548eb`) cho analytics và search: chặn handler **bên trong** lời gọi
repository/index bằng một promise "cổng", gọi `app.close()`, chờ 300 ms khẳng định app **chưa** đóng,
mở cổng, rồi kiểm: bản ghi/document đã được ghi, handler chạy đúng **một** lần (không giao lại), mọi queue
(work/retry/dlq) rỗng. **Kiểm tra đột biến**: bỏ dòng chờ `inflight` trong `beforeApplicationShutdown` thì
hai test này đỏ — chứng minh test thật sự khoá hành vi chứ không xanh vô điều kiện. Notification đã có
test tương tự từ Phase 6 (và thêm bản có listener HTTP ở Task 5).

### 6.2 Lỗi: `RedisModule` shutdown treo vĩnh viễn

Ba service có Redis (chat, gateway, notification) đóng client như sau:

```ts
async onApplicationShutdown() {
  await this.redis.quit();              // gửi QUIT
  await once(this.redis, 'end');        // chờ socket đóng
}
```

| Trạng thái Redis | Điều xảy ra |
|---|---|
| Khỏe | QUIT → `+OK` → socket đóng → `'end'`. Ổn |
| **Chết** (client đang `reconnecting`) | `QUIT` nằm trong **offline queue** chờ một kết nối có thể không bao giờ tới → `app.close()` **treo mãi** |
| **Treo** (nhận TCP, không trả lời) | `QUIT` được gửi nhưng không bao giờ có `+OK` → **treo mãi** |

Hệ quả thực tế: SIGTERM không bao giờ xong; orchestrator phải SIGKILL — mất luôn phần "graceful" của
mọi thứ khác.

### 6.3 `closeRedis()` (commit `4c9c079`)

File `close-redis.ts` giống hệt nhau ở chat, gateway, notification:

```ts
export const REDIS_QUIT_TIMEOUT_MS = 2000;

export async function closeRedis(client: Redis, timeoutMs = REDIS_QUIT_TIMEOUT_MS) {
  if (client.status === 'end') return;
  if (client.status !== 'ready') {
    if (client.status === 'reconnecting') client.connect().catch(() => undefined);
    client.disconnect();
    return;
  }
  const ended = new Promise<void>((r) => client.once('end', () => r()));
  const graceful = Promise.all([client.quit().catch(() => undefined), ended]).then(() => true);
  // race graceful với timer timeoutMs → hết giờ thì client.disconnect()
}
```

| Nhánh | Vì sao |
|---|---|
| Không `ready` → `disconnect()` ngay, không chờ | Chưa có kết nối thì QUIT vô nghĩa; chờ là treo |
| `reconnecting` → `connect()` rồi `disconnect()` | Lúc `reconnecting` không có socket, chỉ có timer chờ thử lại. `disconnect()` một mình huỷ timer nhưng để client **mắc kẹt** ở `reconnecting` (không bao giờ `'end'`). Bắt đầu một lần thử rồi huỷ trước khi nó mở socket thì ioredis từ chối các lệnh đang xếp hàng và kết thúc client |
| `ready` → QUIT **và** chờ `'end'` | `quit()` resolve khi nhận `+OK`, **trước** khi socket thật sự đóng; chờ `'end'` mới chắc chắn |
| Đua với 2000 ms rồi `disconnect()` | Redis treo không bao giờ trả `+OK`; hết giờ thì cắt socket |
| Redis khỏe vẫn nhận QUIT sạch | Không đổi hành vi khi mọi thứ bình thường |

### 6.4 Các kết nối Redis khác của gateway

Gateway có **bốn** kết nối Redis, không chỉ một:

| Kết nối | Ai đóng | Sửa |
|---|---|---|
| Client chung `REDIS` | `RedisModule.onApplicationShutdown` | `closeRedis` |
| Bản `duplicate()` của `MessageSubscriberService` (subscribe `chat:message:new`) | `onModuleDestroy` | `closeRedis(this.sub)`, **bỏ** `UNSUBSCRIBE` trước đó (trên Redis treo, `UNSUBSCRIBE` cũng chờ mãi; đóng kết nối là đủ để hết subscription) |
| `pub` và `sub` của Socket.IO Redis adapter | `RedisIoAdapter.dispose()` (Nest gọi sau khi đóng server) | `closeRedis` cho từng client |

Chi tiết tinh vi ở adapter: `@socket.io/redis-adapter` **không bao giờ xử lý kết quả** các lệnh nó gửi
(`SUBSCRIBE`, `PUBLISH`, `(P)UNSUBSCRIBE`). Khi kết nối bị cắt, ioredis reject các lệnh đang chờ → **unhandled
rejection**. `markCommandsHandled()` bọc `sendCommand` để gắn `.catch(...)` vào promise của mọi
lệnh — người gọi vẫn nhận **cùng promise** đó, chỉ là nó không còn "unhandled". (Sau review cuối, commit
`a8ddbfa`: `.catch` không còn nuốt im lặng mà log một dòng warn `Redis adapter command failed: <message>`,
có giới hạn tần suất — lần đầu, khi message đổi, còn lặp lại cùng message thì tối đa một lần mỗi 30 s —
dùng chung cho `pub` và `sub`.)

Cũng ở commit đó, mọi client Redis (client chung `REDIS` của chat/gateway/notification, bản `duplicate()`
của subscriber, `pub`/`sub` của adapter) có listener `'error'` (`logRedisErrors()` trong
`redis-error-log.ts`): một dòng warn `Redis ... connection issue: <message>`, không stack, cùng cách giới hạn
tần suất. Không có listener thì ioredis in `[ioredis] Unhandled error event` kèm stack ở **mỗi** lần
reconnect thất bại; `pub`/`sub` của adapter thì in `missing 'error' handler on this Redis client`
(`duplicate()` không chép listener). Test: client ở cổng đóng, theo dõi đúng điều kiện ioredis dùng
(`silentEmit('error')` lúc không có listener) — spy `console.error` không dùng được vì trong sandbox Jest
lỗi socket đến từ realm khác nên `error instanceof Error` của ioredis là `false` và nó không in gì.

### 6.5 Lỗi thứ hai, tìm ra ở review: dọn presence (commit `52e3085`)

`EventsGateway.onModuleDestroy` chạy `handleDisconnect` cho mọi socket đang kết nối (xoá presence trong
Redis, phát `online:false`). Hook này chạy **trước** khi các client Redis bị đóng. Có socket đang kết nối +
Redis treo → lệnh presence không bao giờ settle → shutdown **vẫn treo**, dù `closeRedis` đã đúng.

```ts
export const PRESENCE_CLEANUP_TIMEOUT_MS = 2000;
// race Promise.all(local.map(handleDisconnect)) với timer 2000 ms; hết giờ thì log warn và đi tiếp
```

| Chi tiết | Vì sao |
|---|---|
| Giới hạn ở hook, không đặt `commandTimeout` cho cả client | Không đổi hành vi các lệnh bình thường lúc chạy |
| Bỏ dở presence là chấp nhận được | Khoá presence có TTL (Phase 3), tự hết hạn |

Test `gateway/src/redis/redis-shutdown.spec.ts` dựng **cả gateway** như `main.ts` (adapter, subscriber,
client chung) sau một `tcpRelay`: Redis khỏe → đóng < 1 s; relay bị giết → < 3 s; relay bị đóng băng → < 7 s;
đóng băng **khi có socket kết nối** → < 7 s. Mỗi bước đóng (dọn presence, subscriber, adapter, client chung)
bị chặn ở 2000 ms; đo thực tế gateway đóng trên Redis treo mất ≈ 6 s — có giới hạn, nhưng không nhanh.

---

## Task 7 — Smoke test

`scripts/smoke-phase9.sh` khởi động **cả sáu service thật** (cộng webhook sink cổng 3099) và chạy **72 check**:

| Giai đoạn | Kiểm gì |
|---|---|
| 1. Boot | `live` 200 ở cả 6; `ready` 200 ở cả 6; body chat-service đúng `{status, checks}` chỉ có up/down |
| 2. Correlation-id | Gửi tin qua gateway với `x-correlation-id: smoke9-corr`; `[smoke9-corr]` có trong log search, analytics, notification; header `x-correlation-id` tới webhook |
| 3. Redis dừng | chat, gateway, notification → 503; auth, analytics, search vẫn 200; body gateway `{"redis":"down"}`; `live` 200 ở cả 6. Bật lại → tất cả 200 |
| 4. RabbitMQ dừng | chat, analytics, search, notification → 503; auth, gateway vẫn 200; `live` 200. Bật lại → tất cả 200 |
| 5. Sau hồi phục | Gửi tin mới, cả ba consumer lại log id mới — consumer thật sự consume lại |
| 6. Log | Không dòng `error|exception` nào ngoài **allowlist** các dòng hợp lệ lúc gây lỗi (sau `a8ddbfa` chỉ còn các dòng lỗi AMQP; dòng `[ioredis] Unhandled error event` / `missing 'error' handler` không còn được phép) |

| Chi tiết | Vì sao |
|---|---|
| Bắt buộc `REDIS_CONTAINER`, `RABBITMQ_CONTAINER` | Script **dừng container thật**; không đoán tên |
| Kiểm danh tính trước (thoát mã 2) | Container phải đang chạy và thật sự là Redis (`redis-cli ping`) / RabbitMQ (`rabbitmq-diagnostics ping`). Gõ nhầm tên Postgres thì script từ chối, **không đụng gì** |
| Chỉ dừng/bật đúng hai container đó | Không chạm hạ tầng khác |
| `trap cleanup EXIT` luôn bật lại | Kể cả khi fail hay Ctrl-C. Chờ một `docker stop` đang dở xong trước (nếu không nó có thể dừng lại container vừa bật), rồi **gửi lại `docker start` mỗi lần poll** tới khi container lên; còn không lên thì **thoát khác 0** và in lệnh để bật tay |
| Chat-service không có trong check log correlation | Chat chỉ log id khi publish bị bỏ/lỗi; trên đường thành công nó chứng minh việc forward bằng cách đặt id vào event — điều ba consumer và webhook xác nhận |
| Poll có timeout, không `sleep` cố định | Không flaky, không chậm vô ích |

Trong lúc viết smoke phát hiện thêm: **analytics-service mặc định `PORT` 3020, trùng gateway** (commit
`9acafef` sửa thành 3030; các smoke trước luôn đặt `PORT` tường minh nên không lộ).

---

## Bảng so sánh sáu service

| Service | Cổng | Checks | `rabbitmq` nghĩa là | Shutdown đáng chú ý |
|---|---|---|---|---|
| chat-service | 3000 | postgres, redis, rabbitmq | publisher có channel | `closeRedis` |
| auth-service | 3010 | postgres | — | — |
| gateway | 3020 | redis | — | `closeRedis` ×4 kết nối; presence ≤ 2000 ms |
| analytics-service | 3030 | postgres, rabbitmq | consumer đang consume trên channel hiện tại | chờ handler dở (test khoá) |
| search-service | 3040 | elasticsearch, rabbitmq | như trên | chờ start dở + handler dở (test khoá) |
| notification-service | 3050 (chỉ health) | redis, rabbitmq | như trên | chờ handler dở; `closeRedis` |

---

## Bảng quyết định thiết kế

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| Tách `/live` và `/ready` | Dependency chết → rút khỏi tải, **không** restart | Một `/health` duy nhất |
| Tự viết, copy mỗi service (`health.ts`, `health.controller.ts` giống từng byte) | Nếp repo: service độc lập; code nhỏ, dễ đọc | `@nestjs/terminus` (thêm dependency vào 6 package mà indicator RabbitMQ/ES vẫn phải tự viết); package dùng chung |
| Checks qua token DI `HEALTH_CHECKS` | Controller giống hệt; chỉ module khác | Controller riêng mỗi service |
| Song song, timeout mỗi check 2000 ms (env `HEALTH_CHECK_TIMEOUT_MS`) | Dependency treo không làm `/ready` treo | Tuần tự; không timeout |
| 503 bằng `ServiceUnavailableException(report)` | Body 503 giống body 200; gọn | `@Res()` set status tay |
| Body chỉ `up`/`down`, lý do vào log warn | Không lộ host/chuỗi kết nối | Trả message lỗi |
| Env sai → không khởi động | Fail-fast như các config khác | Lặng lẽ dùng mặc định |
| Gateway không kiểm JWKS | Khoá cache đủ để verify khi auth-service chết | Đưa JWKS vào readiness |
| Chat kiểm `rabbitmq` | Vận hành thấy event đang mất | Chỉ postgres + redis (spec ghi là điểm cần người dùng xác nhận) |
| Consumer: `rabbitmq` = `isConsuming()` | Điều cần biết là message có đang được xử lý | `broker.isReady()` |
| `isConsuming()` so danh tính channel | Không cần thêm trạng thái; đúng cả lúc vừa reconnect chưa consume | Xoá `current` trong handler `close` |
| `ConsumerModule` export consumer | Một instance duy nhất cho app và health | Khai báo lại provider trong `HealthModule` (instance thứ hai) |
| Notification: listener HTTP chỉ có `/health` | Cùng hợp đồng; không thêm API nghiệp vụ | Bỏ khỏi health; probe bằng file/exec |
| `closeRedis`: không ready → cắt ngay; ready → QUIT đua 2000 ms | Shutdown luôn có giới hạn, Redis khỏe vẫn đóng sạch | `quit()` + chờ `'end'` vô hạn; `disconnect()` luôn (mất QUIT sạch) |
| Giới hạn dọn presence 2000 ms ở hook | Không đổi hành vi lệnh thường | `commandTimeout` cho cả client |
| Test lỗi **thật** (cổng đóng, server không trả lời, relay giết/đóng băng, `broker.restart()`) | Mock không bắt được lỗi treo kiểu offline queue | Mock client |
| Bỏ deploy có rollback | Repo chưa có Dockerfile/CI | Làm cả bốn mục roadmap |

---

## Chuyện gì xảy ra khi… (kịch bản lỗi)

| Tình huống | Hệ thống phản ứng |
|---|---|
| Postgres chết | chat/auth/analytics: `/ready` 503 `postgres: down`; `/live` 200 |
| Redis chết | chat/gateway/notification: 503 `redis: down`; các service khác 200; `/live` 200 ở mọi nơi; log có warn `Redis connection issue: ...` (một dòng, có giới hạn tần suất) |
| Redis treo (nhận TCP, không trả lời) | `PING` không về → check `down` sau 2000 ms; `/ready` trả 503 trong ~2 s, không treo |
| RabbitMQ chết | chat 503 (publisher không có channel); analytics/search/notification 503 (`isConsuming()` false); auth/gateway 200. Gửi tin **vẫn thành công** (publish best-effort) |
| RabbitMQ về lại | Broker tự reconnect, consumer consume lại trên channel mới → `isConsuming()` true → 200 |
| Kết nối RabbitMQ rớt rồi nối lại nhưng consumer chưa kịp `consume` | `current.channel !== currentChannel()` → vẫn `down` cho tới khi consume xong |
| Elasticsearch chết / treo | search 503 `elasticsearch: down` (≤ 2 s) |
| auth-service chết | gateway vẫn ready, vẫn verify token bằng khoá đã cache |
| `HEALTH_CHECK_TIMEOUT_MS=abc` | Service không khởi động (lỗi cấu hình rõ ràng) |
| `HEALTH_CHECK_TIMEOUT_MS=` (rỗng) | Dùng 2000 |
| Một check ném đồng bộ | Check đó `down`, phần còn lại vẫn báo đúng |
| SIGTERM khi consumer đang xử lý message | Hủy consumer, chờ handler xong, ack, rồi mới đóng channel → không mất, không giao lại |
| SIGTERM khi Redis chết | `closeRedis` cắt ngay → thoát nhanh (gateway < 3 s) |
| SIGTERM khi Redis treo, có socket WebSocket đang kết nối | Dọn presence bỏ dở sau 2000 ms (log warn), từng kết nối Redis bị cắt sau ≤ 2000 ms → gateway thoát trong ≈ 6 s |
| `GET /health/ready` trên gateway | Gateway tự trả lời, không proxy sang chat-service |
| `GET /rooms` trên cổng 3050 | 404 — notification không có API nghiệp vụ |
| Smoke bị Ctrl-C giữa lúc Redis đang dừng | `trap` chờ `docker stop` dở, bật lại, poll tới khi lên; không lên được thì thoát khác 0 và in lệnh bật tay |

---

## Giới hạn đã biết

1. **Chưa có metrics/đếm DLQ** (Prometheus, dashboard, alert). Message nằm trong DLQ vẫn chỉ người nhìn mới thấy.
2. **Không có deploy và rollback** — hoãn khỏi roadmap Phase 9 (chưa có Dockerfile/CI); network isolation (Phase 5) vì thế cũng vẫn mở.
3. **Gateway ready không kiểm JWKS:** lúc khởi động lạnh, trước khi tải JWKS lần đầu, gateway báo ready nhưng từ chối token cho tới khi tải xong.
4. **Check `rabbitmq` của chat-service có thể rút chat khỏi cân bằng tải khi chỉ RabbitMQ chết**, dù gửi tin vẫn hoạt động (publish best-effort). Spec ghi đây là điểm cần người dùng xác nhận.
5. **Gateway không khởi động được khi Redis chết/treo:** `MessageSubscriberService.onModuleInit` `await subscribe(...)` lúc boot.
6. **search-service chưa `listen` (nên chưa có cả `/live`) cho tới khi `ensureIndex` hết giờ (~5 s)** nếu Elasticsearch treo lúc boot — `ensureIndex` chạy trong handler `onReady` mà `BrokerService.onModuleInit` chờ.
7. ~~**Client Redis ở gateway/notification/chat không có listener `'error'`** → trong lúc Redis chết log có dòng `[ioredis] Unhandled error event` (smoke đưa vào allowlist).~~ **Đã sửa trong Phase 9** (commit `a8ddbfa`): mọi client có listener log warn một dòng, có giới hạn tần suất; smoke bỏ hai dòng ioredis khỏi allowlist.
8. ~~**Lỗi `PUBLISH`/`SUBSCRIBE` của adapter Socket.IO bị nuốt im lặng** (`markCommandsHandled`) — không có log khi realtime cross-instance hỏng.~~ **Đã sửa trong Phase 9** (commit `a8ddbfa`): lệnh bị reject được log warn có giới hạn tần suất; promise trả cho người gọi không đổi.
9. **Lệnh Redis trên đường request không có timeout riêng từng lệnh** (ngoài cache 250 ms của Phase 8).
10. **Probe quá hạn health vẫn giữ tài nguyên sau khi check đã trả `down` (2000 ms):**
    - *Redis chết (mất kết nối):* `PING` nằm trong offline queue cho tới khi ioredis loại nó sau `maxRetriesPerRequest: 3` lần reconnect.
    - *Redis treo (nhận TCP, không trả lời):* client vẫn `ready`, nên mỗi `PING` quá hạn nằm trong hàng đợi lệnh **không giới hạn** cho tới khi socket chết (không đặt `commandTimeout`).
    - *Postgres treo:* mỗi `SELECT 1` quá hạn giữ bận một kết nối trong pool Prisma; probe mới chờ kết nối rảnh tối đa `pool_timeout` của Prisma rồi thất bại.
11. **Gateway đóng trên Redis treo mất ≈ 6 s** (có giới hạn nhưng không nhanh); cần để grace period của orchestrator lớn hơn.
12. **Lỗi Redis/Postgres/ES trong test jest là lỗi phía client** (cổng đóng, server không trả lời, relay giết/đóng băng); **dừng/bật dependency thật chỉ có ở smoke script**.
13. **Helper test (`closedPort`, `hangingServer`, `tcpRelay`, `waitFor`, `getJson`) được copy theo từng package** (theo nếp repo), có thể lệch nhau theo thời gian.

---

## Tự kiểm tra

1. Khác nhau giữa liveness và readiness? Vì sao `/live` phụ thuộc Redis lại là lỗi nghiêm trọng hơn là thiếu health?
2. Vì sao một dependency **treo** nguy hiểm hơn một dependency **chết** đối với `/ready`? Dòng code nào chặn điều đó?
3. Vì sao `runOne` gọi `Promise.resolve().then(() => check.run())` thay vì `check.run()` trực tiếp?
4. Vì sao check chạy song song? Thời gian tối đa của `/ready` là bao nhiêu với timeout mặc định?
5. Làm sao `ServiceUnavailableException(report)` cho ra body 503 giống body 200?
6. Vì sao body chỉ có `up`/`down`? Lý do lỗi đi đâu, ở mức log nào?
7. `HEALTH_CHECK_TIMEOUT_MS` rỗng, `"500"`, `"0"`, `"abc"` lần lượt cho kết quả gì?
8. Vì sao `health.ts` và `health.controller.ts` giống từng byte ở 6 service còn `health.module.ts` thì không? Cơ chế DI nào cho phép điều đó?
9. Vẽ lại dòng thời gian khiến `isConsuming()` cũ báo `true` sai. Vì sao so `current.channel === broker.currentChannel()` sửa được mà không cần xoá `current`?
10. Ngay sau reconnect, broker đã có channel mới nhưng consumer chưa `consume` — `isConsuming()` trả gì và vì sao điều đó đúng?
11. Vì sao `HealthModule` không thể tự khai báo `AnalyticsConsumer` trong `providers`? `ConsumerModule` giải quyết điều đó thế nào?
12. Vì sao gateway không kiểm JWKS? Cái giá của quyết định này là gì?
13. Vì sao chat-service kiểm `rabbitmq` dù gửi tin không cần RabbitMQ? Khi nào điều này gây hại?
14. Vì sao notification-service cần thêm listener HTTP, và làm sao đảm bảo nó không thêm API nghiệp vụ?
15. Vì sao `quit()` + chờ `'end'` treo khi Redis chết? Khi Redis treo thì sao? Khác nhau giữa hai trường hợp?
16. Vì sao ở trạng thái `reconnecting`, `disconnect()` một mình không đủ?
17. Vì sao `closeRedis` ở trạng thái `ready` phải chờ cả `'end'` chứ không chỉ `quit()`?
18. Gateway có mấy kết nối Redis và mỗi cái được đóng ở đâu? Vì sao bỏ `UNSUBSCRIBE` trước khi đóng subscriber?
19. `markCommandsHandled` làm gì, vì sao log warn của nó có giới hạn tần suất, và vì sao người gọi vẫn nhận cùng promise?
20. Vì sao sửa `closeRedis` vẫn chưa đủ cho gateway có socket đang kết nối? Vì sao chọn giới hạn ở hook thay vì `commandTimeout`?
21. Test shutdown của analytics/search chứng minh điều gì? "Kiểm tra đột biến" ở đây là gì và vì sao nó quan trọng?
22. Vì sao smoke script bắt buộc tên container và kiểm danh tính trước? Chuyện gì xảy ra nếu bị Ctrl-C khi Redis đang dừng?
23. Vì sao smoke không tìm correlation-id trong log của chat-service?
24. Vì sao test jest gây lỗi phía client (cổng đóng, relay) mà không dừng container thật? Smoke bù cho điều đó thế nào?
