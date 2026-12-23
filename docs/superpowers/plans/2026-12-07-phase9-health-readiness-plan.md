# Phase 9 — Health / readiness xuyên suốt (live + ready), graceful shutdown nhất quán
<!-- replay: base=21314c6 end=bd25d34 -->

> **Phase này làm gì.** Trước Phase 9 **không service nào có endpoint health**. Phase này thêm cho **cả sáu service**
> (chat-service, auth-service, gateway, analytics-service, search-service, notification-service) hai endpoint:
> `GET /health/live` ("process còn trả lời không?") và `GET /health/ready` ("có nên gửi việc cho instance này không?" —
> ping thật từng dependency, có timeout, trả `503` khi một dependency chết hoặc treo). Để readiness của consumer **nói thật**,
> ta sửa `isConsuming()` bám theo channel hiện tại của broker. Để **graceful shutdown không bao giờ treo** khi Redis chết/treo,
> ta viết `closeRedis()` có giới hạn thời gian, giới hạn việc dọn presence ở gateway, và ghi log lỗi Redis thay vì để ioredis
> in "Unhandled error event". Cuối cùng là smoke test chạy cả sáu service thật và cố tình dừng Redis/RabbitMQ.
>
> - **Spec:** [`2026-12-07-phase9-health-readiness-design.md`](../specs/2026-12-07-phase9-health-readiness-design.md) · **Roadmap:** [`2026-10-10-realtime-chat-v2-roadmap-design.md`](../specs/2026-10-10-realtime-chat-v2-roadmap-design.md)
> - **Điều kiện đọc trước:** các phase 6–8 (BrokerService, consumer, `isConsuming()`, kiến trúc 6 service). Plan này giả định bạn đang ở **commit nền `21314c6`** — kết quả của Phase 8: đã có chat-service (thư mục gốc), `auth-service/`, `gateway/`, `analytics-service/`, `search-service/`, `notification-service/`. Ở đây chỉ giải thích **phần mới**.
> - **Trạng thái xác minh:** plan được kiểm chứng bằng công cụ replay (`scripts/plan-replay`): áp dụng từng bước lên commit nền `21314c6`, chạy lệnh thật trên Postgres, Redis, RabbitMQ thật, rồi so cây file với commit cuối phase `bd25d34`. Ngày replay xanh gần nhất: xem dòng "Kết quả xác minh" ở cuối mục 4.
> - **Cách đọc:** làm lần lượt từ Task 0 (mục 4) đến Task 13. Mỗi task kết thúc bằng một commit và ở trạng thái xanh. Các hộp **⚠ Lỗi hay gặp** ghi lại chỗ người đi trước đã vấp (lý do, các phương án, vì sao chọn) — đừng bỏ qua.
> - **Không nằm trong phase này:** metrics/Prometheus, đếm DLQ, deploy có rollback (repo chưa có Dockerfile/CI), và mọi thay đổi giao diện sau Phase 9. Phần "Giới hạn đã biết" ở cuối liệt kê các đánh đổi.

---

## 0. Bài toán

Roadmap ghi Phase 9 gồm bốn mục cross-cutting. Phase 9 làm **ba mục đầu** và **hoãn mục thứ tư** (deploy có rollback — repo chưa có Dockerfile/CI để deploy):

1. `/health` thành **readiness check thật** ở cả sáu service.
2. **Graceful shutdown** nhất quán — xác nhận bằng test.
3. **Correlation-id** xuyên suốt — khoá bằng kiểm tra đầu-cuối (smoke test, Task 12; phần code correlation-id đã có từ các phase trước nên không đổi).

Một orchestrator (Kubernetes, load balancer, systemd…) không có cách nào hỏi "service này còn sống không?" và "service này có nhận việc được không?". Hệ thống gốc có hai lỗi kinh điển mà Phase 9 làm lại **đúng ngay từ đầu**:

| # | Vấn đề | Hậu quả nếu làm sai | Cách giải ở Phase 9 | Task |
|---|---|---|---|---|
| 1 | `/health` luôn trả 200 dù Postgres/Redis/RabbitMQ đã chết | Load balancer tiếp tục gửi request vào instance hỏng | `/health/ready` **ping thật** từng dependency, có timeout, trả **503** kèm trạng thái từng check | 2–5 |
| 2 | Liveness và readiness lẫn nhau: dependency chết làm orchestrator **restart** cả service | Redis chết → restart chat-service, không chữa được gì, còn làm mọi thứ tệ hơn | `/health/live` **không ping gì**; chỉ `/health/ready` phụ thuộc dependency | 2 |
| 3 | `isConsuming()` báo `true` trong lúc consumer đã mất kết nối | Readiness nói "ready" cho một consumer không nhận được message nào | So **danh tính channel** với channel hiện tại của broker | 1 |
| 4 | Shutdown **treo vĩnh viễn** khi Redis chết hoặc treo | SIGTERM không bao giờ xong, orchestrator phải SIGKILL, mất luôn phần "graceful" | `closeRedis()` có giới hạn thời gian; dọn presence có giới hạn | 6–8 |
| 5 | Client Redis không có listener `'error'` | Log tràn `[ioredis] Unhandled error event` + stack ở mỗi lần reconnect thất bại | Listener log một dòng warn, có giới hạn tần suất | 10 |
| 6 | Cổng mặc định của analytics-service (3020) **trùng gateway** | Hai service cùng đòi cổng 3020 nếu không đặt `PORT` tường minh | Đổi mặc định thành 3030 | 11 |

**Các anti-goal** (thất bại dù test xanh):

- `/ready` báo 200 trong khi một dependency bắt buộc đã chết.
- Một dependency **treo** (nhận TCP nhưng không trả lời) làm `/ready` treo theo.
- `/live` phụ thuộc dependency.
- Body health lộ chuỗi kết nối, mật khẩu, hay message lỗi thô.
- Mất message vì shutdown giữa lúc đang xử lý.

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
| **ioredis `status`** | `connecting`, `ready`, `reconnecting`, `end`… Chỉ khi `ready` mới có socket đang nói chuyện được với Redis |
| **Offline queue** (ioredis) | Lệnh gửi khi chưa `ready` được xếp hàng chờ kết nối, không bị từ chối ngay — chính vì vậy `QUIT` có thể chờ mãi |
| **Fault injection thật** | Test gây lỗi bằng lỗi thật ở tầng mạng (cổng đóng, server TCP không bao giờ trả lời, relay TCP bị giết/đóng băng), không mock |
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

1. **Chỉ một file khác nhau giữa các service** (`health.module.ts`). Hai file còn lại giống từng byte — Task 13 kiểm bằng `md5sum`. Đây là nếp "copy, không package chung" của repo (mỗi service độc lập).
2. **"rabbitmq" có hai nghĩa**: ở chat-service (publisher) là "có channel để publish"; ở ba consumer là "consumer đang thật sự đăng ký trên channel hiện tại" — mạnh hơn "broker có kết nối".
3. Readiness của consumer **chỉ đúng khi `isConsuming()` nói thật** → Task 1 phải làm **trước** các task health.

Các phần thêm mới (mọi đường dẫn tính từ gốc repo; `*` = có ở cả `auth-service/`, `gateway/`, `analytics-service/`, `search-service/`, `notification-service/` với cùng tên file):

```
src/health/{health.ts, health.controller.ts, health.module.ts, health.spec.ts}      ← và */src/health/ tương tự
src/redis/{close-redis.ts, redis-error-log.ts, *.spec.ts}                           ← chat, gateway, notification
test/{tcp-faults.ts, redis-errors.ts}                                               ← helper test lỗi mạng thật (cũng ở gateway/, notification-service/)
{analytics,search,notification}-service/src/consumer/consumer.module.ts             ← gom BrokerService + consumer
notification-service/src/main.ts                                                    ← chuyển sang NestFactory.create + listen(healthPort)
scripts/smoke-phase9.sh                                                             ← smoke 6 service + gây lỗi Redis/RabbitMQ
```

---

## 3. Quy ước & ràng buộc (không được phá)

- **Endpoints:** `GET /health/live` → `200 {"status":"ok"}`; `GET /health/ready` → `200` khi mọi check qua, ngược lại `503`. Body luôn là `{"status":"ok"|"unavailable","checks":{"<tên>":"up"|"down"}}` — chỉ `up`/`down`, **không bao giờ** có message lỗi, URL hay bí mật (chi tiết đi vào log mức warn).
- Các check chạy **song song**; mỗi check có timeout riêng, mặc định **2000 ms**, đổi bằng env `HEALTH_CHECK_TIMEOUT_MS` (số nguyên dương). Check quá giờ = `down`. Giá trị env sai → service **không khởi động** (fail-fast).
- `/live` không kiểm gì ngoài việc process trả lời. Cả hai endpoint **không cần xác thực**.
- Tên check (chính xác): chat `postgres`, `redis`, `rabbitmq`; auth `postgres`; gateway `redis`; analytics `postgres`, `rabbitmq`; search `elasticsearch`, `rabbitmq`; notification `redis`, `rabbitmq`. Gateway **không** kiểm JWKS.
- Với consumer, `rabbitmq` = broker đang có channel **và** `channel.consume` đã trả về **trên chính channel đó**.
- notification-service: listener HTTP riêng, env `HEALTH_PORT`, mặc định **3050**, **không** có route nghiệp vụ.
- Cổng các service: chat 3000, auth 3010, gateway 3020, analytics 3030, search 3040, notification (health) 3050.
- **Tự viết, không dùng `@nestjs/terminus`**; mỗi service giữ bản copy riêng của `health.ts` và `health.controller.ts` (không package chung).
- **Test với dependency thật** (Postgres, Redis, RabbitMQ, Elasticsearch, HTTP). Fault injection chỉ để **làm hỏng/làm treo một dependency** bằng lỗi mạng thật; không mock Prisma/Redis/broker.
- Mọi việc dọn dẹp nằm trong lifecycle hook của Nest + `enableShutdownHooks()` ở mỗi `main.ts`; **không** có "ShutdownService" riêng.
- Code, tên file, lệnh và comment trong code viết tiếng Anh ngắn gọn; giải thích bằng tiếng Việt.
- **Không** thêm dòng `Co-Authored-By` vào commit khi làm theo plan này.

---

## 4. Chuẩn bị môi trường (Task 0)

Phase 9 **không tạo project mới**: nó sửa cả sáu project đã có. Vì thế "chuẩn bị môi trường" nặng hơn các phase trước — bạn cần cài dependency của **sáu** project, bật Postgres/Redis/RabbitMQ/Elasticsearch, tạo các file `.env.test` và áp migration cho ba database test.

### 4.1 Công cụ

| Công cụ | Phiên bản | Ghi chú |
|---|---|---|
| Node.js | **20 LTS trở lên** (plan được replay trên Node 22) | Nest 10 chạy tốt trên cả hai |
| npm | 10.x | Đi kèm Node 20/22 |
| PostgreSQL | **16** | Ba database test: `chat_test`, `auth_test`, `analytics_test` |
| Redis | 7 | Test chat/gateway dùng database 1, notification-service dùng database 2 |
| RabbitMQ | 3.x | Vhost `chat_test`, user `chat`/`chat` |
| Elasticsearch | **8.15** (single-node, tắt security) | **Chỉ search-service cần**; mọi test khác không đụng tới |
| git, curl | bất kỳ | Smoke test và các lệnh kiểm tra dùng `curl` |

Bạn đang đứng ở **thư mục gốc repo, tại commit nền `21314c6`** (kết quả Phase 8). Mọi lệnh bên dưới chạy từ thư mục gốc.

```bash run
node -e 'const [major] = process.versions.node.split(".").map(Number); if (major < 20) { console.error("need Node >= 20, got " + process.version); process.exit(1); }'
npm --version
git rev-parse --short HEAD
```

### 4.2 Hạ tầng — hai đường

Cả hai đường cho cùng kết quả: Postgres + Redis + RabbitMQ (+ Elasticsearch) chạy trên máy bạn, và các file `.env.test` trỏ vào chúng.

**Đường A — Docker (minh hoạ, máy của bạn nếu có Docker).** `docker-compose.yml` ở gốc repo đã định nghĩa sẵn mọi thứ (đã có từ các phase trước):

```bash
docker compose up -d postgres-test postgres-auth-test postgres-analytics-test redis rabbitmq elasticsearch
docker compose ps        # tất cả phải ở trạng thái running/healthy
```

Cổng Postgres theo compose: chat_test **5433**, auth_test **5436**, analytics_test **5438** (các cổng này khác 5432). Nếu theo đường Docker, hãy đổi cổng trong ba `DATABASE_URL` của mục 4.3 cho khớp (`localhost:5433/chat_test`, `localhost:5436/auth_test`, `localhost:5438/analytics_test`); Redis `6379`, RabbitMQ `5672` (user/password `chat`/`chat`, vhost `chat_test` do compose tạo sẵn), Elasticsearch `9200`.

**Đường B — Linux native (đường replay chạy thật).** Postgres 16 đã chạy ở cổng **5432** (user/password `postgres`/`postgres`), Redis ở **6379**, RabbitMQ ở **5672**. Tạo ba database test (lệnh **idempotent**: chỉ tạo khi chưa có):

```bash run match="analytics_test"
pg_isready -h localhost -p 5432
for db in chat_test auth_test analytics_test; do
  su postgres -c "psql -p 5432 -Atc \"select 1 from pg_database where datname='$db'\"" | grep -q 1 \
    || su postgres -c "createdb -p 5432 $db"
done
su postgres -c "psql -p 5432 -Atc \"select datname from pg_database where datname like '%\_test' order by 1\""
```

> Không có quyền `su postgres`? Dùng `psql "postgresql://postgres:postgres@localhost:5432/postgres" -c 'CREATE DATABASE auth_test'` (và hai database còn lại) — cùng kết quả.

Redis và RabbitMQ: kiểm tra chúng đang chạy, và tạo vhost/user cho test (cũng idempotent):

```bash run match="PONG"
redis-cli -p 6379 ping
rabbitmqctl list_vhosts -q | grep -qx chat_test || rabbitmqctl add_vhost chat_test >/dev/null
rabbitmqctl list_users -q | awk '{print $1}' | grep -qx chat || rabbitmqctl add_user chat chat >/dev/null
rabbitmqctl set_permissions -p chat_test chat ".*" ".*" ".*" >/dev/null
rabbitmqctl list_vhosts -q
```

> `./scripts/test-infra.sh` (có sẵn từ Phase 3, mở rộng ở các phase sau) làm cả việc này lẫn việc ghi các file `.env.test` ở 4.3; nó dừng với lỗi nếu **không có Elasticsearch** và không có Docker để bật nó. Plan này viết từng bước ra tường minh để bạn thấy mỗi thứ nằm ở đâu.

**Elasticsearch** (chỉ cho search-service). Docker: `docker compose up -d elasticsearch` (ảnh `elasticsearch:8.15.0`, `discovery.type=single-node`, `xpack.security.enabled=false`). Native: giải nén bản 8.15 và chạy với cùng hai cài đặt đó. Kiểm tra:

```bash run match="status.:.(green|yellow)"
# needs-es: Elasticsearch must answer on :9200 (search-service specs and Task 1/4/9 need it)
curl -fs http://localhost:9200/_cluster/health
```

### 4.3 Các file `.env.test` (không được commit)

`.env.test` bị `.gitignore` bỏ qua nên **không có** trong repo; bạn tự tạo năm file. Mỗi dòng là một dependency mà test của project đó dùng:

**Tạo file** `.env.test`:

```bash file=.env.test
DATABASE_URL="postgresql://postgres:postgres@localhost:5432/chat_test"
REDIS_URL="redis://localhost:6379/1"
AMQP_URL="amqp://chat:chat@localhost:5672/chat_test"
```

**Tạo file** `auth-service/.env.test`:

```bash file=auth-service/.env.test
DATABASE_URL="postgresql://postgres:postgres@localhost:5432/auth_test"
```

**Tạo file** `analytics-service/.env.test`:

```bash file=analytics-service/.env.test
DATABASE_URL="postgresql://postgres:postgres@localhost:5432/analytics_test"
AMQP_URL="amqp://chat:chat@localhost:5672/chat_test"
INTERNAL_SECRET="test-internal-secret"
```

**Tạo file** `search-service/.env.test`:

```bash file=search-service/.env.test
AMQP_URL="amqp://chat:chat@localhost:5672/chat_test"
ES_URL="http://localhost:9200"
ES_INDEX="messages_test"
INTERNAL_SECRET="test-internal-secret"
CHAT_SERVICE_URL="http://localhost:3000"
AUTH_JWKS_URL="http://localhost:3010/.well-known/jwks.json"
```

**Tạo file** `notification-service/.env.test`:

```bash file=notification-service/.env.test
AMQP_URL="amqp://chat:chat@localhost:5672/chat_test"
REDIS_URL="redis://localhost:6379/2"
```

Vì sao mỗi service một database Redis/DB riêng? Các test của chat-service/gateway (Redis db 1) và notification-service (Redis db 2) **dọn dữ liệu** của mình; tách database để một bộ test không xoá dữ liệu của bộ khác. Gateway không có `.env.test`: `test/jest.env.ts` của nó đặt sẵn `REDIS_URL` mặc định db 1.

### 4.4 Cài dependency của sáu project (bước chậm nhất)

Mỗi project có `package.json` + `package-lock.json` riêng nên phải cài **riêng từng cái**. Dùng `npm ci` (cài đúng theo lockfile của Phase 8, không đổi gì). Bước này mất vài phút:

```bash run timeout=1800
for d in . auth-service gateway analytics-service search-service notification-service; do
  echo "== npm ci in $d"
  (cd "$d" && npm ci --no-audit --no-fund --loglevel=error)
done
```

Ba project dùng Prisma (chat ở gốc, auth, analytics) cần sinh Prisma Client và áp migration lên database test:

```bash run
for d in . auth-service analytics-service; do
  (cd "$d" && npx prisma generate >/dev/null && npm run -s prisma:migrate:test)
done
```

`prisma:migrate:test` là `dotenv -e .env.test -- prisma migrate deploy`: áp **các migration đã có sẵn** trong repo (Phase 8 không thêm migration nào, Phase 9 cũng không) lên `chat_test`, `auth_test`, `analytics_test`.

Cuối cùng, xác nhận trạng thái nền **xanh** trước khi sửa gì — nếu bước này đỏ thì lỗi nằm ở môi trường, không phải ở plan:

```bash run timeout=900
for d in . auth-service gateway analytics-service search-service notification-service; do
  echo "== typecheck $d"
  (cd "$d" && npx tsc --noEmit)
done
```

---

## Task 1: `isConsuming()` nói thật (analytics, search, notification)

**Mục tiêu.** Cả ba service có consumer RabbitMQ (analytics-service, search-service, notification-service) trả lời đúng câu hỏi "consumer này **đang thật sự nhận message** chứ?" — kể cả ngay sau khi kết nối RabbitMQ rớt và đang nối lại. **Vì sao ở lúc này:** readiness của một consumer (Task 4, 5) chỉ đáng tin nếu `isConsuming()` nói thật, nên phải sửa nó **trước** khi đặt nó vào `/health/ready`.

**File:** Sửa `{analytics,search,notification}-service/src/broker/broker.service.ts`, `…/src/consumer/{analytics,search,notification}.consumer.ts` và ba file `…lifecycle.spec.ts`.

**Hợp đồng tạo ra:**
- `BrokerService.currentChannel(): amqp.ConfirmChannel | undefined` — channel đang giữ, `undefined` khi mất kết nối hoặc đang shutdown.
- `<Service>Consumer.isConsuming(): boolean` — `true` **chỉ khi** `this.current` đã được gán **và** `this.current.channel === this.broker.currentChannel()`. (Search-service đã có `isConsuming()` từ Phase 8 nhưng với định nghĩa yếu hơn; analytics và notification chưa có.)

### Bước 0 — Hiểu lỗi trước khi sửa

Cả ba consumer giữ một biến `current = { channel, tag }` — channel đang consume và *consumer tag* (để huỷ consume lúc shutdown). `current` được gán khi `channel.consume` trả về, nhưng **không ai xoá nó khi kết nối rớt**. Phase 8 định nghĩa `isConsuming()` của search-service là `this.current !== undefined`. Hậu quả theo dòng thời gian:

```
t0  consume xong         current = {ch1, tag}       isConsuming() = true   ✔
t1  RabbitMQ rớt         ch1 chết, broker.channel = undefined
                         current vẫn = {ch1, tag}   isConsuming() = true   ✘ (sai!)
t2  reconnect, consume   current = {ch2, tag'}      isConsuming() = true   ✔
```

Trong khoảng t1–t2, readiness sẽ báo `rabbitmq: up` cho một consumer **không nhận được message nào**.

### Bước 1 — Viết test trước (RED)

Mỗi service thêm một test vào file `*.lifecycle.spec.ts` có sẵn. Test dùng **RabbitMQ thật**: chờ consumer `true`, gọi `broker.restart()` (đóng kết nối thật, `BrokerService` tự nối lại sau `reconnectDelayMs`), rồi khẳng định `false` rồi `true`. Hai điểm tinh tế:

- `reconnectDelayMs: 1500` (harness mặc định là 200 ms): cửa sổ "mất kết nối" phải **đủ dài để test quan sát được** trạng thái `false`. Với 200 ms, `waitFor` (poll 25 ms) có thể bỏ lỡ nó.
- Giá trị `false` ở giữa chính là test hồi quy của lỗi "`current` cũ".

Analytics:

**Sửa file** `analytics-service/src/consumer/analytics.lifecycle.spec.ts`:

```edit file=analytics-service/src/consumer/analytics.lifecycle.spec.ts
<<<<<<< SEARCH
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
import { resetBroker } from '../../test/broker';
import { readEvent, waitFor } from '../../test/harness';
import * as amqp from 'amqplib';

describe('analytics-service lifecycle', () => {
=======
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
import { resetBroker } from '../../test/broker';
import { AnalyticsConsumer } from './analytics.consumer';
import { createHarness, readEvent, waitFor } from '../../test/harness';
import * as amqp from 'amqplib';

describe('analytics-service lifecycle', () => {
>>>>>>> REPLACE
<<<<<<< SEARCH
    await expect(app.close()).resolves.toBeUndefined();
    await resetBroker(url);
  });
});
=======
    await expect(app.close()).resolves.toBeUndefined();
    await resetBroker(url);
  });

  it('isConsuming follows the connection: true, false after the connection drops, true again after reconnect', async () => {
    const h = await createHarness({ reconnectDelayMs: 1500 });
    const consumer = h.moduleRef.get(AnalyticsConsumer);
    const broker = h.moduleRef.get(BrokerService);
    try {
      await waitFor(() => consumer.isConsuming());
      expect(consumer.isConsuming()).toBe(true);

      await broker.restart();
      await waitFor(() => !consumer.isConsuming());
      expect(consumer.isConsuming()).toBe(false);

      await waitFor(() => consumer.isConsuming());
      expect(consumer.isConsuming()).toBe(true);
    } finally {
      await h.close();
    }
  });
});
>>>>>>> REPLACE
```

Search:

**Sửa file** `search-service/src/consumer/search.lifecycle.spec.ts`:

```edit file=search-service/src/consumer/search.lifecycle.spec.ts
<<<<<<< SEARCH
import { MessageIndex } from '../search/message-index';
import { resetBroker } from '../../test/broker';
import { esClient, refresh, resetIndex } from '../../test/es';
import { createdEvent, waitFor } from '../../test/harness';

describe('search-service lifecycle', () => {
  it('starts without a broker and connects, then consumes, once the broker is reachable', async () => {
=======
import { MessageIndex } from '../search/message-index';
import { resetBroker } from '../../test/broker';
import { esClient, refresh, resetIndex } from '../../test/es';
import { createdEvent, createHarness, waitFor } from '../../test/harness';

describe('search-service lifecycle', () => {
  it('starts without a broker and connects, then consumes, once the broker is reachable', async () => {
>>>>>>> REPLACE
<<<<<<< SEARCH
      await resetBroker(url);
    }
  });
});
=======
      await resetBroker(url);
    }
  });

  it('isConsuming follows the connection: true, false after the connection drops, true again after reconnect', async () => {
    const h = await createHarness({ reconnectDelayMs: 1500 });
    const consumer = h.moduleRef.get(SearchConsumer);
    const broker = h.moduleRef.get(BrokerService);
    try {
      await waitFor(() => consumer.isConsuming());
      expect(consumer.isConsuming()).toBe(true);

      await broker.restart();
      await waitFor(() => !consumer.isConsuming());
      expect(consumer.isConsuming()).toBe(false);

      await waitFor(() => consumer.isConsuming());
      expect(consumer.isConsuming()).toBe(true);
    } finally {
      await h.close();
    }
  });
});
>>>>>>> REPLACE
```

Notification:

**Sửa file** `notification-service/src/consumer/notification.lifecycle.spec.ts`:

```edit file=notification-service/src/consumer/notification.lifecycle.spec.ts
<<<<<<< SEARCH
import { execFileSync, spawnSync } from 'child_process';
import { createHarness, Harness, makeEvent, waitFor } from '../../test/harness';
import { BrokerService } from '../broker/broker.service';
import { withChannel } from '../../test/broker';

const hasRabbitmqctl = spawnSync('rabbitmqctl', ['--version']).status === 0;
=======
import { execFileSync, spawnSync } from 'child_process';
import { createHarness, Harness, makeEvent, waitFor } from '../../test/harness';
import { BrokerService } from '../broker/broker.service';
import { NotificationConsumer } from './notification.consumer';
import { withChannel } from '../../test/broker';

const hasRabbitmqctl = spawnSync('rabbitmqctl', ['--version']).status === 0;
>>>>>>> REPLACE
<<<<<<< SEARCH

    await h.closeApp(); // must not hang or throw
  });
});
=======

    await h.closeApp(); // must not hang or throw
  });

  it('isConsuming follows the connection: true, false after the connection drops, true again after reconnect', async () => {
    h = await createHarness({ reconnectDelayMs: 1500 });
    const consumer = h.moduleRef.get(NotificationConsumer);
    const broker = h.moduleRef.get(BrokerService);

    await waitFor(() => consumer.isConsuming());
    expect(consumer.isConsuming()).toBe(true);

    await broker.restart();
    await waitFor(() => !consumer.isConsuming());
    expect(consumer.isConsuming()).toBe(false);

    await waitFor(() => consumer.isConsuming());
    expect(consumer.isConsuming()).toBe(true);
  });
});
>>>>>>> REPLACE
```

Chạy ba spec — phải **đỏ**, nhưng mỗi service đỏ theo một cách khác nhau (đó cũng là bằng chứng test kiểm đúng thứ cần kiểm):

```bash run cwd=analytics-service expect=fail match="TS2339"
npx jest src/consumer/analytics.lifecycle
```

```bash run cwd=notification-service expect=fail match="TS2339"
npx jest src/consumer/notification.lifecycle
```

Analytics và notification **chưa có** `isConsuming()` nên TypeScript từ chối biên dịch (`TS2339: Property 'isConsuming' does not exist`).

```bash run cwd=search-service expect=fail match="waitFor timed out"
# needs-es: search-service harness boots against a real Elasticsearch
npx jest src/consumer/search.lifecycle -t "isConsuming follows the connection"
```

Search-service **đã có** `isConsuming()` nên biên dịch được; test đỏ ở đúng lỗi thật: sau `broker.restart()`, `isConsuming()` vẫn `true` nên `waitFor(() => !consumer.isConsuming())` hết giờ ("waitFor timed out after 8000ms").

### Bước 2 — Sửa (GREEN)

**2a. `BrokerService.currentChannel()`** (cả ba service). Chỉ lộ ra channel đang giữ:

**Sửa file** `analytics-service/src/broker/broker.service.ts`:

```edit file=analytics-service/src/broker/broker.service.ts
<<<<<<< SEARCH
    return this.channel !== undefined;
  }

  /** The first attempt is awaited; a failure schedules a retry instead of throwing. */
  async onModuleInit(): Promise<void> {
    await this.connect();
=======
    return this.channel !== undefined;
  }

  /** The channel currently held; undefined while disconnected (or shutting down). */
  currentChannel(): amqp.ConfirmChannel | undefined {
    return this.channel;
  }

  /** The first attempt is awaited; a failure schedules a retry instead of throwing. */
  async onModuleInit(): Promise<void> {
    await this.connect();
>>>>>>> REPLACE
```

**Sửa file** `search-service/src/broker/broker.service.ts`:

```edit file=search-service/src/broker/broker.service.ts
<<<<<<< SEARCH
    return this.channel !== undefined;
  }

  /** The first attempt is awaited; a failure schedules a retry instead of throwing. */
  async onModuleInit(): Promise<void> {
    await this.connect();
=======
    return this.channel !== undefined;
  }

  /** The channel currently held; undefined while disconnected (or shutting down). */
  currentChannel(): amqp.ConfirmChannel | undefined {
    return this.channel;
  }

  /** The first attempt is awaited; a failure schedules a retry instead of throwing. */
  async onModuleInit(): Promise<void> {
    await this.connect();
>>>>>>> REPLACE
```

**Sửa file** `notification-service/src/broker/broker.service.ts`:

```edit file=notification-service/src/broker/broker.service.ts
<<<<<<< SEARCH
    return this.channel !== undefined;
  }

  /** The first attempt is awaited; a failure schedules a retry instead of throwing. */
  async onModuleInit(): Promise<void> {
    await this.connect();
=======
    return this.channel !== undefined;
  }

  /** The channel currently held; undefined while disconnected (or shutting down). */
  currentChannel(): amqp.ConfirmChannel | undefined {
    return this.channel;
  }

  /** The first attempt is awaited; a failure schedules a retry instead of throwing. */
  async onModuleInit(): Promise<void> {
    await this.connect();
>>>>>>> REPLACE
```

**2b. `isConsuming()` ở ba consumer.**

**Sửa file** `analytics-service/src/consumer/analytics.consumer.ts`:

```edit file=analytics-service/src/consumer/analytics.consumer.ts
<<<<<<< SEARCH
    this.broker.onReady((channel) => this.start(channel));
  }

  async beforeApplicationShutdown(): Promise<void> {
    if (this.current) {
      await this.current.channel.cancel(this.current.tag).catch(() => undefined);
=======
    this.broker.onReady((channel) => this.start(channel));
  }

  /**
   * True only while the consumer is registered on the broker's current channel: false once that
   * connection drops (the stale `current` points at a dead channel) until the reconnect consumes again.
   */
  isConsuming(): boolean {
    return this.current !== undefined && this.current.channel === this.broker.currentChannel();
  }

  async beforeApplicationShutdown(): Promise<void> {
    if (this.current) {
      await this.current.channel.cancel(this.current.tag).catch(() => undefined);
>>>>>>> REPLACE
```

**Sửa file** `search-service/src/consumer/search.consumer.ts`:

```edit file=search-service/src/consumer/search.consumer.ts
<<<<<<< SEARCH
    });
  }

  /** True once channel.consume has returned, i.e. messages are actually being delivered. */
  isConsuming(): boolean {
    return this.current !== undefined;
  }

  async beforeApplicationShutdown(): Promise<void> {
=======
    });
  }

  /**
   * True only while the consumer is registered on the broker's current channel: false once that
   * connection drops (the stale `current` points at a dead channel) until the reconnect consumes again.
   */
  isConsuming(): boolean {
    return this.current !== undefined && this.current.channel === this.broker.currentChannel();
  }

  async beforeApplicationShutdown(): Promise<void> {
>>>>>>> REPLACE
```

**Sửa file** `notification-service/src/consumer/notification.consumer.ts`:

```edit file=notification-service/src/consumer/notification.consumer.ts
<<<<<<< SEARCH
    this.broker.onReady((channel) => this.start(channel));
  }

  async beforeApplicationShutdown(): Promise<void> {
    if (this.current) {
      await this.current.channel.cancel(this.current.tag).catch(() => undefined);
=======
    this.broker.onReady((channel) => this.start(channel));
  }

  /**
   * True only while the consumer is registered on the broker's current channel: false once that
   * connection drops (the stale `current` points at a dead channel) until the reconnect consumes again.
   */
  isConsuming(): boolean {
    return this.current !== undefined && this.current.channel === this.broker.currentChannel();
  }

  async beforeApplicationShutdown(): Promise<void> {
    if (this.current) {
      await this.current.channel.cancel(this.current.tag).catch(() => undefined);
>>>>>>> REPLACE
```

Bốn câu hỏi cho dòng quan trọng nhất, `this.current.channel === this.broker.currentChannel()`:

1. *Nghĩa là gì:* consumer chỉ được coi là "đang consume" khi channel mà nó đã đăng ký **chính là** channel mà broker đang giữ — so sánh **danh tính đối tượng** (`===`), không phải so sánh "có channel hay không".
2. *Vì sao cần:* sau một lần reconnect, broker có channel **mới** *trước* khi consumer kịp gọi `consume` trên nó. Nếu chỉ hỏi "broker có channel không?" thì trong khoảng đó ta báo `up` sai; nếu chỉ hỏi "`current` có không?" thì ta báo `up` sai suốt lúc mất kết nối (dòng thời gian ở Bước 0).
3. *Vì sao chọn cách này:* xem hộp lỗi bên dưới (các phương án A/B/C).
4. *Hoạt động thế nào:* khi kết nối rớt, `BrokerService.onClosed` đặt `channel = undefined` ⇒ `currentChannel()` trả `undefined` ⇒ phép so sánh thành `false` **không cần thêm trạng thái hay listener nào**. Khi reconnect xong và consumer `consume` trên channel mới, `current` được gán lại `{ch2, tag'}` và `ch2 === currentChannel()` ⇒ `true`.

Chạy lại: ba spec lifecycle phải xanh, cùng toàn bộ test của từng service.

```bash run cwd=analytics-service timeout=900
npx jest && npx tsc --noEmit
```

```bash run cwd=notification-service timeout=900
npx jest && npx tsc --noEmit
```

```bash run cwd=search-service timeout=900
# needs-es: full search-service suite uses a real Elasticsearch
npx jest && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix: make isConsuming follow the broker channel in all consumers"
```

### ⚠ Lỗi hay gặp: `isConsuming()` báo `true` trong lúc consumer đã mất kết nối

- **Triệu chứng.** Không có thông báo lỗi nào — đó là cái khó. Nếu bạn đưa `isConsuming()` kiểu cũ vào `/health/ready`, readiness sẽ trả `200` trong lúc RabbitMQ đã chết/đang nối lại, tức load balancer tiếp tục coi instance này là khoẻ dù nó không xử lý message. Trong test: sau `broker.restart()` điều kiện `!consumer.isConsuming()` không bao giờ đúng nên `waitFor` ném `waitFor timed out after 8000ms`.
- **Nguyên nhân gốc.** `current` được gán khi `consume` trả về nhưng không bao giờ bị xoá khi kết nối đóng. Biến chứa *trạng thái đã cũ* (`ch1`) được dùng để trả lời câu hỏi về *hiện tại*. Ở tầng thiết kế: một cờ "đang chạy" lưu riêng phải được đồng bộ với đời sống của kết nối; cách đơn giản hơn là **suy ra** nó từ nguồn sự thật duy nhất (channel hiện tại của broker).
- **Các phương án.**
  - **A. Xoá `current` trong handler `close` của channel/connection.** Đúng ngữ nghĩa, nhưng thêm một listener và thêm một đường mã ghi vào `current`; còn `current` lại là thứ shutdown dùng để `cancel` consumer, nên xoá nó sớm làm đổi hành vi shutdown. Dễ gây lệch giữa hai nơi cùng ghi `current`.
  - **B. Dùng `broker.isReady()` (broker có channel).** Không cần sửa consumer. Nhưng yếu hơn điều ta cần: ngay sau reconnect broker đã có channel mới trong khi consumer **chưa** `consume` trên nó ⇒ báo `up` sớm.
  - **C. So danh tính channel: `current.channel === broker.currentChannel()`.** Không thêm trạng thái, không thêm listener; đúng cả ở cửa sổ "vừa reconnect, chưa consume".
- **Chọn gì & vì sao.** **C.** `BrokerService.onClosed` vốn đã đặt `channel = undefined` khi kết nối rớt, nên chỉ cần *đọc* nó. Ít trạng thái hơn = ít chỗ lệch hơn. `current` vẫn giữ channel cũ nên `beforeApplicationShutdown` vẫn dùng nó để `cancel` (đã có `.catch`), hành vi shutdown không đổi.
- **Cách sửa.** Hai khối `edit` ở Bước 2 (`currentChannel()` + `isConsuming()` so sánh channel).
- **Cách kiểm chứng.** Test `isConsuming follows the connection: true, false after the connection drops, true again after reconnect` ở cả ba service — chạy với RabbitMQ thật, đỏ trước khi sửa, xanh sau khi sửa.

---

## Task 2: chat-service — khuôn mẫu health (`/health/live`, `/health/ready`)

**Mục tiêu.** chat-service (project ở **thư mục gốc**) có hai endpoint health; `ready` ping thật Postgres, Redis và "publisher RabbitMQ có channel", chạy song song, mỗi check có timeout, trả `503` kèm trạng thái từng check khi có cái hỏng. Task này **định nghĩa khuôn** mà năm service còn lại sao chép. **Vì sao ở lúc này:** Task 1 đã làm cho `isConsuming()` đáng tin; chat-service có đủ ba dependency nên là chỗ tốt nhất để thiết kế khuôn, rồi các service khác chỉ đổi danh sách check.

**File:** Tạo `src/health/health.ts`, `src/health/health.controller.ts`, `src/health/health.module.ts`, `src/health/health.spec.ts`; Sửa `src/app.module.ts`.

**Hợp đồng tạo ra** (mọi service dùng lại y nguyên):
- `type HealthCheck = { name: string; run: () => Promise<void> }` (resolve = up, reject hoặc quá giờ = down).
- `type HealthReport = { status: 'ok' | 'unavailable'; checks: Record<string, 'up' | 'down'> }`.
- `runChecks(checks, timeoutMs, onFailure?) : Promise<HealthReport>` — song song, mỗi check có timeout riêng (dọn timer), **không bao giờ ném**.
- `healthTimeoutMs(env = process.env): number` — đọc `HEALTH_CHECK_TIMEOUT_MS`, mặc định 2000, **ném** nếu không phải số nguyên dương.
- Token DI `HEALTH_CHECKS`, `HEALTH_TIMEOUT_MS`; `HealthController` với `GET health/live` và `GET health/ready`.

### Bước 1 — Viết test trước (RED)

Spec dùng **lỗi thật**, không mock. Mỗi test dựng cả `AppModule` chat-service (Postgres, Redis, RabbitMQ thật) trên cổng ngẫu nhiên rồi gọi HTTP thật. Các tình huống:

| Test | Cách gây lỗi (thật) |
|---|---|
| mọi dependency khoẻ → 200 | không gây lỗi |
| `postgres` down | `PrismaClient` trỏ vào **cổng đóng** (mở server cổng 0, lấy số cổng, đóng lại) |
| `redis` down | `disconnect()` client thật |
| `rabbitmq` down | publisher không có `AMQP_URL` ⇒ không bao giờ có channel |
| dependency **treo** | `hangingServer()` — server TCP nhận kết nối nhưng **không bao giờ trả lời**; `HEALTH_CHECK_TIMEOUT_MS=300` ⇒ 503 trong < 1500 ms |
| mọi dependency hỏng | `/live` vẫn 200; body `/ready` không chứa host/cổng/chuỗi lỗi; log có đúng ba dòng warn |
| `runChecks` (đơn vị) | rỗng = ok; ném = down; `onFailure` ném vẫn không sao; check không bao giờ settle = down sau timeout; chạy song song; không rò timer |

Các helper (`closedPort`, `hangingServer`, `getJson`…) nằm ngay trong spec và **được copy theo từng service** (nếp của repo: service độc lập, không package test chung).

**Tạo file** `src/health/health.spec.ts`:

```typescript file=src/health/health.spec.ts
import { INestApplication, Logger } from '@nestjs/common';
import { Test, TestingModuleBuilder } from '@nestjs/testing';
import { PrismaClient } from '@prisma/client';
import Redis from 'ioredis';
import { AddressInfo, createServer, Server, Socket } from 'net';
import { AppModule } from '../app.module';
import { MESSAGING_OPTIONS, MessagingOptions } from '../messaging/event.publisher';
import { PrismaService } from '../prisma/prisma.service';
import { REDIS } from '../redis/redis.constants';
import { HealthCheck, healthTimeoutMs, runChecks } from './health';

type Override = (builder: TestingModuleBuilder) => TestingModuleBuilder;

interface Running {
  app: INestApplication;
  url: string;
}

async function startApp(override: Override = (b) => b): Promise<Running> {
  const moduleRef = await override(Test.createTestingModule({ imports: [AppModule] })).compile();
  const app = moduleRef.createNestApplication({ logger: false });
  await app.listen(0);
  const port = (app.getHttpServer().address() as AddressInfo).port;
  return { app, url: `http://127.0.0.1:${port}` };
}

/** A port on which nothing listens. */
async function closedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

/** A TCP server that accepts connections and never replies. */
async function hangingServer(): Promise<{ port: number; close: () => Promise<void> }> {
  const sockets = new Set<Socket>();
  const server: Server = createServer((socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  return {
    port,
    close: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

function noBrokerOptions(amqpUrl?: string): MessagingOptions {
  return { amqpUrl, confirmTimeoutMs: 2000, reconnectDelayMs: 1000 };
}

function deadRedis(url: string): Redis {
  const client = new Redis(url, {
    lazyConnect: true,
    maxRetriesPerRequest: 0,
    retryStrategy: () => null,
  });
  client.on('error', () => undefined);
  return client;
}

async function getJson(url: string): Promise<{ status: number; body: any; ms: number }> {
  const started = Date.now();
  const res = await fetch(url);
  const body = await res.json();
  return { status: res.status, body, ms: Date.now() - started };
}

describe('health endpoints (chat-service)', () => {
  it('ready returns 200 and all checks up when dependencies are healthy', async () => {
    const { app, url } = await startApp();
    try {
      const res = await getJson(`${url}/health/ready`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({
        status: 'ok',
        checks: { postgres: 'up', redis: 'up', rabbitmq: 'up' },
      });
    } finally {
      await app.close();
    }
  });

  it('live returns 200 {"status":"ok"}', async () => {
    const { app, url } = await startApp();
    try {
      const res = await getJson(`${url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    } finally {
      await app.close();
    }
  });

  describe('ready returns 503 with the failing check down', () => {
    it('postgres pointed at a closed port', async () => {
      const port = await closedPort();
      const prisma = new PrismaClient({
        datasourceUrl: `postgresql://postgres:postgres@127.0.0.1:${port}/chat_test`,
      });
      const { app, url } = await startApp((b) => b.overrideProvider(PrismaService).useValue(prisma));
      try {
        const res = await getJson(`${url}/health/ready`);
        expect(res.status).toBe(503);
        expect(res.body).toEqual({
          status: 'unavailable',
          checks: { postgres: 'down', redis: 'up', rabbitmq: 'up' },
        });
      } finally {
        await app.close();
        await prisma.$disconnect();
      }
    });

    it('redis client disconnected', async () => {
      const { app, url } = await startApp();
      try {
        app.get<Redis>(REDIS).disconnect();
        const res = await getJson(`${url}/health/ready`);
        expect(res.status).toBe(503);
        expect(res.body).toEqual({
          status: 'unavailable',
          checks: { postgres: 'up', redis: 'down', rabbitmq: 'up' },
        });
      } finally {
        await app.close();
      }
    });

    it('rabbitmq publisher with no channel', async () => {
      const { app, url } = await startApp((b) =>
        b.overrideProvider(MESSAGING_OPTIONS).useValue(noBrokerOptions(undefined)),
      );
      try {
        const res = await getJson(`${url}/health/ready`);
        expect(res.status).toBe(503);
        expect(res.body).toEqual({
          status: 'unavailable',
          checks: { postgres: 'up', redis: 'up', rabbitmq: 'down' },
        });
      } finally {
        await app.close();
      }
    });
  });

  it('a dependency that hangs does not hang ready', async () => {
    const hang = await hangingServer();
    const old = process.env.HEALTH_CHECK_TIMEOUT_MS;
    process.env.HEALTH_CHECK_TIMEOUT_MS = '300';
    const redis = new Redis(`redis://127.0.0.1:${hang.port}`, { maxRetriesPerRequest: 3 });
    redis.on('error', () => undefined);
    let running: Running | undefined;
    try {
      running = await startApp((b) => b.overrideProvider(REDIS).useValue(redis));
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body.checks.redis).toBe('down');
      expect(res.ms).toBeLessThan(1500);
    } finally {
      if (old === undefined) delete process.env.HEALTH_CHECK_TIMEOUT_MS;
      else process.env.HEALTH_CHECK_TIMEOUT_MS = old;
      // The never-replying server would make quit() wait forever: end the client first
      // (destroying the server side makes its socket close promptly), then the app.
      if (redis.status !== 'end') {
        const ended = new Promise<void>((resolve) => redis.once('end', () => resolve()));
        redis.disconnect();
        await hang.close();
        await ended;
      } else {
        await hang.close();
      }
      await running?.app.close();
    }
  });

  describe('with every dependency broken', () => {
    let running: Running;
    let prisma: PrismaClient;
    let urls: string[];
    let hostPorts: string[];
    let warn: jest.SpyInstance;

    beforeAll(async () => {
      const [pgPort, redisPort, amqpPort] = [await closedPort(), await closedPort(), await closedPort()];
      const pgUrl = `postgresql://postgres:postgres@127.0.0.1:${pgPort}/chat_test`;
      const redisUrl = `redis://127.0.0.1:${redisPort}`;
      const amqpUrl = `amqp://chat:chat@127.0.0.1:${amqpPort}/chat_test`;
      urls = [pgUrl, redisUrl, amqpUrl];
      hostPorts = [pgPort, redisPort, amqpPort].map((p) => `127.0.0.1:${p}`);
      warn = jest.spyOn(Logger.prototype, 'warn');
      prisma = new PrismaClient({ datasourceUrl: pgUrl });
      running = await startApp((b) =>
        b
          .overrideProvider(PrismaService)
          .useValue(prisma)
          .overrideProvider(REDIS)
          .useValue(deadRedis(redisUrl))
          .overrideProvider(MESSAGING_OPTIONS)
          .useValue(noBrokerOptions(amqpUrl)),
      );
    });

    afterAll(async () => {
      await running.app.close();
      await prisma.$disconnect();
      warn.mockRestore();
    });

    it('live stays 200 when every dependency is down', async () => {
      const res = await getJson(`${running.url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    });

    it('ready body contains no connection string, host or error text', async () => {
      warn.mockClear();
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(Object.keys(res.body).sort()).toEqual(['checks', 'status']);
      expect(Object.keys(res.body.checks).sort()).toEqual(['postgres', 'rabbitmq', 'redis']);
      for (const v of Object.values(res.body.checks)) expect(['up', 'down']).toContain(v);
      expect(['ok', 'unavailable']).toContain(res.body.status);
      expect(res.body).toEqual({
        status: 'unavailable',
        checks: { postgres: 'down', redis: 'down', rabbitmq: 'down' },
      });

      // Every failure is logged with its message, and none of that text reaches the body.
      const failures = warn.mock.calls
        .map((c) => String(c[0]))
        .filter((m) => m.startsWith('health check '));
      expect(failures.map((m) => m.split(' ')[2]).sort()).toEqual(['postgres', 'rabbitmq', 'redis']);
      const messages = failures.map((m) => m.replace(/^health check \S+ failed: /, ''));
      for (const m of messages) expect(m.length).toBeGreaterThan(0);

      const text = JSON.stringify(res.body);
      for (const s of [...urls, ...hostPorts, ...messages]) expect(text).not.toContain(s);
    });
  });
});

describe('runChecks', () => {
  afterEach(() => jest.useRealTimers());

  it('an empty list is ok', async () => {
    expect(await runChecks([], 1000)).toEqual({ status: 'ok', checks: {} });
  });

  it('a throwing check is down and onFailure is called with its name', async () => {
    const onFailure = jest.fn();
    const boom = new Error('boom');
    const checks: HealthCheck[] = [
      { name: 'a', run: async () => undefined },
      {
        name: 'b',
        run: () => {
          throw boom;
        },
      },
      { name: 'c', run: () => Promise.reject(boom) },
    ];
    const report = await runChecks(checks, 1000, onFailure);
    expect(report).toEqual({ status: 'unavailable', checks: { a: 'up', b: 'down', c: 'down' } });
    expect(onFailure).toHaveBeenCalledWith('b', boom);
    expect(onFailure).toHaveBeenCalledWith('c', boom);
    expect(onFailure).toHaveBeenCalledTimes(2);
  });

  it('never throws, even if onFailure throws', async () => {
    const report = await runChecks([{ name: 'x', run: () => Promise.reject(new Error('x')) }], 1000, () => {
      throw new Error('logger broke');
    });
    expect(report).toEqual({ status: 'unavailable', checks: { x: 'down' } });
  });

  it('a check that never settles is down after the timeout', async () => {
    jest.useFakeTimers();
    const onFailure = jest.fn();
    const pending = runChecks([{ name: 'slow', run: () => new Promise<void>(() => undefined) }], 500, onFailure);
    await jest.advanceTimersByTimeAsync(500);
    expect(await pending).toEqual({ status: 'unavailable', checks: { slow: 'down' } });
    expect(onFailure).toHaveBeenCalledWith('slow', expect.any(Error));
    expect(jest.getTimerCount()).toBe(0);
  });

  it('runs checks in parallel', async () => {
    jest.useFakeTimers();
    const wait = () => new Promise<void>((r) => setTimeout(r, 100));
    const pending = runChecks(
      [
        { name: 'a', run: wait },
        { name: 'b', run: wait },
      ],
      150,
    );
    await jest.advanceTimersByTimeAsync(100);
    expect(await pending).toEqual({ status: 'ok', checks: { a: 'up', b: 'up' } });
  });

  it('clears its timers once every check settled (no leaked handles)', async () => {
    jest.useFakeTimers();
    await runChecks(
      [
        { name: 'a', run: async () => undefined },
        { name: 'b', run: () => Promise.reject(new Error('b')) },
      ],
      60_000,
    );
    expect(jest.getTimerCount()).toBe(0);
  });
});

describe('healthTimeoutMs', () => {
  it('defaults to 2000', () => {
    expect(healthTimeoutMs({})).toBe(2000);
  });

  it('parses a positive integer', () => {
    expect(healthTimeoutMs({ HEALTH_CHECK_TIMEOUT_MS: '300' })).toBe(300);
  });

  it.each(['0', '-5', '1.5', 'abc', '10ms', ' '])('throws on %p', (value) => {
    expect(() => healthTimeoutMs({ HEALTH_CHECK_TIMEOUT_MS: value })).toThrow(/HEALTH_CHECK_TIMEOUT_MS/);
  });
});
```

```bash run expect=fail match="TS2307"
npx jest src/health
```

**Vì sao đỏ.** `health.spec.ts` import `./health` (`HealthCheck`, `healthTimeoutMs`, `runChecks`) — file chưa tồn tại nên TypeScript báo `TS2307: Cannot find module './health'`.

### Bước 2 — Viết code (GREEN)

**2a. `health.ts` — phần lõi, không phụ thuộc Nest.**

**Tạo file** `src/health/health.ts`:

```typescript file=src/health/health.ts
/**
 * Generic readiness primitives. Self-contained on purpose (Node only) so the same file
 * can be copied verbatim into every service; only health.module.ts is service-specific.
 */

/** A dependency probe: resolves = up, rejects (or times out) = down. */
export type HealthCheck = { name: string; run: () => Promise<void> };

export type HealthReport = {
  status: 'ok' | 'unavailable';
  checks: Record<string, 'up' | 'down'>;
};

/** DI token for the service's HealthCheck[] (provided by health.module.ts). */
export const HEALTH_CHECKS = Symbol('HEALTH_CHECKS');
/** DI token for the per-check timeout in ms (provided by health.module.ts). */
export const HEALTH_TIMEOUT_MS = Symbol('HEALTH_TIMEOUT_MS');

export const DEFAULT_HEALTH_TIMEOUT_MS = 2000;

/**
 * Reads HEALTH_CHECK_TIMEOUT_MS (positive integer). Unset or empty falls back to 2000; anything
 * else that is not a positive integer throws.
 */
export function healthTimeoutMs(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env.HEALTH_CHECK_TIMEOUT_MS;
  if (raw === undefined || raw === '') return DEFAULT_HEALTH_TIMEOUT_MS;
  const value = Number(raw);
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`HEALTH_CHECK_TIMEOUT_MS must be a positive integer, got "${raw}"`);
  }
  return value;
}

async function runOne(check: HealthCheck, timeoutMs: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new Error(`timed out after ${timeoutMs}ms`)),
      timeoutMs,
    );
  });
  try {
    // Promise.resolve().then(...) turns a synchronous throw into a rejection.
    await Promise.race([Promise.resolve().then(() => check.run()), timeout]);
  } finally {
    clearTimeout(timer);
  }
}

/** Runs all checks in parallel, each bounded by timeoutMs. Never throws. */
export async function runChecks(
  checks: HealthCheck[],
  timeoutMs: number,
  onFailure?: (name: string, err: unknown) => void,
): Promise<HealthReport> {
  const results = await Promise.all(
    checks.map(async (check): Promise<[string, 'up' | 'down']> => {
      try {
        await runOne(check, timeoutMs);
        return [check.name, 'up'];
      } catch (err) {
        try {
          onFailure?.(check.name, err);
        } catch {
          // A broken failure hook must not break the probe.
        }
        return [check.name, 'down'];
      }
    }),
  );
  const report: HealthReport = { status: 'ok', checks: {} };
  for (const [name, state] of results) {
    report.checks[name] = state;
    if (state === 'down') report.status = 'unavailable';
  }
  return report;
}
```

Bốn câu hỏi cho các đoạn quan trọng:

| Đoạn | (1) Nghĩa là gì | (2) Vì sao cần | (3) Vì sao chọn cách này | (4) Hoạt động thế nào |
|---|---|---|---|---|
| `runOne`: `Promise.race([check.run(), timeout])` + `finally clearTimeout` | Chạy một check, nhưng bỏ cuộc sau `timeoutMs` | Dependency **treo** (nhận TCP, không trả lời) không bao giờ resolve/reject — thiếu timeout thì `/ready` treo theo và **chính probe thành sự cố** | `Promise.race` đơn giản, không cần `AbortController` (không phải check nào cũng huỷ được) | Timer reject sau `timeoutMs`; bên nào xong trước thắng; `finally` luôn `clearTimeout` để không rò timer / không giữ event loop sống lúc shutdown |
| `Promise.resolve().then(() => check.run())` | Bọc lời gọi check trong một promise | Một check viết sai và **ném đồng bộ** vẫn phải thành `down`, không làm hỏng cả endpoint | Không cần `try/catch` riêng cho trường hợp đồng bộ | `.then` biến mọi ngoại lệ đồng bộ thành rejection, `runChecks` bắt ở một chỗ |
| `runChecks`: `Promise.all(checks.map(…))` | Chạy mọi check **song song** | Thời gian `/ready` ≈ check **chậm nhất** (≤ timeout), không phải tổng | Tuần tự sẽ cộng dồn timeout: 3 check treo = 6 s | Mỗi check có `try/catch` riêng ⇒ một check hỏng chỉ làm **nó** `down`, các check khác vẫn báo đúng |
| `onFailure` bọc `try/catch` | Gọi hàm log khi một check hỏng | Lý do lỗi phải đi vào **log**, không vào body | Hàm log hỏng không được phá probe | `catch {}` rỗng có chủ đích (có comment) |
| `healthTimeoutMs` | Parse `HEALTH_CHECK_TIMEOUT_MS` | Cho phép đổi timeout ở môi trường chậm | Env sai thì **ném** ⇒ `useFactory` lỗi ⇒ app **không khởi động** (fail-fast) thay vì lặng lẽ dùng giá trị khác | Không đặt hoặc chuỗi rỗng → `2000`; `/^\d+$/` + `isSafeInteger` + `> 0` → giá trị đó; `abc`, `-5`, `1.5`, `0` → ném |

**2b. `health.controller.ts` — generic, giống hệt ở 6 service.**

**Tạo file** `src/health/health.controller.ts`:

```typescript file=src/health/health.controller.ts
import {
  Controller,
  Get,
  Inject,
  Logger,
  ServiceUnavailableException,
} from '@nestjs/common';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, HealthReport, runChecks } from './health';

/**
 * Generic: the service-specific checks come from the HEALTH_CHECKS token, so this file is
 * identical in every service. No auth on either endpoint.
 */
@Controller('health')
export class HealthController {
  private readonly logger = new Logger(HealthController.name);

  constructor(
    @Inject(HEALTH_CHECKS) private readonly checks: HealthCheck[],
    @Inject(HEALTH_TIMEOUT_MS) private readonly timeoutMs: number,
  ) {}

  /** The process answers; checks nothing else. */
  @Get('live')
  live(): { status: 'ok' } {
    return { status: 'ok' };
  }

  /** 200 with the report when every check is up, else 503 whose body is still the report. */
  @Get('ready')
  async ready(): Promise<HealthReport> {
    const report = await runChecks(this.checks, this.timeoutMs, (name, err) =>
      this.logger.warn(
        `health check ${name} failed: ${err instanceof Error ? err.message : String(err)}`,
      ),
    );
    // An object passed to an HttpException becomes the response body as-is.
    if (report.status !== 'ok') throw new ServiceUnavailableException(report);
    return report;
  }
}
```

| Chi tiết | Vì sao |
|---|---|
| `live()` không dùng gì cả | Liveness không được phụ thuộc dependency |
| `throw new ServiceUnavailableException(report)` | Truyền **object** cho `HttpException` thì Nest dùng nó **nguyên vẹn** làm body ⇒ 503 có **cùng hình dạng** với 200. Không cần `@Res()` hay set status bằng tay |
| Body chỉ `up`/`down`; lý do vào `logger.warn` | Message lỗi có thể chứa host, cổng, chuỗi kết nối. Test khẳng định body không chứa chúng |
| Không guard xác thực | Orchestrator gọi không có JWT; endpoint không lộ gì nhạy cảm |
| Inject qua token `HEALTH_CHECKS` thay vì Prisma/Redis trực tiếp | Controller **giống hệt** ở 6 service; chỉ module biết service này có dependency gì |

**2c. `health.module.ts` — riêng cho từng service.** chat-service kiểm ba thứ:

| Check | Cách kiểm | Ghi chú |
|---|---|---|
| `postgres` | `prisma.$queryRaw\`SELECT 1\`` | Đi đúng đường của request thật (pool Prisma) |
| `redis` | `redis.ping()`, phải bằng `'PONG'` | Client `REDIS` dùng chung |
| `rabbitmq` | `publisher.isConnected()` (= `channel !== undefined`) | Không gửi gì lên broker; `onClosed` của publisher đặt `channel = undefined` khi kết nối rớt |

**Tạo file** `src/health/health.module.ts`:

```typescript file=src/health/health.module.ts
import { Module } from '@nestjs/common';
import Redis from 'ioredis';
import { EventPublisher } from '../messaging/event.publisher';
import { PrismaService } from '../prisma/prisma.service';
import { REDIS } from '../redis/redis.constants';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, healthTimeoutMs } from './health';
import { HealthController } from './health.controller';

/** chat-service checks: postgres, redis, rabbitmq. */
@Module({
  controllers: [HealthController],
  providers: [
    { provide: HEALTH_TIMEOUT_MS, useFactory: () => healthTimeoutMs() },
    {
      provide: HEALTH_CHECKS,
      inject: [PrismaService, REDIS, EventPublisher],
      useFactory: (prisma: PrismaService, redis: Redis, publisher: EventPublisher): HealthCheck[] => [
        {
          name: 'postgres',
          run: async () => {
            await prisma.$queryRaw`SELECT 1`;
          },
        },
        {
          name: 'redis',
          run: async () => {
            const reply = await redis.ping();
            if (reply !== 'PONG') throw new Error(`unexpected PING reply: ${reply}`);
          },
        },
        {
          name: 'rabbitmq',
          run: async () => {
            if (!publisher.isConnected()) throw new Error('publisher has no channel');
          },
        },
      ],
    },
  ],
})
export class HealthModule {}
```

`PrismaService`, `REDIS`, `EventPublisher` đến từ các module `@Global()` của Phase 1–3 nên `HealthModule` không cần `imports`.

**2d. Đăng ký vào `AppModule`.**

**Sửa file** `src/app.module.ts`:

```edit file=src/app.module.ts
<<<<<<< SEARCH
import { PresenceModule } from './realtime/presence.module';
import { RedisModule } from './redis/redis.module';
import { MessagingModule } from './messaging/messaging.module';

@Module({
  imports: [
=======
import { PresenceModule } from './realtime/presence.module';
import { RedisModule } from './redis/redis.module';
import { MessagingModule } from './messaging/messaging.module';
import { HealthModule } from './health/health.module';

@Module({
  imports: [
>>>>>>> REPLACE
<<<<<<< SEARCH
    RoomsModule,
    PresenceModule,
    MessagingModule,
  ],
})
export class AppModule {}
=======
    RoomsModule,
    PresenceModule,
    MessagingModule,
    HealthModule,
  ],
})
export class AppModule {}
>>>>>>> REPLACE
```

```bash run timeout=600 match="Tests:.*passed"
npx jest src/health && npx tsc --noEmit
```

Chạy thêm toàn bộ test chat-service để chắc chắn không phá gì:

```bash run timeout=900
npx jest
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(chat-service): add live and ready health endpoints"
```

### ⚠ Lỗi hay gặp: "ready" nghe đơn giản nhưng có ba cách làm sai

Đây là **bẫy thiết kế** mà spec đặt làm anti-goal (suy ra từ spec và test; không phải một sự cố đã xảy ra trong lịch sử commit).

- **Triệu chứng.** (1) `/ready` trả `200` trong khi Postgres đã chết; hoặc (2) khi Redis *treo* thì `/ready` **không bao giờ trả lời** — chính probe của orchestrator bị timeout và instance bị coi là chết/khoẻ ngẫu nhiên; hoặc (3) body 503 có dạng `{"statusCode":503,"message":"Service Unavailable"}` — mất thông tin check nào hỏng; hoặc lỡ trả `err.message` làm lộ `postgresql://postgres:***@host:5432`.
- **Nguyên nhân gốc.** (1) check chỉ kiểm "đã khởi tạo client" thay vì **gửi lệnh thật**; (2) không có giới hạn thời gian cho một lời gọi có thể treo vô hạn; (3) `new ServiceUnavailableException('msg')` tạo body mặc định của Nest; (4) message lỗi của driver chứa chi tiết kết nối.
- **Các phương án.**
  - **A. `@nestjs/terminus`.** Có sẵn indicator cho Prisma/Redis; nhưng thêm dependency vào 6 package, indicator RabbitMQ và Elasticsearch vẫn phải tự viết, và hợp đồng body/timeout vẫn phải tuỳ biến.
  - **B. Tự viết lõi nhỏ (`runChecks`) và copy vào từng service.** Gần 80 dòng, đọc được trong 5 phút, kiểm soát hoàn toàn hình dạng body và timeout. Nhược: sáu bản copy có thể lệch nhau theo thời gian.
  - **C. Package dùng chung.** Không lệch, nhưng phá nguyên tắc "service độc lập" của repo (mỗi service build/deploy riêng, không có workspace).
- **Chọn gì & vì sao.** **B.** Nếp của repo là copy; để chống lệch, Task 13 kiểm `health.ts` và `health.controller.ts` **giống từng byte** bằng `md5sum`. Cái giá chấp nhận được vì file nhỏ và ổn định.
- **Cách sửa.** Cả ba file `health.*.ts` ở Bước 2: lệnh thật (`SELECT 1`, `PING`), `Promise.race` có timeout, `ServiceUnavailableException(report)` truyền **object**, log mức warn còn body chỉ `up`/`down`.
- **Cách kiểm chứng.** Các test của Bước 1: `503` đúng check; dependency treo trả `503` trong < 1500 ms; `/live` vẫn `200` khi mọi dependency hỏng; body không chứa host/cổng/chuỗi lỗi; log có đúng ba dòng warn.

---

## Task 3: auth-service và gateway — health theo khuôn

**Mục tiêu.** auth-service (kiểm `postgres`) và gateway (kiểm `redis`) có `/health/live` + `/health/ready` theo đúng khuôn của Task 2. **Vì sao ở lúc này:** khuôn đã chốt ở Task 2; hai service này chỉ khác ở **danh sách check**, nên làm chung một task. Hai điểm cần chú ý riêng: gateway **cố ý không kiểm JWKS**, và gateway có route proxy catch-all nên phải chắc `/health/*` do chính gateway trả lời.

**File:** Tạo `auth-service/src/health/{health.ts,health.controller.ts,health.module.ts,health.spec.ts}`, `gateway/src/health/{health.ts,health.controller.ts,health.module.ts,health.spec.ts}`; Sửa `auth-service/src/app.module.ts`, `gateway/src/app.module.ts`.

**Hợp đồng:** như Task 2; chỉ khác `HEALTH_CHECKS` — auth: `postgres`; gateway: `redis`.

### Bước 1 — Viết test trước (RED)

**auth-service.** Một check `postgres` (`SELECT 1`). Test: khoẻ → 200; Prisma trỏ vào cổng đóng → 503; `live` vẫn 200 khi Postgres hỏng.

**Tạo file** `auth-service/src/health/health.spec.ts`:

```typescript file=auth-service/src/health/health.spec.ts
import { INestApplication, Logger } from '@nestjs/common';
import { Test, TestingModuleBuilder } from '@nestjs/testing';
import { PrismaClient } from '@prisma/client';
import { AddressInfo, createServer } from 'net';
import { AppModule } from '../app.module';
import { PrismaService } from '../prisma/prisma.service';

type Override = (builder: TestingModuleBuilder) => TestingModuleBuilder;

interface Running {
  app: INestApplication;
  url: string;
}

async function startApp(override: Override = (b) => b): Promise<Running> {
  const moduleRef = await override(Test.createTestingModule({ imports: [AppModule] })).compile();
  const app = moduleRef.createNestApplication({ logger: false });
  await app.listen(0);
  const port = (app.getHttpServer().address() as AddressInfo).port;
  return { app, url: `http://127.0.0.1:${port}` };
}

/** A port on which nothing listens. */
async function closedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

async function getJson(url: string): Promise<{ status: number; body: any }> {
  const res = await fetch(url);
  return { status: res.status, body: await res.json() };
}

describe('health endpoints (auth-service)', () => {
  it('ready returns 200 and postgres up when the database is healthy', async () => {
    const { app, url } = await startApp();
    try {
      const res = await getJson(`${url}/health/ready`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok', checks: { postgres: 'up' } });
    } finally {
      await app.close();
    }
  });

  it('live returns 200 {"status":"ok"}', async () => {
    const { app, url } = await startApp();
    try {
      const res = await getJson(`${url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    } finally {
      await app.close();
    }
  });

  describe('with postgres broken (closed port)', () => {
    let running: Running;
    let prisma: PrismaClient;
    let pgUrl: string;
    let hostPort: string;
    let warn: jest.SpyInstance;

    beforeAll(async () => {
      const port = await closedPort();
      pgUrl = `postgresql://postgres:postgres@127.0.0.1:${port}/auth_test`;
      hostPort = `127.0.0.1:${port}`;
      warn = jest.spyOn(Logger.prototype, 'warn');
      prisma = new PrismaClient({ datasourceUrl: pgUrl });
      running = await startApp((b) => b.overrideProvider(PrismaService).useValue(prisma));
    });

    afterAll(async () => {
      await running.app.close();
      await prisma.$disconnect();
      warn.mockRestore();
    });

    it('ready returns 503 with postgres down', async () => {
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { postgres: 'down' } });
    });

    it('live stays 200 when postgres is down', async () => {
      const res = await getJson(`${running.url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    });

    it('ready body contains no connection string, host or error text', async () => {
      warn.mockClear();
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(Object.keys(res.body).sort()).toEqual(['checks', 'status']);
      expect(Object.keys(res.body.checks)).toEqual(['postgres']);
      for (const v of Object.values(res.body.checks)) expect(['up', 'down']).toContain(v);
      expect(['ok', 'unavailable']).toContain(res.body.status);

      // The failure is logged with its message, and none of that text reaches the body.
      const failures = warn.mock.calls
        .map((c) => String(c[0]))
        .filter((m) => m.startsWith('health check '));
      expect(failures.map((m) => m.split(' ')[2])).toEqual(['postgres']);
      const messages = failures.map((m) => m.replace(/^health check \S+ failed: /, ''));
      for (const m of messages) expect(m.length).toBeGreaterThan(0);

      const text = JSON.stringify(res.body);
      for (const s of [pgUrl, hostPort, ...messages]) expect(text).not.toContain(s);
    });
  });
});
```

**gateway.** Một check `redis` (`PING`). Ngoài các ca như chat-service, test có thêm:

- **Relay TCP** (`redisProxy()`): một proxy nhỏ đặt **giữa** gateway và Redis thật. Gateway cần Redis ngay lúc boot (`MessageSubscriberService` subscribe khi khởi động), nên không thể "khởi động không Redis". Cách làm: boot khoẻ qua relay, **sau đó** `kill()` (đóng mọi kết nối = Redis biến mất) hoặc `freeze()` (giữ kết nối nhưng ngừng chuyển dữ liệu = Redis **treo**).
- `GET /health/ready on the gateway is answered by the gateway, not proxied`: đặt một upstream giả đếm request; gateway **không được** chuyển tiếp `/health/*` sang đó.

**Tạo file** `gateway/src/health/health.spec.ts`:

```typescript file=gateway/src/health/health.spec.ts
import { INestApplication, Logger } from '@nestjs/common';
import { Test, TestingModuleBuilder } from '@nestjs/testing';
import { createServer as createHttpServer, Server as HttpServer } from 'http';
import Redis from 'ioredis';
import { AddressInfo, connect, createServer, Server, Socket } from 'net';
import { AppModule } from '../app.module';
import { REDIS } from '../redis/redis.constants';

type Override = (builder: TestingModuleBuilder) => TestingModuleBuilder;

interface Running {
  app: INestApplication;
  url: string;
}

async function startApp(override: Override = (b) => b): Promise<Running> {
  const moduleRef = await override(Test.createTestingModule({ imports: [AppModule] })).compile();
  const app = moduleRef.createNestApplication({ logger: false });
  await app.listen(0);
  const port = (app.getHttpServer().address() as AddressInfo).port;
  return { app, url: `http://127.0.0.1:${port}` };
}

interface RedisProxy {
  port: number;
  /** Stop relaying Redis replies: the dependency hangs (connections stay open). */
  freeze(): void;
  /** Relay again, flushing whatever was held back. */
  thaw(): void;
  /** Stop listening and drop every connection: the dependency is gone. */
  kill(): Promise<void>;
  /** Listen again on the same port, so clients can reconnect and shut down cleanly. */
  revive(): Promise<void>;
}

/**
 * A TCP relay in front of the real test Redis, so the app can boot healthy (the gateway's
 * message subscriber needs Redis at startup) and the dependency is broken or hung afterwards.
 */
async function redisProxy(): Promise<RedisProxy> {
  const target = new URL(process.env.REDIS_URL ?? 'redis://localhost:6379');
  const upstreams = new Set<Socket>();
  const sockets = new Set<Socket>();
  let frozen = false;
  const makeServer = (): Server =>
    createServer((client) => {
      const upstream = connect(Number(target.port || 6379), target.hostname);
      sockets.add(client);
      sockets.add(upstream);
      upstreams.add(upstream);
      if (frozen) upstream.pause();
      client.pipe(upstream);
      upstream.pipe(client);
      const drop = () => {
        client.destroy();
        upstream.destroy();
        sockets.delete(client);
        sockets.delete(upstream);
        upstreams.delete(upstream);
      };
      client.on('error', drop).on('close', drop);
      upstream.on('error', drop).on('close', drop);
    });
  const listen = (srv: Server, port: number) =>
    new Promise<void>((resolve) => srv.listen(port, '127.0.0.1', resolve));
  let server = makeServer();
  await listen(server, 0);
  const port = (server.address() as AddressInfo).port;
  return {
    port,
    freeze: () => {
      frozen = true;
      for (const u of upstreams) u.pause();
    },
    thaw: () => {
      frozen = false;
      for (const u of upstreams) u.resume();
    },
    kill: async () => {
      for (const s of sockets) s.destroy();
      if (server.listening) await new Promise<void>((resolve) => server.close(() => resolve()));
    },
    revive: async () => {
      server = makeServer();
      await listen(server, port);
    },
  };
}

/** A REDIS client that goes through the proxy, on the same db as REDIS_URL. */
function proxiedRedis(proxy: RedisProxy): { client: Redis; url: string } {
  const target = new URL(process.env.REDIS_URL ?? 'redis://localhost:6379');
  const url = `redis://127.0.0.1:${proxy.port}${target.pathname}`;
  const client = new Redis(url, { maxRetriesPerRequest: 3 });
  client.on('error', () => undefined);
  return { client, url };
}

/** Ends the client without waiting on a broken/hung server, so app.close() cannot block on it. */
async function endClient(client: Redis): Promise<void> {
  if (client.status === 'end') return;
  const ended = new Promise<void>((resolve) => client.once('end', () => resolve()));
  client.disconnect();
  await ended;
}

/** An HTTP upstream that answers 200 to anything and counts what it saw. */
async function countingUpstream(): Promise<{ url: string; requests: string[]; close: () => Promise<void> }> {
  const requests: string[] = [];
  const server: HttpServer = createHttpServer((req, res) => {
    requests.push(`${req.method} ${req.url}`);
    res.setHeader('Content-Type', 'application/json');
    res.end(JSON.stringify({ status: 'ok', from: 'upstream' }));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    requests,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}

async function getJson(url: string): Promise<{ status: number; body: any; ms: number }> {
  const started = Date.now();
  const res = await fetch(url);
  const body = await res.json();
  return { status: res.status, body, ms: Date.now() - started };
}

describe('health endpoints (gateway)', () => {
  it('ready returns 200 and redis up when Redis is healthy', async () => {
    const { app, url } = await startApp();
    try {
      const res = await getJson(`${url}/health/ready`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok', checks: { redis: 'up' } });
    } finally {
      await app.close();
    }
  });

  it('live returns 200 {"status":"ok"}', async () => {
    const { app, url } = await startApp();
    try {
      const res = await getJson(`${url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    } finally {
      await app.close();
    }
  });

  it('ready returns 503 with redis down when the redis client is disconnected', async () => {
    const { app, url } = await startApp();
    try {
      app.get<Redis>(REDIS).disconnect();
      const res = await getJson(`${url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { redis: 'down' } });
    } finally {
      await app.close();
    }
  });

  it('a Redis that hangs does not hang ready', async () => {
    const proxy = await redisProxy();
    const { client } = proxiedRedis(proxy);
    const old = process.env.HEALTH_CHECK_TIMEOUT_MS;
    process.env.HEALTH_CHECK_TIMEOUT_MS = '300';
    let running: Running | undefined;
    try {
      running = await startApp((b) => b.overrideProvider(REDIS).useValue(client));
      proxy.freeze();
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { redis: 'down' } });
      expect(res.ms).toBeLessThan(1500);
    } finally {
      if (old === undefined) delete process.env.HEALTH_CHECK_TIMEOUT_MS;
      else process.env.HEALTH_CHECK_TIMEOUT_MS = old;
      // Thaw so pending replies (and the subscriber's QUIT) can complete, then shut down.
      proxy.thaw();
      await running?.app.close();
      await endClient(client);
      await proxy.kill();
    }
  });

  describe('with Redis gone (proxy killed after boot)', () => {
    let running: Running;
    let proxy: RedisProxy;
    let client: Redis;
    let redisUrl: string;
    let warn: jest.SpyInstance;

    beforeAll(async () => {
      proxy = await redisProxy();
      ({ client, url: redisUrl } = proxiedRedis(proxy));
      running = await startApp((b) => b.overrideProvider(REDIS).useValue(client));
      await proxy.kill();
      warn = jest.spyOn(Logger.prototype, 'warn');
    });

    afterAll(async () => {
      warn.mockRestore();
      // Bring Redis back so the reconnecting clients (incl. the subscriber's) can quit cleanly.
      await proxy.revive();
      await running.app.close();
      await endClient(client);
      await proxy.kill();
    });

    it('ready returns 503 with redis down', async () => {
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { redis: 'down' } });
    });

    it('live stays 200 when Redis is down', async () => {
      const res = await getJson(`${running.url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    });

    it('ready body contains no connection string, host or error text', async () => {
      warn.mockClear();
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(Object.keys(res.body).sort()).toEqual(['checks', 'status']);
      expect(Object.keys(res.body.checks)).toEqual(['redis']);
      for (const v of Object.values(res.body.checks)) expect(['up', 'down']).toContain(v);
      expect(['ok', 'unavailable']).toContain(res.body.status);

      // The failure is logged with its message, and none of that text reaches the body.
      const failures = warn.mock.calls
        .map((c) => String(c[0]))
        .filter((m) => m.startsWith('health check '));
      expect(failures.map((m) => m.split(' ')[2])).toEqual(['redis']);
      const messages = failures.map((m) => m.replace(/^health check \S+ failed: /, ''));
      for (const m of messages) expect(m.length).toBeGreaterThan(0);

      const text = JSON.stringify(res.body);
      for (const s of [redisUrl, `127.0.0.1:${proxy.port}`, ...messages]) {
        expect(text).not.toContain(s);
      }
    });
  });

  it('GET /health/ready on the gateway is answered by the gateway, not proxied', async () => {
    const upstream = await countingUpstream();
    const keys = ['AUTH_SERVICE_URL', 'CHAT_SERVICE_URL', 'SEARCH_SERVICE_URL'] as const;
    const old = keys.map((k) => process.env[k]);
    for (const k of keys) process.env[k] = upstream.url;
    let running: Running | undefined;
    try {
      running = await startApp();
      const ready = await getJson(`${running.url}/health/ready`);
      expect(ready.status).toBe(200);
      expect(ready.body).toEqual({ status: 'ok', checks: { redis: 'up' } });
      const live = await getJson(`${running.url}/health/live`);
      expect(live.status).toBe(200);
      expect(live.body).toEqual({ status: 'ok' });
      expect(upstream.requests).toEqual([]);
    } finally {
      keys.forEach((k, i) => {
        if (old[i] === undefined) delete process.env[k];
        else process.env[k] = old[i];
      });
      await running?.app.close();
      await upstream.close();
    }
  });
});
```

Chạy hai spec — phải **đỏ**:

```bash run cwd=auth-service expect=fail match="Received: 404" timeout=300
npx jest src/health --forceExit
```

```bash run cwd=gateway expect=fail match="Received" timeout=300
npx jest src/health --forceExit
```

> **Vì sao có `--forceExit` ở bước RED.** Khi spec đỏ, các `afterAll`/`finally` dọn dẹp của chính spec đôi khi không chạy tới nơi hoặc app còn kết nối Redis/RabbitMQ đang mở, nên Jest in xong kết quả rồi **không thoát** (treo vô hạn — đã gặp khi replay). `--forceExit` ép Jest thoát ngay sau khi có kết quả; chỉ dùng ở bước RED, các bước GREEN không cần vì mọi thứ được đóng sạch.

**Vì sao đỏ.** Spec của hai service không import `./health` (chỉ gọi HTTP qua `AppModule`), nên lỗi không phải thiếu module mà là **hành vi**: chưa có route `/health/*`, nên `GET /health/ready` không trả `200`/`503` như mong đợi.

### Bước 2 — Viết code (GREEN)

`health.ts` và `health.controller.ts` là **bản sao nguyên văn** của Task 2 (đúng ý định "giống từng byte ở mọi service"):

**Tạo file** `auth-service/src/health/health.ts`:

```typescript file=auth-service/src/health/health.ts
/**
 * Generic readiness primitives. Self-contained on purpose (Node only) so the same file
 * can be copied verbatim into every service; only health.module.ts is service-specific.
 */

/** A dependency probe: resolves = up, rejects (or times out) = down. */
export type HealthCheck = { name: string; run: () => Promise<void> };

export type HealthReport = {
  status: 'ok' | 'unavailable';
  checks: Record<string, 'up' | 'down'>;
};

/** DI token for the service's HealthCheck[] (provided by health.module.ts). */
export const HEALTH_CHECKS = Symbol('HEALTH_CHECKS');
/** DI token for the per-check timeout in ms (provided by health.module.ts). */
export const HEALTH_TIMEOUT_MS = Symbol('HEALTH_TIMEOUT_MS');

export const DEFAULT_HEALTH_TIMEOUT_MS = 2000;

/**
 * Reads HEALTH_CHECK_TIMEOUT_MS (positive integer). Unset or empty falls back to 2000; anything
 * else that is not a positive integer throws.
 */
export function healthTimeoutMs(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env.HEALTH_CHECK_TIMEOUT_MS;
  if (raw === undefined || raw === '') return DEFAULT_HEALTH_TIMEOUT_MS;
  const value = Number(raw);
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`HEALTH_CHECK_TIMEOUT_MS must be a positive integer, got "${raw}"`);
  }
  return value;
}

async function runOne(check: HealthCheck, timeoutMs: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new Error(`timed out after ${timeoutMs}ms`)),
      timeoutMs,
    );
  });
  try {
    // Promise.resolve().then(...) turns a synchronous throw into a rejection.
    await Promise.race([Promise.resolve().then(() => check.run()), timeout]);
  } finally {
    clearTimeout(timer);
  }
}

/** Runs all checks in parallel, each bounded by timeoutMs. Never throws. */
export async function runChecks(
  checks: HealthCheck[],
  timeoutMs: number,
  onFailure?: (name: string, err: unknown) => void,
): Promise<HealthReport> {
  const results = await Promise.all(
    checks.map(async (check): Promise<[string, 'up' | 'down']> => {
      try {
        await runOne(check, timeoutMs);
        return [check.name, 'up'];
      } catch (err) {
        try {
          onFailure?.(check.name, err);
        } catch {
          // A broken failure hook must not break the probe.
        }
        return [check.name, 'down'];
      }
    }),
  );
  const report: HealthReport = { status: 'ok', checks: {} };
  for (const [name, state] of results) {
    report.checks[name] = state;
    if (state === 'down') report.status = 'unavailable';
  }
  return report;
}
```

**Tạo file** `auth-service/src/health/health.controller.ts`:

```typescript file=auth-service/src/health/health.controller.ts
import {
  Controller,
  Get,
  Inject,
  Logger,
  ServiceUnavailableException,
} from '@nestjs/common';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, HealthReport, runChecks } from './health';

/**
 * Generic: the service-specific checks come from the HEALTH_CHECKS token, so this file is
 * identical in every service. No auth on either endpoint.
 */
@Controller('health')
export class HealthController {
  private readonly logger = new Logger(HealthController.name);

  constructor(
    @Inject(HEALTH_CHECKS) private readonly checks: HealthCheck[],
    @Inject(HEALTH_TIMEOUT_MS) private readonly timeoutMs: number,
  ) {}

  /** The process answers; checks nothing else. */
  @Get('live')
  live(): { status: 'ok' } {
    return { status: 'ok' };
  }

  /** 200 with the report when every check is up, else 503 whose body is still the report. */
  @Get('ready')
  async ready(): Promise<HealthReport> {
    const report = await runChecks(this.checks, this.timeoutMs, (name, err) =>
      this.logger.warn(
        `health check ${name} failed: ${err instanceof Error ? err.message : String(err)}`,
      ),
    );
    // An object passed to an HttpException becomes the response body as-is.
    if (report.status !== 'ok') throw new ServiceUnavailableException(report);
    return report;
  }
}
```

`health.module.ts` của auth-service chỉ có một check:

**Tạo file** `auth-service/src/health/health.module.ts`:

```typescript file=auth-service/src/health/health.module.ts
import { Module } from '@nestjs/common';
import { PrismaService } from '../prisma/prisma.service';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, healthTimeoutMs } from './health';
import { HealthController } from './health.controller';

/** auth-service checks: postgres. */
@Module({
  controllers: [HealthController],
  providers: [
    { provide: HEALTH_TIMEOUT_MS, useFactory: () => healthTimeoutMs() },
    {
      provide: HEALTH_CHECKS,
      inject: [PrismaService],
      useFactory: (prisma: PrismaService): HealthCheck[] => [
        {
          name: 'postgres',
          run: async () => {
            await prisma.$queryRaw`SELECT 1`;
          },
        },
      ],
    },
  ],
})
export class HealthModule {}
```

**Sửa file** `auth-service/src/app.module.ts`:

```edit file=auth-service/src/app.module.ts
<<<<<<< SEARCH
import { ConfigModule } from '@nestjs/config';
import { PrismaModule } from './prisma/prisma.module';
import { AuthModule } from './auth/auth.module';

@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true }), PrismaModule, AuthModule],
})
export class AppModule {}
=======
import { ConfigModule } from '@nestjs/config';
import { PrismaModule } from './prisma/prisma.module';
import { AuthModule } from './auth/auth.module';
import { HealthModule } from './health/health.module';

@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true }), PrismaModule, AuthModule, HealthModule],
})
export class AppModule {}
>>>>>>> REPLACE
```

Gateway:

**Tạo file** `gateway/src/health/health.ts`:

```typescript file=gateway/src/health/health.ts
/**
 * Generic readiness primitives. Self-contained on purpose (Node only) so the same file
 * can be copied verbatim into every service; only health.module.ts is service-specific.
 */

/** A dependency probe: resolves = up, rejects (or times out) = down. */
export type HealthCheck = { name: string; run: () => Promise<void> };

export type HealthReport = {
  status: 'ok' | 'unavailable';
  checks: Record<string, 'up' | 'down'>;
};

/** DI token for the service's HealthCheck[] (provided by health.module.ts). */
export const HEALTH_CHECKS = Symbol('HEALTH_CHECKS');
/** DI token for the per-check timeout in ms (provided by health.module.ts). */
export const HEALTH_TIMEOUT_MS = Symbol('HEALTH_TIMEOUT_MS');

export const DEFAULT_HEALTH_TIMEOUT_MS = 2000;

/**
 * Reads HEALTH_CHECK_TIMEOUT_MS (positive integer). Unset or empty falls back to 2000; anything
 * else that is not a positive integer throws.
 */
export function healthTimeoutMs(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env.HEALTH_CHECK_TIMEOUT_MS;
  if (raw === undefined || raw === '') return DEFAULT_HEALTH_TIMEOUT_MS;
  const value = Number(raw);
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`HEALTH_CHECK_TIMEOUT_MS must be a positive integer, got "${raw}"`);
  }
  return value;
}

async function runOne(check: HealthCheck, timeoutMs: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new Error(`timed out after ${timeoutMs}ms`)),
      timeoutMs,
    );
  });
  try {
    // Promise.resolve().then(...) turns a synchronous throw into a rejection.
    await Promise.race([Promise.resolve().then(() => check.run()), timeout]);
  } finally {
    clearTimeout(timer);
  }
}

/** Runs all checks in parallel, each bounded by timeoutMs. Never throws. */
export async function runChecks(
  checks: HealthCheck[],
  timeoutMs: number,
  onFailure?: (name: string, err: unknown) => void,
): Promise<HealthReport> {
  const results = await Promise.all(
    checks.map(async (check): Promise<[string, 'up' | 'down']> => {
      try {
        await runOne(check, timeoutMs);
        return [check.name, 'up'];
      } catch (err) {
        try {
          onFailure?.(check.name, err);
        } catch {
          // A broken failure hook must not break the probe.
        }
        return [check.name, 'down'];
      }
    }),
  );
  const report: HealthReport = { status: 'ok', checks: {} };
  for (const [name, state] of results) {
    report.checks[name] = state;
    if (state === 'down') report.status = 'unavailable';
  }
  return report;
}
```

**Tạo file** `gateway/src/health/health.controller.ts`:

```typescript file=gateway/src/health/health.controller.ts
import {
  Controller,
  Get,
  Inject,
  Logger,
  ServiceUnavailableException,
} from '@nestjs/common';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, HealthReport, runChecks } from './health';

/**
 * Generic: the service-specific checks come from the HEALTH_CHECKS token, so this file is
 * identical in every service. No auth on either endpoint.
 */
@Controller('health')
export class HealthController {
  private readonly logger = new Logger(HealthController.name);

  constructor(
    @Inject(HEALTH_CHECKS) private readonly checks: HealthCheck[],
    @Inject(HEALTH_TIMEOUT_MS) private readonly timeoutMs: number,
  ) {}

  /** The process answers; checks nothing else. */
  @Get('live')
  live(): { status: 'ok' } {
    return { status: 'ok' };
  }

  /** 200 with the report when every check is up, else 503 whose body is still the report. */
  @Get('ready')
  async ready(): Promise<HealthReport> {
    const report = await runChecks(this.checks, this.timeoutMs, (name, err) =>
      this.logger.warn(
        `health check ${name} failed: ${err instanceof Error ? err.message : String(err)}`,
      ),
    );
    // An object passed to an HttpException becomes the response body as-is.
    if (report.status !== 'ok') throw new ServiceUnavailableException(report);
    return report;
  }
}
```

**Tạo file** `gateway/src/health/health.module.ts`:

```typescript file=gateway/src/health/health.module.ts
import { Module } from '@nestjs/common';
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, healthTimeoutMs } from './health';
import { HealthController } from './health.controller';

/** gateway checks: redis. JWKS is deliberately not checked (fetched lazily, cached). */
@Module({
  controllers: [HealthController],
  providers: [
    { provide: HEALTH_TIMEOUT_MS, useFactory: () => healthTimeoutMs() },
    {
      provide: HEALTH_CHECKS,
      inject: [REDIS],
      useFactory: (redis: Redis): HealthCheck[] => [
        {
          name: 'redis',
          run: async () => {
            const reply = await redis.ping();
            if (reply !== 'PONG') throw new Error(`unexpected PING reply: ${reply}`);
          },
        },
      ],
    },
  ],
})
export class HealthModule {}
```

**Sửa file** `gateway/src/app.module.ts`:

```edit file=gateway/src/app.module.ts
<<<<<<< SEARCH
import { PassportModule } from '@nestjs/passport';
import { RedisModule } from './redis/redis.module';
import { AuthModule } from './auth/auth.module';
import { ProxyController } from './proxy/proxy.controller';
import { WsTicketController } from './realtime/ws-ticket.controller';
import { WsTicketService } from './realtime/ws-ticket.service';
=======
import { PassportModule } from '@nestjs/passport';
import { RedisModule } from './redis/redis.module';
import { AuthModule } from './auth/auth.module';
import { HealthModule } from './health/health.module';
import { ProxyController } from './proxy/proxy.controller';
import { WsTicketController } from './realtime/ws-ticket.controller';
import { WsTicketService } from './realtime/ws-ticket.service';
>>>>>>> REPLACE
<<<<<<< SEARCH
    HttpModule,
    PassportModule,
    AuthModule,
  ],
  controllers: [ProxyController, WsTicketController],
  providers: [
=======
    HttpModule,
    PassportModule,
    AuthModule,
    // /health/* is served by the gateway itself; no proxy route matches it.
    HealthModule,
  ],
  controllers: [ProxyController, WsTicketController],
  providers: [
>>>>>>> REPLACE
```

```bash run cwd=auth-service timeout=600 match="Tests:.*passed"
npx jest src/health && npx tsc --noEmit
```

```bash run cwd=gateway timeout=600 match="Tests:.*passed"
npx jest src/health && npx tsc --noEmit
```

### Vì sao gateway **không** kiểm JWKS

Gateway verify JWT bằng khoá công khai lấy từ JWKS của auth-service, **có cache** (Phase 4–5). Khi auth-service tạm chết, gateway vẫn verify được token nhờ khoá đã cache. Nếu đưa JWKS vào readiness, auth-service chết sẽ kéo gateway ra khỏi cân bằng tải — tức là **cả hệ thống** — trong khi phần lớn request (đã có token) vẫn phục vụ được. Cái giá: lúc **khởi động lạnh**, trước khi tải JWKS lần đầu, gateway báo ready nhưng từ chối token cho tới khi tải xong (xem "Giới hạn đã biết").

### Vì sao `/health/*` không bị proxy nuốt

Gateway có route proxy catch-all (bài học thứ tự route ở Phase 8). `HealthModule` là controller riêng của gateway và được đăng ký trong `AppModule`; test `answered by the gateway, not proxied` khoá điều này: upstream giả không được nhận request nào.

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(auth-service,gateway): add live and ready health endpoints"
```

### ⚠ Lỗi hay gặp: chép `health.ts` từ chat-service vẫn mang theo chú thích sai

- **Triệu chứng.** Không có lỗi chạy; chỉ là hai bản `health.ts` lệch nhau: bản của Task 2 lúc commit đầu tiên ghi comment "Self-contained on purpose (Node + Nest only)" và `healthTimeoutMs` mô tả ngắn "default 2000; throws on anything else". Khi chép sang service khác, người đọc thấy comment mâu thuẫn với hành vi thật (chuỗi rỗng cũng rơi về mặc định 2000; file **không** import Nest).
- **Nguyên nhân gốc.** Mục tiêu "giống từng byte ở 6 service" mà không có công cụ ép — chỉ là quy ước. Khi viết service thứ hai, tác giả sửa comment cho đúng (commit `f3d9f92` chạm `src/health/health.ts`: `Node + Nest only` → `Node only`, mô tả rõ chuỗi rỗng). Đây là **lệch comment**, không phải lệch hành vi.
- **Các phương án.** A. Để mỗi service tự chỉnh comment (lệch nhau, khó so sánh). B. Chốt một bản **cuối cùng** và copy nguyên văn mọi nơi, kiểm bằng `md5sum`. C. Tách package dùng chung (phá "service độc lập").
- **Chọn gì & vì sao.** **B.** Plan này đã đưa bản đã sửa (từ Task 2) nên bạn không gặp lệch; Task 13 chạy `md5sum` để khoá điều đó.
- **Cách sửa.** Dùng đúng nội dung `health.ts` ở Bước 2 (và ở Task 2) cho mọi service.
- **Cách kiểm chứng.** Task 13: `md5sum */src/health/health.ts src/health/health.ts` cho một giá trị duy nhất; tương tự `health.controller.ts`.

---

## Task 4: analytics-service và search-service — health + `ConsumerModule`

**Mục tiêu.** analytics-service kiểm `postgres` + `rabbitmq`; search-service kiểm `elasticsearch` + `rabbitmq`. Với hai service này `rabbitmq` nghĩa là `consumer.isConsuming()` (Task 1). Để `HealthModule` **thấy đúng một instance consumer** đang chạy trong app, ta gom broker + consumer vào một `ConsumerModule` riêng. **Vì sao ở lúc này:** `isConsuming()` đã đáng tin (Task 1) và khuôn health đã có (Task 2–3).

**File:** Tạo `{analytics,search}-service/src/consumer/consumer.module.ts`, `{analytics,search}-service/src/health/{health.ts,health.controller.ts,health.module.ts,health.spec.ts}`; Sửa `{analytics,search}-service/src/app.module.ts`.

**Hợp đồng tạo ra:** `ConsumerModule` **export** consumer (analytics: `AnalyticsRepository`, `AnalyticsConsumer`; search: `ES_CLIENT`, `MessageIndex`, `SearchConsumer`); `AppModule` và `HealthModule` cùng `imports: [ConsumerModule]` và nhận **cùng một instance**.

### Bước 0 — Vì sao phải có `ConsumerModule`

Trước Phase 9, `BrokerService` và consumer được khai báo thẳng trong `providers` của `AppModule`. `HealthModule` là module con và **không thấy** provider của `AppModule`: Nest chỉ chia sẻ provider qua `exports` / `imports`, và `HealthModule` không thể import ngược `AppModule`. Nếu `HealthModule` tự khai báo `AnalyticsConsumer` trong `providers` của nó, Nest sẽ tạo **instance thứ hai** — một consumer thứ hai có `isConsuming()` nói về một kết nối khác, và có **hai** consumer cùng ăn một queue. Hộp lỗi cuối task trình bày đầy đủ.

```
analytics:  ConsumerModule { providers: [AnalyticsRepository, BrokerService, AnalyticsConsumer],
                             exports:   [AnalyticsRepository, AnalyticsConsumer] }
search:     ConsumerModule { providers: [ES_CLIENT, MessageIndex, EsClientCloser, BrokerService, SearchConsumer],
                             exports:   [ES_CLIENT, MessageIndex, SearchConsumer] }
```

### Bước 1 — Viết test trước (RED)

Mỗi spec dựng `AppModule` thật (Postgres/ES + RabbitMQ thật) và có thêm một ca riêng cho consumer:

- khoẻ → 200, cả hai check `up`;
- dependency (Postgres / Elasticsearch) ở **cổng đóng** → 503;
- dependency **treo** (`hangingServer`) → 503 trong < 1500 ms với `HEALTH_CHECK_TIMEOUT_MS=300`;
- `rabbitmq goes down while the broker connection is dropped and back up after reconnect`: `broker.restart()` ⇒ `rabbitmq: down` ⇒ tự về `up` khi consumer `consume` lại (đây là test chứng minh Task 1 hoạt động *qua HTTP*);
- mọi dependency hỏng: `/live` vẫn 200, body không chứa host/cổng/lỗi.

Elasticsearch có `requestTimeout` 5000 ms trong client; timeout health (2000 ms) **ngắn hơn**, nên chính `runOne` giới hạn check — comment trong `health.module.ts` của search nói điều này.

**Tạo file** `analytics-service/src/health/health.spec.ts`:

```typescript file=analytics-service/src/health/health.spec.ts
import { INestApplication, Logger } from '@nestjs/common';
import { Test, TestingModule, TestingModuleBuilder } from '@nestjs/testing';
import { PrismaClient } from '@prisma/client';
import { AddressInfo, createServer, Server, Socket } from 'net';
import { AppModule } from '../app.module';
import { BrokerService } from '../broker/broker.service';
import { AnalyticsConfig, CONFIG, loadConfig } from '../config';
import { AnalyticsConsumer } from '../consumer/analytics.consumer';
import { PrismaService } from '../prisma/prisma.service';
import { resetBroker } from '../../test/broker';
import { waitFor } from '../../test/harness';

type Override = (builder: TestingModuleBuilder) => TestingModuleBuilder;

interface Running {
  app: INestApplication;
  moduleRef: TestingModule;
  url: string;
}

async function startApp(
  config: Partial<AnalyticsConfig> = {},
  override: Override = (b) => b,
): Promise<Running> {
  await resetBroker(process.env.AMQP_URL!);
  const full: AnalyticsConfig = { ...loadConfig(), retryTtlMs: 200, reconnectDelayMs: 200, ...config };
  const moduleRef = await override(
    Test.createTestingModule({ imports: [AppModule] }).overrideProvider(CONFIG).useValue(full),
  ).compile();
  const app = moduleRef.createNestApplication({ logger: false });
  await app.listen(0, '127.0.0.1');
  const port = (app.getHttpServer().address() as AddressInfo).port;
  return { app, moduleRef, url: `http://127.0.0.1:${port}` };
}

async function stopApp(running: Running | undefined): Promise<void> {
  await running?.app.close();
  await resetBroker(process.env.AMQP_URL!);
}

/** A port on which nothing listens. */
async function closedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

/** A TCP server that accepts connections and never replies. */
async function hangingServer(): Promise<{ port: number; close: () => Promise<void> }> {
  const sockets = new Set<Socket>();
  const server: Server = createServer((socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  return {
    port,
    close: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

async function getJson(url: string): Promise<{ status: number; body: any; ms: number }> {
  const started = Date.now();
  const res = await fetch(url);
  const body = await res.json();
  return { status: res.status, body, ms: Date.now() - started };
}

function consumer(running: Running): AnalyticsConsumer {
  return running.moduleRef.get(AnalyticsConsumer);
}

describe('health endpoints (analytics-service)', () => {
  it('ready returns 200 and all checks up when dependencies are healthy', async () => {
    const running = await startApp();
    try {
      await waitFor(() => consumer(running).isConsuming());
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok', checks: { postgres: 'up', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
    }
  });

  it('live returns 200 {"status":"ok"}', async () => {
    const running = await startApp();
    try {
      const res = await getJson(`${running.url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    } finally {
      await stopApp(running);
    }
  });

  it('ready returns 503 with postgres down when postgres is at a closed port', async () => {
    const port = await closedPort();
    const prisma = new PrismaClient({
      datasourceUrl: `postgresql://postgres:postgres@127.0.0.1:${port}/analytics_test`,
    });
    let running: Running | undefined;
    try {
      running = await startApp({}, (b) => b.overrideProvider(PrismaService).useValue(prisma));
      await waitFor(() => consumer(running!).isConsuming());
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { postgres: 'down', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
      await prisma.$disconnect();
    }
  });

  it('a postgres that hangs does not hang ready', async () => {
    const hang = await hangingServer();
    const old = process.env.HEALTH_CHECK_TIMEOUT_MS;
    process.env.HEALTH_CHECK_TIMEOUT_MS = '300';
    const prisma = new PrismaClient({
      datasourceUrl: `postgresql://postgres:postgres@127.0.0.1:${hang.port}/analytics_test?connect_timeout=5`,
    });
    let running: Running | undefined;
    try {
      running = await startApp({}, (b) => b.overrideProvider(PrismaService).useValue(prisma));
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body.checks.postgres).toBe('down');
      expect(res.ms).toBeLessThan(1500);
    } finally {
      if (old === undefined) delete process.env.HEALTH_CHECK_TIMEOUT_MS;
      else process.env.HEALTH_CHECK_TIMEOUT_MS = old;
      // Release the never-replying server first, so nothing waits on it during shutdown.
      await hang.close();
      await stopApp(running);
      await prisma.$disconnect();
    }
  });

  it('rabbitmq goes down while the broker connection is dropped and back up after reconnect', async () => {
    const running = await startApp({ reconnectDelayMs: 1500 });
    try {
      await waitFor(() => consumer(running).isConsuming());
      expect((await getJson(`${running.url}/health/ready`)).status).toBe(200);

      await running.moduleRef.get(BrokerService).restart();
      await waitFor(() => !consumer(running).isConsuming());
      const down = await getJson(`${running.url}/health/ready`);
      expect(down.status).toBe(503);
      expect(down.body).toEqual({ status: 'unavailable', checks: { postgres: 'up', rabbitmq: 'down' } });

      await waitFor(async () => (await getJson(`${running.url}/health/ready`)).status === 200);
      const up = await getJson(`${running.url}/health/ready`);
      expect(up.status).toBe(200);
      expect(up.body).toEqual({ status: 'ok', checks: { postgres: 'up', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
    }
  });

  describe('with every dependency broken', () => {
    let running: Running;
    let prisma: PrismaClient;
    let urls: string[];
    let hostPorts: string[];
    let warn: jest.SpyInstance;

    beforeAll(async () => {
      const [pgPort, amqpPort] = [await closedPort(), await closedPort()];
      const pgUrl = `postgresql://postgres:postgres@127.0.0.1:${pgPort}/analytics_test`;
      const amqpUrl = `amqp://chat:chat@127.0.0.1:${amqpPort}/chat_test`;
      urls = [pgUrl, amqpUrl];
      hostPorts = [pgPort, amqpPort].map((p) => `127.0.0.1:${p}`);
      warn = jest.spyOn(Logger.prototype, 'warn');
      prisma = new PrismaClient({ datasourceUrl: pgUrl });
      running = await startApp({ amqpUrl }, (b) => b.overrideProvider(PrismaService).useValue(prisma));
    });

    afterAll(async () => {
      await stopApp(running);
      await prisma.$disconnect();
      warn.mockRestore();
    });

    it('live stays 200 when every dependency is down', async () => {
      const res = await getJson(`${running.url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    });

    it('ready body contains no connection string, host or error text', async () => {
      warn.mockClear();
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(Object.keys(res.body).sort()).toEqual(['checks', 'status']);
      expect(Object.keys(res.body.checks).sort()).toEqual(['postgres', 'rabbitmq']);
      for (const v of Object.values(res.body.checks)) expect(['up', 'down']).toContain(v);
      expect(['ok', 'unavailable']).toContain(res.body.status);
      expect(res.body).toEqual({ status: 'unavailable', checks: { postgres: 'down', rabbitmq: 'down' } });

      // Every failure is logged with its message, and none of that text reaches the body.
      const failures = warn.mock.calls
        .map((c) => String(c[0]))
        .filter((m) => m.startsWith('health check '));
      expect(failures.map((m) => m.split(' ')[2]).sort()).toEqual(['postgres', 'rabbitmq']);
      const messages = failures.map((m) => m.replace(/^health check \S+ failed: /, ''));
      for (const m of messages) expect(m.length).toBeGreaterThan(0);

      const text = JSON.stringify(res.body);
      for (const s of [...urls, ...hostPorts, ...messages]) expect(text).not.toContain(s);
    });
  });
});
```

**Tạo file** `search-service/src/health/health.spec.ts`:

```typescript file=search-service/src/health/health.spec.ts
import { INestApplication, Logger } from '@nestjs/common';
import { Test, TestingModule } from '@nestjs/testing';
import { AddressInfo, createServer, Server, Socket } from 'net';
import { AppModule } from '../app.module';
import { BrokerService } from '../broker/broker.service';
import { CONFIG, loadConfig, SearchConfig } from '../config';
import { SearchConsumer } from '../consumer/search.consumer';
import { resetBroker } from '../../test/broker';
import { waitFor } from '../../test/harness';

interface Running {
  app: INestApplication;
  moduleRef: TestingModule;
  url: string;
}

async function startApp(config: Partial<SearchConfig> = {}): Promise<Running> {
  await resetBroker(process.env.AMQP_URL!);
  const full: SearchConfig = { ...loadConfig(), retryTtlMs: 200, reconnectDelayMs: 200, ...config };
  const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(CONFIG)
    .useValue(full)
    .compile();
  const app = moduleRef.createNestApplication({ logger: false });
  await app.listen(0, '127.0.0.1');
  const port = (app.getHttpServer().address() as AddressInfo).port;
  return { app, moduleRef, url: `http://127.0.0.1:${port}` };
}

async function stopApp(running: Running | undefined): Promise<void> {
  await running?.app.close();
  await resetBroker(process.env.AMQP_URL!);
}

/** A port on which nothing listens. */
async function closedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

/** A TCP server that accepts connections and never replies. */
async function hangingServer(): Promise<{ port: number; close: () => Promise<void> }> {
  const sockets = new Set<Socket>();
  const server: Server = createServer((socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  return {
    port,
    close: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

async function getJson(url: string): Promise<{ status: number; body: any; ms: number }> {
  const started = Date.now();
  const res = await fetch(url);
  const body = await res.json();
  return { status: res.status, body, ms: Date.now() - started };
}

function consumer(running: Running): SearchConsumer {
  return running.moduleRef.get(SearchConsumer);
}

describe('health endpoints (search-service)', () => {
  it('ready returns 200 and all checks up when dependencies are healthy', async () => {
    const running = await startApp();
    try {
      await waitFor(() => consumer(running).isConsuming());
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok', checks: { elasticsearch: 'up', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
    }
  });

  it('live returns 200 {"status":"ok"}', async () => {
    const running = await startApp();
    try {
      const res = await getJson(`${running.url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    } finally {
      await stopApp(running);
    }
  });

  it('ready returns 503 with elasticsearch down when elasticsearch is at a closed port', async () => {
    const port = await closedPort();
    let running: Running | undefined;
    try {
      running = await startApp({ esUrl: `http://127.0.0.1:${port}` });
      await waitFor(() => consumer(running!).isConsuming());
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { elasticsearch: 'down', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
    }
  });

  it('an elasticsearch that hangs does not hang ready', async () => {
    const hang = await hangingServer();
    const old = process.env.HEALTH_CHECK_TIMEOUT_MS;
    process.env.HEALTH_CHECK_TIMEOUT_MS = '300';
    let running: Running | undefined;
    try {
      running = await startApp({ esUrl: `http://127.0.0.1:${hang.port}` });
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body.checks.elasticsearch).toBe('down');
      expect(res.ms).toBeLessThan(1500);
    } finally {
      if (old === undefined) delete process.env.HEALTH_CHECK_TIMEOUT_MS;
      else process.env.HEALTH_CHECK_TIMEOUT_MS = old;
      // Release the never-replying server first (the consumer's startup ensureIndex is still
      // waiting on it), so shutdown does not wait for the 5 s request timeout.
      await hang.close();
      await stopApp(running);
    }
  });

  it('rabbitmq goes down while the broker connection is dropped and back up after reconnect', async () => {
    const running = await startApp({ reconnectDelayMs: 1500 });
    try {
      await waitFor(() => consumer(running).isConsuming());
      expect((await getJson(`${running.url}/health/ready`)).status).toBe(200);

      await running.moduleRef.get(BrokerService).restart();
      await waitFor(() => !consumer(running).isConsuming());
      const down = await getJson(`${running.url}/health/ready`);
      expect(down.status).toBe(503);
      expect(down.body).toEqual({ status: 'unavailable', checks: { elasticsearch: 'up', rabbitmq: 'down' } });

      await waitFor(async () => (await getJson(`${running.url}/health/ready`)).status === 200);
      const up = await getJson(`${running.url}/health/ready`);
      expect(up.status).toBe(200);
      expect(up.body).toEqual({ status: 'ok', checks: { elasticsearch: 'up', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
    }
  });

  describe('with every dependency broken', () => {
    let running: Running;
    let urls: string[];
    let hostPorts: string[];
    let warn: jest.SpyInstance;

    beforeAll(async () => {
      const [esPort, amqpPort] = [await closedPort(), await closedPort()];
      const esUrl = `http://127.0.0.1:${esPort}`;
      const amqpUrl = `amqp://chat:chat@127.0.0.1:${amqpPort}/chat_test`;
      urls = [esUrl, amqpUrl];
      hostPorts = [esPort, amqpPort].map((p) => `127.0.0.1:${p}`);
      warn = jest.spyOn(Logger.prototype, 'warn');
      running = await startApp({ esUrl, amqpUrl });
    });

    afterAll(async () => {
      await stopApp(running);
      warn.mockRestore();
    });

    it('live stays 200 when every dependency is down', async () => {
      const res = await getJson(`${running.url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    });

    it('ready body contains no connection string, host or error text', async () => {
      warn.mockClear();
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(Object.keys(res.body).sort()).toEqual(['checks', 'status']);
      expect(Object.keys(res.body.checks).sort()).toEqual(['elasticsearch', 'rabbitmq']);
      for (const v of Object.values(res.body.checks)) expect(['up', 'down']).toContain(v);
      expect(['ok', 'unavailable']).toContain(res.body.status);
      expect(res.body).toEqual({ status: 'unavailable', checks: { elasticsearch: 'down', rabbitmq: 'down' } });

      // Every failure is logged with its message, and none of that text reaches the body.
      const failures = warn.mock.calls
        .map((c) => String(c[0]))
        .filter((m) => m.startsWith('health check '));
      expect(failures.map((m) => m.split(' ')[2]).sort()).toEqual(['elasticsearch', 'rabbitmq']);
      const messages = failures.map((m) => m.replace(/^health check \S+ failed: /, ''));
      for (const m of messages) expect(m.length).toBeGreaterThan(0);

      const text = JSON.stringify(res.body);
      for (const s of [...urls, ...hostPorts, ...messages]) expect(text).not.toContain(s);
    });
  });
});
```

```bash run cwd=analytics-service expect=fail match="Expected: 200" timeout=300
npx jest src/health --forceExit
```

```bash run cwd=search-service expect=fail match="Expected: 200" timeout=300
# needs-es: search-service specs boot against a real Elasticsearch
npx jest src/health --forceExit
```

> Cờ `--forceExit` ở bước RED: cùng lý do như Task 3 (spec đỏ có thể để lại kết nối mở khiến Jest không thoát).

**Vì sao đỏ.** Chưa có route `/health/*`, nên request đầu tiên nhận `404` thay vì `200`.

### Bước 2 — Viết code (GREEN)

**2a. Gom provider vào `ConsumerModule`.**

**Tạo file** `analytics-service/src/consumer/consumer.module.ts`:

```typescript file=analytics-service/src/consumer/consumer.module.ts
import { Module } from '@nestjs/common';
import { AnalyticsRepository } from '../analytics/analytics.repository';
import { BrokerService } from '../broker/broker.service';
import { AnalyticsConsumer } from './analytics.consumer';

/** The broker connection and the event consumer; exported for the stats API and health checks. */
@Module({
  providers: [AnalyticsRepository, BrokerService, AnalyticsConsumer],
  exports: [AnalyticsRepository, AnalyticsConsumer],
})
export class ConsumerModule {}
```

Với search-service, `ConsumerModule` còn chứa luôn client Elasticsearch (`ES_CLIENT`) và `MessageIndex`, vì `HealthModule` cần `ES_CLIENT` để `ping()` và cần cùng instance `SearchConsumer`:

**Tạo file** `search-service/src/consumer/consumer.module.ts`:

```typescript file=search-service/src/consumer/consumer.module.ts
import { Module } from '@nestjs/common';
import { Client } from '@elastic/elasticsearch';
import { CONFIG, SearchConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { ES_CLIENT, EsClientCloser } from '../search/es-client';
import { MessageIndex } from '../search/message-index';
import { SearchConsumer } from './search.consumer';

// Bounds a hung Elasticsearch so it cannot hold a search request or startup ensureIndex for 30 s.
const ES_REQUEST_TIMEOUT_MS = 5000;

/**
 * The Elasticsearch client and index, the broker connection and the event consumer; exported for
 * the search API and the health checks.
 */
@Module({
  providers: [
    {
      provide: ES_CLIENT,
      inject: [CONFIG],
      // No client-side retries: the retry queue is the single, bounded retry mechanism.
      useFactory: (c: SearchConfig) => new Client({ node: c.esUrl, maxRetries: 0, requestTimeout: ES_REQUEST_TIMEOUT_MS }),
    },
    {
      provide: MessageIndex,
      inject: [ES_CLIENT, CONFIG],
      useFactory: (client: Client, c: SearchConfig) => new MessageIndex(client, c.esIndex),
    },
    EsClientCloser,
    BrokerService,
    SearchConsumer,
  ],
  exports: [ES_CLIENT, MessageIndex, SearchConsumer],
})
export class ConsumerModule {}
```

Bốn câu hỏi cho `ConsumerModule`:

1. *Nghĩa là gì:* một module Nest chỉ để **sở hữu** các provider "đời sống dài" (kết nối broker, consumer, client ES) và **xuất** những thứ module khác cần.
2. *Vì sao cần:* để `AppModule` (API thống kê/tìm kiếm) và `HealthModule` (readiness) cùng dùng **một** consumer. Hai instance = hai consumer cùng ăn queue và `isConsuming()` của bản sao không phản ánh bản đang chạy thật.
3. *Vì sao chọn cách này:* Nest khởi tạo một module **đúng một lần**, bất kể bao nhiêu module `imports` nó ⇒ mọi nơi thấy cùng instance. Không cần provider toàn cục hay `forwardRef`.
4. *Hoạt động thế nào:* `AppModule` và `HealthModule` đều `imports: [ConsumerModule]`; khi Nest dựng đồ thị module nó gộp thành một node; các provider trong `exports` được chia sẻ.

**2b. Đăng ký vào `AppModule`.** Các provider cũ rời khỏi `AppModule`, chỉ còn những thứ riêng của nó (guard, `InternalChatClient`, …):

**Sửa file** `analytics-service/src/app.module.ts`:

```edit file=analytics-service/src/app.module.ts
<<<<<<< SEARCH
import { Module } from '@nestjs/common';
import { ConfigModule } from './config.module';
import { PrismaModule } from './prisma/prisma.module';
import { AnalyticsRepository } from './analytics/analytics.repository';
import { BrokerService } from './broker/broker.service';
import { AnalyticsConsumer } from './consumer/analytics.consumer';
import { StatsController } from './stats/stats.controller';
import { InternalSecretGuard } from './stats/internal-secret.guard';

@Module({
  imports: [ConfigModule, PrismaModule],
  controllers: [StatsController],
  providers: [AnalyticsRepository, BrokerService, AnalyticsConsumer, InternalSecretGuard],
})
export class AppModule {}
=======
import { Module } from '@nestjs/common';
import { ConfigModule } from './config.module';
import { PrismaModule } from './prisma/prisma.module';
import { ConsumerModule } from './consumer/consumer.module';
import { HealthModule } from './health/health.module';
import { StatsController } from './stats/stats.controller';
import { InternalSecretGuard } from './stats/internal-secret.guard';

@Module({
  imports: [ConfigModule, PrismaModule, ConsumerModule, HealthModule],
  controllers: [StatsController],
  providers: [InternalSecretGuard],
})
export class AppModule {}
>>>>>>> REPLACE
```

**Sửa file** `search-service/src/app.module.ts`:

```edit file=search-service/src/app.module.ts
<<<<<<< SEARCH
import { Module } from '@nestjs/common';
import { Client } from '@elastic/elasticsearch';
import { ConfigModule } from './config.module';
import { CONFIG, SearchConfig } from './config';
import { BrokerService } from './broker/broker.service';
import { SearchConsumer } from './consumer/search.consumer';
import { ES_CLIENT, EsClientCloser } from './search/es-client';
import { MessageIndex } from './search/message-index';
import { AuthModule } from './auth/auth.module';
import { InternalChatClient } from './chat/internal-chat.client';
import { MembershipGuard } from './chat/membership.guard';
import { SearchController } from './search/search.controller';

// Bounds a hung Elasticsearch so it cannot hold a search request or startup ensureIndex for 30 s.
const ES_REQUEST_TIMEOUT_MS = 5000;

@Module({
  imports: [ConfigModule, AuthModule],
  controllers: [SearchController],
  providers: [
    {
      provide: ES_CLIENT,
      inject: [CONFIG],
      // No client-side retries: the retry queue is the single, bounded retry mechanism.
      useFactory: (c: SearchConfig) => new Client({ node: c.esUrl, maxRetries: 0, requestTimeout: ES_REQUEST_TIMEOUT_MS }),
    },
    {
      provide: MessageIndex,
      inject: [ES_CLIENT, CONFIG],
      useFactory: (client: Client, c: SearchConfig) => new MessageIndex(client, c.esIndex),
    },
    {
      provide: InternalChatClient,
      inject: [CONFIG],
      useFactory: (c: SearchConfig) => new InternalChatClient(c.chatServiceUrl, c.internalSecret),
    },
    MembershipGuard,
    EsClientCloser,
    BrokerService,
    SearchConsumer,
  ],
})
export class AppModule {}
=======
import { Module } from '@nestjs/common';
import { ConfigModule } from './config.module';
import { CONFIG, SearchConfig } from './config';
import { ConsumerModule } from './consumer/consumer.module';
import { HealthModule } from './health/health.module';
import { AuthModule } from './auth/auth.module';
import { InternalChatClient } from './chat/internal-chat.client';
import { MembershipGuard } from './chat/membership.guard';
import { SearchController } from './search/search.controller';

@Module({
  imports: [ConfigModule, AuthModule, ConsumerModule, HealthModule],
  controllers: [SearchController],
  providers: [
    {
      provide: InternalChatClient,
      inject: [CONFIG],
      useFactory: (c: SearchConfig) => new InternalChatClient(c.chatServiceUrl, c.internalSecret),
    },
    MembershipGuard,
  ],
})
export class AppModule {}
>>>>>>> REPLACE
```

**2c. Các file health.** Hai file generic (bản sao nguyên văn của Task 2) và module riêng:

**Tạo file** `analytics-service/src/health/health.ts`:

```typescript file=analytics-service/src/health/health.ts
/**
 * Generic readiness primitives. Self-contained on purpose (Node only) so the same file
 * can be copied verbatim into every service; only health.module.ts is service-specific.
 */

/** A dependency probe: resolves = up, rejects (or times out) = down. */
export type HealthCheck = { name: string; run: () => Promise<void> };

export type HealthReport = {
  status: 'ok' | 'unavailable';
  checks: Record<string, 'up' | 'down'>;
};

/** DI token for the service's HealthCheck[] (provided by health.module.ts). */
export const HEALTH_CHECKS = Symbol('HEALTH_CHECKS');
/** DI token for the per-check timeout in ms (provided by health.module.ts). */
export const HEALTH_TIMEOUT_MS = Symbol('HEALTH_TIMEOUT_MS');

export const DEFAULT_HEALTH_TIMEOUT_MS = 2000;

/**
 * Reads HEALTH_CHECK_TIMEOUT_MS (positive integer). Unset or empty falls back to 2000; anything
 * else that is not a positive integer throws.
 */
export function healthTimeoutMs(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env.HEALTH_CHECK_TIMEOUT_MS;
  if (raw === undefined || raw === '') return DEFAULT_HEALTH_TIMEOUT_MS;
  const value = Number(raw);
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`HEALTH_CHECK_TIMEOUT_MS must be a positive integer, got "${raw}"`);
  }
  return value;
}

async function runOne(check: HealthCheck, timeoutMs: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new Error(`timed out after ${timeoutMs}ms`)),
      timeoutMs,
    );
  });
  try {
    // Promise.resolve().then(...) turns a synchronous throw into a rejection.
    await Promise.race([Promise.resolve().then(() => check.run()), timeout]);
  } finally {
    clearTimeout(timer);
  }
}

/** Runs all checks in parallel, each bounded by timeoutMs. Never throws. */
export async function runChecks(
  checks: HealthCheck[],
  timeoutMs: number,
  onFailure?: (name: string, err: unknown) => void,
): Promise<HealthReport> {
  const results = await Promise.all(
    checks.map(async (check): Promise<[string, 'up' | 'down']> => {
      try {
        await runOne(check, timeoutMs);
        return [check.name, 'up'];
      } catch (err) {
        try {
          onFailure?.(check.name, err);
        } catch {
          // A broken failure hook must not break the probe.
        }
        return [check.name, 'down'];
      }
    }),
  );
  const report: HealthReport = { status: 'ok', checks: {} };
  for (const [name, state] of results) {
    report.checks[name] = state;
    if (state === 'down') report.status = 'unavailable';
  }
  return report;
}
```

**Tạo file** `analytics-service/src/health/health.controller.ts`:

```typescript file=analytics-service/src/health/health.controller.ts
import {
  Controller,
  Get,
  Inject,
  Logger,
  ServiceUnavailableException,
} from '@nestjs/common';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, HealthReport, runChecks } from './health';

/**
 * Generic: the service-specific checks come from the HEALTH_CHECKS token, so this file is
 * identical in every service. No auth on either endpoint.
 */
@Controller('health')
export class HealthController {
  private readonly logger = new Logger(HealthController.name);

  constructor(
    @Inject(HEALTH_CHECKS) private readonly checks: HealthCheck[],
    @Inject(HEALTH_TIMEOUT_MS) private readonly timeoutMs: number,
  ) {}

  /** The process answers; checks nothing else. */
  @Get('live')
  live(): { status: 'ok' } {
    return { status: 'ok' };
  }

  /** 200 with the report when every check is up, else 503 whose body is still the report. */
  @Get('ready')
  async ready(): Promise<HealthReport> {
    const report = await runChecks(this.checks, this.timeoutMs, (name, err) =>
      this.logger.warn(
        `health check ${name} failed: ${err instanceof Error ? err.message : String(err)}`,
      ),
    );
    // An object passed to an HttpException becomes the response body as-is.
    if (report.status !== 'ok') throw new ServiceUnavailableException(report);
    return report;
  }
}
```

**Tạo file** `analytics-service/src/health/health.module.ts`:

```typescript file=analytics-service/src/health/health.module.ts
import { Module } from '@nestjs/common';
import { AnalyticsConsumer } from '../consumer/analytics.consumer';
import { ConsumerModule } from '../consumer/consumer.module';
import { PrismaService } from '../prisma/prisma.service';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, healthTimeoutMs } from './health';
import { HealthController } from './health.controller';

/** analytics-service checks: postgres, rabbitmq (the consumer is registered on the live channel). */
@Module({
  imports: [ConsumerModule],
  controllers: [HealthController],
  providers: [
    { provide: HEALTH_TIMEOUT_MS, useFactory: () => healthTimeoutMs() },
    {
      provide: HEALTH_CHECKS,
      inject: [PrismaService, AnalyticsConsumer],
      useFactory: (prisma: PrismaService, consumer: AnalyticsConsumer): HealthCheck[] => [
        {
          name: 'postgres',
          run: async () => {
            await prisma.$queryRaw`SELECT 1`;
          },
        },
        {
          name: 'rabbitmq',
          run: async () => {
            if (!consumer.isConsuming()) throw new Error('consumer is not consuming on a live channel');
          },
        },
      ],
    },
  ],
})
export class HealthModule {}
```

**Tạo file** `search-service/src/health/health.ts`:

```typescript file=search-service/src/health/health.ts
/**
 * Generic readiness primitives. Self-contained on purpose (Node only) so the same file
 * can be copied verbatim into every service; only health.module.ts is service-specific.
 */

/** A dependency probe: resolves = up, rejects (or times out) = down. */
export type HealthCheck = { name: string; run: () => Promise<void> };

export type HealthReport = {
  status: 'ok' | 'unavailable';
  checks: Record<string, 'up' | 'down'>;
};

/** DI token for the service's HealthCheck[] (provided by health.module.ts). */
export const HEALTH_CHECKS = Symbol('HEALTH_CHECKS');
/** DI token for the per-check timeout in ms (provided by health.module.ts). */
export const HEALTH_TIMEOUT_MS = Symbol('HEALTH_TIMEOUT_MS');

export const DEFAULT_HEALTH_TIMEOUT_MS = 2000;

/**
 * Reads HEALTH_CHECK_TIMEOUT_MS (positive integer). Unset or empty falls back to 2000; anything
 * else that is not a positive integer throws.
 */
export function healthTimeoutMs(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env.HEALTH_CHECK_TIMEOUT_MS;
  if (raw === undefined || raw === '') return DEFAULT_HEALTH_TIMEOUT_MS;
  const value = Number(raw);
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`HEALTH_CHECK_TIMEOUT_MS must be a positive integer, got "${raw}"`);
  }
  return value;
}

async function runOne(check: HealthCheck, timeoutMs: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new Error(`timed out after ${timeoutMs}ms`)),
      timeoutMs,
    );
  });
  try {
    // Promise.resolve().then(...) turns a synchronous throw into a rejection.
    await Promise.race([Promise.resolve().then(() => check.run()), timeout]);
  } finally {
    clearTimeout(timer);
  }
}

/** Runs all checks in parallel, each bounded by timeoutMs. Never throws. */
export async function runChecks(
  checks: HealthCheck[],
  timeoutMs: number,
  onFailure?: (name: string, err: unknown) => void,
): Promise<HealthReport> {
  const results = await Promise.all(
    checks.map(async (check): Promise<[string, 'up' | 'down']> => {
      try {
        await runOne(check, timeoutMs);
        return [check.name, 'up'];
      } catch (err) {
        try {
          onFailure?.(check.name, err);
        } catch {
          // A broken failure hook must not break the probe.
        }
        return [check.name, 'down'];
      }
    }),
  );
  const report: HealthReport = { status: 'ok', checks: {} };
  for (const [name, state] of results) {
    report.checks[name] = state;
    if (state === 'down') report.status = 'unavailable';
  }
  return report;
}
```

**Tạo file** `search-service/src/health/health.controller.ts`:

```typescript file=search-service/src/health/health.controller.ts
import {
  Controller,
  Get,
  Inject,
  Logger,
  ServiceUnavailableException,
} from '@nestjs/common';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, HealthReport, runChecks } from './health';

/**
 * Generic: the service-specific checks come from the HEALTH_CHECKS token, so this file is
 * identical in every service. No auth on either endpoint.
 */
@Controller('health')
export class HealthController {
  private readonly logger = new Logger(HealthController.name);

  constructor(
    @Inject(HEALTH_CHECKS) private readonly checks: HealthCheck[],
    @Inject(HEALTH_TIMEOUT_MS) private readonly timeoutMs: number,
  ) {}

  /** The process answers; checks nothing else. */
  @Get('live')
  live(): { status: 'ok' } {
    return { status: 'ok' };
  }

  /** 200 with the report when every check is up, else 503 whose body is still the report. */
  @Get('ready')
  async ready(): Promise<HealthReport> {
    const report = await runChecks(this.checks, this.timeoutMs, (name, err) =>
      this.logger.warn(
        `health check ${name} failed: ${err instanceof Error ? err.message : String(err)}`,
      ),
    );
    // An object passed to an HttpException becomes the response body as-is.
    if (report.status !== 'ok') throw new ServiceUnavailableException(report);
    return report;
  }
}
```

**Tạo file** `search-service/src/health/health.module.ts`:

```typescript file=search-service/src/health/health.module.ts
import { Module } from '@nestjs/common';
import { Client } from '@elastic/elasticsearch';
import { ConsumerModule } from '../consumer/consumer.module';
import { SearchConsumer } from '../consumer/search.consumer';
import { ES_CLIENT } from '../search/es-client';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, healthTimeoutMs } from './health';
import { HealthController } from './health.controller';

/** search-service checks: elasticsearch, rabbitmq (the consumer is registered on the live channel). */
@Module({
  imports: [ConsumerModule],
  controllers: [HealthController],
  providers: [
    { provide: HEALTH_TIMEOUT_MS, useFactory: () => healthTimeoutMs() },
    {
      provide: HEALTH_CHECKS,
      inject: [ES_CLIENT, SearchConsumer],
      useFactory: (client: Client, consumer: SearchConsumer): HealthCheck[] => [
        {
          name: 'elasticsearch',
          run: async () => {
            // The client's own requestTimeout (5 s) is longer; the health timeout bounds it.
            if (!(await client.ping())) throw new Error('ping returned false');
          },
        },
        {
          name: 'rabbitmq',
          run: async () => {
            if (!consumer.isConsuming()) throw new Error('consumer is not consuming on a live channel');
          },
        },
      ],
    },
  ],
})
export class HealthModule {}
```

**Vì sao `rabbitmq` = `consumer.isConsuming()` chứ không phải `broker.isReady()`.** Với một consumer, "broker có kết nối" chưa đủ: điều orchestrator cần biết là **message có đang được xử lý không**. `isConsuming()` (Task 1) đã bao luôn "broker có channel" vì nó so với `broker.currentChannel()`.

```bash run cwd=analytics-service timeout=900 match="Tests:.*passed"
npx jest && npx tsc --noEmit
```

```bash run cwd=search-service timeout=900 match="Tests:.*passed"
# needs-es: full search-service suite uses a real Elasticsearch
npx jest && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(analytics-service,search-service): add live and ready health endpoints"
```

### ⚠ Lỗi hay gặp: `HealthModule` không thấy provider của `AppModule`

- **Triệu chứng.** Nếu bạn viết `HealthModule` mà **không** `imports: [ConsumerModule]` và để consumer ở `providers` của `AppModule`, Nest không khởi động được: `Nest can't resolve dependencies of the HEALTH_CHECKS (…, ?). Please make sure that the argument AnalyticsConsumer at index [1] is available in the HealthModule context.` Nếu "chữa" bằng cách thêm `AnalyticsConsumer` (và `BrokerService`) vào `providers` của `HealthModule`, app **khởi động được** nhưng có **hai** consumer cùng ăn queue và `isConsuming()` của bản trong health nói về một kết nối riêng — lỗi im lặng, nguy hiểm hơn.
- **Nguyên nhân gốc.** Phạm vi provider của Nest là **theo module**: một module chỉ thấy provider của chính nó, của module nó `imports` (và chỉ những gì module đó `exports`), và module `@Global()`. `HealthModule` là con của `AppModule` nên không thể "nhìn lên" provider của cha.
- **Các phương án.**
  - **A. Khai báo lại provider trong `HealthModule`.** Chạy được nhưng sinh instance thứ hai (hai consumer, hai kết nối broker) — sai về hành vi.
  - **B. Đánh dấu `BrokerService`/consumer là `@Global()` module.** Chạy, nhưng làm mờ ranh giới module và dễ gây phụ thuộc ngầm.
  - **C. Tạo `ConsumerModule`, `exports` consumer, rồi `AppModule` và `HealthModule` cùng `imports` nó.** Một instance duy nhất, phụ thuộc tường minh.
- **Chọn gì & vì sao.** **C.** Nest chỉ khởi tạo một module một lần nên chia sẻ đúng một instance; phụ thuộc được khai báo rõ ràng ở `imports`. Cái giá: phải di chuyển provider khỏi `AppModule` (diff lớn hơn một chút) — và search-service phải đem theo cả `ES_CLIENT`/`MessageIndex`.
- **Cách sửa.** Các khối `file=`/`edit` ở Bước 2 (`ConsumerModule` + `AppModule` mới).
- **Cách kiểm chứng.** Spec health của hai service có ca "rabbitmq goes down … and back up after reconnect": nếu `HealthModule` đang nhìn một consumer khác với consumer thật thì ca này đỏ. Ngoài ra toàn bộ test cũ của service (không đổi) vẫn xanh.

---

## Task 5: notification-service — listener HTTP chỉ dành cho health

**Mục tiêu.** notification-service (Phase 6) hiện chạy bằng `NestFactory.createApplicationContext` — **không có HTTP**, nên orchestrator không có gì để gọi. Ta thêm một listener HTTP **chỉ có `/health/*`** (cổng `HEALTH_PORT`, mặc định 3050), kiểm `redis` và `rabbitmq` (consumer đang consume). **Vì sao ở lúc này:** khuôn health (Task 2–4) và `ConsumerModule` (Task 4) đã sẵn; đây là service duy nhất phải *thêm cả tầng HTTP* để có thể phơi health.

**File:** Tạo `notification-service/src/consumer/consumer.module.ts`, `notification-service/src/health/{health.ts,health.controller.ts,health.module.ts,health.spec.ts}`; Sửa `notification-service/package.json`, `src/config.ts`, `src/config.spec.ts`, `src/app.module.ts`, `src/main.ts`.

**Hợp đồng tạo ra:** `NotificationConfig.healthPort` (env `HEALTH_PORT`, `positiveInt`, mặc định 3050); `ConsumerModule` export `NotificationConsumer`; `main.ts` gọi `NestFactory.create` + `listen(healthPort)`; `AppModule` **không có controller nghiệp vụ**.

### Bước 0 — Ba phương án cho một service không có HTTP

| Phương án | Kết quả |
|---|---|
| Bỏ notification khỏi health | **Loại:** đây chính là service dễ chết âm thầm nhất (không ai gọi nó) |
| Health qua file/exec probe | Loại: không cùng hợp đồng với 5 service kia |
| **Thêm listener HTTP chỉ cho health** | **Chọn** |

### Bước 1 — Viết test trước (RED)

**1a. Cấu hình `HEALTH_PORT`.** `config.spec.ts` thêm: mặc định `healthPort: 3050`, `HEALTH_PORT=4050` → 4050, và `0`, `-1`, `1.5`, `abc` bị từ chối với thông báo nhắc tên biến.

**Sửa file** `notification-service/src/config.spec.ts`:

```edit file=notification-service/src/config.spec.ts
<<<<<<< SEARCH
      processingTtlMs: 60000,
      doneTtlSec: 604800,
      reconnectDelayMs: 1000,
    });
  });

=======
      processingTtlMs: 60000,
      doneTtlSec: 604800,
      reconnectDelayMs: 1000,
      healthPort: 3050,
    });
  });

>>>>>>> REPLACE
<<<<<<< SEARCH
      REDIS_URL: 'redis://r:1/2',
      RETRY_TTL_MS: '100, 200,300',
      WEBHOOK_TIMEOUT_MS: '500',
    });

    expect(c.redisUrl).toBe('redis://r:1/2');
    expect(c.retryTtlMs).toEqual([100, 200, 300]);
    expect(c.webhookTimeoutMs).toBe(500);
  });

  it.each([
=======
      REDIS_URL: 'redis://r:1/2',
      RETRY_TTL_MS: '100, 200,300',
      WEBHOOK_TIMEOUT_MS: '500',
      HEALTH_PORT: '4050',
    });

    expect(c.redisUrl).toBe('redis://r:1/2');
    expect(c.retryTtlMs).toEqual([100, 200, 300]);
    expect(c.webhookTimeoutMs).toBe(500);
    expect(c.healthPort).toBe(4050);
  });

  it.each([
>>>>>>> REPLACE
<<<<<<< SEARCH
  it.each(['1,2', '1,2,3,4', 'a,b,c', '1,0,3', '1,-2,3'])('rejects RETRY_TTL_MS=%s', (value) => {
    expect(() => loadConfig({ ...base, RETRY_TTL_MS: value })).toThrow(/RETRY_TTL_MS/);
  });
});
=======
  it.each(['1,2', '1,2,3,4', 'a,b,c', '1,0,3', '1,-2,3'])('rejects RETRY_TTL_MS=%s', (value) => {
    expect(() => loadConfig({ ...base, RETRY_TTL_MS: value })).toThrow(/RETRY_TTL_MS/);
  });

  it.each(['0', '-1', '1.5', 'abc'])('rejects HEALTH_PORT=%s', (value) => {
    expect(() => loadConfig({ ...base, HEALTH_PORT: value })).toThrow(/HEALTH_PORT/);
  });
});
>>>>>>> REPLACE
```

```bash run cwd=notification-service expect=fail match="TS2353|TS2339"
npx jest src/config.spec
```

Đỏ vì `NotificationConfig` chưa có thuộc tính `healthPort` (TypeScript từ chối).

**1b. Spec health của notification-service.** Ngoài các ca quen thuộc, có hai ca riêng:

- `the only HTTP surface is /health`: `GET /` và `GET /rooms` phải `404` — service **không có API nghiệp vụ**.
- `graceful shutdown with the HTTP listener still finishes the in-flight message`: thêm HTTP **không được** làm hỏng chuỗi shutdown đã có từ Phase 6 (chờ handler dở, ack, rồi mới đóng).

**Tạo file** `notification-service/src/health/health.spec.ts`:

```typescript file=notification-service/src/health/health.spec.ts
import { INestApplication, Logger } from '@nestjs/common';
import { Test, TestingModule, TestingModuleBuilder } from '@nestjs/testing';
import Redis from 'ioredis';
import { AddressInfo, connect, createServer, Server, Socket } from 'net';
import { AppModule } from '../app.module';
import { BrokerService } from '../broker/broker.service';
import { CONFIG, loadConfig, NotificationConfig } from '../config';
import { NotificationConsumer } from '../consumer/notification.consumer';
import { REDIS } from '../redis/redis.module';
import { queueCount, resetBroker, withChannel } from '../../test/broker';
import { makeEvent, waitFor } from '../../test/harness';
import { cleanRedis } from '../../test/redis-cleanup';
import { startWebhookSink } from '../../test/webhook-sink';

type Override = (builder: TestingModuleBuilder) => TestingModuleBuilder;

interface Running {
  app: INestApplication;
  moduleRef: TestingModule;
  url: string;
}

/** No test here publishes to the webhook unless it passes its own sink URL. */
const UNUSED_WEBHOOK = 'http://127.0.0.1:9/hook';

async function startApp(
  config: Partial<NotificationConfig> = {},
  override: Override = (b) => b,
): Promise<Running> {
  await resetBroker(process.env.AMQP_URL!);
  const full: NotificationConfig = {
    ...loadConfig({
      AMQP_URL: process.env.AMQP_URL!,
      REDIS_URL: process.env.REDIS_URL!,
      PUSH_WEBHOOK_URL: UNUSED_WEBHOOK,
    }),
    retryTtlMs: [200, 400, 600],
    webhookTimeoutMs: 1000,
    reconnectDelayMs: 200,
    ...config,
  };
  const moduleRef = await override(
    Test.createTestingModule({ imports: [AppModule] }).overrideProvider(CONFIG).useValue(full),
  ).compile();
  const app = moduleRef.createNestApplication({ logger: false });
  await app.listen(0, '127.0.0.1');
  const port = (app.getHttpServer().address() as AddressInfo).port;
  return { app, moduleRef, url: `http://127.0.0.1:${port}` };
}

async function stopApp(running: Running | undefined): Promise<void> {
  await running?.app.close();
  await resetBroker(process.env.AMQP_URL!);
}

/** A port on which nothing listens. */
async function closedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

/** A TCP server that accepts connections and never replies. */
async function hangingServer(): Promise<{ port: number; close: () => Promise<void> }> {
  const sockets = new Set<Socket>();
  const server: Server = createServer((socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  return {
    port,
    close: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

interface RedisProxy {
  port: number;
  /** Stop listening and drop every connection: the dependency is gone. */
  kill(): Promise<void>;
  /** Listen again on the same port, so the client can reconnect and quit cleanly. */
  revive(): Promise<void>;
}

/**
 * A TCP relay in front of the real test Redis. A client that is reconnecting never emits
 * 'end' on disconnect(), so "Redis gone" is a killed relay that is revived before shutdown.
 */
async function redisProxy(): Promise<RedisProxy> {
  const target = new URL(process.env.REDIS_URL!);
  const sockets = new Set<Socket>();
  const makeServer = (): Server =>
    createServer((client) => {
      const upstream = connect(Number(target.port || 6379), target.hostname);
      sockets.add(client);
      sockets.add(upstream);
      client.pipe(upstream);
      upstream.pipe(client);
      const drop = () => {
        client.destroy();
        upstream.destroy();
        sockets.delete(client);
        sockets.delete(upstream);
      };
      client.on('error', drop).on('close', drop);
      upstream.on('error', drop).on('close', drop);
    });
  const listen = (srv: Server, port: number) =>
    new Promise<void>((resolve) => srv.listen(port, '127.0.0.1', resolve));
  let server = makeServer();
  await listen(server, 0);
  const port = (server.address() as AddressInfo).port;
  return {
    port,
    kill: async () => {
      for (const s of sockets) s.destroy();
      if (server.listening) await new Promise<void>((resolve) => server.close(() => resolve()));
    },
    revive: async () => {
      server = makeServer();
      await listen(server, port);
    },
  };
}

/** A REDIS client built like the app's own (RedisModule), aimed at the given port. */
function redisAt(port: number): { client: Redis; url: string } {
  const db = new URL(process.env.REDIS_URL!).pathname;
  const url = `redis://127.0.0.1:${port}${db}`;
  const client = new Redis(url, { maxRetriesPerRequest: 3 });
  client.on('error', () => undefined);
  return { client, url };
}

/** Ends the client without waiting on a broken/hung server, so app.close() cannot block on it. */
async function endClient(client: Redis): Promise<void> {
  if (client.status === 'end') return;
  const ended = new Promise<void>((resolve) => client.once('end', () => resolve()));
  client.disconnect();
  await ended;
}

async function getJson(url: string): Promise<{ status: number; body: any; ms: number }> {
  const started = Date.now();
  const res = await fetch(url);
  const body = await res.json();
  return { status: res.status, body, ms: Date.now() - started };
}

function consumer(running: Running): NotificationConsumer {
  return running.moduleRef.get(NotificationConsumer);
}

describe('health endpoints (notification-service)', () => {
  it('ready returns 200 and all checks up when dependencies are healthy', async () => {
    const running = await startApp();
    try {
      await waitFor(() => consumer(running).isConsuming());
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok', checks: { redis: 'up', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
    }
  });

  it('live returns 200 {"status":"ok"}', async () => {
    const running = await startApp();
    try {
      const res = await getJson(`${running.url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    } finally {
      await stopApp(running);
    }
  });

  it('the only HTTP surface is /health', async () => {
    const running = await startApp();
    try {
      expect((await fetch(`${running.url}/`)).status).toBe(404);
      expect((await fetch(`${running.url}/rooms`)).status).toBe(404);
    } finally {
      await stopApp(running);
    }
  });

  it('ready returns 503 with redis down when Redis goes away', async () => {
    const proxy = await redisProxy();
    const { client } = redisAt(proxy.port);
    let running: Running | undefined;
    try {
      running = await startApp({}, (b) => b.overrideProvider(REDIS).useValue(client));
      await waitFor(() => consumer(running!).isConsuming());
      expect((await getJson(`${running.url}/health/ready`)).status).toBe(200);

      await proxy.kill();
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { redis: 'down', rabbitmq: 'up' } });
    } finally {
      // Bring Redis back so the reconnecting client can quit cleanly on shutdown.
      await proxy.revive();
      await waitFor(() => client.status === 'ready');
      await stopApp(running);
      await endClient(client);
      await proxy.kill();
    }
  });

  it('a Redis that hangs does not hang ready', async () => {
    const hang = await hangingServer();
    const { client } = redisAt(hang.port);
    const old = process.env.HEALTH_CHECK_TIMEOUT_MS;
    process.env.HEALTH_CHECK_TIMEOUT_MS = '300';
    let running: Running | undefined;
    try {
      running = await startApp({}, (b) => b.overrideProvider(REDIS).useValue(client));
      await waitFor(() => consumer(running!).isConsuming());
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(res.body).toEqual({ status: 'unavailable', checks: { redis: 'down', rabbitmq: 'up' } });
      expect(res.ms).toBeLessThan(1500);
    } finally {
      if (old === undefined) delete process.env.HEALTH_CHECK_TIMEOUT_MS;
      else process.env.HEALTH_CHECK_TIMEOUT_MS = old;
      // Release the never-replying server and its client first, so shutdown waits on neither.
      await endClient(client);
      await hang.close();
      await stopApp(running);
    }
  });

  it('rabbitmq goes down while the broker connection is dropped and back up after reconnect', async () => {
    const running = await startApp({ reconnectDelayMs: 1500 });
    try {
      await waitFor(() => consumer(running).isConsuming());
      expect((await getJson(`${running.url}/health/ready`)).status).toBe(200);

      await running.moduleRef.get(BrokerService).restart();
      await waitFor(() => !consumer(running).isConsuming());
      const down = await getJson(`${running.url}/health/ready`);
      expect(down.status).toBe(503);
      expect(down.body).toEqual({ status: 'unavailable', checks: { redis: 'up', rabbitmq: 'down' } });

      await waitFor(async () => (await getJson(`${running.url}/health/ready`)).status === 200);
      const up = await getJson(`${running.url}/health/ready`);
      expect(up.status).toBe(200);
      expect(up.body).toEqual({ status: 'ok', checks: { redis: 'up', rabbitmq: 'up' } });
    } finally {
      await stopApp(running);
    }
  });

  it('graceful shutdown with the HTTP listener still finishes the in-flight message', async () => {
    const sink = await startWebhookSink();
    const redis = new Redis(process.env.REDIS_URL!);
    let running: Running | undefined;
    try {
      await cleanRedis(redis);
      running = await startApp({ pushWebhookUrl: sink.url });
      await waitFor(() => consumer(running!).isConsuming());
      sink.setResponder(() => ({ status: 200, delayMs: 500 }));
      const event = makeEvent({ recipientIds: ['u1'] });
      await withChannel(process.env.AMQP_URL!, async (ch) => {
        ch.publish('chat.events', 'message.created', Buffer.from(JSON.stringify(event)), {
          persistent: true,
          contentType: 'application/json',
        });
        await ch.waitForConfirms();
      });
      await waitFor(() => sink.requests.length === 1); // the handler is blocked in the webhook call

      await running.app.close();

      expect(await redis.get(`notif:${event.eventId}:u1`)).toBe('done');
      expect(sink.requests).toHaveLength(1);
      expect(await queueCount(process.env.AMQP_URL!, 'notifications.work')).toBe(0);
    } finally {
      await running?.app.close();
      await resetBroker(process.env.AMQP_URL!);
      await redis.quit();
      await sink.close();
    }
  });

  describe('with every dependency broken', () => {
    let running: Running;
    let proxy: RedisProxy;
    let client: Redis;
    let urls: string[];
    let hostPorts: string[];
    let warn: jest.SpyInstance;

    beforeAll(async () => {
      const amqpPort = await closedPort();
      const amqpUrl = `amqp://chat:chat@127.0.0.1:${amqpPort}/chat_test`;
      proxy = await redisProxy();
      let redisUrl: string;
      ({ client, url: redisUrl } = redisAt(proxy.port));
      urls = [redisUrl, amqpUrl];
      hostPorts = [proxy.port, amqpPort].map((p) => `127.0.0.1:${p}`);
      running = await startApp({ amqpUrl }, (b) => b.overrideProvider(REDIS).useValue(client));
      await proxy.kill();
      warn = jest.spyOn(Logger.prototype, 'warn');
    });

    afterAll(async () => {
      warn.mockRestore();
      // Bring Redis back so the reconnecting client can quit cleanly on shutdown.
      await proxy.revive();
      await waitFor(() => client.status === 'ready');
      await stopApp(running);
      await endClient(client);
      await proxy.kill();
    });

    it('live stays 200 when every dependency is down', async () => {
      const res = await getJson(`${running.url}/health/live`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ status: 'ok' });
    });

    it('ready body contains no connection string, host or error text', async () => {
      warn.mockClear();
      const res = await getJson(`${running.url}/health/ready`);
      expect(res.status).toBe(503);
      expect(Object.keys(res.body).sort()).toEqual(['checks', 'status']);
      expect(Object.keys(res.body.checks).sort()).toEqual(['rabbitmq', 'redis']);
      for (const v of Object.values(res.body.checks)) expect(['up', 'down']).toContain(v);
      expect(['ok', 'unavailable']).toContain(res.body.status);
      expect(res.body).toEqual({ status: 'unavailable', checks: { redis: 'down', rabbitmq: 'down' } });

      // Every failure is logged with its message, and none of that text reaches the body.
      const failures = warn.mock.calls
        .map((c) => String(c[0]))
        .filter((m) => m.startsWith('health check '));
      expect(failures.map((m) => m.split(' ')[2]).sort()).toEqual(['rabbitmq', 'redis']);
      const messages = failures.map((m) => m.replace(/^health check \S+ failed: /, ''));
      for (const m of messages) expect(m.length).toBeGreaterThan(0);

      const text = JSON.stringify(res.body);
      for (const s of [...urls, ...hostPorts, ...messages]) expect(text).not.toContain(s);
    });
  });
});
```

```bash run cwd=notification-service expect=fail match="Received: 404" timeout=300
npx jest src/health --forceExit
```

> Cờ `--forceExit`: khi spec đỏ giữa chừng, kết nối RabbitMQ/Redis đã mở trong lúc `compile()` không được đóng nên Jest sẽ treo nếu không ép thoát (đã gặp khi replay).

**Vì sao đỏ.** Spec dựng app HTTP của notification-service nhưng `HealthModule` chưa tồn tại nên mọi `GET /health/*` trả `404` (`Expected: 200 / Received: 404`). Một chi tiết dễ bỏ qua: trong repo này `createNestApplication` **không** báo thiếu HTTP adapter, vì Node tìm `@nestjs/platform-express` bằng cách đi ngược lên `node_modules` ở thư mục gốc (chat-service đã cài nó). notification-service chưa tự khai báo gói này và chỉ chạy được nhờ cấu trúc thư mục; khi đóng gói riêng (ví dụ Docker chỉ copy `notification-service/`) mới thấy `No driver (HTTP)…`. Bước 2a khai báo nó tường minh; hộp lỗi cuối task giải thích.

### Bước 2 — Thêm dependency và viết code (GREEN)

**2a. Cài `@nestjs/platform-express`.** `NestFactory.create` cần một *HTTP adapter*; Nest mặc định dùng Express qua gói này. Các service khác đã có nó, notification-service thì chưa vì từ Phase 6 nó chỉ là một worker. `package.json` bên dưới có **mọi phiên bản ghim chính xác** theo lockfile:

**Ghi đè file** `notification-service/package.json`:

```json file=notification-service/package.json
{
  "name": "realtime-chat-notification-service",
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
    "@nestjs/common": "10.4.22",
    "@nestjs/core": "10.4.22",
    "@nestjs/platform-express": "10.4.22",
    "amqplib": "0.10.9",
    "ioredis": "6.0.0",
    "reflect-metadata": "0.2.2",
    "rxjs": "7.8.2"
  },
  "devDependencies": {
    "@nestjs/cli": "10.4.9",
    "@nestjs/testing": "10.4.22",
    "@types/amqplib": "0.10.8",
    "@types/jest": "29.5.14",
    "@types/node": "20.19.43",
    "dotenv": "16.6.1",
    "jest": "29.7.0",
    "ts-jest": "29.4.15",
    "ts-node": "10.9.2",
    "typescript": "5.9.3"
  }
}
```

```bash run cwd=notification-service timeout=900
npm install --no-audit --no-fund --loglevel=error
npm ls @nestjs/platform-express
```

**2b. Cấu hình `healthPort`.**

**Sửa file** `notification-service/src/config.ts`:

```edit file=notification-service/src/config.ts
<<<<<<< SEARCH
  /** How long `done`/`rejected` idempotency marks are kept (s). */
  doneTtlSec: number;
  reconnectDelayMs: number;
}

function required(env: NodeJS.ProcessEnv, name: string): string {
=======
  /** How long `done`/`rejected` idempotency marks are kept (s). */
  doneTtlSec: number;
  reconnectDelayMs: number;
  /** Port of the health-only HTTP listener (/health/live, /health/ready). */
  healthPort: number;
}

function required(env: NodeJS.ProcessEnv, name: string): string {
>>>>>>> REPLACE
<<<<<<< SEARCH
    processingTtlMs: positiveInt(env, 'PROCESSING_TTL_MS', 60000),
    doneTtlSec: positiveInt(env, 'DONE_TTL_SEC', 604800),
    reconnectDelayMs: positiveInt(env, 'RECONNECT_DELAY_MS', 1000),
  };
}
=======
    processingTtlMs: positiveInt(env, 'PROCESSING_TTL_MS', 60000),
    doneTtlSec: positiveInt(env, 'DONE_TTL_SEC', 604800),
    reconnectDelayMs: positiveInt(env, 'RECONNECT_DELAY_MS', 1000),
    healthPort: positiveInt(env, 'HEALTH_PORT', 3050),
  };
}
>>>>>>> REPLACE
```

```bash run cwd=notification-service match="Tests:.*passed"
npx jest src/config.spec
```

**2c. `ConsumerModule` và `AppModule`.** Cùng lý do như Task 4: `HealthModule` phải inject đúng **một** `NotificationConsumer`. Module này gom `BrokerService`, `IdempotencyService`, `WebhookClient`, `NotificationConsumer`:

**Tạo file** `notification-service/src/consumer/consumer.module.ts`:

```typescript file=notification-service/src/consumer/consumer.module.ts
import { Module } from '@nestjs/common';
import { BrokerService } from '../broker/broker.service';
import { WebhookClient } from '../delivery/webhook.client';
import { IdempotencyService } from '../idempotency/idempotency.service';
import { NotificationConsumer } from './notification.consumer';

/** The broker connection and the notification consumer; exported for the health checks. */
@Module({
  providers: [BrokerService, IdempotencyService, WebhookClient, NotificationConsumer],
  exports: [NotificationConsumer],
})
export class ConsumerModule {}
```

`AppModule` không còn `providers` và **không khai báo controller nghiệp vụ nào**; bề mặt HTTP duy nhất là `/health/*` (test `the only HTTP surface is /health` khoá điều này):

**Sửa file** `notification-service/src/app.module.ts`:

```edit file=notification-service/src/app.module.ts
<<<<<<< SEARCH
import { Module } from '@nestjs/common';
import { ConfigModule } from './config.module';
import { RedisModule } from './redis/redis.module';
import { BrokerService } from './broker/broker.service';
import { IdempotencyService } from './idempotency/idempotency.service';
import { WebhookClient } from './delivery/webhook.client';
import { NotificationConsumer } from './consumer/notification.consumer';

@Module({
  imports: [ConfigModule, RedisModule],
  providers: [BrokerService, IdempotencyService, WebhookClient, NotificationConsumer],
})
export class AppModule {}
=======
import { Module } from '@nestjs/common';
import { ConfigModule } from './config.module';
import { RedisModule } from './redis/redis.module';
import { ConsumerModule } from './consumer/consumer.module';
import { HealthModule } from './health/health.module';

/** No business routes: the only HTTP surface is HealthModule's /health/live and /health/ready. */
@Module({
  imports: [ConfigModule, RedisModule, ConsumerModule, HealthModule],
})
export class AppModule {}
>>>>>>> REPLACE
```

**2d. Các file health.**

**Tạo file** `notification-service/src/health/health.ts`:

```typescript file=notification-service/src/health/health.ts
/**
 * Generic readiness primitives. Self-contained on purpose (Node only) so the same file
 * can be copied verbatim into every service; only health.module.ts is service-specific.
 */

/** A dependency probe: resolves = up, rejects (or times out) = down. */
export type HealthCheck = { name: string; run: () => Promise<void> };

export type HealthReport = {
  status: 'ok' | 'unavailable';
  checks: Record<string, 'up' | 'down'>;
};

/** DI token for the service's HealthCheck[] (provided by health.module.ts). */
export const HEALTH_CHECKS = Symbol('HEALTH_CHECKS');
/** DI token for the per-check timeout in ms (provided by health.module.ts). */
export const HEALTH_TIMEOUT_MS = Symbol('HEALTH_TIMEOUT_MS');

export const DEFAULT_HEALTH_TIMEOUT_MS = 2000;

/**
 * Reads HEALTH_CHECK_TIMEOUT_MS (positive integer). Unset or empty falls back to 2000; anything
 * else that is not a positive integer throws.
 */
export function healthTimeoutMs(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env.HEALTH_CHECK_TIMEOUT_MS;
  if (raw === undefined || raw === '') return DEFAULT_HEALTH_TIMEOUT_MS;
  const value = Number(raw);
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`HEALTH_CHECK_TIMEOUT_MS must be a positive integer, got "${raw}"`);
  }
  return value;
}

async function runOne(check: HealthCheck, timeoutMs: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new Error(`timed out after ${timeoutMs}ms`)),
      timeoutMs,
    );
  });
  try {
    // Promise.resolve().then(...) turns a synchronous throw into a rejection.
    await Promise.race([Promise.resolve().then(() => check.run()), timeout]);
  } finally {
    clearTimeout(timer);
  }
}

/** Runs all checks in parallel, each bounded by timeoutMs. Never throws. */
export async function runChecks(
  checks: HealthCheck[],
  timeoutMs: number,
  onFailure?: (name: string, err: unknown) => void,
): Promise<HealthReport> {
  const results = await Promise.all(
    checks.map(async (check): Promise<[string, 'up' | 'down']> => {
      try {
        await runOne(check, timeoutMs);
        return [check.name, 'up'];
      } catch (err) {
        try {
          onFailure?.(check.name, err);
        } catch {
          // A broken failure hook must not break the probe.
        }
        return [check.name, 'down'];
      }
    }),
  );
  const report: HealthReport = { status: 'ok', checks: {} };
  for (const [name, state] of results) {
    report.checks[name] = state;
    if (state === 'down') report.status = 'unavailable';
  }
  return report;
}
```

**Tạo file** `notification-service/src/health/health.controller.ts`:

```typescript file=notification-service/src/health/health.controller.ts
import {
  Controller,
  Get,
  Inject,
  Logger,
  ServiceUnavailableException,
} from '@nestjs/common';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, HealthReport, runChecks } from './health';

/**
 * Generic: the service-specific checks come from the HEALTH_CHECKS token, so this file is
 * identical in every service. No auth on either endpoint.
 */
@Controller('health')
export class HealthController {
  private readonly logger = new Logger(HealthController.name);

  constructor(
    @Inject(HEALTH_CHECKS) private readonly checks: HealthCheck[],
    @Inject(HEALTH_TIMEOUT_MS) private readonly timeoutMs: number,
  ) {}

  /** The process answers; checks nothing else. */
  @Get('live')
  live(): { status: 'ok' } {
    return { status: 'ok' };
  }

  /** 200 with the report when every check is up, else 503 whose body is still the report. */
  @Get('ready')
  async ready(): Promise<HealthReport> {
    const report = await runChecks(this.checks, this.timeoutMs, (name, err) =>
      this.logger.warn(
        `health check ${name} failed: ${err instanceof Error ? err.message : String(err)}`,
      ),
    );
    // An object passed to an HttpException becomes the response body as-is.
    if (report.status !== 'ok') throw new ServiceUnavailableException(report);
    return report;
  }
}
```

**Tạo file** `notification-service/src/health/health.module.ts`:

```typescript file=notification-service/src/health/health.module.ts
import { Module } from '@nestjs/common';
import Redis from 'ioredis';
import { ConsumerModule } from '../consumer/consumer.module';
import { NotificationConsumer } from '../consumer/notification.consumer';
import { REDIS } from '../redis/redis.module';
import { HEALTH_CHECKS, HEALTH_TIMEOUT_MS, HealthCheck, healthTimeoutMs } from './health';
import { HealthController } from './health.controller';

/** notification-service checks: redis, rabbitmq (the consumer is registered on the live channel). */
@Module({
  imports: [ConsumerModule],
  controllers: [HealthController],
  providers: [
    { provide: HEALTH_TIMEOUT_MS, useFactory: () => healthTimeoutMs() },
    {
      provide: HEALTH_CHECKS,
      inject: [REDIS, NotificationConsumer],
      useFactory: (redis: Redis, consumer: NotificationConsumer): HealthCheck[] => [
        {
          name: 'redis',
          run: async () => {
            const reply = await redis.ping();
            if (reply !== 'PONG') throw new Error(`unexpected PING reply: ${reply}`);
          },
        },
        {
          name: 'rabbitmq',
          run: async () => {
            if (!consumer.isConsuming()) throw new Error('consumer is not consuming on a live channel');
          },
        },
      ],
    },
  ],
})
export class HealthModule {}
```

Check `redis` (`PING`) vì Redis là **kho idempotency** của Phase 6: thiếu nó thì service không xử lý được message; check `rabbitmq` là `consumer.isConsuming()`.

**2e. `main.ts` — từ "application context" sang "HTTP app".**

**Sửa file** `notification-service/src/main.ts`:

```edit file=notification-service/src/main.ts
<<<<<<< SEARCH
import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.createApplicationContext(AppModule);
  // SIGTERM/SIGINT: finish the in-flight message, then close the channel and Redis.
  app.enableShutdownHooks();
  new Logger('Bootstrap').log('notification-service started');
}

bootstrap().catch((err) => {
=======
import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { CONFIG, NotificationConfig } from './config';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  // SIGTERM/SIGINT: finish the in-flight message, then close the channel and Redis.
  app.enableShutdownHooks();
  // A health-only HTTP listener: AppModule declares no business routes.
  const { healthPort } = app.get<NotificationConfig>(CONFIG);
  await app.listen(healthPort);
  new Logger('Bootstrap').log(`notification-service started; health on ${healthPort}`);
}

bootstrap().catch((err) => {
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* `createApplicationContext` dựng container DI mà **không** mở cổng nào; `create` dựng thêm HTTP server (Express) và `listen(healthPort)` mở cổng cho health.
2. *Vì sao cần:* orchestrator cần một cổng để hỏi `/health/ready`.
3. *Vì sao chọn cách này:* giữ nguyên toàn bộ phần worker (consumer, shutdown) — chỉ thêm HTTP; đọc cổng qua `loadConfig` (fail-fast như mọi cấu hình khác của service) thay vì `process.env` rải rác.
4. *Hoạt động thế nào:* `enableShutdownHooks()` vẫn nối SIGTERM vào chuỗi hook Nest; khi đóng, Nest đóng HTTP listener rồi `beforeApplicationShutdown` của consumer chờ handler dở, ack, đóng channel; cuối cùng `onApplicationShutdown` của `RedisModule` đóng Redis.

```bash run cwd=notification-service timeout=900 match="Tests:.*passed"
npx jest && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(notification-service): add health endpoints on a health-only HTTP listener"
```

### ⚠ Lỗi hay gặp: `No driver (HTTP) has been selected`

- **Triệu chứng.** Khi notification-service được cài/đóng gói riêng (không có `node_modules` ở thư mục cha — ví dụ image Docker chỉ copy thư mục này; trong repo đầy đủ gói được tìm thấy nhờ `node_modules` của chat-service nên lỗi bị che), chạy spec health (hoặc chạy `main.ts` sau khi đổi sang `NestFactory.create`) báo: `No driver (HTTP) has been selected. In order to take advantage of the default driver, please, ensure to install the "@nestjs/platform-express" package ($ npm install @nestjs/platform-express).`
- **Nguyên nhân gốc.** `@nestjs/core` không kèm HTTP adapter; nó tìm `@nestjs/platform-express` (hoặc `-fastify`) lúc tạo application. notification-service từ Phase 6 chỉ cần `createApplicationContext` nên chưa bao giờ phải cài gói này.
- **Các phương án.**
  - **A. Cài `@nestjs/platform-express`** (adapter mặc định, đúng như 5 service kia). Thêm một dependency; nhưng đồng nhất toàn hệ thống.
  - **B. Dùng `http.createServer` thuần, không Nest HTTP.** Không thêm dependency, nhưng phải tự viết routing/định dạng body, và `health.controller.ts` không còn "giống hệt" 5 service kia — mất mục tiêu khuôn dùng chung.
  - **C. Dùng adapter Fastify.** Nhẹ hơn nhưng khác 5 service còn lại, thêm kiến thức vận hành.
- **Chọn gì & vì sao.** **A.** Giữ `health.controller.ts` nguyên văn ở cả 6 service, rủi ro thấp, chi phí duy nhất là một dependency (ghim `10.4.22` cùng phiên bản `@nestjs/core`).
- **Cách sửa.** Khối `package.json` + lệnh `npm install` ở Bước 2a.
- **Cách kiểm chứng.** `npm ls @nestjs/platform-express` có đúng một phiên bản; spec health xanh; test `the only HTTP surface is /health` đảm bảo việc thêm HTTP không mở thêm route.

---

## Task 6: Đóng Redis có giới hạn thời gian — chat-service và notification-service

**Mục tiêu.** Khi Redis **chết** hoặc **treo**, `app.close()` (tức SIGTERM) của chat-service và notification-service phải xong trong vài giây thay vì treo vĩnh viễn. Redis khoẻ vẫn nhận `QUIT` sạch. **Vì sao ở lúc này:** các Task 1–5 đã thêm health nhưng chưa động vào shutdown; Phase 9 đòi "graceful shutdown nhất quán" và việc rà soát cho thấy **một lỗi treo thật** (xem Bước 0). Gateway cũng bị, nhưng nó có tới bốn kết nối Redis nên để riêng ở Task 7.

**File:** Tạo `test/tcp-faults.ts`, `src/redis/close-redis.ts`, và bản tương ứng trong `notification-service/` (`test/tcp-faults.ts`, `src/redis/close-redis.ts`, `src/redis/redis.module.spec.ts`); Sửa `src/redis/redis.module.ts`, `src/redis/redis.module.spec.ts`, `notification-service/src/redis/redis.module.ts`.

**Hợp đồng tạo ra:**
- `closeRedis(client: Redis, timeoutMs = 2000): Promise<void>` — **không bao giờ treo**; Redis `ready` thì QUIT sạch, còn lại thì cắt kết nối.
- `test/tcp-faults.ts`: `closedPort()`, `hangingServer()`, `tcpRelay(host, port)` (có `kill()` và `freeze()`) — helper tạo **lỗi mạng thật** cho test.

### Bước 0 — Lỗi: `RedisModule` shutdown treo vĩnh viễn

Cả ba service có Redis (chat, gateway, notification) đóng client như sau:

```typescript
async onApplicationShutdown() {
  if (this.redis.status === 'end') return;
  const ended = new Promise<void>((resolve) => this.redis.once('end', () => resolve()));
  await this.redis.quit();   // gửi QUIT
  await ended;               // chờ socket đóng
}
```

| Trạng thái Redis | Điều xảy ra |
|---|---|
| Khoẻ | `QUIT` → `+OK` → socket đóng → `'end'`. Ổn |
| **Chết** (client đang `reconnecting`) | `QUIT` nằm trong **offline queue** chờ một kết nối có thể không bao giờ tới ⇒ `app.close()` **treo mãi** |
| **Treo** (nhận TCP, không trả lời) | `QUIT` được gửi nhưng không bao giờ có `+OK` ⇒ **treo mãi** |

Hệ quả thực tế: SIGTERM không bao giờ xong; orchestrator phải SIGKILL — mất luôn phần "graceful" của mọi thứ khác (consumer đang xử lý dở cũng bị giết giữa chừng).

### Bước 1 — Viết test trước (RED)

**1a. Helper lỗi mạng thật.** `closedPort()` mở server cổng 0, lấy số cổng, đóng lại ⇒ một cổng chắc chắn không ai nghe. `hangingServer()` nhận kết nối và **không bao giờ trả lời** (Redis treo). `tcpRelay()` là một proxy TCP đặt trước Redis thật: ta khởi động app **khoẻ** qua relay rồi `kill()` (đóng mọi kết nối và ngừng nghe = Redis biến mất) hoặc `freeze()` (nuốt dữ liệu hai chiều nhưng giữ kết nối = Redis treo). Vì sao không mock? Lỗi này nằm ở **hành vi của ioredis với socket thật** (offline queue, trạng thái `reconnecting`); mock client không bao giờ tái hiện được.

**Tạo file** `test/tcp-faults.ts`:

```typescript file=test/tcp-faults.ts
import { AddressInfo, createConnection, createServer, Server, Socket } from 'net';

/** A port on which nothing listens. */
export async function closedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

export interface TcpFault {
  port: number;
  /** Destroys every connection and stops listening (the dependency "dies"). */
  kill(): Promise<void>;
}

async function listen(server: Server, sockets: Set<Socket>): Promise<TcpFault> {
  server.on('connection', (socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => undefined);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    port: (server.address() as AddressInfo).port,
    kill: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

/** A TCP server that accepts connections and never replies. */
export function hangingServer(): Promise<TcpFault> {
  return listen(createServer(), new Set());
}

export interface TcpRelay extends TcpFault {
  /** From now on bytes are swallowed in both directions; the connections stay open (a hung dependency). */
  freeze(): void;
}

/** A TCP relay in front of a real dependency, so a test can kill or freeze it without touching the dependency. */
export async function tcpRelay(targetHost: string, targetPort: number): Promise<TcpRelay> {
  const sockets = new Set<Socket>();
  let frozen = false;
  const server = createServer((client) => {
    const upstream = createConnection(targetPort, targetHost);
    sockets.add(upstream);
    upstream.on('close', () => sockets.delete(upstream));
    upstream.on('error', () => client.destroy());
    client.on('error', () => upstream.destroy());
    client.on('data', (chunk) => frozen || upstream.write(chunk));
    upstream.on('data', (chunk) => frozen || client.write(chunk));
    client.on('close', () => upstream.destroy());
    upstream.on('close', () => client.destroy());
  });
  const fault = await listen(server, sockets);
  return {
    ...fault,
    freeze: () => {
      frozen = true;
    },
  };
}
```

**Tạo file** `notification-service/test/tcp-faults.ts`:

```typescript file=notification-service/test/tcp-faults.ts
import { AddressInfo, createConnection, createServer, Server, Socket } from 'net';

/** A port on which nothing listens. */
export async function closedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

export interface TcpFault {
  port: number;
  /** Destroys every connection and stops listening (the dependency "dies"). */
  kill(): Promise<void>;
}

async function listen(server: Server, sockets: Set<Socket>): Promise<TcpFault> {
  server.on('connection', (socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => undefined);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    port: (server.address() as AddressInfo).port,
    kill: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

/** A TCP server that accepts connections and never replies. */
export function hangingServer(): Promise<TcpFault> {
  return listen(createServer(), new Set());
}

export interface TcpRelay extends TcpFault {
  /** From now on bytes are swallowed in both directions; the connections stay open (a hung dependency). */
  freeze(): void;
}

/** A TCP relay in front of a real dependency, so a test can kill or freeze it without touching the dependency. */
export async function tcpRelay(targetHost: string, targetPort: number): Promise<TcpRelay> {
  const sockets = new Set<Socket>();
  let frozen = false;
  const server = createServer((client) => {
    const upstream = createConnection(targetPort, targetHost);
    sockets.add(upstream);
    upstream.on('close', () => sockets.delete(upstream));
    upstream.on('error', () => client.destroy());
    client.on('error', () => upstream.destroy());
    client.on('data', (chunk) => frozen || upstream.write(chunk));
    upstream.on('data', (chunk) => frozen || client.write(chunk));
    client.on('close', () => upstream.destroy());
    upstream.on('close', () => client.destroy());
  });
  const fault = await listen(server, sockets);
  return {
    ...fault,
    freeze: () => {
      frozen = true;
    },
  };
}
```

**1b. Spec: shutdown phải có giới hạn.** Bốn ca: Redis không với tới được ngay từ đầu (cổng đóng); Redis mất sau khi boot (relay bị giết); Redis treo ngay từ đầu; Redis treo sau khi boot (relay bị đóng băng). Mỗi ca khẳng định `moduleRef.close()` xong trong < 3000 ms, client về `status === 'end'`, và **không còn cố reconnect** nền (`expectNoReconnect`).

**Sửa file** `src/redis/redis.module.spec.ts`:

```edit file=src/redis/redis.module.spec.ts
<<<<<<< SEARCH
import Redis from 'ioredis';
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';

describe('RedisModule', () => {
  it('provides a connected ioredis client', async () => {
=======
import Redis from 'ioredis';
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';
import { closedPort, hangingServer, TcpFault, tcpRelay } from '../../test/tcp-faults';

describe('RedisModule', () => {
  it('provides a connected ioredis client', async () => {
>>>>>>> REPLACE
<<<<<<< SEARCH

    expect(redis.status).toBe('end');
  });
});
=======

    expect(redis.status).toBe('end');
  });

  describe('shutdown is bounded when Redis is not healthy', () => {
    const realUrl = new URL(process.env.REDIS_URL ?? 'redis://localhost:6379');
    const urlOn = (port: number) => `redis://127.0.0.1:${port}${realUrl.pathname}`;
    const faults: TcpFault[] = [];
    let savedUrl: string | undefined;

    beforeEach(() => {
      savedUrl = process.env.REDIS_URL;
    });

    afterEach(async () => {
      process.env.REDIS_URL = savedUrl;
      await Promise.all(faults.splice(0).map((f) => f.kill().catch(() => undefined)));
    });

    async function moduleOn(url: string) {
      process.env.REDIS_URL = url;
      const moduleRef = await Test.createTestingModule({ imports: [RedisModule] }).compile();
      const redis = moduleRef.get<Redis>(REDIS);
      redis.on('error', () => undefined);
      return { moduleRef, redis };
    }

    async function waitFor(fn: () => boolean, timeoutMs: number): Promise<void> {
      const deadline = Date.now() + timeoutMs;
      while (!fn()) {
        if (Date.now() > deadline) throw new Error(`condition not met within ${timeoutMs}ms`);
        await new Promise((r) => setTimeout(r, 20));
      }
    }

    /** After shutdown the client must not keep trying to reconnect in the background. */
    async function expectNoReconnect(redis: Redis): Promise<void> {
      let attempts = 0;
      redis.on('connecting', () => (attempts += 1));
      await new Promise((r) => setTimeout(r, 600));
      expect(attempts).toBe(0);
    }

    async function closeWithin(moduleRef: { close(): Promise<void> }, ms: number): Promise<number> {
      const started = Date.now();
      await moduleRef.close();
      const elapsed = Date.now() - started;
      expect(elapsed).toBeLessThan(ms);
      return elapsed;
    }

    it('Redis unreachable from the start (closed port)', async () => {
      const { moduleRef, redis } = await moduleOn(urlOn(await closedPort()));
      await new Promise((r) => setTimeout(r, 300)); // a few reconnect attempts

      await closeWithin(moduleRef, 3000);
      await waitFor(() => redis.status === 'end', 1000);
      await expectNoReconnect(redis);
    }, 10000);

    it('Redis lost after boot (relay killed while connected)', async () => {
      const relay = await tcpRelay(realUrl.hostname, Number(realUrl.port || 6379));
      faults.push(relay);
      const { moduleRef, redis } = await moduleOn(urlOn(relay.port));
      expect(await redis.ping()).toBe('PONG');
      await relay.kill();
      await new Promise((r) => setTimeout(r, 300)); // now reconnecting

      await closeWithin(moduleRef, 3000);
      await waitFor(() => redis.status === 'end', 1000);
      await expectNoReconnect(redis);
    }, 10000);

    it('Redis hanging from the start (accepts TCP, never replies)', async () => {
      const server = await hangingServer();
      faults.push(server);
      const { moduleRef, redis } = await moduleOn(urlOn(server.port));
      await new Promise((r) => setTimeout(r, 300));

      await closeWithin(moduleRef, 3000);
      // The silent server never closes its side; ioredis destroys the socket after its
      // disconnectTimeout (2000 ms by default).
      await waitFor(() => redis.status === 'end', 3000);
    }, 10000);

    it('Redis hangs after boot (relay frozen while connected)', async () => {
      const relay = await tcpRelay(realUrl.hostname, Number(realUrl.port || 6379));
      faults.push(relay);
      const { moduleRef, redis } = await moduleOn(urlOn(relay.port));
      expect(await redis.ping()).toBe('PONG');
      relay.freeze();

      await closeWithin(moduleRef, 3000);
      // The dropped socket closes asynchronously right after.
      await waitFor(() => redis.status === 'end', 1000);
    }, 10000);
  });
});
>>>>>>> REPLACE
```

**Tạo file** `notification-service/src/redis/redis.module.spec.ts`:

```typescript file=notification-service/src/redis/redis.module.spec.ts
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { CONFIG, NotificationConfig } from '../config';
import { ConfigModule } from '../config.module';
import { REDIS, RedisModule } from './redis.module';
import { closedPort, hangingServer, TcpFault, tcpRelay } from '../../test/tcp-faults';

function redisModule(redisUrl: string) {
  return Test.createTestingModule({ imports: [ConfigModule, RedisModule] })
    .overrideProvider(CONFIG)
    .useValue({ redisUrl } as NotificationConfig)
    .compile();
}

describe('RedisModule', () => {
  it('closes the connection on application shutdown', async () => {
    const moduleRef = await redisModule(process.env.REDIS_URL!);
    const redis = moduleRef.get<Redis>(REDIS);
    expect(await redis.ping()).toBe('PONG');

    await moduleRef.close();

    expect(redis.status).toBe('end');
  });

  describe('shutdown is bounded when Redis is not healthy', () => {
    const realUrl = new URL(process.env.REDIS_URL ?? 'redis://localhost:6379');
    const urlOn = (port: number) => `redis://127.0.0.1:${port}${realUrl.pathname}`;
    const faults: TcpFault[] = [];

    afterEach(async () => {
      await Promise.all(faults.splice(0).map((f) => f.kill().catch(() => undefined)));
    });

    async function moduleOn(url: string) {
      const moduleRef = await redisModule(url);
      const redis = moduleRef.get<Redis>(REDIS);
      redis.on('error', () => undefined);
      return { moduleRef, redis };
    }

    async function waitFor(fn: () => boolean, timeoutMs: number): Promise<void> {
      const deadline = Date.now() + timeoutMs;
      while (!fn()) {
        if (Date.now() > deadline) throw new Error(`condition not met within ${timeoutMs}ms`);
        await new Promise((r) => setTimeout(r, 20));
      }
    }

    /** After shutdown the client must not keep trying to reconnect in the background. */
    async function expectNoReconnect(redis: Redis): Promise<void> {
      let attempts = 0;
      redis.on('connecting', () => (attempts += 1));
      await new Promise((r) => setTimeout(r, 600));
      expect(attempts).toBe(0);
    }

    async function closeWithin(moduleRef: { close(): Promise<void> }, ms: number): Promise<number> {
      const started = Date.now();
      await moduleRef.close();
      const elapsed = Date.now() - started;
      expect(elapsed).toBeLessThan(ms);
      return elapsed;
    }

    it('Redis unreachable from the start (closed port)', async () => {
      const { moduleRef, redis } = await moduleOn(urlOn(await closedPort()));
      await new Promise((r) => setTimeout(r, 300)); // a few reconnect attempts

      await closeWithin(moduleRef, 3000);
      await waitFor(() => redis.status === 'end', 1000);
      await expectNoReconnect(redis);
    }, 10000);

    it('Redis lost after boot (relay killed while connected)', async () => {
      const relay = await tcpRelay(realUrl.hostname, Number(realUrl.port || 6379));
      faults.push(relay);
      const { moduleRef, redis } = await moduleOn(urlOn(relay.port));
      expect(await redis.ping()).toBe('PONG');
      await relay.kill();
      await new Promise((r) => setTimeout(r, 300)); // now reconnecting

      await closeWithin(moduleRef, 3000);
      await waitFor(() => redis.status === 'end', 1000);
      await expectNoReconnect(redis);
    }, 10000);

    it('Redis hanging from the start (accepts TCP, never replies)', async () => {
      const server = await hangingServer();
      faults.push(server);
      const { moduleRef, redis } = await moduleOn(urlOn(server.port));
      await new Promise((r) => setTimeout(r, 300));

      await closeWithin(moduleRef, 3000);
      // The silent server never closes its side; ioredis destroys the socket after its
      // disconnectTimeout (2000 ms by default).
      await waitFor(() => redis.status === 'end', 3000);
    }, 10000);

    it('Redis hangs after boot (relay frozen while connected)', async () => {
      const relay = await tcpRelay(realUrl.hostname, Number(realUrl.port || 6379));
      faults.push(relay);
      const { moduleRef, redis } = await moduleOn(urlOn(relay.port));
      expect(await redis.ping()).toBe('PONG');
      relay.freeze();

      await closeWithin(moduleRef, 3000);
      // The dropped socket closes asynchronously right after.
      await waitFor(() => redis.status === 'end', 1000);
    }, 10000);
  });
});
```

```bash run expect=fail match="Exceeded timeout of 10000 ms" timeout=300
npx jest src/redis --forceExit
```

```bash run cwd=notification-service expect=fail match="Exceeded timeout of 10000 ms" timeout=300
npx jest src/redis --forceExit
```

**Vì sao đỏ.** Với code cũ, `moduleRef.close()` **không bao giờ trả về** ở ca Redis chết/treo, nên test chạm giới hạn 10 giây của chính nó: `Exceeded timeout of 10000 ms for a test`. (`--forceExit` vì client treo còn giữ tiến trình sống; ở mã đúng không cần cờ này.)

### Bước 2 — Viết `closeRedis` (GREEN)

**Tạo file** `src/redis/close-redis.ts`:

```typescript file=src/redis/close-redis.ts
import Redis from 'ioredis';

/** How long a healthy-looking Redis gets to answer QUIT before the socket is dropped. */
export const REDIS_QUIT_TIMEOUT_MS = 2000;

/**
 * Closes an ioredis client without ever hanging shutdown.
 *
 * - Not `ready` (connecting/reconnecting to an unreachable or silent Redis): a QUIT would wait in
 *   the offline queue for a connection that may never come, so drop the connection at once.
 *   While `reconnecting` there is no socket, only a retry timer: `disconnect()` alone cancels the
 *   timer but leaves the client `reconnecting` forever (never 'end'). Starting the attempt and
 *   cancelling it before it opens a socket makes ioredis reject the queued commands and end the
 *   client.
 * - `ready`: QUIT and wait for the socket to actually close ('end'; quit() resolves on +OK, before
 *   that), but only up to `timeoutMs`: a Redis that accepts TCP but never answers would keep QUIT
 *   pending forever. On timeout, drop the connection.
 */
export async function closeRedis(client: Redis, timeoutMs = REDIS_QUIT_TIMEOUT_MS): Promise<void> {
  if (client.status === 'end') return;
  if (client.status !== 'ready') {
    if (client.status === 'reconnecting') client.connect().catch(() => undefined);
    client.disconnect();
    return;
  }
  const ended = new Promise<void>((resolve) => client.once('end', () => resolve()));
  const graceful = Promise.all([client.quit().catch(() => undefined), ended]).then(() => true);
  let timer: NodeJS.Timeout | undefined;
  const timedOut = new Promise<false>((resolve) => {
    timer = setTimeout(() => resolve(false), timeoutMs);
  });
  const closed = await Promise.race([graceful, timedOut]);
  clearTimeout(timer);
  if (!closed) client.disconnect();
}
```

**Tạo file** `notification-service/src/redis/close-redis.ts`:

```typescript file=notification-service/src/redis/close-redis.ts
import Redis from 'ioredis';

/** How long a healthy-looking Redis gets to answer QUIT before the socket is dropped. */
export const REDIS_QUIT_TIMEOUT_MS = 2000;

/**
 * Closes an ioredis client without ever hanging shutdown.
 *
 * - Not `ready` (connecting/reconnecting to an unreachable or silent Redis): a QUIT would wait in
 *   the offline queue for a connection that may never come, so drop the connection at once.
 *   While `reconnecting` there is no socket, only a retry timer: `disconnect()` alone cancels the
 *   timer but leaves the client `reconnecting` forever (never 'end'). Starting the attempt and
 *   cancelling it before it opens a socket makes ioredis reject the queued commands and end the
 *   client.
 * - `ready`: QUIT and wait for the socket to actually close ('end'; quit() resolves on +OK, before
 *   that), but only up to `timeoutMs`: a Redis that accepts TCP but never answers would keep QUIT
 *   pending forever. On timeout, drop the connection.
 */
export async function closeRedis(client: Redis, timeoutMs = REDIS_QUIT_TIMEOUT_MS): Promise<void> {
  if (client.status === 'end') return;
  if (client.status !== 'ready') {
    if (client.status === 'reconnecting') client.connect().catch(() => undefined);
    client.disconnect();
    return;
  }
  const ended = new Promise<void>((resolve) => client.once('end', () => resolve()));
  const graceful = Promise.all([client.quit().catch(() => undefined), ended]).then(() => true);
  let timer: NodeJS.Timeout | undefined;
  const timedOut = new Promise<false>((resolve) => {
    timer = setTimeout(() => resolve(false), timeoutMs);
  });
  const closed = await Promise.race([graceful, timedOut]);
  clearTimeout(timer);
  if (!closed) client.disconnect();
}
```

| Nhánh | (1) Nghĩa là gì → (2) Vì sao → (3) Vì sao không cách khác → (4) Hoạt động thế nào |
|---|---|
| `status === 'end'` → return | Đã đóng rồi thì không làm gì (idempotent): Nest có thể gọi hook hai lần |
| Không `ready` → `disconnect()` ngay, **không chờ** | Chưa có kết nối thì `QUIT` vô nghĩa; chờ là treo (offline queue). `disconnect()` là đường duy nhất ioredis cho phép cắt tức thì |
| `reconnecting` → `connect()` rồi `disconnect()` | Lúc `reconnecting` **không có socket**, chỉ có timer chờ thử lại. `disconnect()` một mình huỷ timer nhưng để client **mắc kẹt** ở `reconnecting` (không bao giờ phát `'end'`). Bắt đầu một lần thử rồi huỷ trước khi nó mở socket thì ioredis từ chối các lệnh đang xếp hàng và kết thúc client |
| `ready` → `quit()` **và** chờ `'end'` | `quit()` resolve khi nhận `+OK`, **trước** khi socket thật sự đóng; chờ `'end'` mới chắc chắn |
| Đua với `timeoutMs` (2000) rồi `disconnect()` | Redis *treo* không bao giờ trả `+OK`; hết giờ thì cắt socket. Redis khoẻ không bị ảnh hưởng — vẫn nhận QUIT sạch |
| `clearTimeout(timer)` sau `race` | Không rò timer |

Cả hai `RedisModule` giờ chỉ gọi `closeRedis`:

**Sửa file** `src/redis/redis.module.ts`:

```edit file=src/redis/redis.module.ts
<<<<<<< SEARCH
import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { REDIS } from './redis.constants';

@Global()
=======
import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { closeRedis } from './close-redis';
import { REDIS } from './redis.constants';

@Global()
>>>>>>> REPLACE
<<<<<<< SEARCH
  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  async onApplicationShutdown(): Promise<void> {
    if (this.redis.status === 'end') return;
    const ended = new Promise<void>((resolve) => this.redis.once('end', () => resolve()));
    await this.redis.quit();
    // quit() resolves on the +OK reply, before the socket is actually closed.
    await ended;
  }
}
=======
  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  async onApplicationShutdown(): Promise<void> {
    await closeRedis(this.redis);
  }
}
>>>>>>> REPLACE
```

**Sửa file** `notification-service/src/redis/redis.module.ts`:

```edit file=notification-service/src/redis/redis.module.ts
<<<<<<< SEARCH
import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { CONFIG, NotificationConfig } from '../config';

export const REDIS = Symbol('REDIS');
=======
import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { closeRedis } from './close-redis';
import { CONFIG, NotificationConfig } from '../config';

export const REDIS = Symbol('REDIS');
>>>>>>> REPLACE
<<<<<<< SEARCH
  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  async onApplicationShutdown(): Promise<void> {
    if (this.redis.status === 'end') return;
    const ended = new Promise<void>((resolve) => this.redis.once('end', () => resolve()));
    await this.redis.quit();
    // quit() resolves on +OK, before the socket is actually closed.
    await ended;
  }
}
=======
  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  async onApplicationShutdown(): Promise<void> {
    await closeRedis(this.redis);
  }
}
>>>>>>> REPLACE
```

```bash run timeout=600 match="Tests:.*passed"
npx jest src/redis && npx tsc --noEmit
```

```bash run cwd=notification-service timeout=600 match="Tests:.*passed"
npx jest src/redis && npx tsc --noEmit
```

Chạy nốt cả hai bộ test để chắc chắn việc đổi cách đóng không phá hành vi shutdown cũ (đặc biệt notification-service: chờ handler dở rồi mới đóng):

```bash run timeout=900
npx jest
```

```bash run cwd=notification-service timeout=900
npx jest
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix: bound Redis shutdown so an unreachable Redis cannot hang graceful shutdown (chat-service, notification-service)"
```

### ⚠ Lỗi hay gặp: `app.close()` treo khi Redis chết hoặc treo

- **Triệu chứng.** SIGTERM không bao giờ kết thúc; `docker stop` đợi hết 10 s rồi SIGKILL. Trong test: `Exceeded timeout of 10000 ms for a test` ở các ca "Redis unreachable/hanging". Không có log lỗi nào — process chỉ đứng yên.
- **Nguyên nhân gốc.** Hai cơ chế khác nhau cho cùng triệu chứng: (a) **Redis chết** — client ở `reconnecting`, `QUIT` bị xếp vào *offline queue* chờ một kết nối chưa bao giờ có; (b) **Redis treo** — TCP mở nhưng không bao giờ có `+OK` cho `QUIT`. Cả hai đều `await` một sự kiện mà **không có giới hạn thời gian**. Ở tầng thiết kế: bất kỳ bước dọn dẹp nào chờ một đối tác từ xa đều phải có timeout, vì lúc shutdown thường là lúc đối tác đã hỏng.
- **Các phương án.**
  - **A. Giữ `quit()` + chờ `'end'` (cách cũ).** Đơn giản, đóng sạch khi khoẻ. Treo vĩnh viễn khi Redis xấu — chính là lỗi.
  - **B. Luôn `disconnect()` ngay.** Không bao giờ treo. Nhưng bỏ `QUIT` ngay cả khi Redis khoẻ: server thấy kết nối bị cắt đột ngột thay vì đóng lịch sự (vô hại cho Redis, nhưng mất tính "graceful" và có thể làm rơi lệnh ghi đang bay).
  - **C. `closeRedis`: theo trạng thái — không `ready` thì cắt ngay; `ready` thì `QUIT` + chờ `'end'` đua với 2000 ms rồi cắt.** Khoẻ thì sạch, xấu thì bị chặn trên.
  - **D. Đặt `commandTimeout` cho cả client.** Mọi lệnh bình thường cũng chịu timeout ⇒ đổi hành vi toàn hệ thống chỉ để sửa một hook shutdown.
- **Chọn gì & vì sao.** **C.** Giữ nguyên hành vi khi mọi thứ bình thường, và chặn trên 2000 ms khi xấu. Hai nhánh nhỏ (`reconnecting` cần `connect()` trước khi `disconnect()`) là bằng chứng rút ra từ ioredis thật, không phải suy đoán — xem comment trong `close-redis.ts`.
- **Cách sửa.** Hai file `close-redis.ts` + hai `RedisModule` ở Bước 2.
- **Cách kiểm chứng.** Bốn ca "shutdown is bounded when Redis is not healthy" ở cả hai service — dùng **lỗi mạng thật** (cổng đóng, server không trả lời, relay bị giết/đóng băng), đỏ trước, xanh sau; ca `closes the connection on application shutdown` bảo đảm Redis khoẻ vẫn đóng sạch (`status === 'end'`).

---

## Task 7: Gateway — đóng cả bốn kết nối Redis có giới hạn

**Mục tiêu.** Gateway cũng hết treo khi Redis chết/treo. Khó hơn chat-service vì gateway giữ **bốn** kết nối Redis, mỗi cái đóng ở một chỗ khác nhau. **Vì sao ở lúc này:** Task 6 đã có `closeRedis`; Task này áp nó cho mọi kết nối của gateway.

**File:** Tạo `gateway/test/tcp-faults.ts`, `gateway/src/redis/close-redis.ts`, `gateway/src/redis/redis-shutdown.spec.ts`; Sửa `gateway/src/redis/redis.module.ts`, `gateway/src/redis/redis.module.spec.ts`, `gateway/src/redis/redis-io.adapter.ts`, `gateway/src/realtime/message-subscriber.service.ts`.

**Hợp đồng:** sau task này **không còn chỗ nào** trong gateway gọi `quit()` rồi chờ vô hạn; mọi kết nối Redis đi qua `closeRedis`.

### Bước 0 — Gateway có bốn kết nối Redis, không phải một

| Kết nối | Ai đóng | Cách cũ | Sửa |
|---|---|---|---|
| Client chung `REDIS` | `RedisModule.onApplicationShutdown` | `quit()` + chờ `'end'` | `closeRedis` |
| Bản `duplicate()` của `MessageSubscriberService` (đã `SUBSCRIBE chat:message:new`) | `onModuleDestroy` | `unsubscribe()` rồi `quit()` | `closeRedis(this.sub)`, **bỏ** `UNSUBSCRIBE` |
| `pub` của Socket.IO Redis adapter | `RedisIoAdapter.dispose()` (Nest gọi sau khi đóng server) | `quit()` | `closeRedis` |
| `sub` của Socket.IO Redis adapter | như trên | `quit()` | `closeRedis` |

Vì sao **bỏ `UNSUBSCRIBE`** ở subscriber: trên một Redis *treo*, `UNSUBSCRIBE` cũng chờ trả lời mãi mãi — nó là một lệnh như mọi lệnh khác. Đóng kết nối đã đủ để subscription biến mất ở phía Redis, nên lệnh ấy vừa thừa vừa nguy hiểm.

### Bước 1 — Viết test trước (RED)

**1a. Helper** `gateway/test/tcp-faults.ts` — bản sao của helper ở Task 6 (nếp "copy theo từng package"):

**Tạo file** `gateway/test/tcp-faults.ts`:

```typescript file=gateway/test/tcp-faults.ts
import { AddressInfo, createConnection, createServer, Server, Socket } from 'net';

/** A port on which nothing listens. */
export async function closedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

export interface TcpFault {
  port: number;
  /** Destroys every connection and stops listening (the dependency "dies"). */
  kill(): Promise<void>;
}

async function listen(server: Server, sockets: Set<Socket>): Promise<TcpFault> {
  server.on('connection', (socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => undefined);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    port: (server.address() as AddressInfo).port,
    kill: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

/** A TCP server that accepts connections and never replies. */
export function hangingServer(): Promise<TcpFault> {
  return listen(createServer(), new Set());
}

export interface TcpRelay extends TcpFault {
  /** From now on bytes are swallowed in both directions; the connections stay open (a hung dependency). */
  freeze(): void;
}

/** A TCP relay in front of a real dependency, so a test can kill or freeze it without touching the dependency. */
export async function tcpRelay(targetHost: string, targetPort: number): Promise<TcpRelay> {
  const sockets = new Set<Socket>();
  let frozen = false;
  const server = createServer((client) => {
    const upstream = createConnection(targetPort, targetHost);
    sockets.add(upstream);
    upstream.on('close', () => sockets.delete(upstream));
    upstream.on('error', () => client.destroy());
    client.on('error', () => upstream.destroy());
    client.on('data', (chunk) => frozen || upstream.write(chunk));
    upstream.on('data', (chunk) => frozen || client.write(chunk));
    client.on('close', () => upstream.destroy());
    upstream.on('close', () => client.destroy());
  });
  const fault = await listen(server, sockets);
  return {
    ...fault,
    freeze: () => {
      frozen = true;
    },
  };
}
```

**1b. `redis.module.spec.ts`** — cùng bốn ca bounded-shutdown như chat-service, cho client chung của gateway:

**Sửa file** `gateway/src/redis/redis.module.spec.ts`:

```edit file=gateway/src/redis/redis.module.spec.ts
<<<<<<< SEARCH
import Redis from 'ioredis';
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';

describe('RedisModule', () => {
  it('provides a connected ioredis client and cleans it up on shutdown', async () => {
=======
import Redis from 'ioredis';
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';
import { closedPort, hangingServer, TcpFault, tcpRelay } from '../../test/tcp-faults';

describe('RedisModule', () => {
  it('provides a connected ioredis client and cleans it up on shutdown', async () => {
>>>>>>> REPLACE
<<<<<<< SEARCH
    await app.close();
    expect(redis.status).toBe('end');
  });
});
=======
    await app.close();
    expect(redis.status).toBe('end');
  });

  describe('shutdown is bounded when Redis is not healthy', () => {
    const realUrl = new URL(process.env.REDIS_URL ?? 'redis://localhost:6379');
    const urlOn = (port: number) => `redis://127.0.0.1:${port}${realUrl.pathname}`;
    const faults: TcpFault[] = [];
    let savedUrl: string | undefined;

    beforeEach(() => {
      savedUrl = process.env.REDIS_URL;
    });

    afterEach(async () => {
      process.env.REDIS_URL = savedUrl;
      await Promise.all(faults.splice(0).map((f) => f.kill().catch(() => undefined)));
    });

    async function moduleOn(url: string) {
      process.env.REDIS_URL = url;
      const moduleRef = await Test.createTestingModule({ imports: [RedisModule] }).compile();
      const redis = moduleRef.get<Redis>(REDIS);
      redis.on('error', () => undefined);
      return { moduleRef, redis };
    }

    async function waitFor(fn: () => boolean, timeoutMs: number): Promise<void> {
      const deadline = Date.now() + timeoutMs;
      while (!fn()) {
        if (Date.now() > deadline) throw new Error(`condition not met within ${timeoutMs}ms`);
        await new Promise((r) => setTimeout(r, 20));
      }
    }

    /** After shutdown the client must not keep trying to reconnect in the background. */
    async function expectNoReconnect(redis: Redis): Promise<void> {
      let attempts = 0;
      redis.on('connecting', () => (attempts += 1));
      await new Promise((r) => setTimeout(r, 600));
      expect(attempts).toBe(0);
    }

    async function closeWithin(moduleRef: { close(): Promise<void> }, ms: number): Promise<number> {
      const started = Date.now();
      await moduleRef.close();
      const elapsed = Date.now() - started;
      expect(elapsed).toBeLessThan(ms);
      return elapsed;
    }

    it('Redis unreachable from the start (closed port)', async () => {
      const { moduleRef, redis } = await moduleOn(urlOn(await closedPort()));
      await new Promise((r) => setTimeout(r, 300)); // a few reconnect attempts

      await closeWithin(moduleRef, 3000);
      await waitFor(() => redis.status === 'end', 1000);
      await expectNoReconnect(redis);
    }, 10000);

    it('Redis lost after boot (relay killed while connected)', async () => {
      const relay = await tcpRelay(realUrl.hostname, Number(realUrl.port || 6379));
      faults.push(relay);
      const { moduleRef, redis } = await moduleOn(urlOn(relay.port));
      expect(await redis.ping()).toBe('PONG');
      await relay.kill();
      await new Promise((r) => setTimeout(r, 300)); // now reconnecting

      await closeWithin(moduleRef, 3000);
      await waitFor(() => redis.status === 'end', 1000);
      await expectNoReconnect(redis);
    }, 10000);

    it('Redis hanging from the start (accepts TCP, never replies)', async () => {
      const server = await hangingServer();
      faults.push(server);
      const { moduleRef, redis } = await moduleOn(urlOn(server.port));
      await new Promise((r) => setTimeout(r, 300));

      await closeWithin(moduleRef, 3000);
      // The silent server never closes its side; ioredis destroys the socket after its
      // disconnectTimeout (2000 ms by default).
      await waitFor(() => redis.status === 'end', 3000);
    }, 10000);

    it('Redis hangs after boot (relay frozen while connected)', async () => {
      const relay = await tcpRelay(realUrl.hostname, Number(realUrl.port || 6379));
      faults.push(relay);
      const { moduleRef, redis } = await moduleOn(urlOn(relay.port));
      expect(await redis.ping()).toBe('PONG');
      relay.freeze();

      await closeWithin(moduleRef, 3000);
      // The dropped socket closes asynchronously right after.
      await waitFor(() => redis.status === 'end', 1000);
    }, 10000);
  });
});
>>>>>>> REPLACE
```

**1c. `redis-shutdown.spec.ts`** — spec quan trọng nhất của gateway: dựng **cả gateway** giống `main.ts` (Socket.IO Redis adapter với `pub/sub` riêng, subscriber, client chung) **sau một relay TCP**, để Redis hỏng *sau khi* boot. Khẳng định: Redis khoẻ → đóng < 1 s; relay bị giết → < 3 s; relay bị đóng băng → < 7 s (mỗi bước đóng bị chặn ở 2000 ms, có ba bước tuần tự ⇒ trần 6 s + dư).

**Tạo file** `gateway/src/redis/redis-shutdown.spec.ts`:

```typescript file=gateway/src/redis/redis-shutdown.spec.ts
import { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { AppModule } from '../app.module';
import { REDIS } from './redis.constants';
import { RedisIoAdapter } from './redis-io.adapter';
import { TcpRelay, tcpRelay } from '../../test/tcp-faults';

/**
 * The whole gateway, wired like main.ts (Socket.IO Redis adapter with its own pub/sub connections,
 * the message subscriber's duplicate, the shared client), behind a relay so Redis can fail after boot.
 * Each of the three closing steps (subscriber onModuleDestroy, adapter dispose, RedisModule
 * shutdown) is bounded by REDIS_QUIT_TIMEOUT_MS (2000 ms), so the whole close stays under 7000 ms.
 */
describe('gateway shutdown with every Redis connection (shared, subscriber, adapter pub/sub)', () => {
  const realUrl = new URL(process.env.REDIS_URL ?? 'redis://localhost:6379');
  let savedUrl: string | undefined;
  let relay: TcpRelay;
  let app: INestApplication | undefined;

  beforeEach(async () => {
    savedUrl = process.env.REDIS_URL;
    relay = await tcpRelay(realUrl.hostname, Number(realUrl.port || 6379));
    process.env.REDIS_URL = `redis://127.0.0.1:${relay.port}${realUrl.pathname}`;
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] }).compile();
    app = moduleRef.createNestApplication({ logger: false });
    const redis = app.get<Redis>(REDIS);
    redis.on('error', () => undefined);
    app.useWebSocketAdapter(new RedisIoAdapter(app, redis));
    await app.listen(0);
    expect(await redis.ping()).toBe('PONG');
  });

  afterEach(async () => {
    process.env.REDIS_URL = savedUrl;
    await relay.kill().catch(() => undefined);
  });

  async function closeWithin(ms: number): Promise<void> {
    const started = Date.now();
    await app!.close();
    expect(Date.now() - started).toBeLessThan(ms);
  }

  it('closes cleanly while Redis is healthy', async () => {
    await closeWithin(1000);
  });

  it('closes within the bound after Redis is lost (relay killed while connected)', async () => {
    await relay.kill();
    await new Promise((r) => setTimeout(r, 300)); // every client is now reconnecting

    await closeWithin(3000);
  }, 20000);

  it('closes within the bound after Redis hangs (relay frozen while connected)', async () => {
    relay.freeze();

    await closeWithin(7000);
  }, 20000);
});
```

```bash run cwd=gateway expect=fail match="Exceeded timeout" timeout=300
npx jest src/redis --forceExit
```

**Vì sao đỏ.** Giống Task 6: ở các ca Redis chết/treo, `app.close()` không bao giờ trả về nên test chạm giới hạn 20 giây/10 giây của nó (`Exceeded timeout of … ms for a test`).

### Bước 2 — Sửa (GREEN)

**2a. `closeRedis` cho gateway** (bản sao nguyên văn):

**Tạo file** `gateway/src/redis/close-redis.ts`:

```typescript file=gateway/src/redis/close-redis.ts
import Redis from 'ioredis';

/** How long a healthy-looking Redis gets to answer QUIT before the socket is dropped. */
export const REDIS_QUIT_TIMEOUT_MS = 2000;

/**
 * Closes an ioredis client without ever hanging shutdown.
 *
 * - Not `ready` (connecting/reconnecting to an unreachable or silent Redis): a QUIT would wait in
 *   the offline queue for a connection that may never come, so drop the connection at once.
 *   While `reconnecting` there is no socket, only a retry timer: `disconnect()` alone cancels the
 *   timer but leaves the client `reconnecting` forever (never 'end'). Starting the attempt and
 *   cancelling it before it opens a socket makes ioredis reject the queued commands and end the
 *   client.
 * - `ready`: QUIT and wait for the socket to actually close ('end'; quit() resolves on +OK, before
 *   that), but only up to `timeoutMs`: a Redis that accepts TCP but never answers would keep QUIT
 *   pending forever. On timeout, drop the connection.
 */
export async function closeRedis(client: Redis, timeoutMs = REDIS_QUIT_TIMEOUT_MS): Promise<void> {
  if (client.status === 'end') return;
  if (client.status !== 'ready') {
    if (client.status === 'reconnecting') client.connect().catch(() => undefined);
    client.disconnect();
    return;
  }
  const ended = new Promise<void>((resolve) => client.once('end', () => resolve()));
  const graceful = Promise.all([client.quit().catch(() => undefined), ended]).then(() => true);
  let timer: NodeJS.Timeout | undefined;
  const timedOut = new Promise<false>((resolve) => {
    timer = setTimeout(() => resolve(false), timeoutMs);
  });
  const closed = await Promise.race([graceful, timedOut]);
  clearTimeout(timer);
  if (!closed) client.disconnect();
}
```

**2b. Client chung.**

**Sửa file** `gateway/src/redis/redis.module.ts`:

```edit file=gateway/src/redis/redis.module.ts
<<<<<<< SEARCH
import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { REDIS } from './redis.constants';

@Global()
=======
import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { closeRedis } from './close-redis';
import { REDIS } from './redis.constants';

@Global()
>>>>>>> REPLACE
<<<<<<< SEARCH
  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  async onApplicationShutdown(): Promise<void> {
    if (this.redis.status === 'end') return;
    const ended = new Promise<void>((resolve) => this.redis.once('end', () => resolve()));
    await this.redis.quit();
    await ended;
  }
}
=======
  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  async onApplicationShutdown(): Promise<void> {
    await closeRedis(this.redis);
  }
}
>>>>>>> REPLACE
```

**2c. Subscriber** — chỉ `closeRedis`, không `unsubscribe`:

**Sửa file** `gateway/src/realtime/message-subscriber.service.ts`:

```edit file=gateway/src/realtime/message-subscriber.service.ts
<<<<<<< SEARCH
import { Inject, Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';
import { EventsGateway } from './events.gateway';

const CHANNEL = 'chat:message:new';
=======
import { Inject, Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';
import { closeRedis } from '../redis/close-redis';
import { EventsGateway } from './events.gateway';

const CHANNEL = 'chat:message:new';
>>>>>>> REPLACE
<<<<<<< SEARCH
  }

  async onModuleDestroy(): Promise<void> {
    await this.sub.unsubscribe(CHANNEL).catch(() => undefined);
    await this.sub.quit().catch(() => undefined);
  }
}
=======
  }

  async onModuleDestroy(): Promise<void> {
    // Closing the connection ends the subscription; no UNSUBSCRIBE first, which would wait
    // forever on a Redis that hangs.
    await closeRedis(this.sub);
  }
}
>>>>>>> REPLACE
```

**2d. Adapter Socket.IO — và một chi tiết tinh vi.**

**Sửa file** `gateway/src/redis/redis-io.adapter.ts`:

```edit file=gateway/src/redis/redis-io.adapter.ts
<<<<<<< SEARCH
import { createAdapter } from '@socket.io/redis-adapter';
import Redis from 'ioredis';
import { Server, ServerOptions } from 'socket.io';

/**
 * Socket.IO adapter backed by Redis pub/sub so that `server.to(room).emit()`
=======
import { createAdapter } from '@socket.io/redis-adapter';
import Redis from 'ioredis';
import { Server, ServerOptions } from 'socket.io';
import { closeRedis } from './close-redis';

/**
 * Socket.IO adapter backed by Redis pub/sub so that `server.to(room).emit()`
>>>>>>> REPLACE
<<<<<<< SEARCH
    const server = super.createIOServer(port, options) as Server;
    const pub = this.redis.duplicate();
    const sub = this.redis.duplicate();
    this.clients.push(pub, sub);
    server.adapter(createAdapter(pub, sub));
    return server;
=======
    const server = super.createIOServer(port, options) as Server;
    const pub = this.redis.duplicate();
    const sub = this.redis.duplicate();
    markCommandsHandled(pub);
    markCommandsHandled(sub);
    this.clients.push(pub, sub);
    server.adapter(createAdapter(pub, sub));
    return server;
>>>>>>> REPLACE
<<<<<<< SEARCH

  /** Called by Nest's SocketModule.close() after the servers are closed. */
  async dispose(): Promise<void> {
    await Promise.all(this.clients.splice(0).map((c) => c.quit().catch(() => undefined)));
  }
}
=======

  /** Called by Nest's SocketModule.close() after the servers are closed. */
  async dispose(): Promise<void> {
    await Promise.all(this.clients.splice(0).map((c) => closeRedis(c)));
  }
}

/**
 * @socket.io/redis-adapter never handles the result of its commands (SUBSCRIBE at start,
 * PUBLISH, (P)UNSUBSCRIBE in close()). When the connection is dropped (a hung Redis at shutdown,
 * or an outage) ioredis rejects the pending ones: mark every command's promise handled so that
 * cannot end in an unhandled rejection. Callers still receive the same promise.
 */
function markCommandsHandled(client: Redis): void {
  const send = client.sendCommand.bind(client);
  client.sendCommand = ((...args: Parameters<Redis['sendCommand']>) => {
    const result = send(...args) as Promise<unknown>;
    result.catch(() => undefined);
    return result;
  }) as Redis['sendCommand'];
}
>>>>>>> REPLACE
```

`@socket.io/redis-adapter` **không bao giờ xử lý kết quả** các lệnh nó gửi (`SUBSCRIBE` lúc khởi tạo, `PUBLISH`, `(P)UNSUBSCRIBE` trong `close()`). Khi kết nối bị cắt (Redis treo lúc shutdown, hoặc một lần mất kết nối), ioredis **reject** các lệnh đang chờ ⇒ promise bị reject mà không ai `.catch` ⇒ **unhandled rejection** — Node (từ v15) coi đó là lỗi chết process. `markCommandsHandled()` bọc `sendCommand` để gắn `.catch(...)` vào promise của mọi lệnh; người gọi vẫn nhận **cùng một promise** (nên hành vi của adapter không đổi), chỉ là nó không còn "unhandled".

```bash run cwd=gateway timeout=600 match="Tests:.*passed"
npx jest src/redis && npx tsc --noEmit
```

Chạy toàn bộ test gateway để chắc chắn adapter/subscriber vẫn đúng (realtime, presence…):

```bash run cwd=gateway timeout=900
npx jest
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix(gateway): bound the shutdown of every Redis connection (shared, subscriber, adapter pub/sub)"
```

### ⚠ Lỗi hay gặp: đóng đúng client chung mà gateway **vẫn** treo, và unhandled rejection từ adapter

- **Triệu chứng.** (1) Sau khi sửa riêng `RedisModule`, `redis-shutdown.spec` vẫn đỏ: gateway vẫn treo vì còn ba kết nối nữa (`sub`, `pub`, subscriber) dùng cách đóng cũ. (2) Khi cắt kết nối của adapter, Node có thể báo `UnhandledPromiseRejection` từ lệnh adapter bị reject.
- **Nguyên nhân gốc.** (1) Shutdown của gateway là **chuỗi** các bước, mỗi bước chờ một kết nối Redis khác; một bước treo là cả chuỗi treo. (2) Thư viện adapter bắn lệnh theo kiểu "fire and forget" và không `.catch`; ioredis reject lệnh khi bạn cắt kết nối.
- **Các phương án cho (2).**
  - **A. Bọc `sendCommand` và gắn `.catch`** cho mọi lệnh của `pub`/`sub` (chọn). Không đổi code thư viện; promise trả về vẫn là bản gốc.
  - **B. Chờ mọi lệnh đang bay xong trước khi đóng.** Trên Redis treo thì chờ mãi — đúng thứ ta đang tránh.
  - **C. Bắt `unhandledRejection` toàn cục.** Che luôn các lỗi thật ở nơi khác; thuốc quá mạnh.
- **Chọn gì & vì sao.** `closeRedis` cho cả bốn kết nối (mỗi bước bị chặn ở 2000 ms) và phương án A cho adapter. Cái giá: đóng gateway trên Redis *treo* mất cỡ 6 s (ba bước tuần tự × 2000 ms) — có giới hạn nhưng không nhanh; orchestrator cần grace period lớn hơn (ghi ở "Giới hạn đã biết").
- **Cách sửa.** Các khối `edit` ở Bước 2.
- **Cách kiểm chứng.** `redis-shutdown.spec.ts` (đóng < 1 s khi khoẻ, < 3 s khi Redis mất, < 7 s khi Redis treo) và bốn ca bounded-shutdown trong `redis.module.spec.ts`.

---

## Task 8: Gateway — giới hạn thời gian dọn presence lúc shutdown

**Mục tiêu.** Dù có socket WebSocket đang kết nối và Redis **treo**, `app.close()` của gateway vẫn xong trong thời gian có giới hạn. **Vì sao ở lúc này:** Task 7 đóng đúng bốn kết nối Redis nhưng **chưa đủ**: một hook chạy *trước* khi các client Redis bị đóng vẫn có thể treo. Lỗi này **chỉ lộ ra khi có socket đang kết nối** nên tác giả tìm ra nó ở bước review, sau khi `closeRedis` đã "đúng".

**File:** Sửa `gateway/src/realtime/events.gateway.ts`, `gateway/src/redis/redis-shutdown.spec.ts`.

**Hợp đồng tạo ra:** `PRESENCE_CLEANUP_TIMEOUT_MS = 2000` (export từ `events.gateway.ts`); `EventsGateway.onModuleDestroy` không bao giờ chờ quá giới hạn này.

### Bước 0 — Lỗi thứ hai: dọn presence treo shutdown

`EventsGateway.onModuleDestroy` chạy `handleDisconnect` cho **mọi socket đang kết nối** (xoá presence trong Redis, phát `online:false`). Hook này chạy **trước** khi các client Redis bị đóng. Có socket đang kết nối + Redis treo ⇒ các lệnh presence không bao giờ settle ⇒ shutdown **vẫn treo**, dù `closeRedis` đã đúng:

```
SIGTERM
  └─ EventsGateway.onModuleDestroy        ← await Promise.all(handleDisconnect(socket))   ✘ chờ Redis treo, mãi mãi
  └─ … MessageSubscriberService.onModuleDestroy (closeRedis)
  └─ … RedisIoAdapter.dispose (closeRedis ×2)
  └─ … RedisModule.onApplicationShutdown (closeRedis)       ← không bao giờ tới được
```

### Bước 1 — Viết test trước (RED)

Ca mới trong `redis-shutdown.spec.ts` (Redis **thật** sau relay): cấp ticket, mở socket thật tới gateway, chờ `presence.isOnline(userId)` thành `true` (để chắc chắn socket đã đăng ký presence), **rồi** `relay.freeze()` (Redis treo) và khẳng định đóng trong < 7000 ms.

**Sửa file** `gateway/src/redis/redis-shutdown.spec.ts`:

```edit file=gateway/src/redis/redis-shutdown.spec.ts
<<<<<<< SEARCH
import { REDIS } from './redis.constants';
import { RedisIoAdapter } from './redis-io.adapter';
import { TcpRelay, tcpRelay } from '../../test/tcp-faults';

/**
 * The whole gateway, wired like main.ts (Socket.IO Redis adapter with its own pub/sub connections,
=======
import { REDIS } from './redis.constants';
import { RedisIoAdapter } from './redis-io.adapter';
import { TcpRelay, tcpRelay } from '../../test/tcp-faults';
import { AddressInfo } from 'net';
import { randomUUID } from 'crypto';
import { io, Socket as ClientSocket } from 'socket.io-client';
import { WsTicketService } from '../realtime/ws-ticket.service';
import { PresenceService } from '../realtime/presence.service';

/**
 * The whole gateway, wired like main.ts (Socket.IO Redis adapter with its own pub/sub connections,
>>>>>>> REPLACE
<<<<<<< SEARCH

    await closeWithin(7000);
  }, 20000);
});
=======

    await closeWithin(7000);
  }, 20000);

  it('closes within the bound after Redis hangs while a socket is connected (presence cleanup)', async () => {
    const userId = randomUUID();
    const ticket = await app!.get(WsTicketService).issue(userId);
    const port = (app!.getHttpServer().address() as AddressInfo).port;
    const socket: ClientSocket = await new Promise((resolve, reject) => {
      const s = io(`http://127.0.0.1:${port}`, {
        auth: { ticket },
        transports: ['websocket'],
        reconnection: false,
        forceNew: true,
      });
      s.on('connect', () => resolve(s));
      s.on('connect_error', reject);
    });
    try {
      const presence = app!.get(PresenceService);
      const deadline = Date.now() + 5000;
      while (!(await presence.isOnline(userId))) {
        if (Date.now() > deadline) throw new Error('socket never registered presence');
        await new Promise((r) => setTimeout(r, 25));
      }
      relay.freeze(); // the presence cleanup on shutdown now writes to a Redis that never answers

      await closeWithin(7000);
    } finally {
      socket.disconnect();
    }
  }, 20000);
});
>>>>>>> REPLACE
```

```bash run cwd=gateway expect=fail match="Exceeded timeout of 20000 ms" timeout=300
npx jest src/redis/redis-shutdown -t "presence cleanup" --forceExit
```

**Vì sao đỏ.** `onModuleDestroy` chờ `handleDisconnect` của socket đang kết nối; mỗi `handleDisconnect` ghi presence vào Redis đang đóng băng ⇒ không bao giờ xong ⇒ test hết 20 giây.

### Bước 2 — Sửa (GREEN)

**Sửa file** `gateway/src/realtime/events.gateway.ts`:

```edit file=gateway/src/realtime/events.gateway.ts
<<<<<<< SEARCH
import { PRESENCE_OPTIONS, PresenceOptions, PresenceService } from './presence.service';
import { InternalChatClient } from './internal-chat.client';

interface AckResponse {
  success: boolean;
  error?: string;
=======
import { PRESENCE_OPTIONS, PresenceOptions, PresenceService } from './presence.service';
import { InternalChatClient } from './internal-chat.client';

/** Upper bound for the presence cleanup of connected sockets during shutdown. */
export const PRESENCE_CLEANUP_TIMEOUT_MS = 2000;

interface AckResponse {
  success: boolean;
  error?: string;
>>>>>>> REPLACE
<<<<<<< SEARCH
  async onModuleDestroy(): Promise<void> {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    const local = [...(this.server?.sockets?.sockets.values() ?? [])];
    await Promise.all(local.map((s) => this.handleDisconnect(s)));
  }

  private async handleConnection(client: Socket): Promise<void> {
=======
  async onModuleDestroy(): Promise<void> {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    const local = [...(this.server?.sockets?.sockets.values() ?? [])];
    // Bounded: on a Redis that accepts commands but never answers, the presence commands never
    // settle and would hold shutdown forever (the Redis clients are only closed after this hook).
    // Presence keys left behind expire on their own TTL.
    let timer: NodeJS.Timeout | undefined;
    const timedOut = new Promise<false>((resolve) => {
      timer = setTimeout(() => resolve(false), PRESENCE_CLEANUP_TIMEOUT_MS);
    });
    const done = await Promise.race([
      Promise.all(local.map((s) => this.handleDisconnect(s))).then(() => true),
      timedOut,
    ]);
    clearTimeout(timer);
    if (!done) {
      this.logger.warn(
        `presence cleanup of ${local.length} socket(s) did not finish within ${PRESENCE_CLEANUP_TIMEOUT_MS} ms; shutting down anyway`,
      );
    }
  }

  private async handleConnection(client: Socket): Promise<void> {
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* đua `Promise.all(local.map(handleDisconnect))` với một timer 2000 ms; hết giờ thì ghi log warn rồi đi tiếp.
2. *Vì sao cần:* hook này nằm **trước** các bước đóng Redis, nên nếu nó treo thì không bước nào sau nó chạy.
3. *Vì sao chọn cách này (xem hộp lỗi):* giới hạn ở **đúng cái hook** chứ không đặt `commandTimeout` cho cả client (đổi hành vi mọi lệnh thường). Bỏ dở dọn presence là chấp nhận được vì khoá presence **có TTL** (Phase 3) tự hết hạn.
4. *Hoạt động thế nào:* `Promise.race([cleanup.then(() => true), timedOut])`; `clearTimeout(timer)` sau race để không giữ event loop; nếu `done === false` thì log `presence cleanup of N socket(s) did not finish within 2000 ms; shutting down anyway`.

```bash run cwd=gateway timeout=600 match="Tests:.*passed"
npx jest src/redis/redis-shutdown && npx tsc --noEmit
```

```bash run cwd=gateway timeout=900
npx jest
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix(gateway): bound the presence cleanup so a hung Redis cannot hang shutdown"
```

### ⚠ Lỗi hay gặp: shutdown vẫn treo khi có socket đang kết nối

- **Triệu chứng.** Mọi test shutdown của Task 7 xanh, nhưng ở môi trường thật (có người dùng đang kết nối) khi Redis treo thì SIGTERM vẫn không kết thúc. Test mới: `Exceeded timeout of 20000 ms for a test`.
- **Nguyên nhân gốc.** Thứ tự hook: `onModuleDestroy` (dọn presence — **cần Redis trả lời**) chạy **trước** `onApplicationShutdown` (đóng Redis). Trên một Redis nhận lệnh nhưng không bao giờ trả lời, các lệnh presence không settle. Test của Task 7 không có socket nào nên `local` rỗng — không bao giờ chạm đường này.
- **Các phương án.**
  - **A. `commandTimeout` cho cả client Redis.** Mọi lệnh sẽ chịu timeout ⇒ đổi hành vi ở cả đường request thường ngày (có thể gây lỗi giả khi Redis chậm một chút).
  - **B. Bỏ dọn presence lúc shutdown.** Nhanh, nhưng người dùng khác thấy "online" tới khi TTL hết hạn ngay cả khi Redis **khoẻ**; mất phát `online:false`.
  - **C. Đua việc dọn với 2000 ms tại đúng hook.** Khoẻ thì dọn đầy đủ; xấu thì bỏ dở sau 2 s và log.
- **Chọn gì & vì sao.** **C.** Phạm vi thay đổi nhỏ nhất, không đổi hành vi lệnh thường, và hậu quả của việc bỏ dở được giảm nhẹ bởi TTL của khoá presence (Phase 3).
- **Cách sửa.** Khối `edit` ở Bước 2 (`PRESENCE_CLEANUP_TIMEOUT_MS`, `Promise.race`, log warn).
- **Cách kiểm chứng.** Ca `closes within the bound after Redis hangs while a socket is connected (presence cleanup)` — dùng socket thật và Redis đóng băng bằng relay, đỏ trước, xanh sau.

---

## Task 9: Rà soát shutdown của sáu service và khoá hành vi của consumer bằng test

**Mục tiêu.** (1) Xác nhận bằng máy rằng **cả sáu** `main.ts` gọi `enableShutdownHooks()` và không còn `ShutdownService` (mọi cleanup nằm trong lifecycle hook của Nest). (2) Thêm test **khoá** hành vi "SIGTERM giữa lúc đang xử lý một message thì message đó được làm xong, ack, không giao lại" cho analytics-service và search-service (notification-service đã có từ Phase 6). **Vì sao ở lúc này:** các task trước đã sửa những chỗ shutdown *treo*; còn lại phải bảo đảm shutdown *không làm mất việc*, và khoá nó bằng test để lần sau ai sửa cũng không phá.

**File:** Sửa `analytics-service/src/consumer/analytics.lifecycle.spec.ts`, `search-service/src/consumer/search.lifecycle.spec.ts`. **Không đổi code ứng dụng** — đây là task "khoá bằng test": kết quả rà soát là kiến trúc không cần đổi.

**Hợp đồng được khoá:** khi `app.close()` lúc handler còn dở: (a) `close` **chờ** handler, (b) bản ghi/document đã được ghi, (c) handler chạy đúng **một** lần (không giao lại), (d) mọi queue (work/retry/dlq) rỗng.

### Bước 1 — Rà soát (không cần sửa)

```bash run
set -e
for f in src/main.ts auth-service/src/main.ts gateway/src/main.ts analytics-service/src/main.ts search-service/src/main.ts notification-service/src/main.ts; do
  grep -q 'enableShutdownHooks()' "$f" || { echo "MISSING enableShutdownHooks in $f"; exit 1; }
done
if grep -rn "ShutdownService" --include='*.ts' src auth-service/src gateway/src analytics-service/src search-service/src notification-service/src; then
  echo "unexpected ShutdownService"; exit 1
fi
echo "audit ok: all six main.ts call enableShutdownHooks(); no ShutdownService"
```

(Lưu ý: ở Phase 5 gateway và các service tách đã bỏ abstraction `ShutdownService` — roadmap gọi đó là "abstraction shutdown chết". Phase 9 chỉ **xác nhận**.)

### Bước 2 — Viết test khoá hành vi

Ý tưởng chung của hai test: chặn handler **bên trong** lời gọi repository/index bằng một promise "cổng" (`gate`) mà test giữ; gọi `app.close()`; chờ 300 ms và khẳng định app **chưa** đóng; mở cổng; rồi kiểm bốn điều ở "Hợp đồng" bên trên. Vì sao 300 ms? Đủ lâu để một `close()` *sai* (không chờ) đã kịp đóng xong, mà vẫn ngắn.

Analytics (gate đặt trong `recordMessageCreated` của repository, DB Postgres thật):

**Sửa file** `analytics-service/src/consumer/analytics.lifecycle.spec.ts`:

```edit file=analytics-service/src/consumer/analytics.lifecycle.spec.ts
<<<<<<< SEARCH
import { cleanDatabase } from '../../test/db-cleanup';
import { resetBroker } from '../../test/broker';
import { AnalyticsConsumer } from './analytics.consumer';
import { createHarness, readEvent, waitFor } from '../../test/harness';
import * as amqp from 'amqplib';

describe('analytics-service lifecycle', () => {
  it('starts without a broker and connects, then consumes, once the broker is reachable', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
=======
import { cleanDatabase } from '../../test/db-cleanup';
import { resetBroker } from '../../test/broker';
import { AnalyticsConsumer } from './analytics.consumer';
import { createdEvent, createHarness, readEvent, waitFor } from '../../test/harness';
import { MessageRecord } from '../analytics/analytics.repository';
import * as amqp from 'amqplib';

describe('analytics-service lifecycle', () => {
  it('graceful shutdown finishes the in-flight message, acknowledges it and does not redeliver', async () => {
    const h = await createHarness();
    // Hold the handler inside its repository call until the test releases it.
    const original = h.repository.recordMessageCreated.bind(h.repository);
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    let entered = 0;
    h.repository.recordMessageCreated = async (m: MessageRecord) => {
      entered += 1;
      await gate;
      return original(m);
    };
    let appClosed = false;
    try {
      const event = createdEvent({ messageId: 'in-flight' });
      await h.publish(event);
      await waitFor(() => entered === 1); // the handler is now blocked inside the DB call

      const closing = h.app.close().then(() => (appClosed = true));
      await new Promise((r) => setTimeout(r, 300));
      expect(appClosed).toBe(false); // shutdown waits for the in-flight handler
      release();
      await closing;

      // Prisma reconnects lazily for this read; the row was written before the app closed.
      expect(await h.prisma.analyticsMessage.count({ where: { messageId: 'in-flight' } })).toBe(1);
      await h.prisma.$disconnect();
      expect(entered).toBe(1); // not redelivered while shutting down
      expect(await h.counts()).toEqual({ 'analytics.work': 0, 'analytics.retry': 0, 'analytics.dlq': 0 });
    } finally {
      release();
      if (!appClosed) await h.app.close().catch(() => undefined);
      await resetBroker(h.config.amqpUrl);
    }
  });

  it('starts without a broker and connects, then consumes, once the broker is reachable', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
>>>>>>> REPLACE
```

Search (gate đặt trong `indexMessage` của `MessageIndex` của chính app, Elasticsearch thật):

**Sửa file** `search-service/src/consumer/search.lifecycle.spec.ts`:

```edit file=search-service/src/consumer/search.lifecycle.spec.ts
<<<<<<< SEARCH
import { CONFIG, loadConfig, SearchConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { SearchConsumer } from './search.consumer';
import { MessageIndex } from '../search/message-index';
import { resetBroker } from '../../test/broker';
import { esClient, refresh, resetIndex } from '../../test/es';
import { createdEvent, createHarness, waitFor } from '../../test/harness';

describe('search-service lifecycle', () => {
  it('starts without a broker and connects, then consumes, once the broker is reachable', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
=======
import { CONFIG, loadConfig, SearchConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { SearchConsumer } from './search.consumer';
import { IndexedMessage, MessageIndex } from '../search/message-index';
import { resetBroker } from '../../test/broker';
import { esClient, refresh, resetIndex } from '../../test/es';
import { createdEvent, createHarness, waitFor } from '../../test/harness';

describe('search-service lifecycle', () => {
  it('graceful shutdown finishes the in-flight message, acknowledges it and does not redeliver', async () => {
    const h = await createHarness();
    // Hold the handler inside its index call (on the app's own MessageIndex) until the test releases it.
    const appIndex = h.moduleRef.get(MessageIndex);
    const original = appIndex.indexMessage.bind(appIndex);
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    let entered = 0;
    appIndex.indexMessage = async (m: IndexedMessage) => {
      entered += 1;
      await gate;
      return original(m);
    };
    let appClosed = false;
    try {
      const event = createdEvent({ messageId: 'in-flight', content: 'held during shutdown' });
      await h.publish(event);
      await waitFor(() => entered === 1); // the handler is now blocked inside the ES call

      const closing = h.app.close().then(() => (appClosed = true));
      await new Promise((r) => setTimeout(r, 300));
      expect(appClosed).toBe(false); // shutdown waits for the in-flight handler
      release();
      await closing;

      expect(await h.docCount()).toBe(1); // indexed before the app closed
      expect(entered).toBe(1); // not redelivered while shutting down
      expect(await h.counts()).toEqual({ 'search.work': 0, 'search.retry': 0, 'search.dlq': 0 });
    } finally {
      release();
      if (!appClosed) await h.app.close().catch(() => undefined);
      await resetBroker(h.config.amqpUrl);
      await h.es.close();
    }
  });

  it('starts without a broker and connects, then consumes, once the broker is reachable', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
>>>>>>> REPLACE
```

Các test này **xanh ngay** vì code đã đúng từ Phase 6/7/8 — chúng là test *đặc tả* (pin), không phải test dẫn dắt code. Một test xanh ngay có thể là test **vô nghĩa** (xanh dù code sai), nên ta làm bước kiểm tra đột biến bên dưới.

```bash run cwd=analytics-service timeout=600 match="Tests:.*passed"
npx jest src/consumer/analytics.lifecycle
```

```bash run cwd=search-service timeout=600 match="Tests:.*passed"
# needs-es: the search shutdown test indexes into a real Elasticsearch
npx jest src/consumer/search.lifecycle
```

### Bước 3 — Kiểm tra đột biến (chứng minh test thật sự khoá hành vi)

Tạm bỏ đúng dòng khiến shutdown **chờ handler dở** trong `beforeApplicationShutdown` của analytics, rồi chạy lại test: nó **phải đỏ**.

**Sửa file** `analytics-service/src/consumer/analytics.consumer.ts`:

```edit file=analytics-service/src/consumer/analytics.consumer.ts
<<<<<<< SEARCH
    await Promise.allSettled([...this.inflight]);
=======
    // MUTATION (temporary): do not wait for in-flight handlers
>>>>>>> REPLACE
```

```bash run cwd=analytics-service expect=fail match="Expected: false" timeout=300
npx jest src/consumer/analytics.lifecycle -t "graceful shutdown finishes the in-flight message"
```

Đỏ ở khẳng định `expect(appClosed).toBe(false)` — nghĩa là `close()` đã xong dù handler còn dở: đúng lỗi mà test được viết ra để bắt. **Hoàn nguyên đột biến** (đừng commit nó):

```bash run
git checkout -- analytics-service/src/consumer/analytics.consumer.ts
git status --short analytics-service/src
```

Hoàn nguyên xong, chạy lại để chắc chắn xanh:

```bash run cwd=analytics-service timeout=600 match="Tests:.*passed"
npx jest src/consumer/analytics.lifecycle
```

Với search-service, đột biến tương ứng là xoá dòng `await Promise.allSettled([...this.inflight]);` ở cuối `beforeApplicationShutdown` của `search.consumer.ts`; test search cũng đỏ như vậy (tác giả đã kiểm chứng cả hai).

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "test: pin graceful shutdown of the analytics and search consumers"
```

### ⚠ Lỗi hay gặp: test "khoá" xanh nhưng không khoá gì

- **Triệu chứng.** Test hành vi shutdown xanh ngay lần chạy đầu — đúng, vì code đã đúng — nhưng bạn không biết nó có thật sự bắt được lỗi khi ai đó bỏ dòng chờ `inflight`. Một test không bao giờ đỏ thì không bảo vệ gì.
- **Nguyên nhân gốc.** Test đặc tả (characterization test) viết **sau** code nên mất bước RED vốn chứng minh test có khả năng phát hiện lỗi.
- **Các phương án.**
  - **A. Chấp nhận test xanh ngay.** Rẻ; nhưng không có bằng chứng test hữu ích.
  - **B. Kiểm tra đột biến thủ công: phá code có chủ đích, thấy test đỏ, hoàn nguyên.** Rẻ, đủ thuyết phục cho một dòng then chốt.
  - **C. Công cụ mutation testing tự động (Stryker…).** Mạnh hơn nhưng thêm công cụ/ thời gian chạy, không đáng cho hai test.
- **Chọn gì & vì sao.** **B** — tác giả ghi: "bỏ dòng chờ `inflight` thì hai test này đỏ". Bước 3 làm lại đúng như vậy bằng một khối `edit` tạm rồi `git checkout`.
- **Cách sửa.** Không có sửa mã; quy trình đột biến ở Bước 3.
- **Cách kiểm chứng.** Bước 3: test đỏ với đột biến (`Expected: false`), xanh sau khi hoàn nguyên.

---

## Task 10: Ghi log lỗi Redis thay vì để ioredis in "Unhandled error event"

**Mục tiêu.** Mọi client Redis (client chung `REDIS` của chat/gateway/notification, bản `duplicate()` của message subscriber ở gateway, `pub`/`sub` của Socket.IO adapter) có listener `'error'` ghi **một dòng warn** (không stack), **có giới hạn tần suất**. Lệnh của adapter bị reject cũng được log (có giới hạn tần suất) thay vì bị nuốt im lặng. **Vì sao ở lúc này:** đây là bước **sau review cuối**. Bản smoke test đầu tiên của tác giả (commit `90070c5`, bạn sẽ viết ở Task 12 ở dạng cuối cùng) đã phải đưa các dòng `[ioredis] Unhandled error event` và `missing 'error' handler on this Redis client` vào danh sách *cho phép* vì chúng xuất hiện ở mỗi lần reconnect khi Redis bị dừng; review coi đó là nợ cần trả. Ngoài ra Task 7 đã khiến adapter *nuốt im lặng* lỗi lệnh. Cả hai cần được xử lý đúng cách.

**File:** Tạo `{src,gateway/src,notification-service/src}/redis/redis-error-log.ts` + `.spec.ts`, `{.,gateway,notification-service}/test/redis-errors.ts`; Sửa `…/redis/redis.module.ts`, `…/redis/redis.module.spec.ts` (3 service), `gateway/src/redis/redis-io.adapter.ts`, `gateway/src/redis/redis-io.adapter.spec.ts`, `gateway/src/realtime/message-subscriber.service.ts` và spec của nó.

**Hợp đồng tạo ra:**
- `rateLimitedWarn(logger, intervalMs = 30000): (message) => void` — log **ngay** lần đầu; log ngay khi message **đổi**; message lặp lại chỉ log tối đa một lần mỗi `intervalMs`.
- `logRedisErrors(client, logger, label = 'Redis'): Redis` — gắn listener `'error'` ghi `"<label> connection issue: <message>"` (một dòng, không stack), trả lại chính `client`.

### Bước 0 — Hai vấn đề cùng một gốc

1. **ioredis in lỗi ồn ào khi không có listener `'error'`.** Khi không có listener, mỗi lần (re)connect thất bại ioredis in `[ioredis] Unhandled error event: …` kèm **stack**, và nó thử lại liên tục suốt lúc Redis chết ⇒ log bị ngập. `duplicate()` **không sao chép** listener, nên bản của subscriber và `pub`/`sub` của adapter không được bảo vệ bởi listener của client gốc; `pub`/`sub` của adapter còn in thêm `missing 'error' handler on this Redis client`.
2. **`markCommandsHandled` (Task 7) nuốt lỗi lệnh im lặng:** `result.catch(() => undefined)` giữ cho process không chết, nhưng khi realtime xuyên instance hỏng (`PUBLISH`/`SUBSCRIBE` thất bại) thì không có dấu vết nào trong log.

### Bước 1 — Viết test trước (RED)

**1a. Công cụ quan sát đúng điều kiện ioredis dùng.** ioredis in dòng cảnh báo **đúng khi** một `'error'` được phát ra mà client không có listener `'error'` nào (`silentEmit('error')`). Ta không thể dùng spy `console.error` vì trong sandbox của Jest lỗi socket đến từ một *realm* khác của Node nên điều kiện `error instanceof Error` của ioredis là `false` và nó không in gì — spy sẽ luôn xanh giả. Vì vậy `watchRedisErrors(client)` **chặn `silentEmit`** và ghi lại lỗi nào có listener xử lý (`handled`), lỗi nào không (`unhandled`):

**Tạo file** `test/redis-errors.ts`:

```typescript file=test/redis-errors.ts
import Redis from 'ioredis';

/**
 * Records every 'error' an ioredis client emits and whether a listener handled it.
 *
 * ioredis (Redis.js silentEmit) prints "[ioredis] Unhandled error event" + stack exactly when an
 * 'error' is emitted while the client has no 'error' listener. A `console.error` spy cannot observe
 * that under Jest: the socket errors come from Node's realm, so ioredis' `error instanceof Error`
 * check is false inside the Jest sandbox and nothing is printed. This watches the same condition
 * at its source instead.
 */
export function watchRedisErrors(client: Redis): { handled: string[]; unhandled: string[] } {
  const seen = { handled: [] as string[], unhandled: [] as string[] };
  const silentEmit = client.silentEmit.bind(client);
  client.silentEmit = (eventName: string, arg?: unknown) => {
    if (eventName === 'error') {
      const message = (arg as Error)?.message ?? String(arg);
      (client.listenerCount('error') > 0 ? seen.handled : seen.unhandled).push(message);
    }
    return silentEmit(eventName, arg);
  };
  return seen;
}
```

**Tạo file** `gateway/test/redis-errors.ts`:

```typescript file=gateway/test/redis-errors.ts
import Redis from 'ioredis';

/**
 * Records every 'error' an ioredis client emits and whether a listener handled it.
 *
 * ioredis (Redis.js silentEmit) prints "[ioredis] Unhandled error event" + stack exactly when an
 * 'error' is emitted while the client has no 'error' listener. A `console.error` spy cannot observe
 * that under Jest: the socket errors come from Node's realm, so ioredis' `error instanceof Error`
 * check is false inside the Jest sandbox and nothing is printed. This watches the same condition
 * at its source instead.
 */
export function watchRedisErrors(client: Redis): { handled: string[]; unhandled: string[] } {
  const seen = { handled: [] as string[], unhandled: [] as string[] };
  const silentEmit = client.silentEmit.bind(client);
  client.silentEmit = (eventName: string, arg?: unknown) => {
    if (eventName === 'error') {
      const message = (arg as Error)?.message ?? String(arg);
      (client.listenerCount('error') > 0 ? seen.handled : seen.unhandled).push(message);
    }
    return silentEmit(eventName, arg);
  };
  return seen;
}
```

**Tạo file** `notification-service/test/redis-errors.ts`:

```typescript file=notification-service/test/redis-errors.ts
import Redis from 'ioredis';

/**
 * Records every 'error' an ioredis client emits and whether a listener handled it.
 *
 * ioredis (Redis.js silentEmit) prints "[ioredis] Unhandled error event" + stack exactly when an
 * 'error' is emitted while the client has no 'error' listener. A `console.error` spy cannot observe
 * that under Jest: the socket errors come from Node's realm, so ioredis' `error instanceof Error`
 * check is false inside the Jest sandbox and nothing is printed. This watches the same condition
 * at its source instead.
 */
export function watchRedisErrors(client: Redis): { handled: string[]; unhandled: string[] } {
  const seen = { handled: [] as string[], unhandled: [] as string[] };
  const silentEmit = client.silentEmit.bind(client);
  client.silentEmit = (eventName: string, arg?: unknown) => {
    if (eventName === 'error') {
      const message = (arg as Error)?.message ?? String(arg);
      (client.listenerCount('error') > 0 ? seen.handled : seen.unhandled).push(message);
    }
    return silentEmit(eventName, arg);
  };
  return seen;
}
```

**1b. Test đơn vị của bộ giới hạn tần suất** (dùng fake timer, không sleep thật):

**Tạo file** `src/redis/redis-error-log.spec.ts`:

```typescript file=src/redis/redis-error-log.spec.ts
import { rateLimitedWarn } from './redis-error-log';

describe('rateLimitedWarn', () => {
  afterEach(() => jest.useRealTimers());

  it('logs the first message, drops repeats within the interval, logs a changed message at once', () => {
    jest.useFakeTimers({ now: 0 });
    const logged: string[] = [];
    const warn = rateLimitedWarn({ warn: (m) => logged.push(m) }, 1000);

    warn('a');
    warn('a');
    jest.setSystemTime(999);
    warn('a');
    expect(logged).toEqual(['a']);

    warn('b');
    expect(logged).toEqual(['a', 'b']);

    jest.setSystemTime(2000);
    warn('b');
    expect(logged).toEqual(['a', 'b', 'b']);
  });
});
```

**Tạo file** `gateway/src/redis/redis-error-log.spec.ts`:

```typescript file=gateway/src/redis/redis-error-log.spec.ts
import { rateLimitedWarn } from './redis-error-log';

describe('rateLimitedWarn', () => {
  afterEach(() => jest.useRealTimers());

  it('logs the first message, drops repeats within the interval, logs a changed message at once', () => {
    jest.useFakeTimers({ now: 0 });
    const logged: string[] = [];
    const warn = rateLimitedWarn({ warn: (m) => logged.push(m) }, 1000);

    warn('a');
    warn('a');
    jest.setSystemTime(999);
    warn('a');
    expect(logged).toEqual(['a']);

    warn('b');
    expect(logged).toEqual(['a', 'b']);

    jest.setSystemTime(2000);
    warn('b');
    expect(logged).toEqual(['a', 'b', 'b']);
  });
});
```

**Tạo file** `notification-service/src/redis/redis-error-log.spec.ts`:

```typescript file=notification-service/src/redis/redis-error-log.spec.ts
import { rateLimitedWarn } from './redis-error-log';

describe('rateLimitedWarn', () => {
  afterEach(() => jest.useRealTimers());

  it('logs the first message, drops repeats within the interval, logs a changed message at once', () => {
    jest.useFakeTimers({ now: 0 });
    const logged: string[] = [];
    const warn = rateLimitedWarn({ warn: (m) => logged.push(m) }, 1000);

    warn('a');
    warn('a');
    jest.setSystemTime(999);
    warn('a');
    expect(logged).toEqual(['a']);

    warn('b');
    expect(logged).toEqual(['a', 'b']);

    jest.setSystemTime(2000);
    warn('b');
    expect(logged).toEqual(['a', 'b', 'b']);
  });
});
```

**1c. Test tích hợp: client trỏ vào cổng đóng.** Mỗi `redis.module.spec.ts` thêm ca: Redis không với tới được ⇒ chờ ≥ 3 lỗi ⇒ `errors.unhandled` phải rỗng và chỉ có **đúng một** dòng warn `ECONNREFUSED`, một dòng, không stack.

**Sửa file** `src/redis/redis.module.spec.ts`:

```edit file=src/redis/redis.module.spec.ts
<<<<<<< SEARCH
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';
import { closedPort, hangingServer, TcpFault, tcpRelay } from '../../test/tcp-faults';

describe('RedisModule', () => {
  it('provides a connected ioredis client', async () => {
=======
import { Logger } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';
import { closedPort, hangingServer, TcpFault, tcpRelay } from '../../test/tcp-faults';
import { watchRedisErrors } from '../../test/redis-errors';

describe('RedisModule', () => {
  it('provides a connected ioredis client', async () => {
>>>>>>> REPLACE
<<<<<<< SEARCH
      return elapsed;
    }

    it('Redis unreachable from the start (closed port)', async () => {
      const { moduleRef, redis } = await moduleOn(urlOn(await closedPort()));
      await new Promise((r) => setTimeout(r, 300)); // a few reconnect attempts
=======
      return elapsed;
    }

    it('logs an unreachable Redis as a deduplicated one-line warn, not as an ioredis unhandled error', async () => {
      const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
      try {
        process.env.REDIS_URL = urlOn(await closedPort());
        const moduleRef = await Test.createTestingModule({ imports: [RedisModule] }).compile();
        const errors = watchRedisErrors(moduleRef.get<Redis>(REDIS));
        await waitFor(() => errors.handled.length + errors.unhandled.length >= 3, 3000);

        await moduleRef.close();

        expect(errors.unhandled).toEqual([]);
        const redisWarns = warn.mock.calls.map((c) => String(c[0])).filter((m) => m.includes('ECONNREFUSED'));
        expect(redisWarns).toHaveLength(1); // the repeated message is not logged again
        expect(redisWarns[0]).not.toMatch(/\n/); // one line, no stack
      } finally {
        warn.mockRestore();
      }
    }, 10000);

    it('Redis unreachable from the start (closed port)', async () => {
      const { moduleRef, redis } = await moduleOn(urlOn(await closedPort()));
      await new Promise((r) => setTimeout(r, 300)); // a few reconnect attempts
>>>>>>> REPLACE
```

**Sửa file** `gateway/src/redis/redis.module.spec.ts`:

```edit file=gateway/src/redis/redis.module.spec.ts
<<<<<<< SEARCH
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';
import { closedPort, hangingServer, TcpFault, tcpRelay } from '../../test/tcp-faults';

describe('RedisModule', () => {
  it('provides a connected ioredis client and cleans it up on shutdown', async () => {
=======
import { Logger } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';
import { closedPort, hangingServer, TcpFault, tcpRelay } from '../../test/tcp-faults';
import { watchRedisErrors } from '../../test/redis-errors';

describe('RedisModule', () => {
  it('provides a connected ioredis client and cleans it up on shutdown', async () => {
>>>>>>> REPLACE
<<<<<<< SEARCH
      return elapsed;
    }

    it('Redis unreachable from the start (closed port)', async () => {
      const { moduleRef, redis } = await moduleOn(urlOn(await closedPort()));
      await new Promise((r) => setTimeout(r, 300)); // a few reconnect attempts
=======
      return elapsed;
    }

    it('logs an unreachable Redis as a deduplicated one-line warn, not as an ioredis unhandled error', async () => {
      const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
      try {
        process.env.REDIS_URL = urlOn(await closedPort());
        const moduleRef = await Test.createTestingModule({ imports: [RedisModule] }).compile();
        const errors = watchRedisErrors(moduleRef.get<Redis>(REDIS));
        await waitFor(() => errors.handled.length + errors.unhandled.length >= 3, 3000);

        await moduleRef.close();

        expect(errors.unhandled).toEqual([]);
        const redisWarns = warn.mock.calls.map((c) => String(c[0])).filter((m) => m.includes('ECONNREFUSED'));
        expect(redisWarns).toHaveLength(1); // the repeated message is not logged again
        expect(redisWarns[0]).not.toMatch(/\n/); // one line, no stack
      } finally {
        warn.mockRestore();
      }
    }, 10000);

    it('Redis unreachable from the start (closed port)', async () => {
      const { moduleRef, redis } = await moduleOn(urlOn(await closedPort()));
      await new Promise((r) => setTimeout(r, 300)); // a few reconnect attempts
>>>>>>> REPLACE
```

**Sửa file** `notification-service/src/redis/redis.module.spec.ts`:

```edit file=notification-service/src/redis/redis.module.spec.ts
<<<<<<< SEARCH
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { CONFIG, NotificationConfig } from '../config';
import { ConfigModule } from '../config.module';
import { REDIS, RedisModule } from './redis.module';
import { closedPort, hangingServer, TcpFault, tcpRelay } from '../../test/tcp-faults';

function redisModule(redisUrl: string) {
  return Test.createTestingModule({ imports: [ConfigModule, RedisModule] })
=======
import { Logger } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { CONFIG, NotificationConfig } from '../config';
import { ConfigModule } from '../config.module';
import { REDIS, RedisModule } from './redis.module';
import { closedPort, hangingServer, TcpFault, tcpRelay } from '../../test/tcp-faults';
import { watchRedisErrors } from '../../test/redis-errors';

function redisModule(redisUrl: string) {
  return Test.createTestingModule({ imports: [ConfigModule, RedisModule] })
>>>>>>> REPLACE
<<<<<<< SEARCH
      return elapsed;
    }

    it('Redis unreachable from the start (closed port)', async () => {
      const { moduleRef, redis } = await moduleOn(urlOn(await closedPort()));
      await new Promise((r) => setTimeout(r, 300)); // a few reconnect attempts
=======
      return elapsed;
    }

    it('logs an unreachable Redis as a deduplicated one-line warn, not as an ioredis unhandled error', async () => {
      const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
      try {
        const moduleRef = await redisModule(urlOn(await closedPort()));
        const errors = watchRedisErrors(moduleRef.get<Redis>(REDIS));
        await waitFor(() => errors.handled.length + errors.unhandled.length >= 3, 3000);

        await moduleRef.close();

        expect(errors.unhandled).toEqual([]);
        const redisWarns = warn.mock.calls.map((c) => String(c[0])).filter((m) => m.includes('ECONNREFUSED'));
        expect(redisWarns).toHaveLength(1); // the repeated message is not logged again
        expect(redisWarns[0]).not.toMatch(/\n/); // one line, no stack
      } finally {
        warn.mockRestore();
      }
    }, 10000);

    it('Redis unreachable from the start (closed port)', async () => {
      const { moduleRef, redis } = await moduleOn(urlOn(await closedPort()));
      await new Promise((r) => setTimeout(r, 300)); // a few reconnect attempts
>>>>>>> REPLACE
```

Riêng gateway thêm hai ca cho kết nối `duplicate()`: bản của **subscriber** và `pub`/`sub` của **adapter** (khẳng định cả việc lệnh `SUBSCRIBE` bị reject — "max retries per request" — được log đúng một lần dù có nhiều lệnh bị reject cùng message):

**Sửa file** `gateway/src/realtime/message-subscriber.service.spec.ts`:

```edit file=gateway/src/realtime/message-subscriber.service.spec.ts
<<<<<<< SEARCH
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { io, Socket as ClientSocket } from 'socket.io-client';
=======
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { INestApplication, Logger } from '@nestjs/common';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { io, Socket as ClientSocket } from 'socket.io-client';
>>>>>>> REPLACE
<<<<<<< SEARCH
import { InternalChatClient } from './internal-chat.client';
import { MessageSubscriberService } from './message-subscriber.service';
import { startChatStub, ChatStub } from '../../test/chat-stub';

describe('MessageSubscriberService', () => {
  let app: INestApplication;
=======
import { InternalChatClient } from './internal-chat.client';
import { MessageSubscriberService } from './message-subscriber.service';
import { startChatStub, ChatStub } from '../../test/chat-stub';
import { closedPort } from '../../test/tcp-faults';
import { watchRedisErrors } from '../../test/redis-errors';
import { waitFor } from '../../test/helpers';

describe('MessageSubscriberService', () => {
  let app: INestApplication;
>>>>>>> REPLACE
<<<<<<< SEARCH
    socket.disconnect();
  });
});
=======
    socket.disconnect();
  });
});

describe('MessageSubscriberService with Redis unreachable', () => {
  it("logs its subscriber connection's errors as a deduplicated one-line warn, not as an ioredis unhandled error", async () => {
    const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
    const redis = new Redis(`redis://127.0.0.1:${await closedPort()}`, { maxRetriesPerRequest: 3 });
    redis.on('error', () => undefined);
    const service = new MessageSubscriberService(redis, {} as EventsGateway);
    try {
      const errors = watchRedisErrors((service as unknown as { sub: Redis }).sub);
      await waitFor(() => errors.handled.length + errors.unhandled.length >= 3, 3000);

      expect(errors.unhandled).toEqual([]);
      const subWarns = warn.mock.calls.map((c) => String(c[0])).filter((m) => m.includes('ECONNREFUSED'));
      expect(subWarns).toHaveLength(1);
      expect(subWarns[0]).not.toMatch(/\n/);
    } finally {
      await service.onModuleDestroy();
      redis.disconnect();
      warn.mockRestore();
    }
  }, 10000);
});
>>>>>>> REPLACE
```

**Sửa file** `gateway/src/redis/redis-io.adapter.spec.ts`:

```edit file=gateway/src/redis/redis-io.adapter.spec.ts
<<<<<<< SEARCH
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
=======
import { Test } from '@nestjs/testing';
import { INestApplication, Logger } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
>>>>>>> REPLACE
<<<<<<< SEARCH
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';
import { RedisIoAdapter } from './redis-io.adapter';
import { sleep } from '../../test/helpers';

@WebSocketGateway({ cors: true, transports: ['websocket'] })
class EchoGateway {
=======
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';
import { RedisIoAdapter } from './redis-io.adapter';
import { sleep, waitFor } from '../../test/helpers';
import { closedPort } from '../../test/tcp-faults';

@WebSocketGateway({ cors: true, transports: ['websocket'] })
class EchoGateway {
>>>>>>> REPLACE
<<<<<<< SEARCH
    await instanceB.app.close();
  });
});
=======
    await instanceB.app.close();
  });
});

describe('RedisIoAdapter with Redis unreachable', () => {
  it('logs pub/sub connection errors and failed adapter commands as rate-limited warns', async () => {
    const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
    const consoleWarn = jest.spyOn(console, 'warn').mockImplementation(() => undefined);
    const redis = new Redis(`redis://127.0.0.1:${await closedPort()}`, { maxRetriesPerRequest: 3 });
    redis.on('error', () => undefined);
    const moduleRef = await Test.createTestingModule({ providers: [EchoGateway] }).compile();
    const app = moduleRef.createNestApplication();
    app.useWebSocketAdapter(new RedisIoAdapter(app, redis));
    try {
      await app.init();
      const warned = () => warn.mock.calls.map((c) => String(c[0]));
      // The adapter's SUBSCRIBE at start is rejected once maxRetriesPerRequest is exhausted.
      await waitFor(() => warned().some((m) => m.includes('max retries per request')), 5000);

      const commandWarns = warned().filter((m) => m.includes('max retries per request'));
      expect(commandWarns).toHaveLength(1); // several rejected commands, same message: logged once
      expect(warned().filter((m) => m.includes('ECONNREFUSED')).length).toBeGreaterThanOrEqual(1);
      expect(warned().every((m) => !m.includes('\n'))).toBe(true);
      // Our listener on pub/sub silences the adapter's own "missing 'error' handler" console line.
      const missing = consoleWarn.mock.calls.filter((c) => String(c[0]).includes("missing 'error' handler"));
      expect(missing).toEqual([]);
    } finally {
      await app.close();
      redis.disconnect();
      warn.mockRestore();
      consoleWarn.mockRestore();
    }
  }, 10000);
});
>>>>>>> REPLACE
```

```bash run expect=fail match="TS2307" timeout=300
npx jest src/redis --forceExit
```

```bash run cwd=gateway expect=fail match="TS2307" timeout=300
npx jest src/redis src/realtime/message-subscriber --forceExit
```

```bash run cwd=notification-service expect=fail match="TS2307" timeout=300
npx jest src/redis --forceExit
```

**Vì sao đỏ.** `redis-error-log.spec.ts` import `./redis-error-log` — chưa tồn tại (`TS2307`); các ca tích hợp thì sẽ đỏ vì chưa có listener (`errors.unhandled` khác rỗng).

### Bước 2 — Viết code (GREEN)

**2a. Bộ giới hạn tần suất và hàm gắn listener** (giống hệt ở ba service):

**Tạo file** `src/redis/redis-error-log.ts`:

```typescript file=src/redis/redis-error-log.ts
import Redis from 'ioredis';

/** How often the same message may be logged again while a failure lasts. */
export const REDIS_WARN_INTERVAL_MS = 30_000;

/**
 * Returns a warn function that logs the first message at once, a changed message at once, and a
 * repeat of the last message at most once per `intervalMs`, so a long outage cannot flood the log.
 */
export function rateLimitedWarn(
  logger: { warn(message: string): void },
  intervalMs = REDIS_WARN_INTERVAL_MS,
): (message: string) => void {
  let last: string | undefined;
  let lastAt = 0;
  return (message) => {
    const now = Date.now();
    if (message === last && now - lastAt < intervalMs) return;
    last = message;
    lastAt = now;
    logger.warn(message);
  };
}

/**
 * Handles an ioredis client's 'error' events with a rate-limited one-line warn (message only, no
 * stack). Without a listener ioredis prints "[ioredis] Unhandled error event" plus the stack on
 * every failed (re)connect attempt. The client keeps reconnecting on its own either way.
 */
export function logRedisErrors(
  client: Redis,
  logger: { warn(message: string): void },
  label = 'Redis',
): Redis {
  const warn = rateLimitedWarn(logger);
  client.on('error', (err: Error) => warn(`${label} connection issue: ${err.message}`));
  return client;
}
```

**Tạo file** `gateway/src/redis/redis-error-log.ts`:

```typescript file=gateway/src/redis/redis-error-log.ts
import Redis from 'ioredis';

/** How often the same message may be logged again while a failure lasts. */
export const REDIS_WARN_INTERVAL_MS = 30_000;

/**
 * Returns a warn function that logs the first message at once, a changed message at once, and a
 * repeat of the last message at most once per `intervalMs`, so a long outage cannot flood the log.
 */
export function rateLimitedWarn(
  logger: { warn(message: string): void },
  intervalMs = REDIS_WARN_INTERVAL_MS,
): (message: string) => void {
  let last: string | undefined;
  let lastAt = 0;
  return (message) => {
    const now = Date.now();
    if (message === last && now - lastAt < intervalMs) return;
    last = message;
    lastAt = now;
    logger.warn(message);
  };
}

/**
 * Handles an ioredis client's 'error' events with a rate-limited one-line warn (message only, no
 * stack). Without a listener ioredis prints "[ioredis] Unhandled error event" plus the stack on
 * every failed (re)connect attempt. The client keeps reconnecting on its own either way.
 */
export function logRedisErrors(
  client: Redis,
  logger: { warn(message: string): void },
  label = 'Redis',
): Redis {
  const warn = rateLimitedWarn(logger);
  client.on('error', (err: Error) => warn(`${label} connection issue: ${err.message}`));
  return client;
}
```

**Tạo file** `notification-service/src/redis/redis-error-log.ts`:

```typescript file=notification-service/src/redis/redis-error-log.ts
import Redis from 'ioredis';

/** How often the same message may be logged again while a failure lasts. */
export const REDIS_WARN_INTERVAL_MS = 30_000;

/**
 * Returns a warn function that logs the first message at once, a changed message at once, and a
 * repeat of the last message at most once per `intervalMs`, so a long outage cannot flood the log.
 */
export function rateLimitedWarn(
  logger: { warn(message: string): void },
  intervalMs = REDIS_WARN_INTERVAL_MS,
): (message: string) => void {
  let last: string | undefined;
  let lastAt = 0;
  return (message) => {
    const now = Date.now();
    if (message === last && now - lastAt < intervalMs) return;
    last = message;
    lastAt = now;
    logger.warn(message);
  };
}

/**
 * Handles an ioredis client's 'error' events with a rate-limited one-line warn (message only, no
 * stack). Without a listener ioredis prints "[ioredis] Unhandled error event" plus the stack on
 * every failed (re)connect attempt. The client keeps reconnecting on its own either way.
 */
export function logRedisErrors(
  client: Redis,
  logger: { warn(message: string): void },
  label = 'Redis',
): Redis {
  const warn = rateLimitedWarn(logger);
  client.on('error', (err: Error) => warn(`${label} connection issue: ${err.message}`));
  return client;
}
```

| Đoạn | (1) Nghĩa là gì → (2) Vì sao → (3) Vì sao chọn cách này → (4) Hoạt động thế nào |
|---|---|
| `rateLimitedWarn` | Một hàm warn nhớ "message trước" và thời điểm log nó. Một sự cố Redis kéo dài sinh hàng nghìn lỗi **giống hệt nhau** (mỗi lần reconnect); ghi hết thì log thành nhiễu. Chọn "log ngay lần đầu và khi message **đổi**, lặp lại tối đa 1 lần/30 s" thay vì "chỉ log lần đầu" (sẽ giấu một sự cố **mới** có message khác) hoặc "log mọi lần" (ngập). Hoạt động: so `message === last && now - lastAt < intervalMs` thì bỏ qua |
| `logRedisErrors` | Gắn `client.on('error', …)` log một dòng `"<label> connection issue: <message>"` rồi trả `client` để dùng được ngay trong biểu thức `new Redis(...)`. Việc **có listener** làm ioredis không in "Unhandled error event" nữa; client vẫn tự reconnect như trước |
| `label` | Phân biệt các kết nối của gateway trong log: `Redis (message subscriber)`, `Redis (adapter pub)`, `Redis (adapter sub)` |

**2b. Gắn vào mọi client.** `RedisModule` của ba service:

**Sửa file** `src/redis/redis.module.ts`:

```edit file=src/redis/redis.module.ts
<<<<<<< SEARCH
import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { closeRedis } from './close-redis';
import { REDIS } from './redis.constants';

@Global()
=======
import { Global, Inject, Logger, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { closeRedis } from './close-redis';
import { logRedisErrors } from './redis-error-log';
import { REDIS } from './redis.constants';

@Global()
>>>>>>> REPLACE
<<<<<<< SEARCH
    {
      provide: REDIS,
      useFactory: (): Redis =>
        new Redis(process.env.REDIS_URL ?? 'redis://localhost:6379', {
          maxRetriesPerRequest: 3,
        }),
    },
  ],
  exports: [REDIS],
=======
    {
      provide: REDIS,
      useFactory: (): Redis =>
        logRedisErrors(
          new Redis(process.env.REDIS_URL ?? 'redis://localhost:6379', {
            maxRetriesPerRequest: 3,
          }),
          new Logger(RedisModule.name),
        ),
    },
  ],
  exports: [REDIS],
>>>>>>> REPLACE
```

**Sửa file** `gateway/src/redis/redis.module.ts`:

```edit file=gateway/src/redis/redis.module.ts
<<<<<<< SEARCH
import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { closeRedis } from './close-redis';
import { REDIS } from './redis.constants';

@Global()
=======
import { Global, Inject, Logger, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { closeRedis } from './close-redis';
import { logRedisErrors } from './redis-error-log';
import { REDIS } from './redis.constants';

@Global()
>>>>>>> REPLACE
<<<<<<< SEARCH
    {
      provide: REDIS,
      useFactory: (): Redis =>
        new Redis(process.env.REDIS_URL ?? 'redis://localhost:6379', {
          maxRetriesPerRequest: 3,
        }),
    },
  ],
  exports: [REDIS],
=======
    {
      provide: REDIS,
      useFactory: (): Redis =>
        logRedisErrors(
          new Redis(process.env.REDIS_URL ?? 'redis://localhost:6379', {
            maxRetriesPerRequest: 3,
          }),
          new Logger(RedisModule.name),
        ),
    },
  ],
  exports: [REDIS],
>>>>>>> REPLACE
```

**Sửa file** `notification-service/src/redis/redis.module.ts`:

```edit file=notification-service/src/redis/redis.module.ts
<<<<<<< SEARCH
import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { closeRedis } from './close-redis';
import { CONFIG, NotificationConfig } from '../config';

export const REDIS = Symbol('REDIS');
=======
import { Global, Inject, Logger, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { closeRedis } from './close-redis';
import { logRedisErrors } from './redis-error-log';
import { CONFIG, NotificationConfig } from '../config';

export const REDIS = Symbol('REDIS');
>>>>>>> REPLACE
<<<<<<< SEARCH
      provide: REDIS,
      inject: [CONFIG],
      useFactory: (config: NotificationConfig): Redis =>
        new Redis(config.redisUrl, { maxRetriesPerRequest: 3 }),
    },
  ],
  exports: [REDIS],
=======
      provide: REDIS,
      inject: [CONFIG],
      useFactory: (config: NotificationConfig): Redis =>
        logRedisErrors(
          new Redis(config.redisUrl, { maxRetriesPerRequest: 3 }),
          new Logger(RedisModule.name),
        ),
    },
  ],
  exports: [REDIS],
>>>>>>> REPLACE
```

Gateway có thêm hai nơi tạo `duplicate()` — vì **`duplicate()` không chép listener**, mỗi bản phải tự gắn:

**Sửa file** `gateway/src/realtime/message-subscriber.service.ts`:

```edit file=gateway/src/realtime/message-subscriber.service.ts
<<<<<<< SEARCH
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';
import { closeRedis } from '../redis/close-redis';
import { EventsGateway } from './events.gateway';

const CHANNEL = 'chat:message:new';
=======
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';
import { closeRedis } from '../redis/close-redis';
import { logRedisErrors } from '../redis/redis-error-log';
import { EventsGateway } from './events.gateway';

const CHANNEL = 'chat:message:new';
>>>>>>> REPLACE
<<<<<<< SEARCH
  ) {
    // Subscribe mode locks the connection to pub/sub commands only, so this
    // must never be the shared REDIS client used elsewhere for normal commands.
    this.sub = redis.duplicate();
  }

  async onModuleInit(): Promise<void> {
=======
  ) {
    // Subscribe mode locks the connection to pub/sub commands only, so this
    // must never be the shared REDIS client used elsewhere for normal commands.
    // duplicate() does not copy listeners: without its own 'error' listener ioredis would print
    // "Unhandled error event" + stack on every failed reconnect.
    this.sub = logRedisErrors(redis.duplicate(), this.logger, 'Redis (message subscriber)');
  }

  async onModuleInit(): Promise<void> {
>>>>>>> REPLACE
```

**Sửa file** `gateway/src/redis/redis-io.adapter.ts`:

```edit file=gateway/src/redis/redis-io.adapter.ts
<<<<<<< SEARCH
import { INestApplicationContext } from '@nestjs/common';
import { IoAdapter } from '@nestjs/platform-socket.io';
import { createAdapter } from '@socket.io/redis-adapter';
import Redis from 'ioredis';
import { Server, ServerOptions } from 'socket.io';
import { closeRedis } from './close-redis';

/**
 * Socket.IO adapter backed by Redis pub/sub so that `server.to(room).emit()`
=======
import { INestApplicationContext, Logger } from '@nestjs/common';
import { IoAdapter } from '@nestjs/platform-socket.io';
import { createAdapter } from '@socket.io/redis-adapter';
import Redis from 'ioredis';
import { Server, ServerOptions } from 'socket.io';
import { closeRedis } from './close-redis';
import { logRedisErrors, rateLimitedWarn } from './redis-error-log';

/**
 * Socket.IO adapter backed by Redis pub/sub so that `server.to(room).emit()`
>>>>>>> REPLACE
<<<<<<< SEARCH
 */
export class RedisIoAdapter extends IoAdapter {
  private readonly clients: Redis[] = [];

  constructor(
    app: INestApplicationContext,
=======
 */
export class RedisIoAdapter extends IoAdapter {
  private readonly clients: Redis[] = [];
  private readonly logger = new Logger(RedisIoAdapter.name);
  /** Shared by pub and sub, so one outage rejecting commands on both logs once per interval. */
  private readonly warnCommandFailed = rateLimitedWarn(this.logger);

  constructor(
    app: INestApplicationContext,
>>>>>>> REPLACE
<<<<<<< SEARCH

  createIOServer(port: number, options?: ServerOptions): Server {
    const server = super.createIOServer(port, options) as Server;
    const pub = this.redis.duplicate();
    const sub = this.redis.duplicate();
    markCommandsHandled(pub);
    markCommandsHandled(sub);
    this.clients.push(pub, sub);
    server.adapter(createAdapter(pub, sub));
    return server;
=======

  createIOServer(port: number, options?: ServerOptions): Server {
    const server = super.createIOServer(port, options) as Server;
    // duplicate() does not copy listeners; with only the adapter's own 'error' handler attached,
    // it prints "missing 'error' handler on this Redis client" on every failed reconnect.
    const pub = logRedisErrors(this.redis.duplicate(), this.logger, 'Redis (adapter pub)');
    const sub = logRedisErrors(this.redis.duplicate(), this.logger, 'Redis (adapter sub)');
    markCommandsHandled(pub, this.warnCommandFailed);
    markCommandsHandled(sub, this.warnCommandFailed);
    this.clients.push(pub, sub);
    server.adapter(createAdapter(pub, sub));
    return server;
>>>>>>> REPLACE
<<<<<<< SEARCH
/**
 * @socket.io/redis-adapter never handles the result of its commands (SUBSCRIBE at start,
 * PUBLISH, (P)UNSUBSCRIBE in close()). When the connection is dropped (a hung Redis at shutdown,
 * or an outage) ioredis rejects the pending ones: mark every command's promise handled so that
 * cannot end in an unhandled rejection. Callers still receive the same promise.
 */
function markCommandsHandled(client: Redis): void {
  const send = client.sendCommand.bind(client);
  client.sendCommand = ((...args: Parameters<Redis['sendCommand']>) => {
    const result = send(...args) as Promise<unknown>;
    result.catch(() => undefined);
    return result;
  }) as Redis['sendCommand'];
}
=======
/**
 * @socket.io/redis-adapter never handles the result of its commands (SUBSCRIBE at start,
 * PUBLISH, (P)UNSUBSCRIBE in close()). When the connection is dropped (a hung Redis at shutdown,
 * or an outage) ioredis rejects the pending ones: handle every command's rejection with a
 * rate-limited warn, so a failure is visible but cannot end in an unhandled rejection. Callers
 * still receive the same promise.
 */
function markCommandsHandled(client: Redis, warn: (message: string) => void): void {
  const send = client.sendCommand.bind(client);
  client.sendCommand = ((...args: Parameters<Redis['sendCommand']>) => {
    const result = send(...args) as Promise<unknown>;
    result.catch((err: Error) => warn(`Redis adapter command failed: ${err?.message ?? String(err)}`));
    return result;
  }) as Redis['sendCommand'];
}
>>>>>>> REPLACE
```

Chi tiết của adapter: một `warnCommandFailed` **dùng chung** cho `pub` và `sub` (một sự cố làm cả hai reject lệnh nhưng chỉ log một dòng mỗi khoảng thời gian), và `markCommandsHandled` giờ log `Redis adapter command failed: <message>` thay vì `catch(() => undefined)`. Promise trả cho người gọi vẫn là **cùng một promise** nên hành vi của adapter không đổi.

```bash run timeout=600 match="Tests:.*passed"
npx jest src/redis && npx tsc --noEmit
```

```bash run cwd=gateway timeout=900 match="Tests:.*passed"
npx jest src/redis src/realtime/message-subscriber && npx tsc --noEmit
```

```bash run cwd=notification-service timeout=600 match="Tests:.*passed"
npx jest src/redis && npx tsc --noEmit
```

Chạy nốt toàn bộ test để chắc chắn không đường nào khác bị ảnh hưởng:

```bash run timeout=900
npx jest
```

```bash run cwd=gateway timeout=900
npx jest
```

```bash run cwd=notification-service timeout=900
npx jest
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix: log Redis client errors instead of ioredis unhandled-error output"
```

### ⚠ Lỗi hay gặp: log ngập "Unhandled error event" và lỗi adapter bị nuốt

- **Triệu chứng.** Khi Redis chết, log của chat/gateway/notification lặp lại `[ioredis] Unhandled error event: Error: connect ECONNREFUSED 127.0.0.1:6379` kèm stack ở **mỗi** lần reconnect; gateway còn in thêm `missing 'error' handler on this Redis client` từ `pub`/`sub` của adapter. Với lệnh adapter bị reject (realtime xuyên instance hỏng) thì **không có dòng log nào**.
- **Nguyên nhân gốc.** (1) ioredis chỉ im lặng nếu client có listener `'error'`; `duplicate()` không chép listener nên mỗi bản là một client "trần". (2) `markCommandsHandled` (Task 7) được viết chỉ để tránh unhandled rejection khi shutdown nên nuốt hết lỗi; không ai nghĩ đến việc người vận hành cần thấy lỗi ngoài shutdown.
- **Các phương án.**
  - **A. Listener rỗng `client.on('error', () => undefined)`.** Hết nhiễu, nhưng người vận hành **mù**: Redis chết mà log trống.
  - **B. Log mọi lần với stack.** Đủ thông tin nhưng ngập log và che mất các lỗi khác.
  - **C. Log một dòng, không stack, có giới hạn tần suất** (log ngay lần đầu và khi message đổi, lặp lại tối đa 1 lần/30 s) (chọn).
  - **D. Dùng `retryStrategy`/`reconnectOnError` để giảm số lần lỗi.** Đổi chính sách reconnect — việc khác, rủi ro hơn.
- **Chọn gì & vì sao.** **C** — vừa thấy được sự cố (và thấy ngay khi lỗi **đổi** loại), vừa không ngập. Với adapter: thay `catch(() => undefined)` bằng log có giới hạn dùng chung cho `pub`/`sub`. Test dùng `watchRedisErrors` thay vì spy `console.error` vì spy đó **không thể** quan sát điều kiện thật của ioredis trong sandbox Jest.
- **Cách sửa.** Các khối `file=`/`edit` ở Bước 2.
- **Cách kiểm chứng.** Ba ca "logs … as a deduplicated one-line warn" (client chung, subscriber, adapter) — `errors.unhandled` rỗng, đúng một dòng warn, không có `\n`; và smoke ở Task 12 không còn cho phép (allowlist) hai dòng ioredis.

---

## Task 11: analytics-service — cổng mặc định 3030 (không trùng gateway)

**Mục tiêu.** Khi không đặt `PORT`, analytics-service nghe ở **3030** (không phải 3020 như trước). **Vì sao ở lúc này:** đến đây mỗi service đã có cổng health cố định trong bảng ở mục 3 (chat 3000, auth 3010, gateway 3020, analytics 3030, search 3040, notification 3050); smoke test (Task 12) sắp khởi động cả sáu service cùng lúc và phát hiện cổng mặc định của analytics-service **đụng gateway**.

**File:** Sửa `analytics-service/src/main.ts`.

**Hợp đồng:** `PORT` không đặt ⇒ analytics-service nghe `3030`.

### Bước 0 — Lỗi: hai service cùng đòi cổng 3020

`analytics-service/src/main.ts` ở Phase 7 viết `Number(process.env.PORT ?? 3020)` — trùng cổng mặc định của gateway (3020). Các smoke test trước (Phase 7–8) **luôn đặt `PORT` tường minh** nên lỗi không bao giờ lộ; nó chỉ hiện khi ai đó chạy cả hai service mà không đặt `PORT` (đúng thứ mà một orchestrator hay `npm run start` thông thường làm).

### Bước 1 — Tái hiện (RED)

Không có test Jest cho `main.ts` (nó chỉ gọi `NestFactory`), nên "test" là **khởi động service thật không có `PORT`** và hỏi `/health/live` ở cổng 3030:

```bash run cwd=analytics-service expect=fail match="no answer on 3030" timeout=300
npm run -s build >/dev/null
set -a; . ./.env.test; set +a
unset PORT
LOG="$(mktemp)"
node dist/main.js >"$LOG" 2>&1 &
PID=$!
trap 'kill "$PID" 2>/dev/null; wait "$PID" 2>/dev/null || true; rm -f "$LOG"' EXIT
for _ in $(seq 1 30); do
  curl -fs -m 2 localhost:3030/health/live && exit 0
  sleep 1
done
echo "no answer on 3030"
exit 1
```

**Vì sao đỏ.** Service đang nghe ở 3020 nên 3030 không có gì trả lời ("no answer on 3030"). (Lệnh dọn dẹp trong `trap` tắt tiến trình nền do chính ta bật.)

### Bước 2 — Sửa (GREEN)

**Sửa file** `analytics-service/src/main.ts`:

```edit file=analytics-service/src/main.ts
<<<<<<< SEARCH
  const app = await NestFactory.create(AppModule);
  // SIGTERM/SIGINT: finish the in-flight messages, then close the channel and Prisma.
  app.enableShutdownHooks();
  const port = Number(process.env.PORT ?? 3020);
  await app.listen(port);
  new Logger('Bootstrap').log(`analytics-service listening on ${port}`);
}
=======
  const app = await NestFactory.create(AppModule);
  // SIGTERM/SIGINT: finish the in-flight messages, then close the channel and Prisma.
  app.enableShutdownHooks();
  const port = Number(process.env.PORT ?? 3030);
  await app.listen(port);
  new Logger('Bootstrap').log(`analytics-service listening on ${port}`);
}
>>>>>>> REPLACE
```

```bash run cwd=analytics-service match="status.:.ok" timeout=300
npm run -s build >/dev/null
set -a; . ./.env.test; set +a
unset PORT
LOG="$(mktemp)"
node dist/main.js >"$LOG" 2>&1 &
PID=$!
trap 'kill "$PID" 2>/dev/null; wait "$PID" 2>/dev/null || true; rm -f "$LOG"' EXIT
for _ in $(seq 1 30); do
  curl -fs -m 2 localhost:3030/health/live && exit 0
  sleep 1
done
echo "no answer on 3030"
exit 1
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix(analytics-service): default PORT to 3030"
```

### ⚠ Lỗi hay gặp: cổng mặc định trùng nhau chỉ lộ khi chạy đủ service

- **Triệu chứng.** Khởi động analytics-service và gateway **không đặt `PORT`**: service thứ hai báo `EADDRINUSE: address already in use :::3020` và thoát.
- **Nguyên nhân gốc.** Mỗi service tự chọn cổng mặc định độc lập; không có nơi nào kiểm tra chúng không trùng. Mọi smoke test cũ đặt `PORT` tường minh nên che lỗi này.
- **Các phương án.** A. Bắt buộc đặt `PORT` (bỏ mặc định). B. Đổi mặc định cho khớp bảng cổng (3030) (chọn). C. Dựng một file cấu hình cổng dùng chung (quá nặng cho sáu hằng số).
- **Chọn gì & vì sao.** **B** — thay đổi một ký tự, khớp bảng cổng của spec và smoke Phase 9; vẫn cho phép ghi đè bằng `PORT`. Bảng cổng ở mục 3 là nguồn tham chiếu duy nhất; Task 13 kiểm hằng số này.
- **Cách sửa.** Khối `edit` ở Bước 2.
- **Cách kiểm chứng.** Bước 1 đỏ → Bước 2 xanh bằng cách khởi động service thật không có `PORT`; smoke Task 12 chạy đủ sáu service với analytics ở 3030.

---

## Task 12: Smoke test `scripts/smoke-phase9.sh` — sáu service thật, gây lỗi Redis/RabbitMQ thật

**Mục tiêu.** Một script khởi động **cả sáu service thật** (cộng một webhook sink ở cổng 3099), kiểm health/readiness ở mọi service, kiểm correlation-id đi xuyên chuỗi gateway → chat → event → search/analytics/notification, rồi **dừng container Redis, sau đó RabbitMQ** để xem readiness phản ứng đúng và hệ thống tự hồi phục. **Vì sao ở lúc này:** unit/integration test ở các task trước gây lỗi ở **phía client** (cổng đóng, relay); chỉ smoke test mới chứng minh được hành vi khi một dependency **thật sự biến mất** rồi quay lại.

**File:** Tạo `scripts/smoke-phase9.sh` (executable).

**Hợp đồng:**
- Bắt buộc env `REDIS_CONTAINER` và `RABBITMQ_CONTAINER` (tên container Docker); thoát mã **2** nếu thiếu hoặc nếu container không phải là Redis/RabbitMQ đang chạy.
- Luôn bật lại hai container ở cuối (kể cả khi lỗi hoặc Ctrl-C); nếu không bật lại được thì thoát khác 0 và in lệnh để bật tay.
- Thoát `0` chỉ khi mọi `check` đều `ok` và log các service không có dòng lỗi ngoài allowlist.

> **Smoke test cần Docker** (để dừng/bật container) và Elasticsearch thật, nên nó **không chạy trong bước replay tự động** của plan này (máy replay không có Docker). Bạn chạy nó bằng tay ở cuối task; replay chỉ kiểm cú pháp bash và hai đường từ chối của bước pre-flight.

### Bước 1 — Script (dạng cuối cùng)

**Tạo file** `scripts/smoke-phase9.sh`:

```bash file=scripts/smoke-phase9.sh exec
#!/usr/bin/env bash
# Phase 9 smoke test: health/readiness of all six services, correlation ids across the event flow,
# and readiness under dependency faults (Redis, then RabbitMQ, stopped and started again).
#
# Boots auth(3010), chat(3000), gateway(3020), analytics(3030), search(3040, ES index messages_smoke9),
# notification-service (health listener on 3050, webhook -> scripts/smoke-sink.js on 3099).
#
# Usage: REDIS_CONTAINER=rc-redis RABBITMQ_CONTAINER=rc-rabbit ./scripts/smoke-phase9.sh
# The two named containers are STOPPED during the fault phase and ALWAYS started again by the
# cleanup trap (also on failure or Ctrl-C). No other container is touched.
#
# Preconditions (NOT started here): Postgres with chat_test/auth_test/analytics_test, Redis on :6379,
# RabbitMQ (vhost chat_test) and Elasticsearch on :9200, matching the .env.test files; all projects
# built (npm run build in the root and in each service package).
set -euo pipefail

usage() {
  echo "usage: REDIS_CONTAINER=<redis container> RABBITMQ_CONTAINER=<rabbitmq container> $0" >&2
  echo "       (e.g. REDIS_CONTAINER=rc-redis RABBITMQ_CONTAINER=rc-rabbit); the fault phase stops and restarts them" >&2
  exit 2
}
[ -n "${REDIS_CONTAINER:-}" ] || { echo "ERROR: REDIS_CONTAINER is not set" >&2; usage; }
[ -n "${RABBITMQ_CONTAINER:-}" ] || { echo "ERROR: RABBITMQ_CONTAINER is not set" >&2; usage; }

running() { [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = true ]; }
redis_up() { docker exec "$REDIS_CONTAINER" redis-cli ping 2>/dev/null | grep -q PONG; }
rabbit_up() { docker exec "$RABBITMQ_CONTAINER" rabbitmq-diagnostics -q check_running >/dev/null 2>&1; }
# wait_for <seconds> <command...>: poll once per second
wait_for() { local n="$1"; shift; for _ in $(seq 1 "$n"); do "$@" && return 0; sleep 1; done; return 1; }

# Pre-flight identity check (R12), before the trap is installed and before any fault: the named
# containers must be running and actually be Redis / RabbitMQ. A typo (e.g. a Postgres container)
# or a container the user deliberately stopped makes the script refuse to run, touching nothing.
running "$REDIS_CONTAINER" && redis_up \
  || { echo "ERROR: REDIS_CONTAINER '$REDIS_CONTAINER' is not a running Redis (docker exec redis-cli ping != PONG)" >&2; usage; }
running "$RABBITMQ_CONTAINER" && docker exec "$RABBITMQ_CONTAINER" rabbitmq-diagnostics -q ping >/dev/null 2>&1 \
  || { echo "ERROR: RABBITMQ_CONTAINER '$RABBITMQ_CONTAINER' is not a running RabbitMQ (rabbitmq-diagnostics -q ping failed)" >&2; usage; }

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
TMP="$(mktemp -d)"
SINK_OUT="$TMP/sink.jsonl"
touch "$SINK_OUT"

set -a; . ./.env.test; set +a
CHAT_DB="$DATABASE_URL"; unset DATABASE_URL
AUTH_DB="$(grep '^DATABASE_URL=' auth-service/.env.test | cut -d'"' -f2)"
ANALYTICS_DB="$(grep '^DATABASE_URL=' analytics-service/.env.test | cut -d'"' -f2)"
KEY="$(./scripts/gen-jwt-keys.sh | cut -d'"' -f2)"
JWKS="http://localhost:3010/.well-known/jwks.json"
ES_URL="${ES_URL:-http://localhost:9200}"
export ES_INDEX=messages_smoke9
export INTERNAL_SECRET=smoke-internal-secret
CORR=smoke9-corr
FAIL=0; pids=()

FAULT=""   # the container currently stopped (or being stopped) by the fault phase

# ensure_up <container> <check fn>: re-issue docker start on every poll, so a start that raced a
# still-running docker stop (its CLI killed by Ctrl-C, the daemon finishing it later) is repeated.
ensure_up() { docker start "$1" >/dev/null 2>&1; "$2"; }

cleanup() {
  set +e
  # 1. If a docker stop was in flight, let the daemon finish it first (stop grace is 10 s), so it
  #    cannot undo the start below. Bounded: if the stop never reached the daemon, go on after 15 s.
  if [ -n "$FAULT" ]; then
    for _ in $(seq 1 15); do running "$FAULT" || break; sleep 1; done
  fi
  docker start "$REDIS_CONTAINER" >/dev/null 2>&1
  docker start "$RABBITMQ_CONTAINER" >/dev/null 2>&1
  # 2. Stop the services: TERM, up to 15 s grace, then KILL, so no child can hang the trap.
  for p in "${pids[@]:-}"; do [ -n "$p" ] && kill -TERM "$p" 2>/dev/null; done
  for _ in $(seq 1 15); do
    alive=0; for p in "${pids[@]:-}"; do [ -n "$p" ] && kill -0 "$p" 2>/dev/null && alive=1; done
    [ "$alive" = 0 ] && break; sleep 1
  done
  for p in "${pids[@]:-}"; do [ -n "$p" ] && kill -KILL "$p" 2>/dev/null; done
  wait 2>/dev/null
  # 3. The containers must be up (re-starting on every poll) and still up a moment later.
  local down=""
  wait_for 60 ensure_up "$REDIS_CONTAINER" redis_up || down+=" $REDIS_CONTAINER"
  wait_for 90 ensure_up "$RABBITMQ_CONTAINER" rabbit_up || down+=" $RABBITMQ_CONTAINER"
  if [ -z "$down" ]; then
    sleep 3
    redis_up || wait_for 30 ensure_up "$REDIS_CONTAINER" redis_up || down+=" $REDIS_CONTAINER"
    rabbit_up || wait_for 60 ensure_up "$RABBITMQ_CONTAINER" rabbit_up || down+=" $RABBITMQ_CONTAINER"
  fi
  if [ -n "$down" ]; then
    echo "ERROR: container(s) still down after cleanup:$down -- start them by hand (docker start$down)" >&2
    exit 1
  fi
}
trap cleanup EXIT

# a leftover index from a previous run must not influence this one
curl -s -o /dev/null -X DELETE "$ES_URL/$ES_INDEX" || true

(set -a && . ./.env.test && set +a && npx prisma migrate deploy >"$TMP/migrate-chat.log" 2>&1)
(cd auth-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >"$TMP/migrate-auth.log" 2>&1)
(cd analytics-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >"$TMP/migrate-analytics.log" 2>&1)

node scripts/smoke-sink.js "$SINK_OUT" 3099 & pids+=($!)
PORT=3010 DATABASE_URL="$AUTH_DB" JWT_PRIVATE_KEY="$KEY" node auth-service/dist/main.js >"$TMP/auth.log" 2>&1 & pids+=($!)
PORT=3000 DATABASE_URL="$CHAT_DB" AUTH_JWKS_URL="$JWKS" AMQP_URL="$AMQP_URL" REDIS_URL="$REDIS_URL" node dist/main.js >"$TMP/chat.log" 2>&1 & pids+=($!)
(cd gateway && PORT=3020 REDIS_URL="$REDIS_URL" AUTH_JWKS_URL="$JWKS" AUTH_SERVICE_URL=http://localhost:3010 CHAT_SERVICE_URL=http://localhost:3000 SEARCH_SERVICE_URL=http://localhost:3040 exec node dist/main.js >"$TMP/gateway.log" 2>&1) & pids+=($!)
(cd analytics-service && PORT=3030 DATABASE_URL="$ANALYTICS_DB" AMQP_URL="$AMQP_URL" exec node dist/main.js >"$TMP/analytics.log" 2>&1) & pids+=($!)
(cd search-service && PORT=3040 ES_URL="$ES_URL" AMQP_URL="$AMQP_URL" CHAT_SERVICE_URL=http://localhost:3000 AUTH_JWKS_URL="$JWKS" exec node dist/main.js >"$TMP/search.log" 2>&1) & pids+=($!)
(cd notification-service && HEALTH_PORT=3050 AMQP_URL="$AMQP_URL" REDIS_URL=redis://localhost:6379/2 PUSH_WEBHOOK_URL=http://127.0.0.1:3099/hook exec node dist/main.js >"$TMP/notification.log" 2>&1) & pids+=($!)

check() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1 (expected $2, got $3)"; FAIL=1; fi; }
json() { node -pe "JSON.parse(require('fs').readFileSync(0)).$1"; }
code() { curl -s -m 5 -o /dev/null -w '%{http_code}' "$@"; }

declare -A PORTS=([chat]=3000 [auth]=3010 [gateway]=3020 [analytics]=3030 [search]=3040 [notification]=3050)
ALL=(chat auth gateway analytics search notification)
live() { code "localhost:${PORTS[$1]}/health/live"; }
ready() { code "localhost:${PORTS[$1]}/health/ready"; }
# wait_ready <expected code> <seconds> <service...>: poll until every listed service's ready returns the code
wait_ready() {
  local want="$1" secs="$2"; shift 2
  for _ in $(seq 1 "$secs"); do
    local all=1
    for s in "$@"; do [ "$(ready "$s")" = "$want" ] || { all=0; break; }; done
    [ "$all" = 1 ] && return 0
    sleep 1
  done
  return 1
}
check_live_all() { for s in "${ALL[@]}"; do check "$s live 200 ($1)" 200 "$(live "$s")"; done; }
check_ready() { local want="$1" why="$2"; shift 2; for s in "$@"; do check "$s ready $want ($why)" "$want" "$(ready "$s")"; done; }

# 1. Boot: live 200 everywhere (30 s), then ready 200 everywhere (30 s)
for _ in $(seq 1 30); do
  ok=1; for s in "${ALL[@]}"; do [ "$(live "$s")" = 200 ] || { ok=0; break; }; done
  [ "$ok" = 1 ] && break; sleep 1
done
check_live_all boot
wait_ready 200 30 "${ALL[@]}" || true
check_ready 200 boot "${ALL[@]}"
check "ready body is {status,checks} with only up/down" '{"status":"ok","checks":{"postgres":"up","redis":"up","rabbitmq":"up"}}' \
  "$(curl -s localhost:3000/health/ready)"

# 2. Correlation id: gateway -> chat -> event -> search / analytics / notification
STAMP=$(date +%s)
reg() { curl -s -X POST localhost:3020/auth/register -H 'Content-Type: application/json' -d "{\"email\":\"$1$STAMP@x.com\",\"password\":\"password123\",\"displayName\":\"$1\"}"; }
TA=$(reg a | json accessToken); TB=$(reg b | json accessToken)
ROOM=$(curl -s -X POST localhost:3020/rooms -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -d '{"name":"smoke9"}' | json id)
curl -s -o /dev/null -X POST "localhost:3020/rooms/$ROOM/join" -H "Authorization: Bearer $TB"
check "send with x-correlation-id via gateway (201)" 201 "$(code -X POST "localhost:3020/rooms/$ROOM/messages" \
  -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -H "x-correlation-id: $CORR" -d '{"content":"smoke9 hello"}')"
in_log() { grep -q -- "$1" "$TMP/$2.log"; }
for s in search analytics notification; do
  wait_for 20 in_log "\[$CORR\]" "$s" && R=found || R=missing
  check "$s log carries [$CORR]" found "$R"
done
# chat-service does not log the id on the happy path; it proves forwarding by putting it on the event,
# which the consumers above log and the notification webhook echoes as a header.
sink_has() { grep -q "\"x-correlation-id\":\"$CORR\"" "$SINK_OUT"; }
wait_for 20 sink_has && R=found || R=missing
check "notification webhook carries x-correlation-id $CORR" found "$R"

# 3. Fault: Redis down -> chat, gateway, notification not ready; everyone stays live
FAULT_START=$(date +%s)
FAULT="$REDIS_CONTAINER"; docker stop -t 10 "$REDIS_CONTAINER" >/dev/null
wait_ready 503 30 chat gateway notification || true
check_ready 503 "redis down" chat gateway notification
check_ready 200 "redis down" auth analytics search
check "gateway ready body names redis down" '{"status":"unavailable","checks":{"redis":"down"}}' "$(curl -s localhost:3020/health/ready)"
check_live_all "redis down"
docker start "$REDIS_CONTAINER" >/dev/null
wait_for 60 redis_up && FAULT="" || true
wait_ready 200 60 "${ALL[@]}" || true
check_ready 200 "redis back" "${ALL[@]}"
check_live_all "redis back"

# 4. Fault: RabbitMQ down -> chat, analytics, search, notification not ready; everyone stays live
FAULT="$RABBITMQ_CONTAINER"; docker stop -t 10 "$RABBITMQ_CONTAINER" >/dev/null
wait_ready 503 30 chat analytics search notification || true
check_ready 503 "rabbitmq down" chat analytics search notification
check_ready 200 "rabbitmq down" auth gateway
check_live_all "rabbitmq down"
docker start "$RABBITMQ_CONTAINER" >/dev/null
wait_for 90 rabbit_up && FAULT="" || true
wait_ready 200 60 "${ALL[@]}" || true
check_ready 200 "rabbitmq back" "${ALL[@]}"
check_live_all "rabbitmq back"
FAULT_END=$(date +%s)
echo "     (fault phase took $((FAULT_END - FAULT_START)) s)"

# 5. After recovery the event flow works end to end again
check "send after recovery (201)" 201 "$(code -X POST "localhost:3020/rooms/$ROOM/messages" \
  -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -H "x-correlation-id: smoke9-after" -d '{"content":"smoke9 after"}')"
for s in search analytics notification; do
  wait_for 30 in_log "\[smoke9-after\]" "$s" && R=found || R=missing
  check "$s consumes again after the broker restart" found "$R"
done

# 6. No unexpected errors. Every line matching error|exception fails the run unless it is on this
# ALLOWLIST of lines the fault phase legitimately produces (a client losing / failing to reach the
# stopped Redis or RabbitMQ). The health checks' own "health check <name> failed: ..." lines are WARN
# and do not contain "error"; the AMQP clients' "AMQP connect failed" / "connection closed" WARNs neither.
# Every ioredis client (each service's REDIS, the gateway's message subscriber and Socket.IO adapter
# pub/sub) has an 'error' listener logging a rate-limited "Redis ... connection issue: ..." WARN, so
# ioredis' "[ioredis] Unhandled error event" and the adapter's "missing 'error' handler" lines must not
# appear any more and are deliberately not allowlisted.
#  - amqplib connection/channel 'error' events logged by chat-service's publisher while the broker shuts
#    down (CONNECTION_FORCED / reset / closed socket):  AMQP connection error: ... / AMQP channel error: ...
ALLOW="AMQP (connection|channel) error: .*(CONNECTION_FORCED|ECONNRESET|ECONNREFUSED|Socket closed|Connection closed)"
LOGS=("$TMP"/{auth,chat,gateway,analytics,search,notification}.log)
UNEXPECTED=""; ALLOWED=0
for f in "${LOGS[@]}"; do
  hits="$(grep -iE 'error|exception' "$f" | sed 's/\x1b\[[0-9;]*m//g' || true)"
  [ -n "$hits" ] || continue
  ALLOWED=$((ALLOWED + $(printf '%s\n' "$hits" | grep -cE "$ALLOW" || true)))
  bad="$(printf '%s\n' "$hits" | grep -vE "$ALLOW" || true)"
  [ -z "$bad" ] || UNEXPECTED+="$(printf '%s\n' "$bad" | sed "s|^|$(basename "$f"): |")"$'\n'
done
if [ -z "$UNEXPECTED" ]; then
  echo "ok   no unexpected errors in service logs ($ALLOWED allowlisted fault-time lines; see $TMP)"
else
  echo "FAIL unexpected error lines in service logs (see $TMP):"; printf '%s\n' "$UNEXPECTED" | head -40; FAIL=1
fi
exit $FAIL
```

Script theo sáu giai đoạn:

| Giai đoạn | Kiểm gì |
|---|---|
| 1. Boot | `live` 200 ở cả 6; `ready` 200 ở cả 6; body chat-service đúng `{"status":"ok","checks":{"postgres":"up","redis":"up","rabbitmq":"up"}}` |
| 2. Correlation-id | Đăng ký hai user qua gateway, tạo phòng, gửi tin với `x-correlation-id: smoke9-corr`; `[smoke9-corr]` có trong log search, analytics, notification; header `x-correlation-id` tới webhook sink |
| 3. Redis dừng | chat, gateway, notification → 503; auth, analytics, search vẫn 200; body gateway `{"status":"unavailable","checks":{"redis":"down"}}`; `live` 200 ở cả 6. Bật lại → tất cả 200 |
| 4. RabbitMQ dừng | chat, analytics, search, notification → 503; auth, gateway vẫn 200; `live` 200. Bật lại → tất cả 200 |
| 5. Sau hồi phục | Gửi tin mới (`smoke9-after`); cả ba consumer lại log id mới — consumer **thật sự consume lại** |
| 6. Log | Không dòng `error`/`exception` nào ngoài **allowlist** các dòng hợp lệ lúc gây lỗi (chỉ còn các dòng lỗi AMQP của publisher chat-service) |

Chi tiết thiết kế:

| Chi tiết | Vì sao |
|---|---|
| Poll có timeout (`wait_for`, `wait_ready`), không `sleep` cố định | Không flaky, không chậm vô ích |
| Chat-service **không** nằm trong check log correlation | Chat chỉ log id khi publish bị bỏ/lỗi; trên đường thành công nó chứng minh việc forward bằng cách đặt id vào event — điều ba consumer và webhook xác nhận |
| ES index riêng `messages_smoke9`, xoá trước khi chạy | Một lần chạy cũ không ảnh hưởng lần này |
| Chạy `prisma migrate deploy` cho ba database test trước khi boot | Đảm bảo schema đúng, không phụ thuộc trạng thái ngầm |
| Allowlist **không** có `[ioredis] Unhandled error event` / `missing 'error' handler` | Task 10 đã loại bỏ chúng; nếu chúng xuất hiện lại, smoke phải đỏ |

### Bước 2 — Kiểm tra mà replay làm được (không cần Docker)

Cú pháp bash đúng:

```bash run
bash -n scripts/smoke-phase9.sh && test -x scripts/smoke-phase9.sh && echo "syntax ok"
```

Pre-flight **từ chối** khi thiếu tên container (thoát mã 2, không đụng gì):

```bash run expect=fail match="REDIS_CONTAINER is not set"
env -u REDIS_CONTAINER -u RABBITMQ_CONTAINER ./scripts/smoke-phase9.sh
```

Pre-flight **từ chối** khi tên không trỏ tới một Redis đang chạy (ở đây vì máy không có container nào mang tên đó):

```bash run expect=fail match="is not a running Redis"
REDIS_CONTAINER=no-such-redis RABBITMQ_CONTAINER=no-such-rabbit ./scripts/smoke-phase9.sh
```

### Bước 3 — Chạy smoke thật (trên máy có Docker, bằng tay)

Chuẩn bị: bật hạ tầng bằng Docker (Postgres chat/auth/analytics test, Redis, RabbitMQ, Elasticsearch — xem mục 4.2), build sáu project (`npm run build` ở gốc và ở từng thư mục service), rồi:

```bash
REDIS_CONTAINER=<tên container redis> RABBITMQ_CONTAINER=<tên container rabbitmq> ./scripts/smoke-phase9.sh
```

Kỳ vọng: mọi dòng bắt đầu bằng `ok`, dòng cuối `ok   no unexpected errors in service logs (...)`, mã thoát `0`. (Giai đoạn gây lỗi mất vài chục giây.) **Không** chạy script với tên container của hạ tầng bạn dùng cho việc khác: nó sẽ dừng chúng.

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "chore: add Phase 9 smoke test"
```

### ⚠ Lỗi hay gặp: smoke test dừng container rồi **không** bật lại được (hoặc dừng nhầm container)

Phần này **suy luận từ diff** của commit `0c6076e` ("harden smoke-phase9 cleanup and add container pre-flight check") và các comment trong script — commit không có thông điệp chi tiết nên lý do gốc không được ghi rõ.

- **Triệu chứng.** (1) Bản smoke đầu tiên (`90070c5`) chỉ kiểm container *tồn tại* (`docker inspect`), nên gõ nhầm tên một container Postgres vẫn qua và script **dừng nó** trong giai đoạn gây lỗi. (2) Nếu bạn Ctrl-C giữa lúc một `docker stop` đang chạy, container có thể vẫn **tắt** sau khi script thoát. (3) Cleanup chỉ in WARN nếu container không lên lại và vẫn thoát mã 0 — script "xanh" nhưng hạ tầng dùng chung đã chết. (4) Cleanup chỉ gửi `TERM` cho các service con, một service treo có thể giữ cả script lại.
- **Nguyên nhân gốc.** Script có **tác dụng phụ lên hạ tầng dùng chung** (dừng Redis/RabbitMQ thật) nhưng cơ chế bảo vệ chỉ dừng ở "tồn tại" và "cố gắng bật lại một lần". Hai thao tác `docker stop` và `docker start` có thể **đua nhau**: nếu CLI bị giết nhưng daemon vẫn đang xử lý lệnh stop, `docker start` đến trước nó sẽ bị stop huỷ.
- **Các phương án.**
  - **A. Giữ như bản đầu** (kiểm tồn tại; start một lần). Đơn giản; rủi ro cao cho hạ tầng chung.
  - **B. Bắt người dùng truyền tên container + kiểm **danh tính** + cleanup bền (chờ stop dở; start lặp mỗi lần poll; xác nhận vẫn lên sau vài giây; thoát khác 0 nếu không lên).** Cẩn thận, hơi dài.
  - **C. Dựng hạ tầng riêng cho smoke bằng `docker compose` project tạm.** An toàn nhất, nhưng ép người chạy phải có compose + cổng trống và khác với hạ tầng test chung đang dùng (chậm, nặng).
- **Chọn gì & vì sao.** **B** — không đòi hạ tầng riêng nhưng loại các rủi ro thật: (a) bắt buộc `REDIS_CONTAINER`/`RABBITMQ_CONTAINER`; (b) **kiểm danh tính trước** (container phải đang chạy và thật sự trả `PONG` cho `redis-cli ping` / `rabbitmq-diagnostics -q ping`) *trước khi cài trap và trước mọi lỗi*, nên gõ nhầm tên thì script từ chối, không đụng gì (mã 2); (c) biến `FAULT` ghi container đang bị dừng để cleanup **chờ `docker stop` dở xong** (tối đa 15 s) trước khi `docker start`; (d) `ensure_up` **gửi lại `docker start` ở mỗi lần poll**; (e) sau khi lên còn đợi 3 s và kiểm lại; (f) không lên được thì **thoát khác 0** và in lệnh `docker start …`; (g) service con: `TERM`, chờ tối đa 15 s, rồi `KILL`.
- **Cách sửa.** Script ở Bước 1 (đã là dạng cuối).
- **Cách kiểm chứng.** Hai lệnh pre-flight ở Bước 2 (từ chối khi thiếu tên / khi không phải Redis đang chạy); chạy bằng tay ở Bước 3 trên máy có Docker — kể cả thử Ctrl-C trong giai đoạn Redis đang dừng và xác nhận container được bật lại.

---

## Task 13: Nghiệm thu

**Mục tiêu.** Chứng minh toàn phase đạt tiêu chí hoàn thành: typecheck và build sạch ở **cả sáu project**, mọi test xanh, các bản copy "giống từng byte" thật sự giống nhau, cổng khớp bảng, và smoke test sẵn sàng chạy.

### 13.1 Typecheck và build sáu project

```bash run timeout=1200
for d in . auth-service gateway analytics-service search-service notification-service; do
  echo "== typecheck + build $d"
  (cd "$d" && npx tsc --noEmit && npm run -s build)
done
```

Lệnh `build` của analytics-service gồm cả `prisma generate`. Thư mục `dist/` bị `.gitignore` bỏ qua nên không làm bẩn cây git.

### 13.2 Toàn bộ test của sáu project

Mỗi project chạy bộ test của riêng nó (Postgres, Redis, RabbitMQ thật; search-service cần Elasticsearch):

```bash run timeout=1800
(npx jest)
for d in auth-service gateway analytics-service notification-service; do
  echo "== jest $d"
  (cd "$d" && npx jest)
done
```

```bash run cwd=search-service timeout=900
# needs-es: search-service specs run against a real Elasticsearch
npx jest
```

### 13.3 Các bản copy phải giống từng byte

`health.ts` và `health.controller.ts` giống hệt nhau ở sáu service; `close-redis.ts` và `redis-error-log.ts` giống hệt ở chat/gateway/notification; helper test `tcp-faults.ts` và `redis-errors.ts` cũng vậy. Chỉ `health.module.ts` được khác (nó là chỗ riêng của từng service):

```bash run match="copies identical"
set -e
same() { n="$(md5sum "$@" | awk '{print $1}' | sort -u | wc -l)"; [ "$n" = 1 ] || { echo "DIFFERENT: $*"; md5sum "$@"; exit 1; }; }
same src/health/health.ts auth-service/src/health/health.ts gateway/src/health/health.ts analytics-service/src/health/health.ts search-service/src/health/health.ts notification-service/src/health/health.ts
same src/health/health.controller.ts auth-service/src/health/health.controller.ts gateway/src/health/health.controller.ts analytics-service/src/health/health.controller.ts search-service/src/health/health.controller.ts notification-service/src/health/health.controller.ts
same src/redis/close-redis.ts gateway/src/redis/close-redis.ts notification-service/src/redis/close-redis.ts
same src/redis/redis-error-log.ts gateway/src/redis/redis-error-log.ts notification-service/src/redis/redis-error-log.ts
same test/tcp-faults.ts gateway/test/tcp-faults.ts notification-service/test/tcp-faults.ts
same test/redis-errors.ts gateway/test/redis-errors.ts notification-service/test/redis-errors.ts
echo "copies identical"
```

### 13.4 Cổng và cấu hình khớp bảng ở mục 3

```bash run match="ports ok"
set -e
grep -q "?? 3030" analytics-service/src/main.ts
grep -q "positiveInt(env, 'HEALTH_PORT', 3050)" notification-service/src/config.ts
grep -q "DEFAULT_HEALTH_TIMEOUT_MS = 2000" src/health/health.ts
echo "ports ok"
```

### 13.5 Không có dấu vết AI trong lịch sử commit của bạn

Quy ước dự án: không dòng `Co-Authored-By`. Kiểm các commit bạn vừa tạo (từ commit nền):

```bash run
if git log --format=%B 21314c6..HEAD | grep -qi "co-authored-by"; then echo "found Co-Authored-By"; exit 1; fi
git log --oneline 21314c6..HEAD
```

### 13.6 Không còn tiến trình hay kết nối thừa

Sau khi chạy test, không được có kết nối RabbitMQ nào còn mở cho vhost test, và các cổng service phải trống:

```bash run
conns="$(rabbitmqctl list_connections -q -p chat_test 2>/dev/null | wc -l)"
echo "rabbitmq connections on chat_test: $conns"
for p in 3000 3010 3020 3030 3040 3050; do
  if (echo > /dev/tcp/127.0.0.1/$p) 2>/dev/null; then echo "port $p still in use"; exit 1; fi
done
echo "ports free"
```

### 13.7 Smoke test

Chạy bằng tay trên máy có Docker như ở Task 12, Bước 3. Kỳ vọng: toàn bộ dòng `ok`, mã thoát `0`.

### 13.8 Checklist tiêu chí hoàn thành

- [ ] Cả sáu service trả `GET /health/live` → `200 {"status":"ok"}` và `GET /health/ready` → `200` khi khoẻ.
- [ ] `/ready` trả `503` kèm body `{"status":"unavailable","checks":{…}}` khi một dependency chết **hoặc treo** (trong ≈ 2 s, không treo theo).
- [ ] `/live` luôn `200` kể cả khi mọi dependency hỏng.
- [ ] Body health **không bao giờ** chứa host, cổng, chuỗi kết nối hay message lỗi thô.
- [ ] `isConsuming()` là `false` ngay khi kết nối RabbitMQ rớt và chỉ `true` lại khi đã `consume` trên channel mới.
- [ ] `app.close()` của chat/gateway/notification xong trong thời gian có giới hạn khi Redis chết hoặc treo; gateway cả khi có socket đang kết nối.
- [ ] SIGTERM giữa lúc consumer đang xử lý một message: message được làm xong, ack, không giao lại (analytics, search, notification đều có test).
- [ ] Không client Redis nào in `[ioredis] Unhandled error event`; lỗi Redis hiện thành **một dòng warn** có giới hạn tần suất.
- [ ] Cổng mặc định: chat 3000, auth 3010, gateway 3020, analytics 3030, search 3040, notification health 3050.
- [ ] `scripts/smoke-phase9.sh` chạy hết (trên máy có Docker) với mọi dòng `ok`.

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
| `closeRedis`: không ready → cắt ngay; ready → QUIT đua 2000 ms | Shutdown luôn có giới hạn, Redis khoẻ vẫn đóng sạch | `quit()` + chờ `'end'` vô hạn; `disconnect()` luôn (mất QUIT sạch) |
| Giới hạn dọn presence 2000 ms ở hook | Không đổi hành vi lệnh thường | `commandTimeout` cho cả client |
| Listener `'error'` log warn có giới hạn tần suất | Thấy được sự cố mà không ngập log | Listener rỗng (mù); log mọi lần kèm stack (ngập) |
| Test lỗi **thật** (cổng đóng, server không trả lời, relay giết/đóng băng, `broker.restart()`) | Mock không bắt được lỗi treo kiểu offline queue | Mock client |
| Smoke bắt buộc tên container, kiểm danh tính, cleanup bền | Script dừng hạ tầng thật | Đoán tên container; start một lần |
| Bỏ deploy có rollback | Repo chưa có Dockerfile/CI | Làm cả bốn mục roadmap |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Tình huống | Hệ thống phản ứng |
|---|---|
| Postgres chết | chat/auth/analytics: `/ready` 503 `postgres: down`; `/live` 200 |
| Redis chết | chat/gateway/notification: 503 `redis: down`; các service khác 200; `/live` 200 ở mọi nơi; log có warn `Redis connection issue: …` (một dòng, có giới hạn tần suất) |
| Redis treo (nhận TCP, không trả lời) | `PING` không về → check `down` sau 2000 ms; `/ready` trả 503 trong ~2 s, không treo |
| RabbitMQ chết | chat 503 (publisher không có channel); analytics/search/notification 503 (`isConsuming()` false); auth/gateway 200. Gửi tin **vẫn thành công** (publish best-effort) |
| RabbitMQ về lại | Broker tự reconnect, consumer consume lại trên channel mới → `isConsuming()` true → 200 |
| Kết nối RabbitMQ rớt rồi nối lại nhưng consumer chưa kịp `consume` | `current.channel !== currentChannel()` → vẫn `down` cho tới khi consume xong |
| Elasticsearch chết / treo | search 503 `elasticsearch: down` (≤ 2 s) |
| auth-service chết | gateway vẫn ready, vẫn verify token bằng khoá đã cache |
| `HEALTH_CHECK_TIMEOUT_MS=abc` | Service không khởi động (lỗi cấu hình rõ ràng) |
| `HEALTH_CHECK_TIMEOUT_MS=` (rỗng) | Dùng 2000 |
| Một check ném đồng bộ | Check đó `down`, phần còn lại vẫn báo đúng |
| SIGTERM khi consumer đang xử lý message | Huỷ consumer, chờ handler xong, ack, rồi mới đóng channel → không mất, không giao lại |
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
5. **Gateway không khởi động được khi Redis chết/treo:** `MessageSubscriberService.onModuleInit` `await subscribe(...)` lúc boot. *(Theo explain cũ; chưa được test riêng trong plan này.)*
6. **search-service chưa `listen` (nên chưa có cả `/live`) cho tới khi `ensureIndex` hết giờ (~5 s)** nếu Elasticsearch treo lúc boot — `ensureIndex` chạy trong handler `onReady` mà `BrokerService.onModuleInit` chờ. *(Theo explain cũ.)*
7. **Lệnh Redis trên đường request không có timeout riêng từng lệnh** (ngoài cache 250 ms của Phase 8).
8. **Probe quá hạn health vẫn giữ tài nguyên sau khi check đã trả `down` (2000 ms):**
   - *Redis chết (mất kết nối):* `PING` nằm trong offline queue cho tới khi ioredis loại nó sau `maxRetriesPerRequest: 3` lần reconnect.
   - *Redis treo (nhận TCP, không trả lời):* client vẫn `ready`, nên mỗi `PING` quá hạn nằm trong hàng đợi lệnh **không giới hạn** cho tới khi socket chết (không đặt `commandTimeout`).
   - *Postgres treo:* mỗi `SELECT 1` quá hạn giữ bận một kết nối trong pool Prisma; probe mới chờ kết nối rảnh tối đa `pool_timeout` của Prisma rồi thất bại.
9. **Gateway đóng trên Redis treo mất ≈ 6 s** (có giới hạn nhưng không nhanh); cần để grace period của orchestrator lớn hơn.
10. **Lỗi Redis/Postgres/ES trong test jest là lỗi phía client** (cổng đóng, server không trả lời, relay giết/đóng băng); **dừng/bật dependency thật chỉ có ở smoke script**.
11. **Helper test (`closedPort`, `hangingServer`, `tcpRelay`, `waitFor`, `getJson`) được copy theo từng package** (theo nếp repo), có thể lệch nhau theo thời gian; Task 13 chỉ khoá những file đã liệt kê.

Hai giới hạn từng có trong bản explain cũ đã được **sửa trong chính phase này** (Task 10): client Redis không có listener `'error'`, và lỗi `PUBLISH`/`SUBSCRIBE` của adapter Socket.IO bị nuốt im lặng.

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
25. Vì sao `watchRedisErrors` chặn `silentEmit` thay vì dùng spy `console.error`?
