# Phase 6 — RabbitMQ + notification-service (consumer đầu tiên)
<!-- replay: base=c3d3bb5 end=4fba247 -->

> **Phase này làm gì.** Thêm **message broker (RabbitMQ)** vào hệ thống và dựng **service thứ tư, `notification-service`**: mỗi khi có tin nhắn mới trong phòng, chat-service chỉ *ghi lại một sự kiện* `message.created` lên RabbitMQ rồi đi tiếp (không chờ); `notification-service` đọc sự kiện đó và gọi một **webhook HTTP ngoài** (giả lập nhà cung cấp push/email) cho từng thành viên khác của phòng — có **retry bền ở broker**, **hàng đợi lỗi (DLQ)**, **chống gửi trùng bằng Redis** và **correlation id** đi xuyên suốt từ gateway tới webhook.
>
> - **Spec:** [`2026-11-08-phase6-rabbitmq-notification-design.md`](../specs/2026-11-08-phase6-rabbitmq-notification-design.md) · **Sổ quyết định lúc làm thật (ledger):** [`2026-11-08-phase6-rabbitmq-notification-ledger.md`](./2026-11-08-phase6-rabbitmq-notification-ledger.md)
> - **Điều kiện đọc trước:** Phase 5 đã xong. Repo (commit nền `c3d3bb5`) có: chat-service ở thư mục gốc (Prisma + Postgres + Redis, REST + presence), `auth-service/` (JWT/JWKS, Phase 4), `gateway/` (proxy REST + WebSocket, Phase 5) và `web/`. Bạn cần biết Node/TypeScript, NestJS cơ bản (module, provider, DI) và khái niệm hàng đợi tin nhắn ở mức "đã nghe nói".
> - **Trạng thái xác minh:** plan này được kiểm chứng bằng công cụ replay (`scripts/plan-replay`): áp dụng từng bước lên commit nền `c3d3bb5`, chạy lệnh thật trên **Postgres, Redis, RabbitMQ 3.12 thật** (không mock), rồi so cây file với commit cuối phase `4fba247`. Lần replay xanh gần nhất: **2026-12-21**.
> - **Cách đọc:** làm lần lượt từ Task 1 đến hết. Mỗi task kết thúc bằng một commit và ở trạng thái xanh. Các hộp "⚠ Lỗi hay gặp" ghi lại những chỗ người đi trước đã vấp (triệu chứng, nguyên nhân gốc, các phương án, vì sao chọn cách sửa) — đừng bỏ qua. **Task 11** là bước *củng cố sau review* (5 lỗ hổng chỉ lộ ra khi soát lại toàn nhánh) — nó là một bước thật phải làm, không phải phụ lục.

---

## 0. Bài toán

**Yêu cầu nghiệp vụ:** khi ai đó gửi tin nhắn trong một phòng, **các thành viên khác** của phòng phải nhận được thông báo (push/email).

**Vì sao không gọi thẳng nhà cung cấp thông báo ngay trong `sendMessage`?**

| Cách làm "ngây thơ" | Hậu quả |
|---|---|
| `sendMessage` gọi webhook ngay trong request | Provider chậm 5 giây → người dùng chờ 5 giây mới thấy tin gửi xong |
| Provider chết → `sendMessage` lỗi | Một dịch vụ phụ làm hỏng chức năng chính (gửi tin) |
| Lưu xong mới gọi, hoặc gọi xong mới lưu | Lỗi giữa chừng thì mất thông báo hoặc gửi trùng |

**Cách của Phase 6 — tách rời bằng message broker:**

- chat-service chỉ **ghi lại sự kiện** "có tin nhắn mới" vào RabbitMQ rồi đi tiếp (không chờ kết quả).
- Một service riêng, **notification-service**, đọc sự kiện từ RabbitMQ và gọi webhook **theo tốc độ của riêng nó**.
- Provider lỗi → notification-service tự retry; chat-service không hề biết, người dùng không bị chậm.

Hệ thống gốc (`realtime-chat-system`) có **4 lỗi thiết kế** ở phần này. Phase 6 làm đúng ngay từ đầu; hầu hết quyết định bên dưới sinh ra từ bốn lỗi đó:

| # | Lỗi của bản gốc | Hậu quả | Cách giải ở Phase 6 | Task |
|---|---|---|---|---|
| 1 | Đặt cờ idempotency **trước** khi gọi webhook | Webhook lỗi mà cờ vẫn còn → lần retry thấy cờ và **bỏ qua** → mất thông báo | `claim` → gọi webhook → đánh dấu `done` **sau khi thành công**; lỗi thì **nhả** cờ | 4, 6 |
| 2 | Không đặt `prefetch` | Broker dồn nhiều message cho consumer cùng lúc → xử lý song song, thứ tự lộn xộn | `prefetch=1` (xử lý tuần tự) | 6 |
| 3 | Retry bằng `setTimeout` trong RAM | Process chết/restart là **mất** mọi retry đang chờ | Retry **bền ở broker**: queue có TTL + dead-letter | 3, 6 |
| 4 | Không có `correlationId` | Không lần được vết một request đi qua nhiều service | `correlationId` đi suốt gateway → chat → event → log → header webhook | 8, 9, 10 |

**Phạm vi — không làm ở phase này:** consumer khác (analytics, search), lọc người nhận theo presence (đang online thì không cần push), web push thật/unread count, provider thật (FCM/email), metrics/alert cho DLQ, đảm bảo *không mất event* khi chat-service crash giữa lúc lưu DB và lúc publish (xem mục "Giới hạn đã biết" — đây là **quyết định có chủ đích**, kèm lý do và phương án đã loại).

---

## 1. Khái niệm cần nắm

Đọc một lượt trước khi code; quay lại tra khi gặp từ lạ. Phần "RabbitMQ" bên dưới là nền cho mọi task.

### 1.1 Các thành phần của RabbitMQ

| Thuật ngữ | Giải thích đời thường | Trong dự án |
|---|---|---|
| **Broker** | Trạm bưu điện trung chuyển thư | Server RabbitMQ (cổng 5672) |
| **Producer / Publisher** | Người gửi thư | chat-service |
| **Consumer** | Người nhận thư | notification-service |
| **Message** | Một lá thư (byte + vài thuộc tính + header) | Event `message.created` dạng JSON |
| **Queue** | Hòm thư; message xếp hàng chờ được lấy | `notifications.work`, … |
| **Exchange** | Bộ phận phân loại ở bưu điện: nhận thư rồi quyết định bỏ vào hòm nào | `chat.events` |
| **Binding** | Quy tắc "thư loại X thì bỏ vào hòm Y" | `notifications.work` ← `chat.events` (key `message.created`) |
| **Routing key** | Nhãn dán trên thư để exchange phân loại | `message.created` |
| **Virtual host (vhost)** | Một "chi nhánh" tách biệt hoàn toàn của broker | `chat_test` (dùng cho test) |
| **Channel** | "Đường ống" nhẹ bên trong một kết nối TCP; mọi lệnh đi qua channel | `createConfirmChannel()` |

Producer **không bao giờ gửi thẳng vào queue** (trừ trường hợp đặc biệt dưới đây): nó gửi vào **exchange**, exchange định tuyến theo binding.

| Loại exchange | Hành vi |
|---|---|
| **topic** | Khớp routing key theo mẫu; **một message có thể vào nhiều queue**. Dùng cho `chat.events`. |
| **default exchange** (tên `""`) | Có sẵn, không xoá được. Mỗi queue tự động được bind vào nó với key = **tên queue**. Gửi vào `""` với key `X` = *đưa thẳng vào queue tên `X`*. |

### 1.2 Giao nhận tin cậy

| Thuật ngữ | Ý nghĩa |
|---|---|
| **ack** | Consumer báo "xử lý xong", broker xoá message |
| **nack (requeue)** | Consumer báo "không xử lý được", trả message về hàng đợi (ngay lập tức) |
| **prefetch(N)** | Broker chỉ giao tối đa N message *chưa ack* cho consumer. `prefetch(1)` = xong cái này mới nhận cái kế |
| **durable** | Queue/exchange còn sau khi broker khởi động lại |
| **persistent** | **Message** được ghi xuống đĩa (cần *cả* queue durable *và* message persistent) |
| **publisher confirm** | Broker xác nhận "tôi đã nhận message bạn publish". Không có confirm thì publish là "bắn rồi quên" |
| **TTL (`x-message-ttl`)** | Message nằm trong queue quá thời gian này thì "hết hạn" |
| **Dead-letter (DLX)** | Khi message *chết* (hết hạn / bị reject / queue đầy), broker tự chuyển nó sang một exchange khác |
| **DLQ** | Dead-Letter Queue — ở dự án này mang nghĩa "hòm đỗ": nơi để message bỏ cuộc, chờ người xem (`notifications.dlq`) |

### 1.3 Khái niệm thiết kế

| Thuật ngữ | Ý nghĩa |
|---|---|
| **Idempotency** | Làm cùng một việc N lần cho kết quả như làm 1 lần. Gửi thông báo 2 lần ≠ idempotent, nên cần cơ chế chặn |
| **At-least-once** | Đảm bảo message được xử lý **ít nhất một lần** (có thể trùng, không mất). Đối lập: at-most-once (có thể mất, không trùng) |
| **Poison message** | Message hỏng, xử lý kiểu gì cũng lỗi; cứ retry vô hạn sẽ kẹt cả queue |
| **Correlation ID** | Một mã dán vào request từ đầu và đi theo nó qua mọi service, để tìm lại toàn bộ log của 1 request |
| **Application context (NestJS)** | Chạy DI container của NestJS **mà không mở HTTP server** — hợp với service chỉ làm consumer |
| **Webhook** | Một URL HTTP của hệ thống khác; có sự kiện thì bạn `POST` tới đó. Ở đây đóng vai provider push/email giả lập |

---

## 2. Bức tranh tổng thể

```
 Client
   │  POST /rooms/:id/messages   (header X-Correlation-Id: tùy chọn)
   ▼
 ┌─────────┐  forward + đảm bảo có X-Correlation-Id      ┌──────────────┐
 │ gateway │ ───────────────────────────────────────────►│ chat-service │
 └─────────┘                                             └──────┬───────┘
                                                                │ 1. lưu message vào Postgres
                                                                │ 2. publish Redis (realtime, có từ trước)
                                                                │ 3. publish event  (KHÔNG chờ)
                                                                ▼
                                                      ┌─────────────────┐
                                                      │ exchange        │
                                                      │ chat.events     │  (topic)
                                                      └────────┬────────┘
                                                               │ binding: message.created
                                                               ▼
                                                    ┌────────────────────┐
                                                    │ notifications.work │◄─────────────┐
                                                    └─────────┬──────────┘              │ hết TTL
                                                              │ consume, prefetch=1     │ (dead-letter qua
                                                              ▼                         │  default exchange)
                                              ┌──────────────────────────────┐          │
                                              │ notification-service         │   ┌──────┴────────────┐
                                              │  với MỖI recipient:          │   │ notifications     │
                                              │   claim (Redis)              │   │  .retry.1  (5s)   │
                                              │   POST webhook               │   │  .retry.2  (30s)  │
                                              │   done  / release            │   │  .retry.3  (5m)   │
                                              └───┬──────────────┬───────────┘   └──────▲────────────┘
                                                  │              │ có recipient lỗi      │
                                                  │              └───────────────────────┘
                                                  │ hết 3 lượt retry / event hỏng / lỗi dai dẳng
                                                  ▼
                                          ┌────────────────────┐
                                          │ notifications.dlq  │ (không ai đọc, chờ người xử lý)
                                          └────────────────────┘
```

**Cây thư mục sau Phase 6** (phần mới; `node_modules/`, `dist/`, `.env*` không nằm trong git):

```
docker-compose.yml                         # + service rabbitmq (đường Docker)
scripts/test-infra.sh                      # + cài/khởi động RabbitMQ native, vhost chat_test, user chat/chat
scripts/smoke-phase6.sh  scripts/smoke-sink.js
tsconfig.json  tsconfig.build.json         # loại notification-service khỏi chat-service
test/amqp.ts  test/jest.env.ts             # helper test RabbitMQ cho chat-service

src/messaging/                             # chat-service: người GỬI event
  events.ts  correlation.ts  event.publisher.ts  messaging.module.ts   (+ *.spec.ts)
src/rooms/rooms.service.ts  rooms.controller.ts   # sendMessage publish event + đọc X-Correlation-Id

gateway/src/common/correlation.ts          # sinh/giữ X-Correlation-Id
gateway/src/proxy/proxy.controller.ts  gateway/src/realtime/{events.gateway,internal-chat.client}.ts

notification-service/                      # project NestJS mới (application context, không HTTP)
  package.json  tsconfig*.json  nest-cli.json  jest.config.js
  test/{jest.env,redis-cleanup,broker,webhook-sink,harness}.ts
  src/main.ts  app.module.ts  config.ts  config.module.ts
  src/broker/{event.schema,topology,broker.service}.ts
  src/redis/redis.module.ts
  src/idempotency/idempotency.service.ts
  src/delivery/webhook.client.ts
  src/consumer/notification.consumer.ts
```

**Nhịp TDD của plan:** Task 1 là hạ tầng/scaffold (chưa có logic để test). Task 2–10 làm theo RED → GREEN → commit (Task 7 chủ yếu là bước *chứng minh* các tính chất vận hành đã thiết kế: chỉ một test đỏ, do harness — xem ghi chú ở đó). Task 11 là củng cố sau review (RED → GREEN cho các lỗ hổng có thể tái hiện bằng test). Task 12 là smoke test chạy cả hệ thống thật. Task 13 là nghiệm thu.

**Thứ tự các task và vì sao:** Task 2–5 dựng các "viên gạch" nhỏ của consumer (config + schema, broker, idempotency, webhook), mỗi viên có test riêng; Task 6 ráp thành consumer hoàn chỉnh; Task 7 chứng minh nó sống sót khi tắt/reconnect; Task 8–9 làm phía chat-service (người gửi event); Task 10 làm gateway (đầu chuỗi correlation id).

---

## 3. Quy ước & ràng buộc (không được phá)

- **I/O thật, không mock.** Test chạy trên RabbitMQ, Redis, Postgres, HTTP thật. Ngoại lệ có chủ đích và có tên: **webhook sink** — một HTTP server thật chạy local nhưng *lập trình được lỗi* (trả 500, trễ, ngắt kết nối). Nó là hạ tầng test ở tầng mạng, tương tự JWKS server của Phase 4.
- **Event `message.created` phiên bản 1**, JSON, routing key `message.created`, exchange `chat.events` (topic, durable). Trường: `eventId`, `type`, `version: 1`, `occurredAt`, `correlationId`, `data { messageId, roomId, senderId, preview (≤100 ký tự), recipientIds[] }`.
- **`correlationId` chỉ nhận ký tự `[A-Za-z0-9._-]`, dài 1–128.** Giá trị này đi vào log và header HTTP; không lọc là mở cửa cho log/header injection.
- **Sự cố của broker không bao giờ được làm hỏng hay làm chậm việc gửi tin nhắn của người dùng** (publish = best-effort, không `await` trong request).
- **At-least-once + idempotency:** thà gửi trùng (có chống trùng) còn hơn mất; không bao giờ ack trước khi việc chuyển tiếp đã được broker xác nhận.
- Redis: notification-service dùng **db 2**; chat-service/gateway dùng db 1; không bao giờ flush db 0.
- Test của notification-service chạy **tuần tự** (`maxWorkers: 1`) vì chung một vhost RabbitMQ và một Redis db.
- **Ghim phiên bản dependency chính xác** (không `^`/`~`). Đặc biệt `amqplib` ghim `0.10.9` (xem hộp lỗi ở Task 1).
- `rabbitmqctl close_all_connections` luôn kèm `--vhost chat_test` (xem hộp lỗi ở Task 3).
- Code, tên file, lệnh và comment trong code viết tiếng Anh ngắn gọn; giải thích bằng tiếng Việt. **Không** thêm dòng `Co-Authored-By` vào commit khi làm theo plan này.

---

## 4. Chuẩn bị môi trường

### 4.1 Công cụ

| Công cụ | Phiên bản | Ghi chú |
|---|---|---|
| Node.js | **20 LTS trở lên** (plan được replay trên Node 22) | Cần `fetch` + `AbortSignal.timeout` có sẵn (Node ≥ 18). |
| npm | 10.x | |
| PostgreSQL | **16** | Các DB `chat_dev`, `chat_test`, `auth_dev`, `auth_test` (đã có từ các phase trước). |
| Redis | 7 | Cổng 6379; db 0 = dev, db 1 = test chat/gateway, **db 2 = test notification-service**. |
| **RabbitMQ** | **3.12** (replay trên 3.12.1) | Mới ở phase này. Cổng AMQP 5672. |

Bạn đang đứng ở **thư mục gốc repo, tại commit nền `c3d3bb5`**. Mọi lệnh dưới đây chạy từ thư mục gốc.

```bash run match="rabbitmq|RabbitMQ|3\.1"
node -e 'const [major] = process.versions.node.split(".").map(Number); if (major < 20) { console.error("need Node >= 20, got " + process.version); process.exit(1); }'
npm --version
rabbitmqctl version
```

> Lệnh `rabbitmqctl version` chỉ in phiên bản của công cụ CLI nên chạy được cả khi broker chưa khởi động. Nếu máy bạn chưa có RabbitMQ, đường native ở 4.2 (qua `scripts/test-infra.sh` sau Task 1) sẽ tự cài bằng `apt-get`.

### 4.2 Hạ tầng — hai đường

**Đường A — Docker (minh hoạ, máy của bạn nếu có Docker).** Ở Task 1 ta thêm service `rabbitmq` vào `docker-compose.yml`; khi đó:

```bash
docker compose up -d postgres-dev postgres-test postgres-auth-dev postgres-auth-test redis rabbitmq
docker compose ps        # tất cả phải running; rabbitmq có healthcheck (rabbitmq-diagnostics ping)
# UI quản trị RabbitMQ: http://localhost:15672  (user chat / mật khẩu chat)
```

Image `rabbitmq:3-management` được cấu hình sẵn user `chat`/`chat` và vhost mặc định `chat_test`, nên đường Docker không cần `rabbitmqctl add_vhost`.

**Đường B — Linux native (đường replay chạy thật).** Postgres và Redis đã có từ các phase trước và được dựng bởi `./scripts/test-infra.sh`. Script này **idempotent** (chạy lại không lỗi) và ở Task 1 ta mở rộng nó để cài + khởi động RabbitMQ, tạo vhost `chat_test` và user `chat`. Bây giờ chạy phiên bản hiện có (Postgres + Redis + các file `.env.test` của chat-service và auth-service):

```bash run match="redis:6379 ready"
./scripts/test-infra.sh
```

### 4.3 Dependency và cơ sở dữ liệu của các project đã có

Phase này đụng tới chat-service (thư mục gốc) và `gateway/`, nên hai project đó (cùng `auth-service/`, cần cho smoke test) phải cài sẵn dependency, sinh Prisma Client và áp migration lên DB test. (`web/` chỉ cần ở Task 12 nên cài ở đó.)

```bash run timeout=900
npm ci
npx prisma generate
npx dotenv -e .env.test -- prisma migrate reset --force --skip-generate --skip-seed
(cd gateway && npm ci)
(cd auth-service && npm ci && npx prisma generate && npx dotenv -e .env.test -- prisma migrate reset --force --skip-generate --skip-seed)
```

> **Vì sao `migrate reset` thay vì `npm run prisma:migrate:test` (`migrate deploy`)?** `migrate reset` xoá sạch rồi áp lại **toàn bộ** migration lên DB **test** (`.env.test` — không bao giờ lên DB dev). Một database test dùng lại nhiều lần có thể còn dữ liệu cũ, và khi đó `migrate deploy` có thể từ chối: migration `20261105000000_drop_user_tables_and_fks` của Phase 4 cố ý dừng với lỗi `Refusing to drop "User": it still has rows. Migrate users to auth_db first…` nếu bảng `User` còn dòng. Đây là chốt an toàn *đúng* cho dữ liệu thật, nhưng với DB test thì ta muốn bắt đầu từ trạng thái sạch. Cờ `--skip-generate` vì ta vừa chạy `prisma generate`; `--skip-seed` vì dự án không có seed.

Kiểm tra nhanh nền đang sạch trước khi thêm gì (cả hai phải im lặng):

```bash run
npx tsc --noEmit
(cd gateway && npx tsc --noEmit)
```

---

## Task 1: Hạ tầng RabbitMQ và khung `notification-service`

**Mục tiêu.** Có RabbitMQ chạy được (native + Docker), có project `notification-service/` **rỗng nhưng biên dịch được**, và chat-service có sẵn thư viện + helper để test với RabbitMQ thật. **Vì sao ở lúc này:** mọi task sau đều cần broker thật (plan cấm mock broker). Nếu không dựng trước, từng task sẽ tự xoay xở môi trường và lệch nhau; chưa có logic nên chưa có gì để TDD.

**File:** Sửa `scripts/test-infra.sh`, `docker-compose.yml`, `package.json`, `tsconfig.json`, `tsconfig.build.json`, `test/jest.env.ts`; Tạo `test/amqp.ts`, `notification-service/{package.json, tsconfig.json, tsconfig.build.json, nest-cli.json, jest.config.js, test/jest.env.ts, test/redis-cleanup.ts, src/app.module.ts, src/main.ts}`.

**Hợp đồng tạo ra:**
- RabbitMQ ở `localhost:5672`, vhost `chat_test`, user `chat`/`chat` (quyền đầy đủ **chỉ trong vhost đó**). URL: `amqp://chat:chat@localhost:5672/chat_test`.
- `notification-service/.env.test` (Redis **db 2**) và dòng `AMQP_URL` trong `.env.test` của chat-service.
- `test/amqp.ts` (chat-service): `amqpUrl()`, `resetExchange()`, `listenForEvents()` — dùng ở Task 8–9.
- Project `notification-service` có `npm test` (Jest, tuần tự), `npm run build`, `npx tsc --noEmit`.

### Bước 1 — `scripts/test-infra.sh`: thêm RabbitMQ (đường native)

Script này (từ Phase 3) dựng Postgres + Redis native và sinh các `.env.test`. Ta thêm ba việc: **cài/khởi động RabbitMQ**, **tạo vhost + user**, **sinh `.env.test` có `AMQP_URL`** (cho chat-service và cho `notification-service`).

**Ghi đè file** `scripts/test-infra.sh`:

```bash file=scripts/test-infra.sh exec
#!/usr/bin/env bash
# Start native Postgres + Redis for tests when Docker is unavailable.
# Idempotent. Creates .env.test if missing. Usage: ./scripts/test-infra.sh
set -euo pipefail

PG_PORT="${PG_PORT:-5432}"
REDIS_PORT="${REDIS_PORT:-6379}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

if ! pg_isready -q -p "$PG_PORT"; then
  service postgresql start >/dev/null 2>&1 || pg_ctlcluster "$(ls /usr/lib/postgresql | tail -1)" main start
  for _ in $(seq 1 20); do pg_isready -q -p "$PG_PORT" && break; sleep 0.5; done
fi

su postgres -c "psql -p $PG_PORT -qtc \"ALTER USER postgres PASSWORD 'postgres'\"" >/dev/null
for db in chat_dev chat_test auth_dev auth_test; do
  su postgres -c "psql -p $PG_PORT -tAc \"SELECT 1 FROM pg_database WHERE datname='$db'\"" | grep -q 1 \
    || su postgres -c "createdb -p $PG_PORT $db"
done

if ! redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1; then
  redis-server --port "$REDIS_PORT" --daemonize yes --save "" --dir /tmp >/dev/null
  for _ in $(seq 1 20); do redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1 && break; sleep 0.25; done
fi

if ! command -v rabbitmq-server >/dev/null 2>&1; then
  DEBIAN_FRONTEND=noninteractive apt-get install -y rabbitmq-server >/dev/null
fi
if ! rabbitmqctl status >/dev/null 2>&1; then
  rabbitmq-server -detached >/dev/null 2>&1 || true
  for _ in $(seq 1 30); do rabbitmqctl await_startup --timeout 5 >/dev/null 2>&1 && break; sleep 2; done
fi
rabbitmqctl list_vhosts -q | grep -qx chat_test || rabbitmqctl add_vhost chat_test >/dev/null
rabbitmqctl list_users -q | awk '{print $1}' | grep -qx chat || rabbitmqctl add_user chat chat >/dev/null
rabbitmqctl set_permissions -p chat_test chat ".*" ".*" ".*" >/dev/null

if [ ! -f "$ROOT/.env.test" ]; then
  cat > "$ROOT/.env.test" <<ENV
DATABASE_URL="postgresql://postgres:postgres@localhost:${PG_PORT}/chat_test"
REDIS_URL="redis://localhost:${REDIS_PORT}/1"
ENV
fi

grep -q '^AMQP_URL=' "$ROOT/.env.test" || echo 'AMQP_URL="amqp://chat:chat@localhost:5672/chat_test"' >> "$ROOT/.env.test"

mkdir -p "$ROOT/notification-service"
if [ ! -f "$ROOT/notification-service/.env.test" ]; then
  cat > "$ROOT/notification-service/.env.test" <<ENV
AMQP_URL="amqp://chat:chat@localhost:5672/chat_test"
REDIS_URL="redis://localhost:${REDIS_PORT}/2"
ENV
fi

if [ ! -f "$ROOT/auth-service/.env.test" ]; then
  cat > "$ROOT/auth-service/.env.test" <<ENV
DATABASE_URL="postgresql://postgres:postgres@localhost:${PG_PORT}/auth_test"
ENV
fi

if [ ! -f "$ROOT/auth-service/.env" ]; then
  {
    echo "DATABASE_URL=\"postgresql://postgres:postgres@localhost:${PG_PORT}/auth_dev\""
    "$ROOT/scripts/gen-jwt-keys.sh"
  } > "$ROOT/auth-service/.env"
fi

echo "postgres:${PG_PORT} redis:${REDIS_PORT} rabbitmq:5672 ready"
```

1. *Nghĩa là gì:* `rabbitmq-server -detached` chạy broker nền; `rabbitmqctl await_startup` chờ nó sẵn sàng; `add_vhost chat_test` tạo một "chi nhánh" riêng; `add_user chat chat` tạo tài khoản test; `set_permissions -p chat_test chat ".*" ".*" ".*"` cho user đó quyền *configure / write / read* — ba regex `.*` nghĩa là tạo-xoá queue, publish và consume tự do — **chỉ trong vhost `chat_test`**.
2. *Vì sao cần:* test chạy trong vhost riêng nên không đụng dữ liệu broker dùng cho việc khác; tài khoản test không có quyền ở vhost `/`.
3. *Vì sao chọn cách này:* mỗi lệnh có `grep -q`/`command -v` kiểm tra trước nên script **idempotent**; quyền `.*` chấp nhận được vì đây là tài khoản test cục bộ (production phải thu hẹp — xem "Giới hạn đã biết"). `notification-service/.env.test` trỏ **Redis db 2**: test dọn Redis bằng `flushdb`, nên mỗi project một db để không xoá dữ liệu của nhau (chat-service và gateway dùng db 1).
4. *Hoạt động thế nào:* chạy script → (cài nếu thiếu) → khởi động broker nếu `rabbitmqctl status` chưa chạy → bảo đảm vhost/user/quyền → sinh các file `.env.test` nếu chưa có → in `postgres:… redis:… rabbitmq:5672 ready`.

### Bước 2 — `docker-compose.yml`: service `rabbitmq` (đường Docker)

Cho người dùng Docker thay vì cài RabbitMQ native.

**Sửa file** `docker-compose.yml`:

```edit file=docker-compose.yml
<<<<<<< SEARCH
    image: redis:7-alpine
    ports:
      - "6379:6379"
volumes:
  pgdata_dev:
  pgdata_test:
=======
    image: redis:7-alpine
    ports:
      - "6379:6379"
  rabbitmq:
    image: rabbitmq:3-management
    environment:
      RABBITMQ_DEFAULT_USER: chat
      RABBITMQ_DEFAULT_PASS: chat
      RABBITMQ_DEFAULT_VHOST: chat_test
    ports:
      - "5672:5672"
      - "15672:15672"
    healthcheck:
      test: ["CMD", "rabbitmq-diagnostics", "-q", "ping"]
      interval: 10s
      timeout: 5s
      retries: 10
volumes:
  pgdata_dev:
  pgdata_test:
>>>>>>> REPLACE
```

Image `rabbitmq:3-management` có UI ở cổng 15672; user và vhost đặt qua biến môi trường; `healthcheck` (`rabbitmq-diagnostics -q ping`) để service khác biết khi nào broker sẵn sàng. (Container này không có Docker nên replay không chạy đường này — nó đứng ở đây để người dùng Docker làm được cùng một thứ.)

### Bước 3 — Thư viện `amqplib` cho chat-service (ghim phiên bản) và loại `notification-service` khỏi tsconfig gốc

Thêm hai dependency vào `package.json` gốc, **ghim chính xác** (không `^`):

**Sửa file** `package.json`:

```edit file=package.json
<<<<<<< SEARCH
    "@prisma/client": "^5.20.0",
=======
    "@prisma/client": "^5.20.0",
    "amqplib": "0.10.9",
>>>>>>> REPLACE
<<<<<<< SEARCH
    "@types/express": "^4.17.21",
=======
    "@types/amqplib": "0.10.8",
    "@types/express": "^4.17.21",
>>>>>>> REPLACE
```

Repo gồm nhiều project độc lập nằm chung thư mục (`gateway`, `auth-service`, `web`, …). `tsconfig.json` ở gốc là của chat-service; nếu không `exclude`, `tsc` của chat-service sẽ cố biên dịch cả code của service mới. Làm như các project anh em:

**Sửa file** `tsconfig.json`:

```edit file=tsconfig.json
<<<<<<< SEARCH
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true
  },
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway"]
}
=======
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true
  },
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service"]
}
>>>>>>> REPLACE
```

**Sửa file** `tsconfig.build.json`:

```edit file=tsconfig.build.json
<<<<<<< SEARCH
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "**/*spec.ts", "test"]
}
=======
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service", "**/*spec.ts", "test"]
}
>>>>>>> REPLACE
```

### Bước 4 — Helper test RabbitMQ cho chat-service

`test/jest.env.ts` đặt URL mặc định cho test; `test/amqp.ts` có hai hàm cho test *publish* ở Task 8–9.

**Sửa file** `test/jest.env.ts`:

```edit file=test/jest.env.ts
<<<<<<< SEARCH

// Tests always use Redis database 1 so they can never touch dev data in db 0.
process.env.REDIS_URL ??= 'redis://localhost:6379/1';
=======

// Tests always use Redis database 1 so they can never touch dev data in db 0.
process.env.REDIS_URL ??= 'redis://localhost:6379/1';

// Real RabbitMQ (vhost chat_test) unless configured otherwise.
process.env.AMQP_URL ??= 'amqp://chat:chat@localhost:5672/chat_test';
>>>>>>> REPLACE
```

**Tạo file** `test/amqp.ts`:

```typescript file=test/amqp.ts
import * as amqp from 'amqplib';

export const EXCHANGE = 'chat.events';

export function amqpUrl(): string {
  return process.env.AMQP_URL!;
}

/** Deletes the exchange so each spec starts from a clean broker state. */
export async function resetExchange(): Promise<void> {
  const connection = await amqp.connect(amqpUrl());
  const channel = await connection.createChannel();
  await channel.deleteExchange(EXCHANGE).catch(() => undefined);
  await connection.close().catch(() => undefined);
}

export interface EventListener {
  messages: amqp.ConsumeMessage[];
  close(): Promise<void>;
}

/**
 * Binds an exclusive auto-delete queue to chat.events for `message.created` and records
 * everything published (a stand-in for "some consumer").
 */
export async function listenForEvents(): Promise<EventListener> {
  const connection = await amqp.connect(amqpUrl());
  const channel = await connection.createChannel();
  await channel.assertExchange(EXCHANGE, 'topic', { durable: true });
  const { queue } = await channel.assertQueue('', { exclusive: true, autoDelete: true });
  await channel.bindQueue(queue, EXCHANGE, 'message.created');
  const messages: amqp.ConsumeMessage[] = [];
  await channel.consume(
    queue,
    (msg) => {
      if (msg) {
        messages.push(msg);
        channel.ack(msg);
      }
    },
    { noAck: false },
  );
  return {
    messages,
    close: async () => {
      await connection.close().catch(() => undefined);
    },
  };
}
```

1. *Nghĩa là gì:* `resetExchange()` xoá exchange `chat.events` để mỗi spec bắt đầu từ trạng thái sạch (xoá exchange kéo theo xoá binding; **queue và message trong queue vẫn còn**). `listenForEvents()` dựng một **consumer giả**: queue tạm `exclusive` + `autoDelete` (tên do broker sinh), bind vào `chat.events` với key `message.created`, ghi mọi message nhận được vào mảng `messages`.
2. *Vì sao cần:* để hỏi "chat-service có publish đúng event không?" mà không cần dựng notification-service. Queue tự biến mất khi đóng connection nên không để rác.
3. *Vì sao chọn cách này:* một consumer thật trên broker thật kiểm tra được cả định tuyến, không chỉ "hàm đã được gọi".
4. *Hoạt động thế nào:* message tới **bất đồng bộ** — test phải `waitFor(() => listener.messages.length === 1)` rồi mới đọc, không đọc ngay.

### Bước 5 — Scaffold `notification-service/`

`package.json` với phiên bản **ghim chính xác** (số lấy từ lockfile của commit cuối phase):

**Tạo file** `notification-service/package.json`:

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

Các file cấu hình — copy từ `auth-service` để thống nhất giữa các service (không giải thích lại từng dòng: chúng giống hệt các project anh em):

**Tạo file** `notification-service/tsconfig.json`:

```json file=notification-service/tsconfig.json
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

**Tạo file** `notification-service/tsconfig.build.json`:

```json file=notification-service/tsconfig.build.json
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "**/*spec.ts", "test", "scripts"]
}
```

**Tạo file** `notification-service/nest-cli.json`:

```json file=notification-service/nest-cli.json
{
  "$schema": "https://json.schemastore.org/nest-cli",
  "collection": "@nestjs/schematics",
  "sourceRoot": "src"
}
```

`jest.config.js` khác một chỗ quan trọng: `maxWorkers: 1`.

**Tạo file** `notification-service/jest.config.js`:

```javascript file=notification-service/jest.config.js
module.exports = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  rootDir: '.',
  roots: ['<rootDir>/src'],
  testRegex: '.*\\.spec\\.ts$',
  setupFiles: ['<rootDir>/test/jest.env.ts'],
  testTimeout: 20000,
  // Specs share one RabbitMQ vhost and one Redis database; run files serially.
  maxWorkers: 1,
};
```

- *Vì sao `maxWorkers: 1`:* các file spec dùng chung **một vhost RabbitMQ** và **một Redis db**; chạy song song sẽ xoá/tạo lại queue của nhau → test đỏ ngẫu nhiên. Chạy tuần tự là cách rẻ nhất để giữ test xác định (đổi lại chậm hơn — chấp nhận).

`test/jest.env.ts` nạp `.env.test` và đặt mặc định (`??=` = chỉ gán khi chưa có); `test/redis-cleanup.ts` có chốt an toàn không flush db 0:

**Tạo file** `notification-service/test/jest.env.ts`:

```typescript file=notification-service/test/jest.env.ts
import { config } from 'dotenv';
import { resolve } from 'path';

config({ path: resolve(__dirname, '../.env.test') });

process.env.AMQP_URL ??= 'amqp://chat:chat@localhost:5672/chat_test';
// db 2: notification-service tests never touch the db 1 used by chat-service/gateway specs.
process.env.REDIS_URL ??= 'redis://localhost:6379/2';
```

**Tạo file** `notification-service/test/redis-cleanup.ts`:

```typescript file=notification-service/test/redis-cleanup.ts
import Redis from 'ioredis';

/** Flushes the test Redis database. Refuses to run against db 0. */
export async function cleanRedis(redis: Redis): Promise<void> {
  if ((redis.options.db ?? 0) === 0) {
    throw new Error('Refusing to flush Redis db 0; tests must use REDIS_URL with /2');
  }
  await redis.flushdb();
}
```

`src/app.module.ts` và `src/main.ts` **chỉ là chỗ giữ chỗ** — Task 6 và Task 7 sẽ thay. `main.ts` dùng `createApplicationContext` (không phải `create`): service này **không có HTTP**, chỉ là consumer. Dòng `import 'reflect-metadata'` ở đầu `main.ts` cần để NestJS đọc metadata của decorator và phải nạp **trước** các class có decorator.

**Tạo file** `notification-service/src/app.module.ts`:

```typescript file=notification-service/src/app.module.ts
import { Module } from '@nestjs/common';

@Module({})
export class AppModule {}
```

**Tạo file** `notification-service/src/main.ts`:

```typescript file=notification-service/src/main.ts
import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.createApplicationContext(AppModule);
  app.enableShutdownHooks();
}
bootstrap();
```

### Bước 6 — Dựng hạ tầng, cài dependency, kiểm tra

Chạy script hai lần để chứng minh nó idempotent, rồi kiểm tra vhost/user và các file `.env.test`:

```bash run match="rabbitmq:5672 ready"
./scripts/test-infra.sh
./scripts/test-infra.sh
rabbitmqctl list_vhosts -q | grep -x chat_test
rabbitmqctl list_users -q | awk '{print $1}' | grep -x chat
grep AMQP_URL .env.test notification-service/.env.test
```

Cài dependency của chat-service (thêm `amqplib`) và của `notification-service`, rồi kiểm tra hai project cùng biên dịch được **độc lập**:

```bash run timeout=900
npm install
npx tsc --noEmit
cd notification-service && npm install && npx tsc --noEmit && npx jest --passWithNoTests
```

- `--passWithNoTests`: chưa có test nào vẫn tính là pass.
- `tsc --noEmit` ở gốc phải vẫn sạch: chứng minh `exclude` hoạt động và chat-service chưa hỏng.

Cuối cùng, không được có kết nối rò rỉ (danh sách phải rỗng — `-q` bỏ dòng tiêu đề):

```bash run
test -z "$(rabbitmqctl list_connections -q -p chat_test)"
```

### Bước 7 — Commit

```bash run
git add -A && git commit -qm "chore: add RabbitMQ test infra and scaffold notification-service"
```

### ⚠ Lỗi hay gặp: `npm install amqplib` (không ghim) kéo bản 2.x

- **Triệu chứng.** Bạn chạy `npm install amqplib` (không số phiên bản) và `package.json` ghi `"amqplib": "^2.x"`. Ledger của lần làm thật ghi đúng điều này (P6-R8): "root `npm install amqplib` resolved to 2.x". Tại thời điểm viết plan, `npm view amqplib dist-tags` cho `latest = 2.4.4`.
- **Nguyên nhân gốc.** `amqplib` đã nhảy major từ 0.10.x lên 2.x (2.x có `exports` map, tự đi kèm file kiểu `index.d.ts`, thêm API kết nối tự phục hồi…), trong khi **code của phase này được viết và kiểm chứng trên 0.10** cùng `@types/amqplib@0.10.8`. Dấu `^` trên bản `0.10.x` không kéo lên 2.x, nhưng **không có số phiên bản** thì npm lấy `latest`.
- **Các phương án.**
  - **A. Dùng khoảng `^0.10.9`** (cách làm lúc đầu). Với bản `0.x`, `^0.10.9` chỉ nhận `>=0.10.9 <0.11.0`, nên an toàn về major; nhưng vẫn cho phép các bản vá 0.10.x khác nhau giữa các lần cài.
  - **B. Ghim chính xác `0.10.9`** (cả `@types/amqplib@0.10.8`) — bản đã chạy khi viết plan. Mọi người cài ra đúng một thứ.
  - **C. Nâng lên 2.x** và bỏ `@types/amqplib`. Hướng tương lai hợp lý, nhưng là việc nâng cấp thư viện riêng, phải test lại toàn bộ hành vi reconnect/cancel — ngoài phạm vi Phase 6.
- **Chọn gì & vì sao.** **B**, theo quy tắc ghim phiên bản của README. Đây là lý do tái lập được (cùng bản với người đi trước), không phải vì ta đã thấy 2.x làm hỏng code: khi thử ghim 2.4.4 cho `notification-service`, cả 77 test vẫn xanh. Nếu muốn lên 2.x, hãy coi đó là một phase/nhiệm vụ riêng.
- **Cách sửa.** Hai dòng trong khối `edit` ở Bước 3 (root) và `@@PKG` ở Bước 5 (notification-service).
- **Cách kiểm chứng.** `grep '"amqplib"' package.json notification-service/package.json` phải ra `0.10.9`, không có `^`.

---

## Task 2: Cấu hình (`loadConfig`) và kiểm tra hình dạng event (`parseEvent`)

**Mục tiêu.** Hai viên gạch nền của consumer: (1) đọc cấu hình từ biến môi trường **an toàn** (sai là dừng ngay), (2) kiểm tra message nhận từ RabbitMQ có đúng định dạng `message.created` v1 không. **Vì sao ở lúc này:** các task sau (broker, idempotency, webhook, consumer) đều nhận cấu hình và đều cần một event đã được kiểm tra; cả hai là hàm thuần nên TDD rất gọn.

**File:** Tạo `notification-service/src/config.ts`, `config.spec.ts`, `src/broker/event.schema.ts`, `event.schema.spec.ts`.

**Hợp đồng tạo ra:**
- `CONFIG` (token DI, một `Symbol`), `interface NotificationConfig`, `loadConfig(env = process.env): NotificationConfig`.
- `parseEvent(content: Buffer): ParseResult` — *không bao giờ throw*; trả `{ ok: true, event }` hoặc `{ ok: false, reason: 'invalid-json' | 'invalid-schema' | 'unsupported-version' }`.
- `MessageCreatedEvent` (kiểu của event).

### Bước 1 — Test cấu hình trước (RED)

Test kiểm bốn điều: mặc định đúng; ghi đè từ env (kể cả khoảng trắng trong danh sách TTL); thiếu biến **bắt buộc** thì báo lỗi nêu đúng tên biến; `RETRY_TTL_MS` sai hình dạng (thiếu/thừa phần tử, không phải số, bằng 0, số âm) đều bị từ chối. Case cuối đặc biệt quan trọng: nếu chỉ có 2 phần tử thì `notifications.retry.3` ở Task 3 sẽ nhận TTL `undefined` — một lỗi *âm thầm*, nên phải chặn ngay tại cửa cấu hình.

**Tạo file** `notification-service/src/config.spec.ts`:

```typescript file=notification-service/src/config.spec.ts
import { loadConfig } from './config';

const base = { AMQP_URL: 'amqp://x', PUSH_WEBHOOK_URL: 'http://hook' };

describe('loadConfig', () => {
  it('applies defaults', () => {
    const c = loadConfig(base);

    expect(c).toMatchObject({
      amqpUrl: 'amqp://x',
      pushWebhookUrl: 'http://hook',
      redisUrl: 'redis://localhost:6379',
      retryTtlMs: [5000, 30000, 300000],
      webhookTimeoutMs: 3000,
      processingTtlMs: 60000,
      doneTtlSec: 604800,
      reconnectDelayMs: 1000,
    });
  });

  it('reads overrides from env', () => {
    const c = loadConfig({
      ...base,
      REDIS_URL: 'redis://r:1/2',
      RETRY_TTL_MS: '100, 200,300',
      WEBHOOK_TIMEOUT_MS: '500',
    });

    expect(c.redisUrl).toBe('redis://r:1/2');
    expect(c.retryTtlMs).toEqual([100, 200, 300]);
    expect(c.webhookTimeoutMs).toBe(500);
  });

  it.each([
    ['AMQP_URL', { PUSH_WEBHOOK_URL: 'http://hook' }],
    ['PUSH_WEBHOOK_URL', { AMQP_URL: 'amqp://x' }],
  ])('throws when %s is missing', (name, env) => {
    expect(() => loadConfig(env)).toThrow(new RegExp(name));
  });

  it.each(['1,2', '1,2,3,4', 'a,b,c', '1,0,3', '1,-2,3'])('rejects RETRY_TTL_MS=%s', (value) => {
    expect(() => loadConfig({ ...base, RETRY_TTL_MS: value })).toThrow(/RETRY_TTL_MS/);
  });
});
```

```bash run cwd=notification-service expect=fail match="Cannot find module './config'"
npx jest src/config
```

**Vì sao đỏ.** Chưa có `src/config.ts`, ts-jest báo `TS2307: Cannot find module './config' or its corresponding type declarations`.

### Bước 2 — Viết `config.ts` (GREEN)

**Tạo file** `notification-service/src/config.ts`:

```typescript file=notification-service/src/config.ts
export const CONFIG = Symbol('NOTIFICATION_CONFIG');

export interface NotificationConfig {
  amqpUrl: string;
  redisUrl: string;
  pushWebhookUrl: string;
  /** Fixed TTL of retry queues 1..3 (ms). */
  retryTtlMs: [number, number, number];
  webhookTimeoutMs: number;
  /** How long a `processing` idempotency claim survives a crashed worker (ms). */
  processingTtlMs: number;
  /** How long `done`/`rejected` idempotency marks are kept (s). */
  doneTtlSec: number;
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

function parseRetryTtls(raw: string | undefined): [number, number, number] {
  if (!raw) return [5000, 30000, 300000];
  const parts = raw.split(',').map((p) => Number(p.trim()));
  if (parts.length !== 3 || parts.some((n) => !Number.isInteger(n) || n <= 0)) {
    throw new Error('RETRY_TTL_MS must be three comma-separated positive integers');
  }
  return parts as [number, number, number];
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): NotificationConfig {
  return {
    amqpUrl: required(env, 'AMQP_URL'),
    redisUrl: env.REDIS_URL ?? 'redis://localhost:6379',
    pushWebhookUrl: required(env, 'PUSH_WEBHOOK_URL'),
    retryTtlMs: parseRetryTtls(env.RETRY_TTL_MS),
    webhookTimeoutMs: positiveInt(env, 'WEBHOOK_TIMEOUT_MS', 3000),
    processingTtlMs: positiveInt(env, 'PROCESSING_TTL_MS', 60000),
    doneTtlSec: positiveInt(env, 'DONE_TTL_SEC', 604800),
    reconnectDelayMs: positiveInt(env, 'RECONNECT_DELAY_MS', 1000),
  };
}
```

1. *Nghĩa là gì:* `loadConfig` biến các biến môi trường (`AMQP_URL`, `PUSH_WEBHOOK_URL` bắt buộc; còn lại có mặc định) thành một object có kiểu. `retryTtlMs` là bộ ba `[5000, 30000, 300000]` mặc định (5 giây / 30 giây / 5 phút).
2. *Vì sao cần:* **fail-fast** — cấu hình sai thì dừng ngay lúc khởi động với thông báo rõ (`AMQP_URL is required`), tốt hơn chạy rồi lỗi khó hiểu sau đó. Các TTL cấu hình được để **test dùng giá trị ngắn** (200/400/600 ms) thay vì chờ 5 phút.
3. *Vì sao chọn cách này:* nhận `env` làm tham số (mặc định `process.env`) để test truyền object giả mà không phải sửa biến môi trường toàn cục. `CONFIG` là **`Symbol`** vì DI của NestJS cần một "token" để biết tiêm cái gì; `NotificationConfig` chỉ là *interface* — interface bị xoá sau khi biên dịch nên không dùng làm token được.
4. *Hoạt động thế nào:* `required()` ném `Error('<tên> is required')` nếu thiếu; `positiveInt()` ném nếu không phải số nguyên dương; `parseRetryTtls()` tách theo dấu phẩy, bắt buộc đúng 3 số nguyên dương.

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `AMQP_URL`, `PUSH_WEBHOOK_URL` | **bắt buộc** | thiếu thì `throw` ngay lúc khởi động |
| `REDIS_URL` | `redis://localhost:6379` | |
| `RETRY_TTL_MS` | `5000,30000,300000` | TTL 3 bậc retry; **phải đúng 3 số nguyên dương** |
| `WEBHOOK_TIMEOUT_MS` | `3000` | quá hạn coi là lỗi (có thể retry) |
| `PROCESSING_TTL_MS` | `60000` | cờ `processing` tự hết hạn sau 60 giây (phòng worker chết) |
| `DONE_TTL_SEC` | `604800` | giữ dấu `done` 7 ngày |
| `RECONNECT_DELAY_MS` | `1000` | chờ bao lâu trước khi nối lại broker |

```bash run cwd=notification-service match="Tests:.*passed"
npx jest src/config && npx tsc --noEmit
```

### Bước 3 — Test `parseEvent` trước (RED)

Test dựng đúng các tầng kiểm tra: event hợp lệ; danh sách người nhận rỗng vẫn hợp lệ; không phải JSON; version lạ (`2`) khác với dữ liệu hỏng; và một bảng các payload sai (sai `type`, thiếu/rỗng `eventId`, thiếu `correlationId`, thiếu `data`, `recipientIds` không phải mảng chuỗi, thiếu `roomId`, payload không phải object, `null`).

**Tạo file** `notification-service/src/broker/event.schema.spec.ts`:

```typescript file=notification-service/src/broker/event.schema.spec.ts
import { parseEvent } from './event.schema';

const valid = {
  eventId: 'e1',
  type: 'message.created',
  version: 1,
  occurredAt: '2026-11-08T10:00:00.000Z',
  correlationId: 'c1',
  data: { messageId: 'm1', roomId: 'r1', senderId: 's1', preview: 'hi', recipientIds: ['u1', 'u2'] },
};

const buf = (o: unknown) => Buffer.from(JSON.stringify(o));

describe('parseEvent', () => {
  it('accepts a valid v1 event', () => {
    const r = parseEvent(buf(valid));
    expect(r).toEqual({ ok: true, event: valid });
  });

  it('accepts an empty recipient list', () => {
    const r = parseEvent(buf({ ...valid, data: { ...valid.data, recipientIds: [] } }));
    expect(r.ok).toBe(true);
  });

  it('rejects non-JSON', () => {
    expect(parseEvent(Buffer.from('not json'))).toEqual({ ok: false, reason: 'invalid-json' });
  });

  it('rejects an unsupported version', () => {
    expect(parseEvent(buf({ ...valid, version: 2 }))).toEqual({
      ok: false,
      reason: 'unsupported-version',
    });
  });

  it.each([
    ['wrong type', { ...valid, type: 'message.deleted' }],
    ['missing eventId', { ...valid, eventId: undefined }],
    ['empty eventId', { ...valid, eventId: '' }],
    ['missing correlationId', { ...valid, correlationId: undefined }],
    ['missing data', { ...valid, data: undefined }],
    ['missing recipientIds', { ...valid, data: { ...valid.data, recipientIds: undefined } }],
    ['non-string recipient', { ...valid, data: { ...valid.data, recipientIds: [1] } }],
    ['missing roomId', { ...valid, data: { ...valid.data, roomId: undefined } }],
    ['non-object payload', 'hello'],
    ['null payload', null],
  ])('rejects %s as invalid-schema', (_name, payload) => {
    expect(parseEvent(buf(payload))).toEqual({ ok: false, reason: 'invalid-schema' });
  });
});
```

```bash run cwd=notification-service expect=fail match="Cannot find module './event.schema'"
npx jest src/broker/event.schema
```

### Bước 4 — Viết `event.schema.ts` (GREEN)

> Đây là bản của lúc viết tính năng. Task 11 sẽ siết thêm một chỗ (`correlationId`) sau khi review — **đừng** viết trước, hãy làm theo thứ tự.

**Tạo file** `notification-service/src/broker/event.schema.ts`:

```typescript file=notification-service/src/broker/event.schema.ts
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
    preview: string;
    recipientIds: string[];
  };
}

export type ParseResult =
  | { ok: true; event: MessageCreatedEvent }
  | { ok: false; reason: 'invalid-json' | 'invalid-schema' | 'unsupported-version' };

const isNonEmptyString = (v: unknown): v is string => typeof v === 'string' && v.length > 0;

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
  const valid =
    isNonEmptyString(e.eventId) &&
    typeof e.occurredAt === 'string' &&
    isNonEmptyString(e.correlationId) &&
    typeof data === 'object' &&
    data !== null &&
    isNonEmptyString(data.messageId) &&
    isNonEmptyString(data.roomId) &&
    isNonEmptyString(data.senderId) &&
    typeof data.preview === 'string' &&
    Array.isArray(data.recipientIds) &&
    data.recipientIds.every(isNonEmptyString);

  if (!valid) {
    return { ok: false, reason: 'invalid-schema' };
  }
  return { ok: true, event: raw as MessageCreatedEvent };
}
```

1. *Nghĩa là gì:* message nhận từ broker là **byte thô**, không thể tin nội dung. `parseEvent` kiểm lần lượt: `JSON.parse` được? → là object, không `null`? (nhớ `typeof null === 'object'`) → `type === 'message.created'`? → `version === 1` (số khác 1 là `unsupported-version`; không phải số là `invalid-schema`) → từng trường đúng kiểu.
2. *Vì sao cần:* event không hợp lệ thì retry bao nhiêu lần cũng vẫn hỏng (**poison message**). Task 6 đẩy loại này thẳng vào DLQ, **không retry**. Nếu để nó ném exception rồi bị giao lại mãi, với `prefetch=1` nó sẽ chặn cả hàng đợi.
3. *Vì sao chọn cách này:* trả **discriminated union** (`ok: true | false`) thay vì ném lỗi — TypeScript buộc người gọi kiểm `ok` trước khi dùng `event`. Tách `unsupported-version` khỏi `invalid-schema` để phân biệt "dữ liệu hỏng" với "producer đã lên v2 mà consumer chưa nâng cấp" (hai tình huống cần cách xử lý khác nhau). Viết tay thay vì thêm thư viện schema (zod…) vì chỉ có một loại event; chấp nhận giới hạn ghi ở cuối plan.
4. *Hoạt động thế nào:* `recipientIds` rỗng vẫn hợp lệ (`[].every(...)` là `true`) — consumer sẽ chỉ ack, không gọi webhook.

```bash run cwd=notification-service match="Tests:.*passed"
npx jest src/broker/event.schema && npx tsc --noEmit
```

### Bước 5 — Commit

```bash run
git add -A && git commit -qm "feat(notification-service): add config loading and message.created schema validation"
```

---

## Task 3: Topology (queue retry theo bậc + DLQ) và `BrokerService` tự nối lại

**Mục tiêu.** (1) Khai báo toàn bộ exchange/queue/binding của notification-service; (2) quản lý kết nối RabbitMQ sao cho **tự nối lại** khi đứt và **dựng lại topology** mỗi lần nối lại. **Vì sao ở lúc này:** Task 2 đã có `NotificationConfig` (TTL retry, thời gian chờ nối lại); consumer (Task 6) cần một channel đã sẵn sàng với đủ queue — nên broker phải xong trước consumer.

**File:** Tạo `notification-service/test/broker.ts`, `src/broker/topology.ts`, `topology.spec.ts`, `broker.service.ts`, `broker.service.spec.ts`.

**Hợp đồng tạo ra:**
- Hằng: `EXCHANGE='chat.events'`, `ROUTING_KEY='message.created'`, `WORK_QUEUE='notifications.work'`, `DLQ='notifications.dlq'`, `RETRY_QUEUES=['notifications.retry.1','.2','.3']`.
- `assertTopology(channel, retryTtlMs)` — idempotent.
- `BrokerService`: `onReady(handler)` (chạy handler cho channel hiện tại **và mọi channel tương lai**), `isReady()`, `restart()`, tự nối lại; `onModuleInit` **không bao giờ throw**.
- Helper test: `withChannel`, `resetBroker`, `queueCount`.

### Bước 1 — Helper test và test topology (RED)

`test/broker.ts` là bộ công cụ nhỏ để mọi spec bắt đầu từ broker sạch:

**Tạo file** `notification-service/test/broker.ts`:

```typescript file=notification-service/test/broker.ts
import * as amqp from 'amqplib';

export const QUEUES = [
  'notifications.work',
  'notifications.retry.1',
  'notifications.retry.2',
  'notifications.retry.3',
  'notifications.dlq',
];

export async function withChannel<T>(
  url: string,
  fn: (ch: amqp.ConfirmChannel) => Promise<T>,
): Promise<T> {
  const connection = await amqp.connect(url);
  try {
    const ch = await connection.createConfirmChannel();
    return await fn(ch);
  } finally {
    await connection.close().catch(() => undefined);
  }
}

/** Deletes all queues and the exchange so topology is re-created from scratch. */
export async function resetBroker(url: string): Promise<void> {
  await withChannel(url, async (ch) => {
    for (const q of QUEUES) {
      await ch.deleteQueue(q).catch(() => undefined);
    }
  });
  // A failed deleteQueue closes its channel, so use a fresh one for the exchange.
  await withChannel(url, async (ch) => {
    await ch.deleteExchange('chat.events').catch(() => undefined);
  });
}

export async function queueCount(url: string, name: string): Promise<number> {
  return withChannel(url, async (ch) => (await ch.checkQueue(name)).messageCount);
}
```

1. *Nghĩa là gì:* `withChannel(url, fn)` mở connection + confirm channel, chạy `fn`, **luôn đóng** bằng `finally`. `resetBroker(url)` xoá 5 queue rồi xoá exchange. `queueCount` trả số message *đang chờ* (không tính message đã giao nhưng chưa ack).
2. *Vì sao cần:* topology có **tham số không đổi được sau khi tạo** (TTL của queue) nên mỗi spec phải xoá-tạo lại từ đầu, nếu không spec trước để lại queue cũ làm spec sau đỏ vô cớ.
3. *Vì sao chọn cách này:* hai chi tiết nhỏ mà quan trọng — `return await fn(ch)` (không phải `return fn(ch)`): thiếu `await` thì `finally` đóng connection **trước khi** `fn` làm xong; và `resetBroker` dùng **hai channel riêng** vì một lệnh `deleteQueue` lỗi sẽ **đóng luôn channel** của nó (nên `deleteExchange` phải dùng channel mới).
4. *Hoạt động thế nào:* mỗi lần gọi mở một kết nối ngắn hạn; chậm hơn dùng chung một kết nối nhưng chịu được việc broker bị restart giữa test.

Bây giờ test topology. Bốn test: khai báo đủ và **idempotent** (gọi hai lần không lỗi); `message.created` vào đúng queue làm việc; message hết TTL ở retry queue **quay về thẳng queue làm việc** mà **không** phát bản trùng cho queue khác cùng bind `message.created` (đây là test chứng minh quyết định dead-letter qua default exchange — giải thích ở Bước 2); và mỗi bậc dùng TTL đã cấu hình.

**Tạo file** `notification-service/src/broker/topology.spec.ts`:

```typescript file=notification-service/src/broker/topology.spec.ts
import * as amqp from 'amqplib';
import { assertTopology, DLQ, EXCHANGE, RETRY_QUEUES, ROUTING_KEY, WORK_QUEUE } from './topology';
import { resetBroker, withChannel } from '../../test/broker';

const url = process.env.AMQP_URL!;

describe('topology', () => {
  beforeEach(async () => {
    await resetBroker(url);
  });

  afterAll(async () => {
    await resetBroker(url);
  });

  it('declares every queue and the exchange, and is idempotent', async () => {
    await withChannel(url, async (ch) => {
      await assertTopology(ch, [200, 400, 600]);
      await assertTopology(ch, [200, 400, 600]);

      for (const q of [WORK_QUEUE, DLQ, ...RETRY_QUEUES]) {
        expect((await ch.checkQueue(q)).queue).toBe(q);
      }
      await ch.checkExchange(EXCHANGE);
    });
  });

  it('routes message.created into the work queue only', async () => {
    await withChannel(url, async (ch) => {
      await assertTopology(ch, [200, 400, 600]);
      ch.publish(EXCHANGE, ROUTING_KEY, Buffer.from('x'), { persistent: true });
      await ch.waitForConfirms();

      expect((await ch.checkQueue(WORK_QUEUE)).messageCount).toBe(1);
      expect((await ch.checkQueue(DLQ)).messageCount).toBe(0);
    });
  });

  it('dead-letters an expired retry message straight back into the work queue (no fan-out to other consumers)', async () => {
    await withChannel(url, async (ch) => {
      await assertTopology(ch, [200, 400, 600]);
      // A second consumer's queue bound to the same routing key (e.g. a future analytics-service).
      const { queue: other } = await ch.assertQueue('', { exclusive: true, autoDelete: true });
      await ch.bindQueue(other, EXCHANGE, ROUTING_KEY);

      ch.sendToQueue(RETRY_QUEUES[0], Buffer.from('retried'), {
        persistent: true,
        headers: { 'x-attempt': 1 },
      });
      await ch.waitForConfirms();
      await new Promise((r) => setTimeout(r, 450));

      const msg = await ch.get(WORK_QUEUE, { noAck: true });
      expect(msg).not.toBe(false);
      expect((msg as amqp.GetMessage).properties.headers?.['x-attempt']).toBe(1);
      expect((await ch.checkQueue(other)).messageCount).toBe(0);
      expect((await ch.checkQueue(RETRY_QUEUES[0])).messageCount).toBe(0);
    });
  });

  it('uses the configured TTL per retry tier', async () => {
    await withChannel(url, async (ch) => {
      await assertTopology(ch, [150, 1200, 1200]);
      ch.sendToQueue(RETRY_QUEUES[0], Buffer.from('fast'), { persistent: true });
      ch.sendToQueue(RETRY_QUEUES[1], Buffer.from('slow'), { persistent: true });
      await ch.waitForConfirms();
      await new Promise((r) => setTimeout(r, 400));

      expect((await ch.checkQueue(WORK_QUEUE)).messageCount).toBe(1); // only tier 1 expired
      expect((await ch.checkQueue(RETRY_QUEUES[1])).messageCount).toBe(1);
    });
  });
});
```

```bash run cwd=notification-service expect=fail match="Cannot find module './topology'"
npx jest src/broker/topology
```

### Bước 2 — Viết `topology.ts` (GREEN)

**Tạo file** `notification-service/src/broker/topology.ts`:

```typescript file=notification-service/src/broker/topology.ts
import { Channel } from 'amqplib';

export const EXCHANGE = 'chat.events';
export const ROUTING_KEY = 'message.created';
export const WORK_QUEUE = 'notifications.work';
export const DLQ = 'notifications.dlq';
export const RETRY_QUEUES = [
  'notifications.retry.1',
  'notifications.retry.2',
  'notifications.retry.3',
] as const;

/**
 * Idempotent topology declaration. Retry queues have a fixed per-queue TTL and dead-letter
 * through the DEFAULT exchange straight back into the work queue, so other consumers bound
 * to chat.events never receive a retried duplicate.
 */
export async function assertTopology(ch: Channel, retryTtlMs: readonly number[]): Promise<void> {
  await ch.assertExchange(EXCHANGE, 'topic', { durable: true });
  await ch.assertQueue(WORK_QUEUE, { durable: true });
  await ch.bindQueue(WORK_QUEUE, EXCHANGE, ROUTING_KEY);
  await ch.assertQueue(DLQ, { durable: true });
  for (let i = 0; i < RETRY_QUEUES.length; i++) {
    await ch.assertQueue(RETRY_QUEUES[i], {
      durable: true,
      arguments: {
        'x-message-ttl': retryTtlMs[i],
        'x-dead-letter-exchange': '',
        'x-dead-letter-routing-key': WORK_QUEUE,
      },
    });
  }
}
```

1. *Nghĩa là gì:* `assert*` = "chưa có thì tạo; có rồi và cấu hình khớp thì thôi; có rồi nhưng khác cấu hình thì lỗi `PRECONDITION_FAILED`" — nên gọi lại bao nhiêu lần cũng vô hại (**idempotent**), và đó là lý do được gọi lại **mỗi lần reconnect**. Ba retry queue **không có consumer**: chúng chỉ "giữ" message đúng `x-message-ttl` rồi broker tự dead-letter nó về `notifications.work`.
2. *Vì sao cần:* RabbitMQ **không có** "retry sau 30 giây" sẵn. Đây là cách làm retry có độ trễ **bền**: `lỗi → publish vào retry.1 → nằm đó 5s (TTL) → hết hạn → dead-letter → quay về notifications.work`. Việc đếm giờ do broker làm nên **sống sót qua crash/restart** của notification-service (sửa lỗi #3 `setTimeout` trong RAM).
3. *Vì sao chọn cách này* — hai quyết định, mỗi quyết định có phương án đã loại:
   - **3 queue theo bậc, không phải 1 queue + TTL theo từng message.** TTL theo message trong *một* queue gây **head-of-line blocking**: RabbitMQ chỉ kiểm tra hết hạn ở **đầu** hàng. Message đầu có TTL 5 phút thì message sau có TTL 5 giây vẫn phải chờ sau nó. Mỗi bậc một queue với TTL **cố định theo queue** ⇒ thứ tự hết hạn luôn khớp thứ tự vào.
   - **Dead-letter qua default exchange (`x-dead-letter-exchange: ''`, key `notifications.work`), không qua `chat.events`.** Nếu dead-letter qua `chat.events` (key `message.created`), **mọi queue khác** bind `message.created` (ví dụ một consumer analytics tương lai) cũng nhận **bản trùng** mỗi lần notification retry — retry đủ 3 lần thì consumer kia nhận 1 + 3 = 4 bản. Qua default exchange, message chui thẳng vào đúng queue tên `notifications.work`, không đi qua `chat.events` nên không ai khác thấy. (Ledger P6-R3: *đã kiểm chứng trên RabbitMQ 3.12*; test thứ ba ở Bước 1 chứng minh bằng cách bind thêm một queue thứ hai và khẳng định nó **không** nhận gì.)

```
Sai:   retry.1 ──hết TTL──► chat.events ──┬──► notifications.work
                                           └──► queue khác cùng key   (nhận trùng!)
Đúng:  retry.1 ──hết TTL──► "" (default) ──► notifications.work        (chỉ một)
```

4. *Hoạt động thế nào / đánh đổi:* tên `notifications.work` bị gắn cứng trong cấu hình 3 retry queue; và **argument của queue không đổi được sau khi tạo** — đổi TTL phải xoá-tạo lại queue (đó là lý do `resetBroker` có mặt ở mọi spec). **Ai tạo topology?** notification-service, vì nó là chủ của các queue consumer. Hệ quả (ghi ở "Giới hạn đã biết"): nếu notification-service **chưa từng chạy**, queue `notifications.work` chưa tồn tại và event publish vào `chat.events` bị broker vứt (không có binding nào).

> **Ngưỡng thời gian của test này.** Hai test TTL chờ thật (TTL 200 ms rồi `sleep 450`; TTL 150 ms rồi `sleep 400`). Khoảng đệm ≥ 2× TTL là để broker kịp dead-letter trên máy chậm; nếu bạn thấy test đỏ ngẫu nhiên khi máy rất tải, hãy chạy lại trước khi nghi ngờ code.

```bash run cwd=notification-service match="Tests:.*passed"
npx jest src/broker/topology && npx tsc --noEmit
```

### Bước 3 — Test `BrokerService` trước (RED)

Sáu test kể lại đúng các tình huống: kết nối + chạy handler; handler đăng ký **muộn** vẫn chạy; broker không tới được vẫn **không throw** và `isReady() === false`; `restart()` nối lại và chạy lại handler; broker **đóng mọi kết nối** (`rabbitmqctl close_all_connections`) thì tự nối lại (test tự `skip` nếu máy không có `rabbitmqctl`); sau shutdown thì **không nối lại**.

**Tạo file** `notification-service/src/broker/broker.service.spec.ts`:

```typescript file=notification-service/src/broker/broker.service.spec.ts
import { execFileSync, spawnSync } from 'child_process';
import { loadConfig, NotificationConfig } from '../config';
import { BrokerService } from './broker.service';
import { WORK_QUEUE } from './topology';
import { queueCount, resetBroker } from '../../test/broker';

const url = process.env.AMQP_URL!;
const hasRabbitmqctl = spawnSync('rabbitmqctl', ['--version']).status === 0;

function config(overrides: Partial<NotificationConfig> = {}): NotificationConfig {
  return {
    ...loadConfig({ AMQP_URL: url, PUSH_WEBHOOK_URL: 'http://unused' }),
    retryTtlMs: [200, 400, 600],
    reconnectDelayMs: 200,
    ...overrides,
  };
}

async function waitFor(fn: () => boolean | Promise<boolean>, timeoutMs = 8000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error('waitFor timed out');
}

describe('BrokerService', () => {
  let broker: BrokerService | undefined;

  beforeEach(async () => {
    await resetBroker(url);
  });

  afterEach(async () => {
    await broker?.onApplicationShutdown();
    broker = undefined;
  });

  afterAll(async () => {
    await resetBroker(url);
  });

  it('connects, asserts the topology and runs ready handlers', async () => {
    broker = new BrokerService(config());
    let handled = 0;
    broker.onReady(async () => {
      handled++;
    });

    await broker.onModuleInit();

    expect(broker.isReady()).toBe(true);
    expect(handled).toBe(1);
    expect(await queueCount(url, WORK_QUEUE)).toBe(0); // queue exists
  });

  it('runs a handler registered after the connection is up', async () => {
    broker = new BrokerService(config());
    await broker.onModuleInit();
    let handled = 0;

    broker.onReady(async () => {
      handled++;
    });

    await waitFor(() => handled === 1);
  });

  it('does not throw when the broker is unreachable and reports not ready', async () => {
    broker = new BrokerService(config({ amqpUrl: 'amqp://chat:chat@localhost:5999/chat_test' }));

    await expect(broker.onModuleInit()).resolves.toBeUndefined();

    expect(broker.isReady()).toBe(false);
  });

  it('restart() drops the connection and reconnects, re-running handlers', async () => {
    broker = new BrokerService(config());
    let handled = 0;
    broker.onReady(async () => {
      handled++;
    });
    await broker.onModuleInit();

    await broker.restart();

    await waitFor(() => handled === 2 && broker!.isReady());
  });

  (hasRabbitmqctl ? it : it.skip)(
    'reconnects by itself after the broker closes all connections',
    async () => {
      broker = new BrokerService(config());
      let handled = 0;
      broker.onReady(async () => {
        handled++;
      });
      await broker.onModuleInit();

      const vhost = decodeURIComponent(new URL(url).pathname.slice(1)) || '/';
      execFileSync('rabbitmqctl', ['close_all_connections', '--vhost', vhost, 'test-reconnect']);

      await waitFor(() => handled >= 2 && broker!.isReady());
    },
  );

  it('stops reconnecting after shutdown', async () => {
    broker = new BrokerService(config());
    await broker.onModuleInit();

    await broker.onApplicationShutdown();

    expect(broker.isReady()).toBe(false);
    await new Promise((r) => setTimeout(r, 500));
    expect(broker.isReady()).toBe(false);
  });
});
```

```bash run cwd=notification-service expect=fail match="Cannot find module './broker.service'"
npx jest src/broker/broker.service
```

### Bước 4 — Viết `BrokerService` (GREEN)

**Tạo file** `notification-service/src/broker/broker.service.ts`:

```typescript file=notification-service/src/broker/broker.service.ts
import { Inject, Injectable, Logger, OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { CONFIG, NotificationConfig } from '../config';
import { assertTopology } from './topology';

export type ReadyHandler = (channel: amqp.ConfirmChannel) => Promise<void>;

/**
 * Owns the AMQP connection and one confirm channel. Reconnects automatically and, on every
 * (re)connect, re-asserts the topology and re-runs every registered ready handler.
 */
@Injectable()
export class BrokerService implements OnModuleInit, OnApplicationShutdown {
  private readonly logger = new Logger(BrokerService.name);
  private connection?: amqp.ChannelModel;
  private channel?: amqp.ConfirmChannel;
  private readonly handlers: ReadyHandler[] = [];
  private closing = false;
  private reconnectTimer?: NodeJS.Timeout;

  constructor(@Inject(CONFIG) private readonly config: NotificationConfig) {}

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

  /** The first attempt is awaited; a failure schedules a retry instead of throwing. */
  async onModuleInit(): Promise<void> {
    await this.connect();
  }

  /** Drops the current connection; the close handler reconnects. */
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
        // A closed channel (e.g. PRECONDITION_FAILED) is unrecoverable: rebuild everything.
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

1. *Nghĩa là gì:* một service giữ **một kết nối AMQP + một confirm channel** và tự hồi phục. `connect()`: nối → tạo confirm channel → `assertTopology` → chạy mọi *ready handler* → log `AMQP ready`; lỗi bất kỳ thì dọn dẹp rồi `scheduleReconnect()`. `connection.on('close')` → nếu không phải đang tắt thì nối lại sau `reconnectDelayMs`.
2. *Vì sao cần:* kết nối TCP tới RabbitMQ có thể đứt bất cứ lúc nào (broker restart, mạng chập chờn, admin đóng kết nối) và `amqplib` **không tự nối lại**. Không xử lý thì consumer chết lặng trong khi process vẫn "sống".
3. *Vì sao chọn cách này:*

| Điểm | Lý do |
|---|---|
| `onReady(handler)` chạy handler cho channel hiện tại **và mọi channel tương lai** | Consumer cần "mỗi khi có channel mới thì `prefetch(1)` + `consume` lại". Đăng ký **một lần**, tự chạy lại sau mỗi reconnect |
| Handler đăng ký **sau** khi đã kết nối vẫn chạy ngay | Thứ tự khởi tạo module của NestJS không đảm bảo |
| `onModuleInit` **không bao giờ throw** | App phải khởi động được kể cả khi broker chưa lên; nó chỉ lên lịch thử lại |
| Channel đóng ⇒ đóng cả connection | Channel đóng thường do lỗi không cứu được (vd `PRECONDITION_FAILED`) → dựng lại tất cả cho sạch |
| Cờ `closing` + `clearTimeout` khi shutdown | Không nối lại sau khi đã chủ động tắt |
| `if (this.reconnectTimer) return` trong `scheduleReconnect` | Tránh đặt nhiều timer nối lại chồng nhau (connection `close` + channel `close` cùng kích hoạt) |
| `restart()` | Chủ động đóng connection để vòng reconnect chạy; consumer dùng khi bị broker huỷ (Task 6/7) |

4. *Hoạt động thế nào:* `onClosed(conn)` chỉ xoá `this.connection/channel` nếu `conn` còn là kết nối hiện tại — chặn "close muộn" của một kết nối cũ làm hỏng kết nối mới. `isReady()` chỉ nhìn `channel !== undefined`; **lưu ý** nó vẫn `true` cho đến khi connection thật sự `close` (xem hộp lỗi ở Task 7).

```bash run cwd=notification-service match="Tests:.*passed"
npx jest src/broker && npx tsc --noEmit
```

### Bước 5 — Commit

```bash run
git add -A && git commit -qm "feat(notification-service): add broker topology (TTL retry tiers + DLQ) and reconnecting BrokerService"
```

### ⚠ Lỗi hay gặp: `rabbitmqctl close_all_connections` mặc định chỉ đụng vhost `/`

- **Triệu chứng.** Test "reconnects by itself after the broker closes all connections" **đỏ sau 8 giây** với `Error: waitFor timed out`, trong khi code reconnect không hề sai. Chạy tay lệnh sẽ thấy nó không đóng gì cả:

```text
$ rabbitmqctl close_all_connections test-reconnect
Closing all connections in vhost /, reason: test-reconnect...
Closed 0 connections
```

- **Nguyên nhân gốc.** `close_all_connections` mặc định nhắm vào **vhost `/`**. Test và ứng dụng chạy trong vhost **`chat_test`** nên lệnh *lặng lẽ không đóng gì* (kết quả là `Closed 0 connections`, **không** phải lỗi) và test chờ mãi một sự kiện không bao giờ xảy ra. Lỗi này có trong plan cũ; commit `77e0489` ("close_all_connections must target the chat_test vhost") sửa plan, ledger ghi là P6-R9.
- **Các phương án.**
  - **A. `close_all_connections <lý do>`** (không cờ vhost). Ngắn, nhưng sai vhost như trên.
  - **B. Gắn cứng `--vhost chat_test`.** Đúng cho môi trường test hiện tại; sẽ sai nếu ai đổi `AMQP_URL` sang vhost khác.
  - **C. Suy vhost từ `AMQP_URL`** (`decodeURIComponent(new URL(url).pathname.slice(1)) || '/'`) rồi truyền `--vhost`. Luôn khớp với vhost mà test thực sự dùng.
  - **D. Đóng kết nối qua HTTP management API.** Cần bật plugin management và thêm thư viện HTTP; nặng cho một test.
- **Chọn gì & vì sao.** **C** trong code test (spec đã làm vậy ở Bước 3) và **B** trong các shell script (`smoke-phase6.sh` ở Task 12, nơi vhost đã biết trước). Lý do: C làm test không bao giờ trỏ nhầm vhost, B đơn giản đủ cho script.
- **Cách sửa.** Dòng `execFileSync('rabbitmqctl', ['close_all_connections', '--vhost', vhost, 'test-reconnect'])` trong `broker.service.spec.ts` ở Bước 3 (code đã đúng; bạn không phải sửa gì thêm).
- **Cách kiểm chứng.** Chạy `npx jest src/broker/broker.service` — test thứ năm xanh trong dưới 2 giây (không còn chờ hết 8 giây); và `rabbitmqctl list_connections -q -p chat_test` rỗng sau khi test kết thúc.

---

## Task 4: `IdempotencyService` — chống gửi trùng bằng Redis (claim → xong mới `done`, lỗi thì nhả)

**Mục tiêu.** Bảo đảm mỗi cặp **(eventId, recipientId)** chỉ gửi webhook *thành công* đúng một lần, kể cả khi message bị broker giao lại. **Vì sao ở lúc này:** consumer (Task 6) cần "người gác cửa" này trước khi gọi webhook; nó chỉ phụ thuộc Redis và `NotificationConfig` (Task 2) nên làm và test riêng được, trước khi ráp.

**File:** Tạo `notification-service/src/redis/redis.module.ts`, `src/idempotency/idempotency.service.ts`, `idempotency.service.spec.ts`.

**Hợp đồng tạo ra:**
- Token DI `REDIS` (một `Symbol`) + `RedisModule` (global) cung cấp một client `ioredis`, đóng êm khi shutdown.
- `IdempotencyService`: `claim(eventId, recipientId): 'claimed' | 'done' | 'busy'`, `complete(eventId, recipientId, 'done' | 'rejected')`, `release(eventId, recipientId)`, `keyFor(...)`.
- Khoá Redis `notif:{eventId}:{recipientId}` với ba trạng thái: (không có khoá) / `processing` / `done` / `rejected`.

### Vì sao cần idempotency — và vì sao khoá theo *từng người nhận*

RabbitMQ chỉ hứa **at-least-once**: message có thể bị giao nhiều lần (worker chết trước khi ack, mạng chập chờn, retry…). Không chống trùng thì người dùng nhận 2–3 thông báo giống nhau. Hơn nữa **retry xử lý lại cả event**, mà một event có nhiều người nhận: event gửi cho `u1,u2,u3`, `u2` lỗi ⇒ cả event retry ⇒ `u1` và `u3` **không được gửi lại**. Vì vậy khoá theo cặp `(eventId, recipientId)` chứ không theo `eventId`.

| Giá trị khoá | Ý nghĩa | TTL |
|---|---|---|
| *(không có)* | chưa ai xử lý | — |
| `processing` | có worker đang gọi webhook | `PROCESSING_TTL_MS` (60 giây) |
| `done` | đã gửi thành công | `DONE_TTL_SEC` (7 ngày) |
| `rejected` | provider từ chối vĩnh viễn (4xx) | 7 ngày |

### ⚠ Lỗi thiết kế của bản gốc (#1): đặt cờ idempotency **trước** khi gọi webhook

- **Triệu chứng.** Webhook trả 500 một lần; sau đó broker retry nhưng người nhận **không bao giờ** nhận được thông báo — không có lỗi nào trong log, chỉ là "lần retry thấy cờ đã có nên bỏ qua".
- **Nguyên nhân gốc.** Hệ thống gốc làm `SET key done` rồi mới gọi webhook. Cờ nói "đã gửi" trong khi thực tế **chưa gửi được**; mọi lần giao lại sau đó đều bị chặn. (Lỗi nằm ở *thứ tự* thao tác, không ở Redis.)
- **Các phương án.**
  - **A. Đặt cờ trước, gỡ cờ nếu lỗi.** Ngắn, nhưng nếu worker chết giữa chừng thì không ai gỡ → mất thông báo vĩnh viễn.
  - **B. Chỉ đặt cờ *sau* khi webhook thành công.** Không bao giờ mất, nhưng hai worker cùng nhận một event sẽ cùng gửi (không có gì chặn trùng khi đang làm dở).
  - **C. Ba bước `claim` (đặt `processing` có TTL, `NX`) → gọi webhook → `complete` (`done`) khi thành công, `release` (xoá khoá) khi lỗi.**
- **Chọn gì & vì sao.** **C.** `processing` chặn hai worker cùng làm một việc (phương án B không làm được), còn việc nó **tự hết hạn** sau 60 giây giải quyết điểm yếu của A: worker chết thì khoá không kẹt mãi. `done` chỉ được ghi **sau khi** side-effect thật sự xảy ra. Đổi lại có một khe hở nhỏ, ghi ở "Giới hạn đã biết" cuối plan: worker chết *đúng* giữa "webhook ok" và `complete`.
- **Cách sửa.** Toàn bộ `IdempotencyService` bên dưới; thứ tự `claim → deliver → complete/release` được thực thi ở Task 6.
- **Cách kiểm chứng.** Test `release frees the key so the next attempt can claim it again (key is not burned)` (Task này) và test `does not burn the idempotency key while a failed delivery waits in a retry queue` (Task 6).

### Bước 1 — Viết test trước (RED)

Test dùng **Redis thật** (db 2) và `processingTtlMs: 400` để các test về hết hạn chạy nhanh. Các tính chất được khoá: claim đầu thắng; claim thứ hai khi đang `processing` là `busy`; độc lập theo từng người nhận/từng event; `complete` ghi `done` với TTL ~7 ngày; `rejected` cũng tính là "xong"; `release` mở lại khoá cho lần sau; `release` **không bao giờ xoá** dấu `done`; `complete` **không hạ cấp** `rejected` thành `done`; claim của worker chết tự hết hạn; và nếu `processing` hết hạn *giữa lúc* webhook đang chạy chậm thì `complete` vẫn ghi `done`.

**Tạo file** `notification-service/src/idempotency/idempotency.service.spec.ts`:

```typescript file=notification-service/src/idempotency/idempotency.service.spec.ts
import Redis from 'ioredis';
import { loadConfig } from '../config';
import { IdempotencyService } from './idempotency.service';
import { cleanRedis } from '../../test/redis-cleanup';

describe('IdempotencyService', () => {
  let redis: Redis;
  let service: IdempotencyService;

  beforeAll(() => {
    redis = new Redis(process.env.REDIS_URL!);
    const config = {
      ...loadConfig({ AMQP_URL: 'x', PUSH_WEBHOOK_URL: 'y' }),
      processingTtlMs: 400,
    };
    service = new IdempotencyService(redis, config);
    service.onModuleInit();
  });

  afterAll(async () => {
    await redis.quit();
  });

  beforeEach(async () => {
    await cleanRedis(redis);
  });

  const key = (e: string, r: string) => `notif:${e}:${r}`;

  it('the first claim wins and marks the key as processing', async () => {
    expect(await service.claim('e1', 'u1')).toBe('claimed');
    expect(await redis.get(key('e1', 'u1'))).toBe('processing');
  });

  it('a second claim while processing is busy', async () => {
    await service.claim('e1', 'u1');
    expect(await service.claim('e1', 'u1')).toBe('busy');
  });

  it('claims are independent per recipient and per event', async () => {
    expect(await service.claim('e1', 'u1')).toBe('claimed');
    expect(await service.claim('e1', 'u2')).toBe('claimed');
    expect(await service.claim('e2', 'u1')).toBe('claimed');
  });

  it('complete marks done (with a long TTL) and later claims report done', async () => {
    await service.claim('e1', 'u1');

    await service.complete('e1', 'u1', 'done');

    expect(await redis.get(key('e1', 'u1'))).toBe('done');
    expect(await redis.ttl(key('e1', 'u1'))).toBeGreaterThan(600000); // ~7 days (604800s)
    expect(await service.claim('e1', 'u1')).toBe('done');
  });

  it('a rejected mark also counts as done for later claims', async () => {
    await service.claim('e1', 'u1');
    await service.complete('e1', 'u1', 'rejected');

    expect(await redis.get(key('e1', 'u1'))).toBe('rejected');
    expect(await service.claim('e1', 'u1')).toBe('done');
  });

  it('release frees the key so the next attempt can claim it again (key is not burned)', async () => {
    await service.claim('e1', 'u1');

    await service.release('e1', 'u1');

    expect(await redis.get(key('e1', 'u1'))).toBeNull();
    expect(await service.claim('e1', 'u1')).toBe('claimed');
  });

  it('release never erases a completed mark', async () => {
    await service.claim('e1', 'u1');
    await service.complete('e1', 'u1', 'done');

    await service.release('e1', 'u1');

    expect(await redis.get(key('e1', 'u1'))).toBe('done');
  });

  it('complete does not downgrade an existing done/rejected mark', async () => {
    await service.claim('e1', 'u1');
    await service.complete('e1', 'u1', 'rejected');

    await service.complete('e1', 'u1', 'done');

    expect(await redis.get(key('e1', 'u1'))).toBe('rejected');
  });

  it('a crashed worker claim expires by itself, so a later claim succeeds', async () => {
    await service.claim('e1', 'u1'); // worker "crashes": never completes or releases
    expect(await service.claim('e1', 'u1')).toBe('busy');

    await new Promise((r) => setTimeout(r, 500));

    expect(await service.claim('e1', 'u1')).toBe('claimed');
  });

  it('complete still marks done if the processing claim expired mid-flight', async () => {
    await service.claim('e1', 'u1');
    await new Promise((r) => setTimeout(r, 500)); // claim expired while the webhook was running

    await service.complete('e1', 'u1', 'done');

    expect(await redis.get(key('e1', 'u1'))).toBe('done');
  });
});
```

```bash run cwd=notification-service expect=fail match="Cannot find module './idempotency.service'"
npx jest src/idempotency
```

**Vì sao đỏ.** Chưa có `idempotency.service.ts`: `TS2307: Cannot find module './idempotency.service'`.

### Bước 2 — Viết `RedisModule` và `IdempotencyService` (GREEN)

Trước hết module cung cấp client Redis dùng chung:

**Tạo file** `notification-service/src/redis/redis.module.ts`:

```typescript file=notification-service/src/redis/redis.module.ts
import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { CONFIG, NotificationConfig } from '../config';

export const REDIS = Symbol('REDIS');

@Global()
@Module({
  providers: [
    {
      provide: REDIS,
      inject: [CONFIG],
      useFactory: (config: NotificationConfig): Redis =>
        new Redis(config.redisUrl, { maxRetriesPerRequest: 3 }),
    },
  ],
  exports: [REDIS],
})
export class RedisModule implements OnApplicationShutdown {
  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  async onApplicationShutdown(): Promise<void> {
    if (this.redis.status === 'end') return;
    const ended = new Promise<void>((resolve) => this.redis.once('end', () => resolve()));
    await this.redis.quit();
    // quit() resolves on +OK, before the socket is actually closed.
    await ended;
  }
}
```

1. *Nghĩa là gì:* một provider tên `REDIS` tạo `new Redis(url, { maxRetriesPerRequest: 3 })`; module là `@Global()` nên mọi service chỉ cần `@Inject(REDIS)`.
2. *Vì sao cần:* cả `IdempotencyService` lẫn (sau này) health check dùng chung một kết nối, không mỗi nơi mở một cái.
3. *Vì sao chọn cách này:* `maxRetriesPerRequest: 3` — lệnh Redis lỗi thì thử tối đa 3 lần rồi **báo lỗi**, thay vì treo vô hạn (với `prefetch=1`, một lệnh treo sẽ chặn cả consumer). Trong `onApplicationShutdown` ta `quit()` rồi **chờ sự kiện `end`**: `quit()` resolve ngay khi Redis trả `+OK`, *trước khi* socket thật sự đóng; không chờ thì Jest còn handle mở và báo "did not exit".
4. *Hoạt động thế nào:* `config.redisUrl` đến từ `CONFIG` (Task 2); lỗi cấu hình đã bị chặn từ `loadConfig`.

Rồi service chính:

**Tạo file** `notification-service/src/idempotency/idempotency.service.ts`:

```typescript file=notification-service/src/idempotency/idempotency.service.ts
import { Inject, Injectable, OnModuleInit } from '@nestjs/common';
import Redis from 'ioredis';
import { CONFIG, NotificationConfig } from '../config';
import { REDIS } from '../redis/redis.module';

export type ClaimResult = 'claimed' | 'done' | 'busy';

interface IdempotencyRedis extends Redis {
  idemComplete(key: string, status: string, ttlSec: number): Promise<number>;
  idemRelease(key: string): Promise<number>;
}

/**
 * Idempotency for the webhook side-effect, per (eventId, recipient):
 *   claim -> side-effect -> complete          (success)
 *   claim -> side-effect fails -> release     (so the retry really re-sends)
 * `complete` is only ever called AFTER the side-effect succeeded.
 */
@Injectable()
export class IdempotencyService implements OnModuleInit {
  private readonly client: IdempotencyRedis;

  constructor(
    @Inject(REDIS) redis: Redis,
    @Inject(CONFIG) private readonly config: NotificationConfig,
  ) {
    this.client = redis as IdempotencyRedis;
  }

  onModuleInit(): void {
    // Never downgrade a final mark; a missing key (expired claim) is still completed.
    this.client.defineCommand('idemComplete', {
      numberOfKeys: 1,
      lua: `local v = redis.call('GET', KEYS[1])
if v == 'done' or v == 'rejected' then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
return 1`,
    });
    // Only a still-processing claim may be released.
    this.client.defineCommand('idemRelease', {
      numberOfKeys: 1,
      lua: `if redis.call('GET', KEYS[1]) == 'processing' then redis.call('DEL', KEYS[1]) return 1 end
return 0`,
    });
  }

  keyFor(eventId: string, recipientId: string): string {
    return `notif:${eventId}:${recipientId}`;
  }

  async claim(eventId: string, recipientId: string): Promise<ClaimResult> {
    const key = this.keyFor(eventId, recipientId);
    const ok = await this.client.set(key, 'processing', 'PX', this.config.processingTtlMs, 'NX');
    if (ok === 'OK') return 'claimed';
    const state = await this.client.get(key);
    if (state === 'done' || state === 'rejected') return 'done';
    return 'busy';
  }

  async complete(eventId: string, recipientId: string, status: 'done' | 'rejected'): Promise<void> {
    await this.client.idemComplete(this.keyFor(eventId, recipientId), status, this.config.doneTtlSec);
  }

  async release(eventId: string, recipientId: string): Promise<void> {
    await this.client.idemRelease(this.keyFor(eventId, recipientId));
  }
}
```

1. *Nghĩa là gì:* `claim` chạy `SET key processing PX <ttl> NX` — **NX = chỉ đặt nếu khoá chưa tồn tại**, và Redis thực thi lệnh này nguyên khối nên với hai worker cùng lúc, đúng một người thắng. Thua thì đọc giá trị: `done`/`rejected` ⇒ `'done'` (đã gửi rồi, bỏ qua), còn lại ⇒ `'busy'` (người khác đang làm).
2. *Vì sao cần:* `complete` và `release` là "đọc rồi ghi có điều kiện" (đừng ghi đè `done`; chỉ xoá khi còn `processing`). Làm bằng hai lệnh rời (`GET` rồi `SET`) thì giữa hai lệnh worker khác có thể chen vào.
3. *Vì sao chọn Lua:* script Lua chạy **nguyên khối (atomic)** trong Redis. `defineCommand` là API của `ioredis` để đăng ký script thành lệnh có tên (`idemComplete`, `idemRelease`); ta làm trong `onModuleInit`. `idemComplete` còn ghi `done` **kể cả khi khoá đã mất** (vì `processing` hết hạn giữa chừng) — đó là test cuối của spec; nếu chỉ "ghi khi khoá còn" thì webhook chậm hơn 60 giây sẽ không bao giờ được đánh dấu.
4. *Hoạt động thế nào:* `complete` không bao giờ hạ cấp `done/rejected`; `release` chỉ xoá khi giá trị đúng là `processing`, nên nhả khoá không thể xoá nhầm dấu `done` của worker khác.

```bash run cwd=notification-service match="Tests:.*10 passed"
npx jest src/idempotency && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(notification-service): add Redis idempotency (claim, complete-after-success, release)"
```

---

## Task 5: `WebhookClient` và webhook sink — gọi provider ngoài và phân loại kết quả

**Mục tiêu.** Gọi webhook HTTP của "provider push/email" và **phân loại** kết quả thành ba loại — `ok`, `retry`, `rejected` — để consumer biết xử lý tiếp. Kèm một **webhook sink**: HTTP server thật chạy local, lập trình được để trả lỗi/trễ/ngắt kết nối. **Vì sao ở lúc này:** Task 6 cần cả hai; webhook client chỉ cần `NotificationConfig` và kiểu event (Task 2).

**File:** Tạo `notification-service/test/webhook-sink.ts`, `src/delivery/webhook.client.ts`, `webhook.client.spec.ts`.

**Hợp đồng tạo ra:**
- `WebhookClient.deliver({ event, recipientId }): Promise<'ok' | 'retry' | 'rejected'>` — **không bao giờ throw**.
- `startWebhookSink(): Promise<WebhookSink>` với `url`, `requests[]`, `setResponder(fn)`, `maxConcurrent()`, `close()`.

### Bảng phân loại — phần quan trọng nhất của task

| Phản hồi từ provider | Kết quả | Vì sao |
|---|---|---|
| 2xx | `ok` | thành công |
| 429 | `retry` | "chậm lại" — tạm thời |
| ≥ 500 | `retry` | lỗi phía provider, có thể hết sau |
| timeout / ngắt kết nối / không tới được | `retry` | lỗi mạng, tạm thời |
| 4xx khác (400, 404, 422…) | `rejected` | request sai **vĩnh viễn**; thử lại vẫn sai nên không retry (đỡ tốn 3 bậc + DLQ) |

### Bước 1 — Webhook sink (hạ tầng test, không phải mock)

Plan cấm mock `fetch`/HTTP: ta muốn thử **tầng mạng thật** (timeout thật, socket bị ngắt thật). Sink là một HTTP server thật trên `127.0.0.1` cổng ngẫu nhiên; vì là *server giả ở tầng mạng* nên hợp lệ theo mục 3 (giống JWKS server ở Phase 4).

**Tạo file** `notification-service/test/webhook-sink.ts`:

```typescript file=notification-service/test/webhook-sink.ts
import { createServer, IncomingMessage, ServerResponse } from 'http';
import { AddressInfo } from 'net';

export interface RecordedRequest {
  n: number;
  at: number;
  headers: IncomingMessage['headers'];
  body: any;
}

export interface SinkResponse {
  status?: number;
  delayMs?: number;
  destroy?: boolean;
}

export interface WebhookSink {
  url: string;
  requests: RecordedRequest[];
  setResponder(fn: (req: RecordedRequest) => SinkResponse): void;
  maxConcurrent(): number;
  close(): Promise<void>;
}

/** A real HTTP server standing in for the external push provider. */
export async function startWebhookSink(): Promise<WebhookSink> {
  const requests: RecordedRequest[] = [];
  let responder: (req: RecordedRequest) => SinkResponse = () => ({ status: 200 });
  let active = 0;
  let max = 0;
  const timers = new Set<NodeJS.Timeout>();

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    let raw = '';
    req.on('data', (c) => (raw += c));
    req.on('end', async () => {
      active++;
      max = Math.max(max, active);
      let body: unknown = raw;
      try {
        body = JSON.parse(raw);
      } catch {
        /* keep raw */
      }
      const recorded: RecordedRequest = { n: requests.length + 1, at: Date.now(), headers: req.headers, body };
      requests.push(recorded);
      const response = responder(recorded);
      if (response.delayMs) {
        await new Promise<void>((r) => {
          const t = setTimeout(() => {
            timers.delete(t);
            r();
          }, response.delayMs);
          timers.add(t);
        });
      }
      active--;
      if (response.destroy) {
        req.socket.destroy();
        return;
      }
      res.statusCode = response.status ?? 200;
      res.end('{}');
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;

  return {
    url: `http://127.0.0.1:${port}/hook`,
    requests,
    setResponder: (fn) => {
      responder = fn;
    },
    maxConcurrent: () => max,
    close: () =>
      new Promise<void>((resolve) => {
        timers.forEach(clearTimeout);
        timers.clear();
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}
```

1. *Nghĩa là gì:* mỗi request được ghi vào `requests[]` (số thứ tự `n`, thời điểm `at`, header, body đã `JSON.parse`); `setResponder(fn)` quyết định trả gì (`{status}`, `{delayMs}` để làm chậm, `{destroy: true}` để ngắt kết nối giữa chừng). `maxConcurrent()` đo số request đang chạy đồng thời lớn nhất.
2. *Vì sao cần:* kiểm "consumer có thật sự chạy tuần tự (`prefetch=1`) không" chỉ làm được bằng cách đo đồng thời ở phía nhận; kiểm retry bằng cách cho `n <= 2` trả 500 rồi 200.
3. *Vì sao chọn cách này:* cổng `0` để hệ điều hành chọn cổng trống (nhiều spec không đụng nhau).
4. *Hoạt động thế nào:* `close()` đóng mọi kết nối đang mở và **xoá các timer trễ đang chờ** — xem hộp lỗi ngay dưới.

### ⚠ Lỗi hay gặp: sink để lại timer "chậm" nên Jest không thoát

- **Triệu chứng.** Bộ test xanh nhưng Jest in `Jest did not exit one second after the test run has completed` / `A worker process has failed to exit gracefully`, hoặc lệnh `npx jest` **không kết thúc**. Xảy ra sau các test dùng `delayMs` (timeout, graceful shutdown).
- **Nguyên nhân gốc.** Phản hồi trễ được làm bằng `setTimeout(delayMs)`. Test timeout của consumer chỉ chờ 150 ms rồi đi tiếp, nhưng timer 700 ms của sink vẫn nằm trong event loop; `server.close()` chờ kết nối đó xong nên `close()` treo hoặc timer giữ process sống (một *open handle*). *(Đây là suy luận từ ledger P6-R10 và từ mã của sink; lỗi này nằm trong plan cũ nên đã được vá ngay trong code mẫu.)*
- **Các phương án.**
  - **A. Chờ timer chạy hết** (không làm gì). Đơn giản, nhưng test chậm và chậm theo từng `delayMs`.
  - **B. Lưu mọi timer vào một `Set` và `clearTimeout` hết khi `close()`**, đồng thời `server.closeAllConnections()`.
  - **C. Dùng `unref()` cho timer.** Process thoát được nhưng `server.close()` vẫn chờ kết nối treo.
- **Chọn gì & vì sao.** **B** — `close()` kết thúc ngay và không để handle nào sống; ledger của lần làm thật ghi đây là quyết định P6-R10 ("a pending timer was an open handle that kept Jest/the process alive"). Mã sink trên đã có `timers` + `closeAllConnections()`.
- **Cách sửa.** Đã nằm sẵn trong `webhook-sink.ts` ở trên (`timers.forEach(clearTimeout)` trong `close`).
- **Cách kiểm chứng.** `npx jest src/delivery` kết thúc ngay sau khi xong, không có cảnh báo "did not exit".

### Bước 2 — Viết test `WebhookClient` trước (RED)

Test kiểm: body + header (`Idempotency-Key`, `X-Correlation-Id`); bảng mã trạng thái (200/204 ok; 429/500/503 retry; 400/404/422 rejected); timeout ⇒ retry; ngắt kết nối ⇒ retry; endpoint không tới được ⇒ retry.

**Tạo file** `notification-service/src/delivery/webhook.client.spec.ts`:

```typescript file=notification-service/src/delivery/webhook.client.spec.ts
import { loadConfig } from '../config';
import { MessageCreatedEvent } from '../broker/event.schema';
import { WebhookClient } from './webhook.client';
import { startWebhookSink, WebhookSink } from '../../test/webhook-sink';

const event: MessageCreatedEvent = {
  eventId: 'e1',
  type: 'message.created',
  version: 1,
  occurredAt: '2026-11-08T10:00:00.000Z',
  correlationId: 'corr-1',
  data: { messageId: 'm1', roomId: 'r1', senderId: 's1', preview: 'hello', recipientIds: ['u1'] },
};

describe('WebhookClient', () => {
  let sink: WebhookSink;
  let client: WebhookClient;

  beforeEach(async () => {
    sink = await startWebhookSink();
    client = new WebhookClient({
      ...loadConfig({ AMQP_URL: 'x', PUSH_WEBHOOK_URL: sink.url }),
      webhookTimeoutMs: 300,
    });
  });

  afterEach(async () => {
    await sink.close();
  });

  it('POSTs the notification with idempotency and correlation headers', async () => {
    const result = await client.deliver({ event, recipientId: 'u1' });

    expect(result).toBe('ok');
    expect(sink.requests).toHaveLength(1);
    const req = sink.requests[0];
    expect(req.headers['idempotency-key']).toBe('e1:u1');
    expect(req.headers['x-correlation-id']).toBe('corr-1');
    expect(req.headers['content-type']).toContain('application/json');
    expect(req.body).toEqual({
      eventId: 'e1',
      type: 'message.created',
      recipientId: 'u1',
      correlationId: 'corr-1',
      messageId: 'm1',
      roomId: 'r1',
      senderId: 's1',
      preview: 'hello',
    });
  });

  it.each([
    [200, 'ok'],
    [204, 'ok'],
    [429, 'retry'],
    [500, 'retry'],
    [503, 'retry'],
    [400, 'rejected'],
    [404, 'rejected'],
    [422, 'rejected'],
  ])('maps HTTP %i to %s', async (status, expected) => {
    sink.setResponder(() => ({ status }));
    expect(await client.deliver({ event, recipientId: 'u1' })).toBe(expected);
  });

  it('treats a timeout as retry', async () => {
    sink.setResponder(() => ({ status: 200, delayMs: 800 }));
    expect(await client.deliver({ event, recipientId: 'u1' })).toBe('retry');
  });

  it('treats a dropped connection as retry', async () => {
    sink.setResponder(() => ({ destroy: true }));
    expect(await client.deliver({ event, recipientId: 'u1' })).toBe('retry');
  });

  it('treats an unreachable endpoint as retry', async () => {
    await sink.close();
    expect(await client.deliver({ event, recipientId: 'u1' })).toBe('retry');
    sink = await startWebhookSink(); // keep afterEach's close() valid
  });
});
```

```bash run cwd=notification-service expect=fail match="Cannot find module './webhook.client'"
npx jest src/delivery
```

### Bước 3 — Viết `webhook.client.ts` (GREEN)

> Đây là bản lúc viết tính năng. Task 11 sẽ thêm `redirect: 'manual'` sau review bảo mật — hãy làm theo thứ tự.

**Tạo file** `notification-service/src/delivery/webhook.client.ts`:

```typescript file=notification-service/src/delivery/webhook.client.ts
import { Inject, Injectable, Logger } from '@nestjs/common';
import { CONFIG, NotificationConfig } from '../config';
import { MessageCreatedEvent } from '../broker/event.schema';

export type DeliveryOutcome = 'ok' | 'retry' | 'rejected';

@Injectable()
export class WebhookClient {
  private readonly logger = new Logger(WebhookClient.name);

  constructor(@Inject(CONFIG) private readonly config: NotificationConfig) {}

  async deliver(input: { event: MessageCreatedEvent; recipientId: string }): Promise<DeliveryOutcome> {
    const { event, recipientId } = input;
    try {
      const res = await fetch(this.config.pushWebhookUrl, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Idempotency-Key': `${event.eventId}:${recipientId}`,
          'X-Correlation-Id': event.correlationId,
        },
        body: JSON.stringify({
          eventId: event.eventId,
          type: event.type,
          recipientId,
          correlationId: event.correlationId,
          messageId: event.data.messageId,
          roomId: event.data.roomId,
          senderId: event.data.senderId,
          preview: event.data.preview,
        }),
        signal: AbortSignal.timeout(this.config.webhookTimeoutMs),
      });

      if (res.ok) return 'ok';
      if (res.status === 429 || res.status >= 500) return 'retry';
      return 'rejected';
    } catch (err) {
      this.logger.warn(
        `[${event.correlationId}] webhook call failed for ${recipientId}: ${(err as Error).message}`,
      );
      return 'retry';
    }
  }
}
```

1. *Nghĩa là gì:* một `POST` JSON tới `PUSH_WEBHOOK_URL`, kèm `Idempotency-Key: <eventId>:<recipientId>` và `X-Correlation-Id`; kết quả đổi thành `ok/retry/rejected` theo bảng trên.
2. *Vì sao cần:* ba thứ: **timeout** (`AbortSignal.timeout`) — với `prefetch=1`, một webhook treo sẽ chặn cả hàng đợi; **`Idempotency-Key`** — lớp bảo vệ thứ hai: nếu vẫn lỡ gửi hai lần (khe hở "worker chết giữa `ok` và `complete`"), provider thấy cùng key và tự bỏ bản trùng; **`X-Correlation-Id`** — lần vết xuyên service. Chỉ gửi `preview` (≤ 100 ký tự), không gửi cả nội dung tin, để giảm dữ liệu ra ngoài.
3. *Vì sao chọn cách này:* trả **`outcome` thay vì throw** — consumer không cần `try/catch` quanh từng lần gọi, và mọi lỗi mạng (timeout, `ECONNREFUSED`, socket reset) đều rơi vào `catch` ⇒ `'retry'` kèm log `warn` có correlationId. Dùng `fetch` có sẵn của Node ≥ 18, không thêm thư viện HTTP.
4. *Hoạt động thế nào:* `res.ok` (2xx) → `ok`; `429` hoặc `>= 500` → `retry`; còn lại → `rejected`. (Khi viết tính năng mặc định `fetch` tự theo redirect; hệ quả ở Task 11.)

```bash run cwd=notification-service match="Tests:.*passed"
npx jest src/delivery && npx tsc --noEmit
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "feat(notification-service): add webhook client and a real HTTP webhook sink for tests"
```

---
## Task 6: `NotificationConsumer` — ráp mọi thứ thành consumer hoàn chỉnh (trái tim của phase)

**Mục tiêu.** Nhận message từ `notifications.work`, gửi webhook cho **từng người nhận** với idempotency đúng, retry theo bậc TTL, đẩy vào DLQ khi hết cách, và tắt máy êm. **Vì sao ở lúc này:** đủ bốn viên gạch — config + schema (Task 2), broker + topology (Task 3), idempotency (Task 4), webhook (Task 5). Task này không thêm khái niệm hạ tầng mới, chỉ **ráp** và bắt đầu kiểm hành vi đầu-cuối trên RabbitMQ + Redis + HTTP thật.

**File:** Tạo `notification-service/test/harness.ts`, `src/consumer/notification.consumer.spec.ts`, `src/consumer/notification.consumer.ts`, `src/config.module.ts`; Ghi đè `src/app.module.ts` (bản giữ chỗ của Task 1).

**Hợp đồng tạo ra:**
- `ConfigModule` (global) cung cấp `CONFIG = loadConfig()`; `AppModule` = `ConfigModule + RedisModule` và bốn provider `BrokerService, IdempotencyService, WebhookClient, NotificationConsumer`.
- `createHarness(overrides?)` (dùng ở Task 7 và 11): dựng app Nest thật + sink + broker sạch, trả về `publish`, `publishRaw`, `counts`, `dlqMessages`, `closeApp`, `close`.
- `makeEvent(...)`, `waitFor(...)`.

### Vòng đời một message (đọc trước khi xem code)

```
message từ notifications.work
 │
 ├─ parseEvent ── không hợp lệ ──► publish bản copy vào DLQ (x-reason) ──► ack ──► xong
 │
 ├─ với MỖI recipient: deliverTo() → 'done' | 'retry'
 │       claim (Redis) → webhook → ok: complete(done) │ 4xx: complete(rejected) │ lỗi: release
 │
 ├─ có recipient 'retry'? ──► retryOrPark(): publish bản copy vào retry.N (hoặc DLQ khi hết 3 bậc)
 │                                            và CHỜ broker confirm
 └─ ack bản gốc
 (exception bất ngờ) ──► log → chờ reconnectDelayMs → nack(requeue)     [Task 11 sẽ giới hạn số lần]
```

### Bước 1 — Test harness và test của consumer (RED)

`test/harness.ts` là bộ dựng môi trường để mọi spec ở Task 6, 7, 11 đều bắt đầu từ cùng một trạng thái sạch:

**Tạo file** `notification-service/test/harness.ts`:

```typescript file=notification-service/test/harness.ts
import * as amqp from 'amqplib';
import { randomUUID } from 'crypto';
import Redis from 'ioredis';
import { Test, TestingModule } from '@nestjs/testing';
import { AppModule } from '../src/app.module';
import { CONFIG, loadConfig, NotificationConfig } from '../src/config';
import { MessageCreatedEvent } from '../src/broker/event.schema';
import { BrokerService } from '../src/broker/broker.service';
import { REDIS } from '../src/redis/redis.module';
import { cleanRedis } from './redis-cleanup';
import { resetBroker, withChannel } from './broker';
import { startWebhookSink, WebhookSink } from './webhook-sink';

export function makeEvent(overrides: Partial<MessageCreatedEvent['data']> & { eventId?: string; correlationId?: string } = {}): MessageCreatedEvent {
  return {
    eventId: overrides.eventId ?? randomUUID(),
    type: 'message.created',
    version: 1,
    occurredAt: new Date().toISOString(),
    correlationId: overrides.correlationId ?? 'corr-test',
    data: {
      messageId: overrides.messageId ?? randomUUID(),
      roomId: overrides.roomId ?? 'room-1',
      senderId: overrides.senderId ?? 'sender-1',
      preview: overrides.preview ?? 'hello',
      recipientIds: overrides.recipientIds ?? ['u1'],
    },
  };
}

export async function waitFor(fn: () => boolean | Promise<boolean>, timeoutMs = 8000, intervalMs = 25): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

export interface Harness {
  sink: WebhookSink;
  redis: Redis;
  config: NotificationConfig;
  moduleRef: TestingModule;
  publish(event: MessageCreatedEvent): Promise<void>;
  publishRaw(content: Buffer): Promise<void>;
  /** messageCount of every queue. */
  counts(): Promise<Record<string, number>>;
  dlqMessages(): Promise<amqp.GetMessage[]>;
  /** Shuts the app down (graceful) but keeps sink/redis for assertions. */
  closeApp(): Promise<void>;
  close(): Promise<void>;
}

export async function createHarness(overrides: Partial<NotificationConfig> = {}): Promise<Harness> {
  const url = process.env.AMQP_URL!;
  await resetBroker(url);
  const sink = await startWebhookSink();
  const config: NotificationConfig = {
    ...loadConfig({ AMQP_URL: url, REDIS_URL: process.env.REDIS_URL!, PUSH_WEBHOOK_URL: sink.url }),
    retryTtlMs: [200, 400, 600],
    webhookTimeoutMs: 1000,
    reconnectDelayMs: 200,
    ...overrides,
  };

  const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(CONFIG)
    .useValue(config)
    .compile();
  const redis = moduleRef.get<Redis>(REDIS);
  await cleanRedis(redis);
  await moduleRef.init();

  const broker = moduleRef.get(BrokerService);
  if (config.amqpUrl === url) {
    await waitFor(() => broker.isReady());
  }

  let appClosed = false;
  const closeApp = async () => {
    if (appClosed) return;
    appClosed = true;
    await moduleRef.close();
  };

  return {
    sink,
    redis,
    config,
    moduleRef,
    publish: (event) => harnessPublish(url, Buffer.from(JSON.stringify(event))),
    publishRaw: (content) => harnessPublish(url, content),
    counts: async () =>
      withChannel(url, async (ch) => {
        const out: Record<string, number> = {};
        for (const q of ['notifications.work', 'notifications.retry.1', 'notifications.retry.2', 'notifications.retry.3', 'notifications.dlq']) {
          out[q] = (await ch.checkQueue(q)).messageCount;
        }
        return out;
      }),
    dlqMessages: async () =>
      withChannel(url, async (ch) => {
        const out: amqp.GetMessage[] = [];
        for (;;) {
          const m = await ch.get('notifications.dlq', { noAck: true });
          if (!m) break;
          out.push(m);
        }
        return out;
      }),
    closeApp,
    close: async () => {
      await closeApp();
      await sink.close();
      await resetBroker(url);
    },
  };
}

/** Publishes through a short-lived connection (robust against broker restarts in tests). */
async function harnessPublish(url: string, content: Buffer): Promise<void> {
  await withChannel(url, async (ch) => {
    ch.publish('chat.events', 'message.created', content, { persistent: true, contentType: 'application/json' });
    await ch.waitForConfirms();
  });
}
```

1. *Nghĩa là gì:* `createHarness` làm bảy việc theo thứ tự: reset broker → dựng sink → ghép config (TTL retry **`[200, 400, 600]` ms** thay vì 5s/30s/5m, timeout webhook 1s) → tạo app Nest thật bằng `Test.createTestingModule({ imports: [AppModule] })` và thay `CONFIG` bằng config test → dọn Redis → `init()` → chờ `broker.isReady()`.
2. *Vì sao cần:* mỗi spec không phải lặp ~40 dòng dựng môi trường, và cả bốn spec dùng cùng một cách dựng nên không lệch nhau. `publish` mở **một kết nối ngắn hạn riêng** để vẫn chạy được khi broker bị đóng kết nối giữa test.
3. *Vì sao chọn cách này:* thay `CONFIG` bằng `overrideProvider(CONFIG).useValue(config)` — đây chính là lý do `CONFIG` là token DI (Task 2); test đổi TTL/URL mà không đụng biến môi trường. App là **app Nest thật** chứ không phải từng class tạo tay: ta muốn thử luôn việc ráp DI.
4. *Hoạt động thế nào:* `closeApp()` đóng riêng app (graceful shutdown) nhưng giữ sink/Redis để còn kiểm tra; `close()` đóng tất cả và `resetBroker`.

Test của consumer — mười ba kịch bản, mỗi cái trả lời một câu hỏi vận hành: gửi đúng một lần cho mọi người nhận (có header idempotency + correlation); event giao lại thì **không gọi webhook lần hai**; retry qua các bậc TTL đến khi webhook phục hồi rồi dừng; hết 3 bậc ⇒ vào DLQ (đúng **4 lần** gọi: lần đầu + 3 retry) và khoá **không bị đốt**; khoá không bị đốt trong lúc chờ ở retry queue; **lỗi một phần** (chỉ người lỗi được gửi lại); `busy` đi vào retry; 4xx ⇒ `rejected`, không retry; 429 ⇒ retry; webhook treo ⇒ timeout ⇒ retry; event hỏng ⇒ DLQ ngay; event không có người nhận ⇒ ack; và **`prefetch=1`**: tuần tự, đúng thứ tự publish.

**Tạo file** `notification-service/src/consumer/notification.consumer.spec.ts`:

```typescript file=notification-service/src/consumer/notification.consumer.spec.ts
import { createHarness, Harness, makeEvent, waitFor } from '../../test/harness';
import { SinkResponse } from '../../test/webhook-sink';

describe('NotificationConsumer', () => {
  let h: Harness;

  afterEach(async () => {
    await h.close();
  });

  const key = (e: string, r: string) => `notif:${e}:${r}`;
  const requestsFor = (recipient: string) =>
    h.sink.requests.filter((r) => r.body.recipientId === recipient);

  it('delivers exactly once to every recipient with idempotency and correlation headers', async () => {
    h = await createHarness();
    const event = makeEvent({ recipientIds: ['u1', 'u2'], correlationId: 'corr-42' });

    await h.publish(event);

    await waitFor(() => h.sink.requests.length === 2);
    expect(h.sink.requests.map((r) => r.body.recipientId).sort()).toEqual(['u1', 'u2']);
    expect(h.sink.requests[0].headers['idempotency-key']).toBe(`${event.eventId}:u1`);
    expect(h.sink.requests[0].headers['x-correlation-id']).toBe('corr-42');
    await waitFor(async () => (await h.redis.get(key(event.eventId, 'u2'))) === 'done');
    expect(await h.redis.get(key(event.eventId, 'u1'))).toBe('done');
    const counts = await h.counts();
    expect(Object.values(counts).every((n) => n === 0)).toBe(true);
  });

  it('does not call the webhook again when the same event is redelivered', async () => {
    h = await createHarness();
    const event = makeEvent({ recipientIds: ['u1'] });
    await h.publish(event);
    await waitFor(() => h.sink.requests.length === 1);
    await waitFor(async () => (await h.redis.get(key(event.eventId, 'u1'))) === 'done');

    await h.publish(event); // broker redelivery / duplicate publish with the same eventId
    await new Promise((r) => setTimeout(r, 500));

    expect(h.sink.requests).toHaveLength(1);
    expect(Object.values(await h.counts()).every((n) => n === 0)).toBe(true);
  });

  it('retries through the TTL tiers until the webhook recovers, then stops', async () => {
    h = await createHarness();
    h.sink.setResponder((req) => ({ status: req.n <= 2 ? 500 : 200 }));
    const event = makeEvent({ recipientIds: ['u1'] });

    await h.publish(event);

    await waitFor(() => h.sink.requests.length === 3);
    const [a, b, c] = h.sink.requests;
    expect(b.at - a.at).toBeGreaterThanOrEqual(150); // tier 1 TTL = 200ms
    expect(c.at - b.at).toBeGreaterThanOrEqual(330); // tier 2 TTL = 400ms
    await waitFor(async () => (await h.redis.get(key(event.eventId, 'u1'))) === 'done');
    await new Promise((r) => setTimeout(r, 900));
    expect(h.sink.requests).toHaveLength(3);
    expect(Object.values(await h.counts()).every((n) => n === 0)).toBe(true);
  });

  it('parks the event in the DLQ after the retry tiers are exhausted and releases the key', async () => {
    h = await createHarness();
    h.sink.setResponder(() => ({ status: 500 }));
    const event = makeEvent({ recipientIds: ['u1'] });

    await h.publish(event);

    await waitFor(async () => (await h.counts())['notifications.dlq'] === 1, 10000);
    expect(h.sink.requests).toHaveLength(4); // first delivery + 3 retries
    const [parked] = await h.dlqMessages();
    expect(parked.properties.headers?.['x-reason']).toBe('retries-exhausted');
    expect(JSON.parse(parked.content.toString()).eventId).toBe(event.eventId);
    expect(await h.redis.get(key(event.eventId, 'u1'))).toBeNull(); // not burned
  });

  it('does not burn the idempotency key while a failed delivery waits in a retry queue', async () => {
    h = await createHarness({ retryTtlMs: [5000, 5000, 5000] });
    h.sink.setResponder(() => ({ status: 500 }));
    const event = makeEvent({ recipientIds: ['u1'] });

    await h.publish(event);

    await waitFor(async () => (await h.counts())['notifications.retry.1'] === 1);
    expect(await h.redis.get(key(event.eventId, 'u1'))).toBeNull();
  });

  it('after a partial failure only the failed recipient is re-sent', async () => {
    h = await createHarness();
    let u2Calls = 0;
    h.sink.setResponder((req) => {
      if (req.body.recipientId === 'u2') {
        u2Calls++;
        return { status: u2Calls <= 2 ? 500 : 200 };
      }
      return { status: 200 };
    });
    const event = makeEvent({ recipientIds: ['u1', 'u2', 'u3'] });

    await h.publish(event);

    await waitFor(async () => (await h.redis.get(key(event.eventId, 'u2'))) === 'done', 10000);
    expect(requestsFor('u1')).toHaveLength(1);
    expect(requestsFor('u3')).toHaveLength(1);
    expect(requestsFor('u2')).toHaveLength(3);
  });

  it('a busy claim (another worker in flight) goes to retry instead of calling the webhook', async () => {
    h = await createHarness();
    const event = makeEvent({ recipientIds: ['u1'] });
    await h.redis.set(key(event.eventId, 'u1'), 'processing', 'PX', 500);

    await h.publish(event);

    await new Promise((r) => setTimeout(r, 150));
    expect(h.sink.requests).toHaveLength(0);
    await waitFor(() => h.sink.requests.length === 1, 5000); // claim expired, retry delivers once
    expect(requestsFor('u1')).toHaveLength(1);
  });

  it('a permanent 4xx is rejected without retrying', async () => {
    h = await createHarness();
    h.sink.setResponder(() => ({ status: 400 }));
    const event = makeEvent({ recipientIds: ['u1'] });

    await h.publish(event);

    await waitFor(async () => (await h.redis.get(key(event.eventId, 'u1'))) === 'rejected');
    await new Promise((r) => setTimeout(r, 900));
    expect(h.sink.requests).toHaveLength(1);
    expect(Object.values(await h.counts()).every((n) => n === 0)).toBe(true);
  });

  it('429 is retried', async () => {
    h = await createHarness();
    h.sink.setResponder((req) => ({ status: req.n === 1 ? 429 : 200 }));
    const event = makeEvent({ recipientIds: ['u1'] });

    await h.publish(event);

    await waitFor(() => h.sink.requests.length === 2);
    await waitFor(async () => (await h.redis.get(key(event.eventId, 'u1'))) === 'done');
  });

  it('a hanging webhook is treated as a failure and retried', async () => {
    h = await createHarness({ webhookTimeoutMs: 150 });
    h.sink.setResponder((req) => (req.n === 1 ? { status: 200, delayMs: 700 } : { status: 200 }));
    const event = makeEvent({ recipientIds: ['u1'] });

    await h.publish(event);

    await waitFor(async () => (await h.redis.get(key(event.eventId, 'u1'))) === 'done', 8000);
    expect(h.sink.requests.length).toBeGreaterThanOrEqual(2);
  });

  it('sends malformed events straight to the DLQ without retrying or calling the webhook', async () => {
    h = await createHarness();

    await h.publishRaw(Buffer.from('not json'));
    await h.publishRaw(Buffer.from(JSON.stringify({ ...makeEvent(), version: 2 })));
    await h.publishRaw(Buffer.from(JSON.stringify({ type: 'message.created', version: 1 })));

    await waitFor(async () => (await h.counts())['notifications.dlq'] === 3);
    const reasons = (await h.dlqMessages()).map((m) => m.properties.headers?.['x-reason']).sort();
    expect(reasons).toEqual(['invalid-json', 'invalid-schema', 'unsupported-version']);
    expect(h.sink.requests).toHaveLength(0);
    const counts = await h.counts();
    expect(counts['notifications.retry.1']).toBe(0);
  });

  it('acknowledges an event with no recipients without calling the webhook', async () => {
    h = await createHarness();

    await h.publish(makeEvent({ recipientIds: [] }));

    await new Promise((r) => setTimeout(r, 400));
    expect(h.sink.requests).toHaveLength(0);
    expect(Object.values(await h.counts()).every((n) => n === 0)).toBe(true);
  });

  it('prefetch=1: handles events one at a time, in publish order', async () => {
    h = await createHarness();
    h.sink.setResponder(() => ({ status: 200, delayMs: 100 } as SinkResponse));
    const events = Array.from({ length: 5 }, (_, i) => makeEvent({ recipientIds: ['u1'], preview: `m${i}` }));

    for (const e of events) await h.publish(e);

    await waitFor(() => h.sink.requests.length === 5, 10000);
    expect(h.sink.maxConcurrent()).toBe(1);
    expect(h.sink.requests.map((r) => r.body.eventId)).toEqual(events.map((e) => e.eventId));
  });
});
```

```bash run cwd=notification-service expect=fail match="Nest could not find Symbol\(REDIS\)" timeout=300
npx jest src/consumer --forceExit
```

**Vì sao đỏ.** `AppModule` vẫn là bản giữ chỗ của Task 1 (không import `RedisModule`, không có provider nào), nên dòng `moduleRef.get(REDIS)` trong harness báo `Nest could not find Symbol(REDIS) element (this provider does not exist in the current context)` — cả 13 test đỏ cùng một lý do. `--forceExit` cần ở bước đỏ này vì harness đã dựng sink (một HTTP server) mà `afterEach` không với tới được khi `createHarness` ném lỗi — nếu không Jest sẽ chờ mãi.

### Bước 2 — Ráp module: `ConfigModule` và `AppModule` (GREEN, phần 1)

**Tạo file** `notification-service/src/config.module.ts`:

```typescript file=notification-service/src/config.module.ts
import { Global, Module } from '@nestjs/common';
import { CONFIG, loadConfig } from './config';

@Global()
@Module({
  providers: [{ provide: CONFIG, useFactory: () => loadConfig() }],
  exports: [CONFIG],
})
export class ConfigModule {}
```

**Ghi đè file** `notification-service/src/app.module.ts`:

```typescript file=notification-service/src/app.module.ts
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
```

1. *Nghĩa là gì:* `ConfigModule` là một provider `useFactory: () => loadConfig()`; `AppModule` import nó cùng `RedisModule` và khai báo bốn provider.
2. *Vì sao cần:* NestJS dựng đồ thị phụ thuộc (DI) từ đây — `NotificationConsumer` cần `BrokerService`, `IdempotencyService`, `WebhookClient`, `CONFIG`.
3. *Vì sao chọn cách này:* `useFactory` chạy **một lần lúc khởi động**: cấu hình sai (thiếu `AMQP_URL`) ⇒ `loadConfig` ném lỗi ⇒ app không lên (fail-fast, Task 2). `@Global()` để `RedisModule`/service nào cũng `@Inject(CONFIG)` mà khỏi import lặp.
4. *Hoạt động thế nào:* `main.ts` (Task 7) chỉ việc `createApplicationContext(AppModule)`.

### Bước 3 — Viết `NotificationConsumer` (GREEN, phần 2)

> Đây là bản lúc viết tính năng. Task 11 sẽ siết bốn chỗ (`inflight` thành `Set`, giới hạn requeue…). **Đừng** viết trước: các lỗi đó chỉ có nghĩa khi bạn đã thấy bản chưa sửa.

**Tạo file** `notification-service/src/consumer/notification.consumer.ts`:

```typescript file=notification-service/src/consumer/notification.consumer.ts
import { BeforeApplicationShutdown, Inject, Injectable, Logger, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { CONFIG, NotificationConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { MessageCreatedEvent, parseEvent } from '../broker/event.schema';
import { DLQ, RETRY_QUEUES, WORK_QUEUE } from '../broker/topology';
import { IdempotencyService } from '../idempotency/idempotency.service';
import { WebhookClient } from '../delivery/webhook.client';

type RecipientOutcome = 'done' | 'retry';

@Injectable()
export class NotificationConsumer implements OnModuleInit, BeforeApplicationShutdown {
  private readonly logger = new Logger(NotificationConsumer.name);
  private current?: { channel: amqp.ConfirmChannel; tag: string };
  private inflight?: Promise<void>;

  constructor(
    private readonly broker: BrokerService,
    private readonly idempotency: IdempotencyService,
    private readonly webhook: WebhookClient,
    @Inject(CONFIG) private readonly config: NotificationConfig,
  ) {}

  onModuleInit(): void {
    this.broker.onReady((channel) => this.start(channel));
  }

  async beforeApplicationShutdown(): Promise<void> {
    if (this.current) {
      await this.current.channel.cancel(this.current.tag).catch(() => undefined);
      this.current = undefined;
    }
    await this.inflight?.catch(() => undefined);
  }

  private async start(channel: amqp.ConfirmChannel): Promise<void> {
    // One message at a time: deterministic order for first deliveries, no concurrent webhook calls.
    await channel.prefetch(1);
    const { consumerTag } = await channel.consume(WORK_QUEUE, (msg) => {
      if (!msg) {
        // The broker cancelled this consumer (e.g. the queue was deleted): rebuild everything.
        this.logger.warn('consumer cancelled by the broker; restarting the connection');
        void this.broker.restart();
        return;
      }
      this.inflight = this.handle(channel, msg).finally(() => {
        this.inflight = undefined;
      });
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

      const { event } = parsed;
      let needsRetry = false;
      for (const recipientId of event.data.recipientIds) {
        if ((await this.deliverTo(event, recipientId)) === 'retry') needsRetry = true;
      }

      if (needsRetry) {
        await this.retryOrPark(channel, msg, event);
      }
      channel.ack(msg);
    } catch (err) {
      // Unexpected failure (Redis/broker hiccup): give the broker the message back after a pause.
      this.logger.error(`unexpected failure, requeueing: ${(err as Error).message}`);
      await new Promise((r) => setTimeout(r, this.config.reconnectDelayMs));
      try {
        channel.nack(msg, false, true);
      } catch {
        /* channel already gone: the broker redelivers on its own */
      }
    }
  }

  private async deliverTo(event: MessageCreatedEvent, recipientId: string): Promise<RecipientOutcome> {
    const claim = await this.idempotency.claim(event.eventId, recipientId);
    if (claim === 'done') return 'done';
    if (claim === 'busy') {
      this.logger.log(`[${event.correlationId}] ${recipientId} is busy elsewhere; will retry`);
      return 'retry';
    }

    let outcome: Awaited<ReturnType<WebhookClient['deliver']>>;
    try {
      outcome = await this.webhook.deliver({ event, recipientId });
    } catch (err) {
      await this.idempotency.release(event.eventId, recipientId);
      throw err;
    }

    if (outcome === 'ok') {
      // Mark done only now that the side-effect really happened.
      await this.idempotency.complete(event.eventId, recipientId, 'done');
      this.logger.log(`[${event.correlationId}] notified ${recipientId}`);
      return 'done';
    }
    if (outcome === 'rejected') {
      await this.idempotency.complete(event.eventId, recipientId, 'rejected');
      this.logger.warn(`[${event.correlationId}] provider rejected ${recipientId}; not retrying`);
      return 'done';
    }

    await this.idempotency.release(event.eventId, recipientId); // never burn the key on failure
    return 'retry';
  }

  private async retryOrPark(
    channel: amqp.ConfirmChannel,
    msg: amqp.ConsumeMessage,
    event: MessageCreatedEvent,
  ): Promise<void> {
    const attempt = Number(msg.properties.headers?.['x-attempt'] ?? 0);
    if (attempt < RETRY_QUEUES.length) {
      this.logger.log(`[${event.correlationId}] retry tier ${attempt + 1} for ${event.eventId}`);
      await this.publishConfirmed(channel, RETRY_QUEUES[attempt], msg, { 'x-attempt': attempt + 1 });
    } else {
      this.logger.error(`[${event.correlationId}] parking ${event.eventId} in the DLQ`);
      await this.publishConfirmed(channel, DLQ, msg, { 'x-reason': 'retries-exhausted' });
    }
  }

  /** Publishes a copy of the message and waits for the broker confirm (before the caller acks). */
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
        {
          persistent: true,
          contentType: 'application/json',
          headers: { ...headers, ...extraHeaders },
        },
        (err) => (err ? reject(err) : resolve()),
      );
    });
  }
}
```

Đọc code theo từng phần:

**(a) `start()` — đăng ký consumer.**

1. *Nghĩa là gì:* với mỗi channel mới: `prefetch(1)` rồi `consume('notifications.work', …)`. Callback nhận `msg`; `msg === null` nghĩa là **broker đã huỷ consumer** (ví dụ queue bị xoá) ⇒ ta gọi `broker.restart()` để dựng lại cả kết nối.
2. *Vì sao cần:* đăng ký trong `broker.onReady(...)` (từ `onModuleInit`) nên **mỗi lần reconnect** (Task 3) `start()` chạy lại trên channel mới — consumer tự hồi phục mà không có mã đặc biệt.
3. *Vì sao `prefetch(1)`:* xem hộp lỗi ngay dưới.
4. *Hoạt động thế nào:* `inflight` giữ Promise của message đang xử lý để shutdown chờ (hộp lỗi ở Task 11 giải thích vì sao ô đơn này chưa đủ).

**(b) `deliverTo()` — một người nhận.**

1. *Nghĩa là gì:* `claim` → `done`: bỏ qua; `busy`: coi là cần retry; `claimed`: gọi webhook rồi `ok` ⇒ `complete('done')`, `rejected` ⇒ `complete('rejected')` (và **trả `'done'`** vì retry một request sai vĩnh viễn là vô ích), `retry` ⇒ `release` (nhả khoá) và trả `'retry'`.
2. *Vì sao cần:* đây là chỗ **sửa lỗi thiết kế #1** (Task 4): khoá chỉ được đánh `done` sau khi webhook thành công; mọi đường lỗi đều **nhả khoá** để lần retry thật sự gửi lại. Nếu `deliver` ném bất ngờ, `catch` cũng `release` rồi ném tiếp.
3. *Vì sao `busy` đi vào retry chứ không bỏ qua:* nếu worker kia chết, khoá `processing` sẽ tự hết hạn; lần retry sau `claim` được và gửi. (Đổi lại: một lần `busy` tiêu một bậc retry — ghi ở "Giới hạn đã biết".)
4. *Hoạt động thế nào:* test `a busy claim … goes to retry` đặt sẵn khoá `processing` 500 ms, kiểm webhook chưa được gọi sau 150 ms, rồi đúng một lần gọi sau khi khoá hết hạn.

**(c) `retryOrPark()` + `publishConfirmed()` — retry bền, ack sau cùng.**

1. *Nghĩa là gì:* số lần đã thử nằm ở header **`x-attempt`** của chính message. `attempt < 3` ⇒ publish **bản copy** vào `notifications.retry.<attempt+1>`; ngược lại ⇒ vào DLQ với `x-reason: retries-exhausted`. Sau đó mới `ack` bản gốc. `publishConfirmed` dùng `sendToQueue` trên **confirm channel** và chỉ resolve khi broker xác nhận.
2. *Vì sao cần:* retry phải có **độ trễ** và **sống sót qua restart** (lỗi thiết kế #3). Đưa message vào retry queue có TTL giao việc đếm giờ cho broker (Task 3).
3. *Vì sao chọn cách này:* xem hộp lỗi "nack vs publish copy" dưới đây. `x-death` là header RabbitMQ tự thêm vào message đã bị dead-letter; ta bỏ nó khỏi bản copy để lịch sử cũ không dồn lại.
4. *Hoạt động thế nào:* cả **event** được retry (không tách riêng từng người nhận) — người đã `done` bị bỏ qua nhờ idempotency, nên chỉ người lỗi được gửi lại (test `after a partial failure only the failed recipient is re-sent`: `u1`, `u3` đúng 1 lần, `u2` đúng 3 lần).

**(d) `beforeApplicationShutdown` — tắt êm.** `cancel(consumerTag)` để ngừng nhận message **mới**, rồi chờ message đang dở xong (và đã ack) *trước khi* `BrokerService` đóng channel (nó đóng ở `onApplicationShutdown`, chạy sau). Nếu không, message dở dang bị giao lại ⇒ gửi trùng. Task 7 chứng minh điều này.

### ⚠ Lỗi thiết kế gốc (#2): không đặt `prefetch`

- **Triệu chứng.** Khi có vài message đến cùng lúc, nhiều webhook chạy **song song**; thứ tự gửi lộn xộn; một webhook chậm không chặn được các webhook sau mà còn dồn tải lên provider đang yếu.
- **Nguyên nhân gốc.** Không đặt `prefetch`, RabbitMQ giao **mọi** message đang chờ cho consumer cùng lúc (không giới hạn số message chưa ack). Handler `async` của Node xử lý chúng đồng thời.
- **Các phương án.**
  - **A. Không giới hạn** (hành vi gốc): nhanh nhất, nhưng không có thứ tự và không kiểm soát tải.
  - **B. `prefetch(1)`**: mỗi lúc một message; message kế chỉ tới khi message trước đã ack.
  - **C. `prefetch(N)` với N nhỏ (ví dụ 5)**: song song có giới hạn; nhanh hơn B nhưng thứ tự lần giao đầu không còn xác định và khó kiểm thử.
  - **D. Tự xếp hàng trong RAM (semaphore).** Cùng hiệu quả với B nhưng message đã giao ra khỏi broker sẽ **mất** nếu process chết.
- **Chọn gì & vì sao.** **B.** Với thông báo, thông lượng thấp, nên ưu tiên *xác định* (tuần tự, thứ tự lần giao đầu = thứ tự publish, không bao giờ hai webhook cùng lúc) hơn tốc độ. Đổi lại: một webhook chậm làm chậm cả hàng đợi (giảm nhẹ bằng timeout 3 giây ở Task 5), và **retry có thể đảo thứ tự** — chấp nhận vì thông báo không cần chặt chẽ về thứ tự.
- **Cách sửa.** Dòng `await channel.prefetch(1)` trong `start()`.
- **Cách kiểm chứng.** Test `prefetch=1: handles events one at a time, in publish order` — sink trễ 100 ms mỗi request, năm event liên tiếp; khẳng định `sink.maxConcurrent() === 1` và thứ tự request bằng thứ tự publish.

### ⚠ Quyết định: retry bằng *publish bản copy rồi mới ack*, không `nack`/`requeue`

- **Triệu chứng nếu làm ngây thơ.** `nack(msg, false, true)` đưa message về **đầu** hàng ngay lập tức: webhook bị gọi liên tục (vòng lặp nóng) đúng lúc provider đang lỗi.
- **Nguyên nhân gốc.** `nack` + requeue của AMQP **không có độ trễ**. Muốn trễ thì message phải "ngủ" ở đâu đó — trong RAM (mất khi chết) hoặc trong một queue có TTL (bền).
- **Các phương án.**
  - **A. `nack(requeue)` ngay.** Đơn giản; vòng lặp nóng, không backoff.
  - **B. `setTimeout` rồi `nack`.** Có trễ, nhưng đếm giờ trong RAM: process chết là mất retry và message đang chờ bị giao lại ngay khi kết nối đóng (lỗi thiết kế #3).
  - **C. Publish bản copy sang `retry.N` (TTL) rồi `ack` bản gốc, ack **sau** khi broker confirm.**
  - **D. Ack trước rồi publish.** Nhanh hơn một nhịp nhưng nếu chết giữa chừng thì **mất** message.
- **Chọn gì & vì sao.** **C.** Trễ do broker đếm nên bền qua restart; ack *sau* confirm nghĩa là chết giữa chừng chỉ gây **trùng** (bản gốc chưa ack nên được giao lại; idempotency lo phần trùng), không gây **mất** — đúng nguyên tắc "thà trùng còn hơn mất" của at-least-once. Phương án D chính là cách duy nhất mất dữ liệu nên bị loại.
- **Cách sửa.** `publishConfirmed()` (callback của `sendToQueue` là chỗ chờ confirm) và thứ tự `retryOrPark(...)` → `channel.ack(msg)` trong `handle()`.
- **Cách kiểm chứng.** Test `retries through the TTL tiers…` (khoảng cách giữa các lần gọi ≥ TTL của bậc tương ứng) và `parks the event in the DLQ…`; hai test này chạy qua đúng đường publish-rồi-ack.

> **Ngưỡng thời gian.** `b.at - a.at >= 150` (TTL bậc 1 = 200 ms) và `c.at - b.at >= 330` (bậc 2 = 400 ms) cố ý nới ~25% xuống dưới TTL để không đỏ ngẫu nhiên do làm tròn timer; test `busy` chờ tối đa 5 giây. Nếu máy rất tải mà vẫn đỏ, chạy lại trước khi nghi ngờ code.

```bash run cwd=notification-service match="Tests:.*13 passed" timeout=300
npx jest src/consumer && npx tsc --noEmit
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "feat(notification-service): add NotificationConsumer with idempotent delivery, TTL retry tiers and DLQ"
```

---
## Task 7: `main.ts`, tắt êm, nối lại và khởi động khi broker chết — chứng minh bằng test vòng đời

**Mục tiêu.** Viết điểm vào thật (`main.ts`) và **chứng minh** bốn tính chất vận hành đã thiết kế ở Task 3 và 6: tắt êm (xong việc đang dở rồi mới thoát), nối lại khi broker đóng kết nối, tự dựng lại khi queue bị xoá dưới chân consumer, và khởi động được khi broker chưa lên. **Vì sao ở lúc này:** các cơ chế đã có từ Task 3 và 6, nhưng chưa ai kiểm chúng bằng cách *phá* hạ tầng thật. Đây là task duy nhất của phase mà phần lớn test **xanh ngay** — chúng là bằng chứng chứ không dẫn dắt thiết kế; nếu một test đỏ thì lỗi nằm ở Task 3/6.

**File:** Tạo `notification-service/src/consumer/notification.lifecycle.spec.ts`; Sửa `test/harness.ts`, `src/main.ts`.

**Hợp đồng tạo ra:** `node dist/main.js` chạy được như một process thật: thoát êm khi nhận `SIGTERM`, thoát mã `1` khi cấu hình sai.

### Bốn kịch bản

| Kịch bản | Cách tái hiện (thật) | Hành vi mong đợi |
|---|---|---|
| **Tắt êm** | sink trễ 500 ms; khi request đang bay thì `closeApp()` | khoá Redis đã `done` **trước khi** tắt xong; **không bị giao lại** sau đó |
| **Broker đóng mọi kết nối** | `rabbitmqctl close_all_connections --vhost chat_test` | `BrokerService` nối lại; message kế tiếp vẫn được gửi |
| **Queue bị xoá dưới chân consumer** | `ch.deleteQueue('notifications.work')` | consumer nhận `msg === null` ⇒ `restart()` ⇒ topology dựng lại ⇒ chạy tiếp |
| **Khởi động khi broker chết** | `amqpUrl` trỏ cổng 5999 (không ai nghe) | app lên bình thường (`isReady() === false`), tắt không treo/không ném lỗi |

### Bước 1 — Viết test vòng đời (RED có lý do)

**Tạo file** `notification-service/src/consumer/notification.lifecycle.spec.ts`:

```typescript file=notification-service/src/consumer/notification.lifecycle.spec.ts
import { execFileSync, spawnSync } from 'child_process';
import { createHarness, Harness, makeEvent, waitFor } from '../../test/harness';
import { BrokerService } from '../broker/broker.service';
import { withChannel } from '../../test/broker';

const hasRabbitmqctl = spawnSync('rabbitmqctl', ['--version']).status === 0;
const key = (e: string, r: string) => `notif:${e}:${r}`;

describe('notification-service lifecycle', () => {
  let h: Harness;

  afterEach(async () => {
    await h.close();
  });

  it('graceful shutdown finishes the in-flight message, acknowledges it and does not redeliver', async () => {
    h = await createHarness();
    h.sink.setResponder(() => ({ status: 200, delayMs: 500 }));
    const event = makeEvent({ recipientIds: ['u1'] });
    await h.publish(event);
    await waitFor(() => h.sink.requests.length === 1); // the handler is now blocked inside the webhook call

    await h.closeApp();

    expect(await h.redis.get(key(event.eventId, 'u1'))).toBe('done'); // finished before closing
    await new Promise((r) => setTimeout(r, 400));
    expect(h.sink.requests).toHaveLength(1); // not redelivered after shutdown
    const counts = await h.counts();
    expect(counts['notifications.work']).toBe(0);
  });

  (hasRabbitmqctl ? it : it.skip)(
    'recovers after the broker drops every connection and keeps delivering',
    async () => {
      h = await createHarness();
      const first = makeEvent({ recipientIds: ['u1'] });
      await h.publish(first);
      await waitFor(() => h.sink.requests.length === 1);

      execFileSync('rabbitmqctl', ['close_all_connections', '--vhost', 'chat_test', 'lifecycle-test']);
      const broker = h.moduleRef.get(BrokerService);
      await waitFor(() => broker.isReady(), 10000);

      const second = makeEvent({ recipientIds: ['u2'] });
      await h.publish(second);
      await waitFor(() => h.sink.requests.length === 2, 10000);
      expect(h.sink.requests[1].body.recipientId).toBe('u2');
    },
  );

  it('rebuilds itself when the work queue is deleted under the consumer', async () => {
    h = await createHarness();
    await withChannel(process.env.AMQP_URL!, async (ch) => {
      await ch.deleteQueue('notifications.work');
    });
    const broker = h.moduleRef.get(BrokerService);

    // isReady() is still true until the broker's cancel notification arrives: wait for the
    // drop first, otherwise the publish below can hit the window where the queue is gone.
    await waitFor(() => !broker.isReady(), 10000);
    await waitFor(() => broker.isReady(), 10000);
    const event = makeEvent({ recipientIds: ['u1'] });
    await h.publish(event);

    await waitFor(() => h.sink.requests.length === 1, 10000);
  });

  it('starts and shuts down cleanly while the broker is unreachable', async () => {
    h = await createHarness({ amqpUrl: 'amqp://chat:chat@localhost:5999/chat_test' });
    const broker = h.moduleRef.get(BrokerService);

    expect(broker.isReady()).toBe(false);
    await new Promise((r) => setTimeout(r, 500)); // a few reconnect attempts
    expect(broker.isReady()).toBe(false);

    await h.closeApp(); // must not hang or throw
  });
});
```

Test `close_all_connections` tự `skip` nếu máy không có `rabbitmqctl`, và dùng `--vhost chat_test` (xem hộp lỗi ở Task 3).

```bash run cwd=notification-service expect=fail match="Connection is closed" timeout=300
npx jest src/consumer/notification.lifecycle --forceExit
```

**Vì sao đỏ.** Test tắt êm kiểm `h.redis.get(...)` **sau** `closeApp()`. Nhưng ở Task 6 harness lấy Redis từ chính app (`moduleRef.get(REDIS)`), mà `RedisModule` đóng client đó lúc shutdown ⇒ `Error: Connection is closed.` Đây là lỗi của *harness*, không phải của consumer — nên sửa harness ngay dưới đây.

### ⚠ Lỗi hay gặp: harness dùng client Redis của chính app để kiểm sau khi app đã đóng

- **Triệu chứng.** `Error: Connection is closed.` ở dòng `expect(await h.redis.get(...))` của test graceful shutdown, dù consumer đã làm đúng. Ledger ghi là P6-R11.
- **Nguyên nhân gốc.** Hai vai trò bị gộp: Redis của app (để consumer chạy) và Redis để **người kiểm tra** đọc kết quả. Tắt êm là *đóng* client của app; ta lại đang dùng cái đã đóng để xác nhận rằng việc tắt êm đã làm xong việc.
- **Các phương án.**
  - **A. Giữ client của app, đọc Redis trước khi `closeApp()`.** Nhưng test cần đọc **sau** để chứng minh "xong việc rồi mới tắt".
  - **B. Khoá cứng dùng `ioredis` tạo mới trong từng test.** Lặp mã, dễ quên đóng ⇒ rò kết nối.
  - **C. Harness tạo **một client Redis độc lập** (`new Redis(config.redisUrl)`), đóng ở `close()`.** Sống lâu hơn app.
- **Chọn gì & vì sao.** **C:** người kiểm tra phải sống lâu hơn thứ nó kiểm tra; harness lo đóng nên spec không phải nhớ. Cái giá: một kết nối Redis nữa trong test (không đáng kể).
- **Cách sửa.**

**Sửa file** `notification-service/test/harness.ts`:

```edit file=notification-service/test/harness.ts
<<<<<<< SEARCH
import { CONFIG, loadConfig, NotificationConfig } from '../src/config';
import { MessageCreatedEvent } from '../src/broker/event.schema';
import { BrokerService } from '../src/broker/broker.service';
import { REDIS } from '../src/redis/redis.module';
import { cleanRedis } from './redis-cleanup';
import { resetBroker, withChannel } from './broker';
import { startWebhookSink, WebhookSink } from './webhook-sink';
=======
import { CONFIG, loadConfig, NotificationConfig } from '../src/config';
import { MessageCreatedEvent } from '../src/broker/event.schema';
import { BrokerService } from '../src/broker/broker.service';
import { cleanRedis } from './redis-cleanup';
import { resetBroker, withChannel } from './broker';
import { startWebhookSink, WebhookSink } from './webhook-sink';
>>>>>>> REPLACE
<<<<<<< SEARCH
    .overrideProvider(CONFIG)
    .useValue(config)
    .compile();
  const redis = moduleRef.get<Redis>(REDIS);
  await cleanRedis(redis);
  await moduleRef.init();

=======
    .overrideProvider(CONFIG)
    .useValue(config)
    .compile();
  // Independent client for assertions: the app's own client is closed by closeApp().
  const redis = new Redis(config.redisUrl);
  await cleanRedis(redis);
  await moduleRef.init();

>>>>>>> REPLACE
<<<<<<< SEARCH
    closeApp,
    close: async () => {
      await closeApp();
      await sink.close();
      await resetBroker(url);
    },
=======
    closeApp,
    close: async () => {
      await closeApp();
      await redis.quit();
      await sink.close();
      await resetBroker(url);
    },
>>>>>>> REPLACE
```

- **Cách kiểm chứng.** Chạy lại spec vòng đời ở Bước 2 (xanh), và `rabbitmqctl list_connections -q -p chat_test` rỗng sau khi chạy.

### Bước 2 — Sửa harness (GREEN)

```bash run cwd=notification-service match="Tests:.*4 passed" timeout=300
npx jest src/consumer/notification.lifecycle && npx tsc --noEmit
```

Hai điều đáng đọc trong spec vòng đời:

1. **`isReady()` vẫn `true` cho tới khi broker gửi `cancel`.** Test "queue bị xoá" phải chờ `isReady()` chuyển **false → true** rồi mới publish, vì ngay sau `deleteQueue`, `BrokerService` chưa biết gì (`isReady()` chỉ nhìn `channel !== undefined`) — publish lúc đó rơi đúng vào khoảng queue không còn tồn tại và event bị broker vứt. Đây không phải lỗi của code: `amqplib` 0.10.9 báo việc huỷ consumer bằng cách gọi callback với `null`, và test chờ tín hiệu đó. (Ledger P6-R11.)
2. **Test tắt êm kiểm `h.sink.requests` còn 1 sau 400 ms** — nếu `beforeApplicationShutdown` không chờ message đang dở thì bản gốc chưa ack sẽ bị giao lại và sink thấy request thứ hai.

### Bước 3 — `main.ts` thật

**Sửa file** `notification-service/src/main.ts`:

```edit file=notification-service/src/main.ts
<<<<<<< SEARCH
import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.createApplicationContext(AppModule);
  app.enableShutdownHooks();
}
bootstrap();
=======
import 'reflect-metadata';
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
  new Logger('Bootstrap').error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* `createApplicationContext` dựng DI **không mở HTTP** (service này chỉ là consumer); `enableShutdownHooks()` bắt `SIGTERM`/`SIGINT` và chạy chuỗi shutdown của Nest; `bootstrap().catch(...)` log lỗi rồi `process.exit(1)`.
2. *Vì sao cần:* **không có `enableShutdownHooks()` thì Nest không lắng nghe tín hiệu** — `beforeApplicationShutdown` của consumer (Task 6) không bao giờ chạy khi bạn `kill`/Docker dừng container. Còn `exit(1)` cho Docker/systemd biết đây là lỗi (ví dụ thiếu `AMQP_URL`) thay vì "thoát bình thường".
3. *Vì sao chọn cách này:* khởi động **không bị chặn** bởi broker: `BrokerService.onModuleInit` không bao giờ ném (Task 3) nên service lên được dù RabbitMQ chưa chạy, và tự nối khi broker xuất hiện.
4. *Hoạt động thế nào:* khi nhận `SIGTERM`: `NotificationConsumer.beforeApplicationShutdown` (huỷ consumer, chờ việc dở) → `BrokerService.onApplicationShutdown` (đóng channel/connection) → `RedisModule.onApplicationShutdown` (`quit`, chờ `end`).

### Bước 4 — Chạy process thật (không chỉ test)

Test vòng đời chạy trong Jest; ở đây ta build rồi chạy **tiến trình thật** để chắc `main.ts` đúng. Ba kịch bản, mỗi cái do chính lệnh tắt (không để tiến trình thừa):

```bash run cwd=notification-service match="AMQP ready" timeout=180
npm run build
set -a; . ./.env.test; set +a
export PUSH_WEBHOOK_URL=http://127.0.0.1:3099/hook
LOG="$(mktemp)"
node dist/main.js >"$LOG" 2>&1 &
PID=$!
for _ in $(seq 1 30); do grep -q "AMQP ready" "$LOG" && break; sleep 0.5; done
cat "$LOG"
kill -TERM "$PID"
wait "$PID" || echo "exit code after SIGTERM: $?"
! grep -qE "^\s+at " "$LOG"
test -z "$(rabbitmqctl list_connections -q -p chat_test)"
```

Lệnh trên phải thấy `notification-service started`, `AMQP ready`, tiến trình thoát sau `SIGTERM` (Nest bắn lại chính tín hiệu nên mã thoát là `143`) **không có stack trace** và không còn kết nối nào ở vhost.

```bash run cwd=notification-service expect=fail match="AMQP_URL is required"
env -i PATH="$PATH" node dist/main.js
```

Cấu hình sai thì dừng ngay với thông báo rõ và mã thoát khác 0.

```bash run cwd=notification-service match="AMQP connect failed" timeout=60
LOG="$(mktemp)"
AMQP_URL=amqp://chat:chat@localhost:5999/chat_test PUSH_WEBHOOK_URL=http://127.0.0.1:3099/hook node dist/main.js >"$LOG" 2>&1 &
PID=$!
sleep 3
kill -0 "$PID"
cat "$LOG"
kill -TERM "$PID"
wait "$PID" || true
```

Broker không tới được (`5999`) mà process **vẫn sống** (`kill -0` thành công), liên tục thử nối lại và vẫn tắt được bằng `SIGTERM`.

### Bước 5 — Commit

```bash run
git add -A && git commit -qm "feat(notification-service): graceful shutdown, reconnect and no-broker startup verified"
```

---
## Task 8: chat-service — `EventPublisher` best-effort và bộ dựng event `message.created`

**Mục tiêu.** Dựng phía **người gửi event** trong chat-service: hàm dựng event v1, hàm lọc `correlationId`, và `EventPublisher` (kết nối RabbitMQ, confirm channel, message persistent, tự nối lại, **không bao giờ ném lỗi ra ngoài**). **Vì sao ở lúc này:** consumer (Task 6–7) đã chạy được; giờ mới làm bên gửi, và làm *riêng* trước khi nối vào `sendMessage` (Task 9) để kiểm publisher độc lập — bằng một consumer giả thật trên RabbitMQ thật (`test/amqp.ts`, Task 1).

**File:** Tạo `src/messaging/{events.ts, events.spec.ts, correlation.ts, correlation.spec.ts, event.publisher.ts, event.publisher.spec.ts, messaging.module.ts}`; Sửa `src/app.module.ts`.

**Hợp đồng tạo ra:**
- `buildMessageCreatedEvent({ message, recipientIds, correlationId }): MessageCreatedEvent`.
- `sanitizeCorrelationId(value: unknown): string | undefined`.
- `EventPublisher.publishMessageCreated(event): Promise<void>` — **không bao giờ reject**; `stats = { published, failed, skipped }`; `isConnected()`.
- `MessagingModule` (global) xuất `EventPublisher`; đọc `AMQP_URL` từ môi trường.

### Quyết định lớn của task: publish **best-effort**, *không* dùng transactional outbox

> Nguyên tắc vàng: **sự cố của broker không bao giờ được làm hỏng hay làm chậm việc gửi tin nhắn của người dùng.**

Lưu tin vào Postgres và publish lên RabbitMQ là **hai hệ thống, không chung transaction**. Nếu tiến trình chết (hoặc broker chết) đúng giữa hai bước, tin đã lưu nhưng event không bao giờ tới — thông báo bị mất.

- **Phương án A — Best-effort + publisher confirm (đã chọn).** `sendMessage` lưu tin, đẩy event lên broker ở **nền** (không `await`), chờ broker xác nhận tối đa 2 giây, lỗi thì log + đếm. Đơn giản, không đổi schema. Chấp nhận mất event trong cửa sổ hẹp "crash giữa commit và publish" hoặc "broker chết".
- **Phương án B — Transactional outbox (đã thử rồi bỏ).** Ghi một dòng `OutboxEvent` **cùng transaction** với `Message`; một `OutboxRelay` đọc bảng (`FOR UPDATE SKIP LOCKED`), publish có confirm, đánh dấu `publishedAt`, backoff khi lỗi, dọn dòng cũ. Không mất event, nhưng thêm một bảng + migration, một vòng lặp nền, retention, metric hàng đợi, và consumer vẫn phải khử trùng (at-least-once). Spec của phase từng được viết lại theo hướng này (commit `c8883cf`/`848b701`), **rồi được hoàn nguyên** (`2d574fa`) theo quyết định của chủ dự án: *bỏ outbox, quay lại publish best-effort* (ledger P6-R5).
- **Phương án C — Publish *trong* transaction DB (trước khi commit).** Nếu publish xong rồi commit lỗi thì consumer nhận event về một tin **không tồn tại**; còn giữ transaction mở trong lúc chờ broker làm chậm mọi người gửi tin. Tệ hơn A ở cả hai trục.
- **Chọn gì & vì sao.** **A.** Phase này dạy hợp đồng **broker + consumer** (retry bền, DLQ, idempotency, correlation id). Outbox là một mảng kiến thức riêng đủ lớn cho một phase riêng, và không đổi cách consumer hoạt động. Cái giá được ghi rõ ở "Giới hạn đã biết" cuối plan, **không giấu**. Ai cần "không mất event" thì thêm outbox ở một phase sau mà không phải sửa consumer.
- **Cách kiểm chứng.** Test `never rejects and counts a skip when the broker is unreachable` (Task này) và test `still saves and returns the message when the broker is unavailable` (Task 9).

### Bước 1 — Test hàm thuần trước (RED)

Hai hàm thuần, test nhanh, chưa cần broker.

**Tạo file** `src/messaging/events.spec.ts`:

```typescript file=src/messaging/events.spec.ts
import { buildMessageCreatedEvent } from './events';

const message = { id: 'm1', roomId: 'r1', senderId: 's1', content: 'hello' };

describe('buildMessageCreatedEvent', () => {
  it('builds a v1 event', () => {
    const e = buildMessageCreatedEvent({ message, recipientIds: ['u1', 'u2'], correlationId: 'c1' });

    expect(e).toMatchObject({
      type: 'message.created',
      version: 1,
      correlationId: 'c1',
      data: { messageId: 'm1', roomId: 'r1', senderId: 's1', preview: 'hello', recipientIds: ['u1', 'u2'] },
    });
    expect(e.eventId).toMatch(/^[0-9a-f-]{36}$/);
    expect(new Date(e.occurredAt).toString()).not.toBe('Invalid Date');
  });

  it('generates a new eventId every time', () => {
    const a = buildMessageCreatedEvent({ message, recipientIds: ['u1'], correlationId: 'c' });
    const b = buildMessageCreatedEvent({ message, recipientIds: ['u1'], correlationId: 'c' });
    expect(a.eventId).not.toBe(b.eventId);
  });

  it('cuts the preview at 100 characters without splitting surrogate pairs', () => {
    const long = '😀'.repeat(150);
    const e = buildMessageCreatedEvent({
      message: { ...message, content: long },
      recipientIds: ['u1'],
      correlationId: 'c',
    });

    expect(Array.from(e.data.preview)).toHaveLength(100);
    expect(e.data.preview).toBe('😀'.repeat(100));
  });
});
```

**Tạo file** `src/messaging/correlation.spec.ts`:

```typescript file=src/messaging/correlation.spec.ts
import { sanitizeCorrelationId } from './correlation';

describe('sanitizeCorrelationId', () => {
  it.each(['abc', 'req-123.x_y', 'A'.repeat(128), '550e8400-e29b-41d4-a716-446655440000'])(
    'accepts %s',
    (v) => expect(sanitizeCorrelationId(v)).toBe(v),
  );

  it.each([undefined, null, 42, '', 'has space', 'semi;colon', 'new\nline', 'A'.repeat(129), ['a']])(
    'rejects %p',
    (v) => expect(sanitizeCorrelationId(v)).toBeUndefined(),
  );
});
```

```bash run expect=fail match="Cannot find module './(events|correlation)'" timeout=300
npx jest src/messaging/events src/messaging/correlation
```

**Vì sao đỏ.** Chưa có `events.ts` và `correlation.ts`: `TS2307: Cannot find module './events'` (và `'./correlation'`).

### Bước 2 — Viết `events.ts` và `correlation.ts` (GREEN)

**Tạo file** `src/messaging/events.ts`:

```typescript file=src/messaging/events.ts
import { randomUUID } from 'crypto';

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
    preview: string;
    recipientIds: string[];
  };
}

const PREVIEW_CHARS = 100;

export function buildMessageCreatedEvent(input: {
  message: { id: string; roomId: string; senderId: string; content: string };
  recipientIds: string[];
  correlationId: string;
}): MessageCreatedEvent {
  const { message, recipientIds, correlationId } = input;
  return {
    eventId: randomUUID(),
    type: 'message.created',
    version: 1,
    occurredAt: new Date().toISOString(),
    correlationId,
    data: {
      messageId: message.id,
      roomId: message.roomId,
      senderId: message.senderId,
      // Code points, not UTF-16 units: never cut a surrogate pair in half.
      preview: Array.from(message.content).slice(0, PREVIEW_CHARS).join(''),
      recipientIds,
    },
  };
}
```

**Tạo file** `src/messaging/correlation.ts`:

```typescript file=src/messaging/correlation.ts
const VALID = /^[A-Za-z0-9._-]{1,128}$/;

/** Returns the value if it is a safe correlation id, otherwise undefined. */
export function sanitizeCorrelationId(value: unknown): string | undefined {
  return typeof value === 'string' && VALID.test(value) ? value : undefined;
}
```

1. *Nghĩa là gì:* `buildMessageCreatedEvent` tạo event v1 (`eventId` = UUID mới mỗi lần, `occurredAt` = bây giờ); `sanitizeCorrelationId` chỉ chấp nhận chuỗi `[A-Za-z0-9._-]` dài 1–128, còn lại trả `undefined`.
2. *Vì sao cần `Array.from(content).slice(0, 100)` mà không phải `content.slice(0, 100)`:* `string.slice` cắt theo **đơn vị UTF-16**; emoji như `😀` chiếm *hai* đơn vị (cặp surrogate), cắt giữa chừng cho ra ký tự hỏng. `Array.from` tách theo **code point** nên không bao giờ xẻ đôi emoji (test dùng `'😀'.repeat(150)` rồi kiểm đúng 100 emoji).
3. *Vì sao `sanitizeCorrelationId`:* correlation id có thể đến từ **header do client tự gửi** — không tin được. Một giá trị có xuống dòng hay khoảng trắng sẽ đi vào **log** và **header HTTP** (log/header injection); chuỗi dài vô lý làm phình log. Không hợp lệ thì trả `undefined` để nơi gọi tự sinh UUID.
4. *Hoạt động thế nào:* cùng một regex được dùng ở ba nơi theo từng tầng *không tin tầng trước*: gateway (Task 10), chat-service (đây), và consumer (Task 11).

```bash run match="Tests:.*passed"
npx jest src/messaging/events src/messaging/correlation && npx tsc --noEmit
```

### Bước 3 — Test `EventPublisher` trước (RED)

Test dùng **RabbitMQ thật** và `listenForEvents()` (queue tạm nhận mọi `message.created`): publish một event ⇒ nhận đúng nội dung, `deliveryMode` 2 (persistent), `contentType`, `messageId = eventId`, header `x-correlation-id`, routing key; broker không tới được ⇒ **không reject**, `skipped = 1`; không có `AMQP_URL` ⇒ no-op im lặng; broker đóng mọi kết nối ⇒ tự nối lại rồi publish tiếp; tắt máy thì **chờ** các publish đang bay.

**Tạo file** `src/messaging/event.publisher.spec.ts`:

```typescript file=src/messaging/event.publisher.spec.ts
import { execFileSync, spawnSync } from 'child_process';
import { EventPublisher } from './event.publisher';
import { buildMessageCreatedEvent } from './events';
import { amqpUrl, listenForEvents, resetExchange } from '../../test/amqp';
import { waitFor } from '../../test/helpers';

const hasRabbitmqctl = spawnSync('rabbitmqctl', ['--version']).status === 0;

function makeEvent(correlationId = 'corr-1') {
  return buildMessageCreatedEvent({
    message: { id: 'm1', roomId: 'r1', senderId: 's1', content: 'hello' },
    recipientIds: ['u1'],
    correlationId,
  });
}

describe('EventPublisher', () => {
  let publisher: EventPublisher | undefined;

  beforeEach(async () => {
    await resetExchange();
  });

  afterEach(async () => {
    await publisher?.onApplicationShutdown();
    publisher = undefined;
  });

  async function start(options: Partial<ConstructorParameters<typeof EventPublisher>[0]> = {}) {
    publisher = new EventPublisher({
      amqpUrl: amqpUrl(),
      confirmTimeoutMs: 1000,
      reconnectDelayMs: 200,
      ...options,
    });
    await publisher.onModuleInit();
    return publisher;
  }

  it('publishes a persistent message.created with correlation and message ids', async () => {
    const listener = await listenForEvents();
    const p = await start();
    const event = makeEvent('corr-77');

    await p.publishMessageCreated(event);

    await waitFor(() => listener.messages.length === 1);
    const msg = listener.messages[0];
    expect(JSON.parse(msg.content.toString())).toEqual(event);
    expect(msg.properties.deliveryMode).toBe(2); // persistent
    expect(msg.properties.contentType).toBe('application/json');
    expect(msg.properties.messageId).toBe(event.eventId);
    expect(msg.properties.headers?.['x-correlation-id']).toBe('corr-77');
    expect(msg.fields.routingKey).toBe('message.created');
    expect(p.stats).toMatchObject({ published: 1, failed: 0, skipped: 0 });
    await listener.close();
  });

  it('never rejects and counts a skip when the broker is unreachable', async () => {
    const p = await start({ amqpUrl: 'amqp://chat:chat@localhost:5999/chat_test' });

    await expect(p.publishMessageCreated(makeEvent())).resolves.toBeUndefined();

    expect(p.isConnected()).toBe(false);
    expect(p.stats.skipped).toBe(1);
    expect(p.stats.published).toBe(0);
  });

  it('is a silent no-op when AMQP_URL is not configured', async () => {
    const p = await start({ amqpUrl: undefined });

    await expect(p.publishMessageCreated(makeEvent())).resolves.toBeUndefined();

    expect(p.isConnected()).toBe(false);
    expect(p.stats.skipped).toBe(1);
  });

  (hasRabbitmqctl ? it : it.skip)('reconnects after the broker closes all connections', async () => {
    const listener = await listenForEvents();
    const p = await start();
    await p.publishMessageCreated(makeEvent('before'));
    await waitFor(() => listener.messages.length === 1);

    execFileSync('rabbitmqctl', ['close_all_connections', '--vhost', 'chat_test', 'publisher-test']);
    await waitFor(() => !p.isConnected(), 5000).catch(() => undefined);
    await waitFor(() => p.isConnected(), 10000);
    const listener2 = await listenForEvents(); // the old listener's connection was closed too
    await p.publishMessageCreated(makeEvent('after'));

    await waitFor(() => listener2.messages.length === 1);
    expect(listener2.messages[0].properties.headers?.['x-correlation-id']).toBe('after');
    await listener2.close();
  });

  it('waits for in-flight publishes on shutdown', async () => {
    const listener = await listenForEvents();
    const p = await start();
    void p.publishMessageCreated(makeEvent('inflight')); // not awaited

    await p.onApplicationShutdown();

    await waitFor(() => listener.messages.length === 1);
    await listener.close();
  });
});
```

```bash run expect=fail match="Cannot find module './event.publisher'" timeout=300
npx jest src/messaging/event.publisher
```

### Bước 4 — Viết `EventPublisher` và `MessagingModule` (GREEN)

> Đây là bản lúc viết tính năng. Task 11 sẽ vá một chỗ nhỏ (dọn timer khi `publish` ném đồng bộ). Hãy làm theo thứ tự.

**Tạo file** `src/messaging/event.publisher.ts`:

```typescript file=src/messaging/event.publisher.ts
import { Inject, Injectable, Logger, OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { MessageCreatedEvent } from './events';

export const MESSAGING_OPTIONS = Symbol('MESSAGING_OPTIONS');

export interface MessagingOptions {
  /** Unset => the publisher is a no-op (e.g. local dev without RabbitMQ). */
  amqpUrl?: string;
  confirmTimeoutMs: number;
  reconnectDelayMs: number;
}

export const EXCHANGE = 'chat.events';
const ROUTING_KEY = 'message.created';

/**
 * Best-effort publisher: confirm channel, persistent messages, errors swallowed (logged and
 * counted) so a broker problem can never fail or delay a user's message send.
 * Known limitation: a crash between the DB commit and the publish loses the event.
 */
@Injectable()
export class EventPublisher implements OnModuleInit, OnApplicationShutdown {
  private readonly logger = new Logger(EventPublisher.name);
  readonly stats = { published: 0, failed: 0, skipped: 0 };
  private connection?: amqp.ChannelModel;
  private channel?: amqp.ConfirmChannel;
  private closing = false;
  private reconnectTimer?: NodeJS.Timeout;
  private readonly inflight = new Set<Promise<void>>();

  constructor(@Inject(MESSAGING_OPTIONS) private readonly options: MessagingOptions) {}

  async onModuleInit(): Promise<void> {
    if (!this.options.amqpUrl) {
      this.logger.warn('AMQP_URL is not set: event publishing is disabled');
      return;
    }
    await this.connect();
  }

  isConnected(): boolean {
    return this.channel !== undefined;
  }

  /** Never rejects. */
  publishMessageCreated(event: MessageCreatedEvent): Promise<void> {
    const promise = this.doPublish(event).finally(() => this.inflight.delete(promise));
    this.inflight.add(promise);
    return promise;
  }

  async onApplicationShutdown(): Promise<void> {
    this.closing = true;
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    await Promise.allSettled([...this.inflight]);
    const { channel, connection } = this;
    this.channel = undefined;
    this.connection = undefined;
    await channel?.close().catch(() => undefined);
    await connection?.close().catch(() => undefined);
  }

  private async doPublish(event: MessageCreatedEvent): Promise<void> {
    const channel = this.channel;
    if (!channel) {
      this.stats.skipped++;
      if (this.options.amqpUrl) {
        this.logger.warn(`[${event.correlationId}] broker unavailable; skipped event ${event.eventId}`);
      }
      return;
    }

    try {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(
          () => reject(new Error(`no broker confirm within ${this.options.confirmTimeoutMs}ms`)),
          this.options.confirmTimeoutMs,
        );
        channel.publish(
          EXCHANGE,
          ROUTING_KEY,
          Buffer.from(JSON.stringify(event)),
          {
            persistent: true,
            contentType: 'application/json',
            messageId: event.eventId,
            headers: { 'x-correlation-id': event.correlationId },
          },
          (err) => {
            clearTimeout(timer);
            if (err) reject(err);
            else resolve();
          },
        );
      });
      this.stats.published++;
    } catch (err) {
      this.stats.failed++;
      this.logger.warn(
        `[${event.correlationId}] publish of ${event.eventId} failed: ${(err as Error).message}`,
      );
    }
  }

  private async connect(): Promise<void> {
    if (this.closing || !this.options.amqpUrl) return;
    let connection: amqp.ChannelModel | undefined;
    try {
      connection = await amqp.connect(this.options.amqpUrl);
      const conn = connection;
      conn.on('error', (err: Error) => this.logger.warn(`AMQP connection error: ${err.message}`));
      conn.on('close', () => this.onClosed(conn));
      const channel = await conn.createConfirmChannel();
      channel.on('error', (err: Error) => this.logger.warn(`AMQP channel error: ${err.message}`));
      channel.on('close', () => {
        conn.close().catch(() => undefined);
      });
      await channel.assertExchange(EXCHANGE, 'topic', { durable: true });
      this.connection = conn;
      this.channel = channel;
      this.logger.log('AMQP publisher ready');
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
    if (!this.closing) this.scheduleReconnect();
  }

  private scheduleReconnect(): void {
    if (this.closing || this.reconnectTimer) return;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined;
      void this.connect();
    }, this.options.reconnectDelayMs);
  }
}
```

**Tạo file** `src/messaging/messaging.module.ts`:

```typescript file=src/messaging/messaging.module.ts
import { Global, Module } from '@nestjs/common';
import { EventPublisher, MESSAGING_OPTIONS, MessagingOptions } from './event.publisher';

@Global()
@Module({
  providers: [
    {
      provide: MESSAGING_OPTIONS,
      useFactory: (): MessagingOptions => ({
        amqpUrl: process.env.AMQP_URL || undefined,
        confirmTimeoutMs: 2000,
        reconnectDelayMs: 1000,
      }),
    },
    EventPublisher,
  ],
  exports: [EventPublisher],
})
export class MessagingModule {}
```

Đọc các quyết định (mỗi dòng là một quyết định có chủ ý):

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| **Confirm channel** + chờ confirm ≤ `confirmTimeoutMs` (2 giây) | Biết chắc broker đã nhận (không chỉ "đã ghi ra socket"), nhưng **không chờ vô hạn** | Channel thường (bắn rồi quên); chờ confirm không giới hạn |
| `persistent: true`, `contentType`, `messageId = eventId`, header `x-correlation-id` | Sống sót qua restart broker (khi queue durable); metadata giúp debug/khử trùng | Message tạm thời |
| `publishMessageCreated` **không bao giờ reject** | Mọi lỗi bị bắt, ghi log, tăng bộ đếm — người gọi (`sendMessage`) không cần `try/catch` | Ném lỗi lên cho người gọi tự xử |
| `stats = { published, failed, skipped }` | Quan sát được mà chưa cần hệ thống metrics: `skipped` = broker chưa sẵn sàng, `failed` = đã thử nhưng lỗi/timeout | Không đếm |
| Không có `AMQP_URL` ⇒ **no-op** (cảnh báo một lần) | Chạy dev cục bộ không cần RabbitMQ | Bắt buộc RabbitMQ để chạy chat-service |
| `onModuleInit` chờ đúng **một lần** thử kết nối và **không ném** | App lên được dù broker chưa sẵn sàng; vòng nối lại lo phần còn lại | Chặn khởi động tới khi có broker |
| Tắt máy chờ mọi publish đang bay (`Promise.allSettled([...inflight])`) rồi mới đóng | Không làm rơi event vừa gửi lúc tắt | Đóng ngay |
| Chỉ `assertExchange` (không tạo queue) | Queue là việc của consumer (Task 3); publisher chỉ cần exchange tồn tại. Hệ quả: event publish trước khi notification-service **từng chạy** bị broker vứt (chưa có binding) — ghi ở "Giới hạn đã biết" | Publisher cũng khai báo `notifications.work` |

Logic nối lại giống `BrokerService` (cờ `closing`, `reconnectTimer`, `onClosed` chỉ xoá kết nối còn hiện hành, channel đóng ⇒ đóng cả connection) — cùng một khuôn nên người đọc chỉ cần hiểu một lần. `MessagingModule` là `@Global()` nên `RoomsService` (Task 9) inject `EventPublisher` mà không phải import module; options đọc từ `AMQP_URL` với `confirmTimeoutMs = 2000`, `reconnectDelayMs = 1000`.

Nối module vào ứng dụng:

**Sửa file** `src/app.module.ts`:

```edit file=src/app.module.ts
<<<<<<< SEARCH
import { RoomsModule } from './rooms/rooms.module';
import { PresenceModule } from './realtime/presence.module';
import { RedisModule } from './redis/redis.module';

@Module({
  imports: [
=======
import { RoomsModule } from './rooms/rooms.module';
import { PresenceModule } from './realtime/presence.module';
import { RedisModule } from './redis/redis.module';
import { MessagingModule } from './messaging/messaging.module';

@Module({
  imports: [
>>>>>>> REPLACE
<<<<<<< SEARCH
    AuthModule,
    RoomsModule,
    PresenceModule,
  ],
})
export class AppModule {}
=======
    AuthModule,
    RoomsModule,
    PresenceModule,
    MessagingModule,
  ],
})
export class AppModule {}
>>>>>>> REPLACE
```

```bash run timeout=300 match="Tests:.*passed"
npx jest src/messaging && npx tsc --noEmit
```

Không được còn kết nối rò rỉ:

```bash run
test -z "$(rabbitmqctl list_connections -q -p chat_test)"
```

### Bước 5 — Commit

```bash run
git add -A && git commit -qm "feat: add best-effort EventPublisher (confirm channel, persistent) and message.created builder"
```

---

## Task 9: `sendMessage` phát event `message.created`, `correlationId` đi từ header HTTP vào event

**Mục tiêu.** Nối `RoomsService.sendMessage` với `EventPublisher`: sau khi lưu tin và publish Redis (realtime), chuẩn bị một event cho **các thành viên khác** của phòng rồi đẩy lên broker **ở nền**; đồng thời đưa `X-Correlation-Id` từ HTTP vào event. **Vì sao ở lúc này:** Task 8 đã có publisher và builder được kiểm riêng; giờ mới ráp vào luồng gửi tin thật và sửa các spec cũ bị ảnh hưởng.

**File:** Sửa `src/rooms/rooms.service.ts`, `rooms.controller.ts`, và các spec `rooms.service.spec.ts`, `rooms.controller.spec.ts`, `internal.controller.spec.ts`, `src/realtime/presence.controller.spec.ts`.

**Hợp đồng tạo ra:** `RoomsService.sendMessage(userId, roomId, dto, correlationId?)`; controller đọc header `x-correlation-id`, lọc bằng `sanitizeCorrelationId`.

### Luồng mới của `sendMessage`

```
assertMember ──► prisma.message.create ──► redis.publish('chat:message:new')   (đã có từ trước)
                                                 │
                                                 ▼
                        announceMessageCreated:  recipients = thành viên TRỪ người gửi
                           (rỗng → dừng)         event = buildMessageCreatedEvent(...)
                                                 void events.publishMessageCreated(event)   ← KHÔNG await
                                                 │
                                                 ▼
                                          return message   (không chờ broker)
```

### Bước 1 — Viết test trước (RED)

`rooms.service.spec.ts` thêm một nhóm `message.created event`: một event với đúng người nhận (không có người gửi) và correlationId được truyền; sinh UUID khi không có; preview cắt 100 ký tự; **không publish** khi người gửi ở phòng một mình; **không publish** khi người gửi không phải thành viên (gửi bị từ chối); và *"vẫn lưu và trả tin khi broker không dùng được"* — làm "broker chết" bằng cách **gỡ channel của publisher** (đúng trạng thái thật khi broker down) rồi kiểm tin vẫn được lưu và `stats.skipped` tăng 1, thay vì mock publisher. `rooms.controller.spec.ts` thêm hai test header: giá trị hợp lệ được giữ; giá trị có khoảng trắng bị thay bằng UUID.

Các spec này dựng module với `imports: [MessagingModule]` và gọi `moduleRef.init()` để publisher thực sự kết nối, `moduleRef.close()` ở `afterAll` để không rò kết nối.

**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { ForbiddenException, NotFoundException } from '@nestjs/common';
import Redis from 'ioredis';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { REDIS } from '../redis/redis.constants';
import { cleanDatabase } from '../../test/db-cleanup';

describe('RoomsService', () => {
  let roomsService: RoomsService;
  let prisma: PrismaService;
  let injectedRedis: Redis;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      providers: [
        RoomsService,
        PrismaService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
      ],
    }).compile();

    roomsService = moduleRef.get(RoomsService);
    prisma = moduleRef.get(PrismaService);
    injectedRedis = moduleRef.get(REDIS);
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await injectedRedis.quit();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });
=======
import { randomUUID } from 'crypto';
import { Test, TestingModule } from '@nestjs/testing';
import { ForbiddenException, NotFoundException } from '@nestjs/common';
import Redis from 'ioredis';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { REDIS } from '../redis/redis.constants';
import { cleanDatabase } from '../../test/db-cleanup';
import { MessagingModule } from '../messaging/messaging.module';
import { EventPublisher } from '../messaging/event.publisher';
import { listenForEvents, resetExchange, EventListener } from '../../test/amqp';
import { waitFor } from '../../test/helpers';

describe('RoomsService', () => {
  let roomsService: RoomsService;
  let prisma: PrismaService;
  let injectedRedis: Redis;
  let publisher: EventPublisher;
  let moduleRef: TestingModule;

  beforeAll(async () => {
    moduleRef = await Test.createTestingModule({
      imports: [MessagingModule],
      providers: [
        RoomsService,
        PrismaService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
      ],
    }).compile();
    await moduleRef.init();
    publisher = moduleRef.get(EventPublisher);

    roomsService = moduleRef.get(RoomsService);
    prisma = moduleRef.get(PrismaService);
    injectedRedis = moduleRef.get(REDIS);
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await injectedRedis.quit();
    await moduleRef.close();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });
>>>>>>> REPLACE
<<<<<<< SEARCH
    it('returns empty arrays for unknown ids', async () => {
      expect(await roomsService.listMemberIds('00000000-0000-0000-0000-000000000000')).toEqual([]);
      expect(await roomsService.listRoomIdsOf('00000000-0000-0000-0000-000000000000')).toEqual([]);
    });
  });
});

describe('sendMessage Redis publish', () => {
  let service: RoomsService;
  let prisma: PrismaService;
  let injectedRedis: Redis;
  let redis: Redis;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      providers: [
        RoomsService,
        PrismaService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
      ],
=======
    it('returns empty arrays for unknown ids', async () => {
      expect(await roomsService.listMemberIds('00000000-0000-0000-0000-000000000000')).toEqual([]);
      expect(await roomsService.listRoomIdsOf('00000000-0000-0000-0000-000000000000')).toEqual([]);
    });
  });

  describe('message.created event', () => {
    let listener: EventListener;

    beforeEach(async () => {
      await resetExchange();
      await new Promise((r) => setTimeout(r, 50));
      listener = await listenForEvents();
    });

    afterEach(async () => {
      await listener.close();
    });

    it('publishes one event with the other members as recipients and the given correlation id', async () => {
      const sender = await createUser('ev-sender@example.com');
      const a = await createUser('ev-a@example.com');
      const b = await createUser('ev-b@example.com');
      const room = await roomsService.createRoom(sender.id, { name: 'Ev' });
      await roomsService.joinRoom(a.id, room.id);
      await roomsService.joinRoom(b.id, room.id);

      const message = await roomsService.sendMessage(
        sender.id,
        room.id,
        { content: 'hi everyone' },
        'corr-abc',
      );

      await waitFor(() => listener.messages.length === 1);
      const event = JSON.parse(listener.messages[0].content.toString());
      expect(event).toMatchObject({
        type: 'message.created',
        version: 1,
        correlationId: 'corr-abc',
        data: { messageId: message.id, roomId: room.id, senderId: sender.id, preview: 'hi everyone' },
      });
      expect(event.data.recipientIds.sort()).toEqual([a.id, b.id].sort());
      expect(event.data.recipientIds).not.toContain(sender.id);
    });

    it('generates a correlation id when none is given', async () => {
      const sender = await createUser('ev-gen@example.com');
      const other = await createUser('ev-gen2@example.com');
      const room = await roomsService.createRoom(sender.id, { name: 'Gen' });
      await roomsService.joinRoom(other.id, room.id);

      await roomsService.sendMessage(sender.id, room.id, { content: 'x' });

      await waitFor(() => listener.messages.length === 1);
      const event = JSON.parse(listener.messages[0].content.toString());
      expect(event.correlationId).toMatch(/^[0-9a-f-]{36}$/);
    });

    it('cuts a long message preview at 100 characters', async () => {
      const sender = await createUser('ev-long@example.com');
      const other = await createUser('ev-long2@example.com');
      const room = await roomsService.createRoom(sender.id, { name: 'Long' });
      await roomsService.joinRoom(other.id, room.id);

      await roomsService.sendMessage(sender.id, room.id, { content: 'a'.repeat(300) });

      await waitFor(() => listener.messages.length === 1);
      const event = JSON.parse(listener.messages[0].content.toString());
      expect(event.data.preview).toBe('a'.repeat(100));
    });

    it('publishes nothing when the sender is the only member', async () => {
      const sender = await createUser('ev-solo@example.com');
      const room = await roomsService.createRoom(sender.id, { name: 'Solo' });

      await roomsService.sendMessage(sender.id, room.id, { content: 'alone' });

      await new Promise((r) => setTimeout(r, 400));
      expect(listener.messages).toHaveLength(0);
    });

    it('does not publish when the sender is not a member (send is rejected)', async () => {
      const owner = await createUser('ev-owner@example.com');
      const outsider = await createUser('ev-out@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'Closed' });

      await expect(
        roomsService.sendMessage(outsider.id, room.id, { content: 'nope' }),
      ).rejects.toThrow(ForbiddenException);

      await new Promise((r) => setTimeout(r, 300));
      expect(listener.messages).toHaveLength(0);
    });

    it('still saves and returns the message when the broker is unavailable', async () => {
      const sender = await createUser('ev-down@example.com');
      const other = await createUser('ev-down2@example.com');
      const room = await roomsService.createRoom(sender.id, { name: 'Down' });
      await roomsService.joinRoom(other.id, room.id);
      const before = { ...publisher.stats };
      // Simulate an unavailable broker: the publisher has no channel.
      (publisher as unknown as { channel: undefined }).channel = undefined;

      const message = await roomsService.sendMessage(sender.id, room.id, { content: 'offline' });

      expect(message.content).toBe('offline');
      expect(await prisma.message.findUnique({ where: { id: message.id } })).not.toBeNull();
      await waitFor(() => publisher.stats.skipped === before.skipped + 1);
    });
  });
});

describe('sendMessage Redis publish', () => {
  let service: RoomsService;
  let prisma: PrismaService;
  let injectedRedis: Redis;
  let redis: Redis;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [MessagingModule],
      providers: [
        RoomsService,
        PrismaService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
      ],
>>>>>>> REPLACE
```

**Sửa file** `src/rooms/rooms.controller.spec.ts`:

```edit file=src/rooms/rooms.controller.spec.ts
<<<<<<< SEARCH
import { signToken } from '../../test/jwt';
import { PrismaService } from '../prisma/prisma.service';
import { RoomsService } from './rooms.service';

describe('POST /rooms/:roomId/messages (HTTP, real guards composed)', () => {
  let app: TestInstance;
=======
import { signToken } from '../../test/jwt';
import { PrismaService } from '../prisma/prisma.service';
import { RoomsService } from './rooms.service';
import { listenForEvents, resetExchange } from '../../test/amqp';
import { waitFor } from '../../test/helpers';

describe('POST /rooms/:roomId/messages (HTTP, real guards composed)', () => {
  let app: TestInstance;
>>>>>>> REPLACE
<<<<<<< SEARCH
      expect(res.status).toBe(401);
    });
  });
});
=======
      expect(res.status).toBe(401);
    });
  });

  describe('X-Correlation-Id', () => {
    async function sendWithHeader(headerValue: string) {
      const sender = randomUUID();
      const other = randomUUID();
      const room = await rooms.createRoom(sender, { name: 'Corr room' });
      await rooms.joinRoom(other, room.id);
      await resetExchange();
      await new Promise((r) => setTimeout(r, 50));
      const listener = await listenForEvents();
      try {
        const res = await postMessage(room.id, { content: 'corr test' }, {
          Authorization: `Bearer ${signToken(sender)}`,
          'X-Correlation-Id': headerValue,
        });
        expect(res.status).toBeLessThan(300);
        await waitFor(() => listener.messages.length === 1);
        return JSON.parse(listener.messages[0].content.toString());
      } finally {
        await listener.close();
      }
    }

    it('propagates a valid X-Correlation-Id into the event', async () => {
      const event = await sendWithHeader('ctrl-corr-1');
      expect(event.correlationId).toBe('ctrl-corr-1');
    });

    it('replaces an invalid X-Correlation-Id with a generated UUID', async () => {
      const event = await sendWithHeader('bad value with spaces');
      expect(event.correlationId).not.toBe('bad value with spaces');
      expect(event.correlationId).toMatch(/^[0-9a-f-]{36}$/);
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="waitFor timed out" timeout=300
npx jest src/rooms/rooms.service src/rooms/rooms.controller
```

**Vì sao đỏ.** `sendMessage` chưa phát event nên consumer giả không bao giờ nhận được gì: `Error: waitFor timed out after 3000ms`.

### Bước 2 — Sửa `RoomsService` và controller (GREEN)

**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
import { ForbiddenException, Inject, Injectable, NotFoundException } from '@nestjs/common';
import { Message, Room, RoomMember } from '@prisma/client';
import Redis from 'ioredis';
import { PrismaService } from '../prisma/prisma.service';
import { REDIS } from '../redis/redis.constants';
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';

@Injectable()
export class RoomsService {
  constructor(
    private readonly prisma: PrismaService,
    @Inject(REDIS) private readonly redis: Redis,
  ) {}

  async createRoom(userId: string, dto: CreateRoomDto): Promise<Room> {
=======
import { randomUUID } from 'crypto';
import { ForbiddenException, Inject, Injectable, Logger, NotFoundException } from '@nestjs/common';
import { Message, Room, RoomMember } from '@prisma/client';
import Redis from 'ioredis';
import { PrismaService } from '../prisma/prisma.service';
import { REDIS } from '../redis/redis.constants';
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';
import { EventPublisher } from '../messaging/event.publisher';
import { buildMessageCreatedEvent } from '../messaging/events';

@Injectable()
export class RoomsService {
  private readonly logger = new Logger(RoomsService.name);

  constructor(
    private readonly prisma: PrismaService,
    @Inject(REDIS) private readonly redis: Redis,
    private readonly events: EventPublisher,
  ) {}

  async createRoom(userId: string, dto: CreateRoomDto): Promise<Room> {
>>>>>>> REPLACE
<<<<<<< SEARCH
    }
  }

  async sendMessage(userId: string, roomId: string, dto: SendMessageDto): Promise<Message> {
    await this.assertMember(userId, roomId);
    const message = await this.prisma.message.create({
      data: { roomId, senderId: userId, content: dto.content },
    });
    await this.redis.publish('chat:message:new', JSON.stringify({ roomId, message }));
    return message;
  }

  async getMessages(
    userId: string,
    roomId: string,
=======
    }
  }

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
    await this.redis.publish('chat:message:new', JSON.stringify({ roomId, message }));
    await this.announceMessageCreated(message, correlationId);
    return message;
  }

  /**
   * Best-effort `message.created` event for notification-service. Never fails the send and is
   * not awaited by the caller beyond preparing the event (the publish itself runs in the
   * background and swallows its own errors).
   */
  private async announceMessageCreated(message: Message, correlationId?: string): Promise<void> {
    try {
      const memberIds = await this.listMemberIds(message.roomId);
      const recipientIds = memberIds.filter((id) => id !== message.senderId);
      if (recipientIds.length === 0) return;

      const event = buildMessageCreatedEvent({
        message,
        recipientIds,
        correlationId: correlationId ?? randomUUID(),
      });
      void this.events.publishMessageCreated(event);
    } catch (err) {
      this.logger.warn(`could not prepare message.created for ${message.id}: ${(err as Error).message}`);
    }
  }

  async getMessages(
    userId: string,
    roomId: string,
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* sau khi lưu tin và publish Redis, `announceMessageCreated` đọc danh sách thành viên, bỏ người gửi, và (nếu còn ai) dựng event rồi gọi `void this.events.publishMessageCreated(event)`.
2. *Vì sao cần `void` (không `await`):* `sendMessage` **không chờ broker**. Broker chậm hoặc chết không được làm chậm người dùng — đây chính là lý do tồn tại của cả phase (bảng ở mục 0). Lưu ý đây là *cố ý*: lỗi publish được `EventPublisher` tự nuốt và đếm (Task 8).
3. *Vì sao `try/catch` bao cả việc đọc thành viên:* ngay cả lỗi DB khi đọc thành viên cũng không được làm hỏng một tin đã lưu thành công. Người dùng đã nhận `201`; thông báo là phụ.
4. *Hoạt động thế nào:* `correlationId ?? randomUUID()` — gọi nội bộ không có header vẫn có id để lần vết. Phòng chỉ có mình người gửi ⇒ `recipientIds` rỗng ⇒ không publish.

**Sửa file** `src/rooms/rooms.controller.ts`:

```edit file=src/rooms/rooms.controller.ts
<<<<<<< SEARCH
import { Body, Controller, Get, Param, Post, Query, Req, UseGuards } from '@nestjs/common';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { JwtOrInternalAuthGuard } from '../auth/jwt-or-internal-auth.guard';
import { RoomsService } from './rooms.service';
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';

@Controller('rooms')
export class RoomsController {
=======
import { Body, Controller, Get, Headers, Param, Post, Query, Req, UseGuards } from '@nestjs/common';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { JwtOrInternalAuthGuard } from '../auth/jwt-or-internal-auth.guard';
import { RoomsService } from './rooms.service';
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';
import { sanitizeCorrelationId } from '../messaging/correlation';

@Controller('rooms')
export class RoomsController {
>>>>>>> REPLACE
<<<<<<< SEARCH
    @Req() req: { user: { id: string } },
    @Param('roomId') roomId: string,
    @Body() dto: SendMessageDto,
  ) {
    return this.roomsService.sendMessage(req.user.id, roomId, dto);
  }
}
=======
    @Req() req: { user: { id: string } },
    @Param('roomId') roomId: string,
    @Body() dto: SendMessageDto,
    @Headers('x-correlation-id') correlationId?: string,
  ) {
    return this.roomsService.sendMessage(req.user.id, roomId, dto, sanitizeCorrelationId(correlationId));
  }
}
>>>>>>> REPLACE
```

Controller đọc header bằng `@Headers('x-correlation-id')`, **làm sạch** bằng `sanitizeCorrelationId` (Task 8) rồi truyền xuống service. Header không hợp lệ ⇒ `undefined` ⇒ service tự sinh UUID.

```bash run timeout=300 match="Tests:.*passed"
npx jest src/rooms/rooms.service src/rooms/rooms.controller
```

Hai spec vừa sửa xanh, nhưng còn những spec khác cũng dựng `RoomsService`. Chạy chúng ngay để thấy hậu quả của việc thêm một phụ thuộc mới:

```bash run expect=fail match="Nest can't resolve dependencies of the RoomsService" timeout=300
npx jest src/rooms/internal.controller src/realtime/presence.controller --forceExit
```

### ⚠ Lỗi hay gặp: mọi spec tự dựng `RoomsService` đồng loạt đỏ vì thiếu `EventPublisher`

- **Triệu chứng.** Sau khi sửa `RoomsService`, chạy toàn bộ test thấy đỏ ở các spec **không liên quan** tới tin nhắn:

```text
Nest can't resolve dependencies of the RoomsService (PrismaService, REDIS, ?). Please make sure that the argument EventPublisher at index [2] is available in the RootTestingModule context.
```

  (ở `internal.controller.spec.ts` và `presence.controller.spec.ts`).
- **Nguyên nhân gốc.** `RoomsService` giờ có thêm phụ thuộc `EventPublisher`. Các spec đó dựng module test **bằng tay** (`providers: [RoomsService, PrismaService, …]`) thay vì import `AppModule`, nên không ai cung cấp `EventPublisher`. Ledger ghi là P6-R12.
- **Các phương án.**
  - **A. Import `MessagingModule` thật vào từng spec.** Publisher thật nhưng không có `moduleRef.init()` ⇒ không kết nối ⇒ mỗi lần publish chỉ `skipped++` im lặng. Ít thay đổi, không cần broker cho spec đó.
  - **B. Cung cấp một publisher giả** (`{ provide: EventPublisher, useValue: {...} }`). Nhanh nhưng đi ngược nguyên tắc "không mock" của dự án và che mất lỗi DI thật.
  - **C. Làm `EventPublisher` `@Optional()` trong `RoomsService`.** Phá hợp đồng "luôn có publisher" và thêm nhánh `if (!this.events)` vào mã sản phẩm chỉ vì test.
- **Chọn gì & vì sao.** **A**: thay đổi nhỏ nhất, không mock, không đổi mã sản phẩm. Ở hai spec controller đó, publisher *không kết nối* (không gọi `init()`) và âm thầm `skipped` — đúng hành vi "không có broker" mà Task 8 đã kiểm. Quy tắc áp dụng: **chỉ sửa phần dựng module, không sửa chuẩn kiểm tra (assertion).**
- **Cách sửa.**

**Sửa file** `src/rooms/internal.controller.spec.ts`:

```edit file=src/rooms/internal.controller.spec.ts
<<<<<<< SEARCH
import { InternalController } from './internal.controller';
import { InternalAuthGuard } from '../auth/internal-auth.guard';
import { REDIS } from '../redis/redis.constants';
import { cleanDatabase } from '../../test/db-cleanup';

describe('InternalController', () => {
=======
import { InternalController } from './internal.controller';
import { InternalAuthGuard } from '../auth/internal-auth.guard';
import { REDIS } from '../redis/redis.constants';
import { MessagingModule } from '../messaging/messaging.module';
import { cleanDatabase } from '../../test/db-cleanup';

describe('InternalController', () => {
>>>>>>> REPLACE
<<<<<<< SEARCH
  beforeAll(async () => {
    process.env.INTERNAL_SECRET = 'test-internal-secret';
    const moduleRef = await Test.createTestingModule({
      controllers: [InternalController],
      providers: [
        RoomsService,
=======
  beforeAll(async () => {
    process.env.INTERNAL_SECRET = 'test-internal-secret';
    const moduleRef = await Test.createTestingModule({
      imports: [MessagingModule],
      controllers: [InternalController],
      providers: [
        RoomsService,
>>>>>>> REPLACE
```

**Sửa file** `src/realtime/presence.controller.spec.ts`:

```edit file=src/realtime/presence.controller.spec.ts
<<<<<<< SEARCH
import Redis from 'ioredis';
import { PresenceController } from './presence.controller';
import { PresenceService } from './presence.service';
import { RoomsService } from '../rooms/rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
=======
import Redis from 'ioredis';
import { PresenceController } from './presence.controller';
import { PresenceService } from './presence.service';
import { MessagingModule } from '../messaging/messaging.module';
import { RoomsService } from '../rooms/rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
>>>>>>> REPLACE
<<<<<<< SEARCH
  beforeAll(async () => {
    await acquireJwksServer();
    const moduleRef = await Test.createTestingModule({
      imports: [AuthModule],
      controllers: [PresenceController],
      providers: [
        RoomsService,
=======
  beforeAll(async () => {
    await acquireJwksServer();
    const moduleRef = await Test.createTestingModule({
      imports: [AuthModule, MessagingModule],
      controllers: [PresenceController],
      providers: [
        RoomsService,
>>>>>>> REPLACE
```

- **Cách kiểm chứng.** Chạy lại toàn bộ test ở Bước 3.

### Bước 3 — Toàn bộ test của chat-service

```bash run timeout=900 match="Tests:.*passed"
npx jest && npx tsc --noEmit
```

```bash run
test -z "$(rabbitmqctl list_connections -q -p chat_test)"
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "feat: publish message.created from sendMessage with correlationId from X-Correlation-Id"
```

---

## Task 10: gateway sinh và chuyển tiếp `X-Correlation-Id` (đầu chuỗi truy vết)

**Mục tiêu.** Biến gateway thành **đầu chuỗi** của correlation id: mọi request đi qua đều có một id hợp lệ (giữ của client nếu an toàn, nếu không thì sinh mới), được chuyển xuống auth-service/chat-service và **trả lại cho client**; tin nhắn gửi qua **WebSocket** (không có header HTTP để mang id) được gắn một UUID mới ở mỗi lần gửi. **Vì sao ở lúc này:** chat-service đã biết đọc `x-correlation-id` (Task 9); chỉ còn gateway là cửa vào cần đảm bảo header luôn có. **Lỗi thiết kế #4** (không có correlationId) khép lại ở đây.

**File:** Tạo `gateway/src/common/{correlation.ts, correlation.spec.ts}`, `gateway/src/proxy/proxy.correlation.spec.ts`; Sửa `gateway/src/proxy/proxy.controller.ts`, `gateway/src/realtime/{events.gateway.ts, internal-chat.client.ts}` cùng spec, và stub `gateway/test/chat-stub.ts`.

**Hợp đồng tạo ra:** `resolveCorrelationId(value: unknown): string` (luôn trả về một id hợp lệ); `InternalChatClient.sendMessage(roomId, userId, content, correlationId?)`.

### Đường đi của correlation id (toàn phase)

```
client (có thể kèm X-Correlation-Id)
  → gateway: giữ nếu hợp lệ / sinh nếu không → header xuống chat-service (và auth-service), echo về client
  → chat-service controller: sanitize → RoomsService → event.correlationId        (Task 9)
  → RabbitMQ: trong payload + header x-correlation-id                              (Task 8)
  → notification-service: có trong MỌI dòng log `[corr]`                           (Task 6)
  → webhook: header X-Correlation-Id                                               (Task 5)
```

*Phạm vi:* chỉ đoạn gateway → chat → event → notification → webhook. Hai bản `resolveCorrelationId` (gateway) và `sanitizeCorrelationId` (chat-service) **độc lập có chủ ý**: chat-service không tin gateway (nó cũng nhận được request nội bộ trực tiếp bằng `x-internal-secret`), và khác nhau ở chỗ gateway **luôn trả về id** còn chat-service trả `undefined` để nơi gọi tự quyết.

### Bước 1 — Viết test trước (RED)

Bốn nhóm test: hàm thuần (giữ id hợp lệ; thay `undefined`, rỗng, có khoảng trắng, ký tự lạ, 129 ký tự, số, mảng bằng UUID; mỗi lần một id khác); **proxy thật** với hai backend giả (auth, chat) ghi lại header nhận được — giữ id client gửi và echo lại, chuyển cho cả auth-service, sinh id khi client không gửi, thay giá trị không an toàn; `InternalChatClient` gửi `x-correlation-id` khi được cho và **bỏ hẳn** header khi không; `EventsGateway` gửi mỗi tin kèm một UUID mới (hai lần gửi, hai id khác nhau). Stub của chat-service (`chat-stub.ts`) thêm `lastCorrelationId()` để kiểm.

**Tạo file** `gateway/src/common/correlation.spec.ts`:

```typescript file=gateway/src/common/correlation.spec.ts
import { resolveCorrelationId } from './correlation';

describe('resolveCorrelationId', () => {
  it('keeps a valid id', () => {
    expect(resolveCorrelationId('req-1.a_b')).toBe('req-1.a_b');
  });

  it.each([undefined, null, '', 'has space', 'bad;char', 'A'.repeat(129), 42, ['x']])(
    'replaces %p with a fresh uuid',
    (v) => {
      expect(resolveCorrelationId(v)).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/);
    },
  );

  it('generates a different id each time', () => {
    expect(resolveCorrelationId(undefined)).not.toBe(resolveCorrelationId(undefined));
  });
});
```

**Tạo file** `gateway/src/proxy/proxy.correlation.spec.ts`:

```typescript file=gateway/src/proxy/proxy.correlation.spec.ts
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { HttpModule } from '@nestjs/axios';
import { AddressInfo } from 'net';
import { createServer, Server as HttpServer } from 'http';
import { ProxyController } from './proxy.controller';

function startBackend(): Promise<{ url: string; server: HttpServer; seen: string[] }> {
  const seen: string[] = [];
  return new Promise((resolve) => {
    const server = createServer((req, res) => {
      seen.push(String(req.headers['x-correlation-id']));
      res.setHeader('Content-Type', 'application/json');
      res.end('{}');
    });
    server.listen(0, '127.0.0.1', () => {
      resolve({ url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, server, seen });
    });
  });
}

describe('ProxyController correlation id', () => {
  let app: INestApplication;
  let baseUrl: string;
  let auth: Awaited<ReturnType<typeof startBackend>>;
  let chat: Awaited<ReturnType<typeof startBackend>>;

  beforeAll(async () => {
    auth = await startBackend();
    chat = await startBackend();
    process.env.AUTH_SERVICE_URL = auth.url;
    process.env.CHAT_SERVICE_URL = chat.url;
    const moduleRef = await Test.createTestingModule({
      imports: [HttpModule],
      controllers: [ProxyController],
    }).compile();
    app = moduleRef.createNestApplication();
    await app.listen(0);
    baseUrl = `http://localhost:${(app.getHttpServer().address() as AddressInfo).port}`;
  });

  afterAll(async () => {
    await app.close();
    await new Promise((r) => auth.server.close(r));
    await new Promise((r) => chat.server.close(r));
  });

  it('forwards a client-supplied correlation id to chat-service and echoes it back', async () => {
    const res = await fetch(`${baseUrl}/rooms`, { headers: { 'X-Correlation-Id': 'client-corr-1' } });

    expect(chat.seen.at(-1)).toBe('client-corr-1');
    expect(res.headers.get('x-correlation-id')).toBe('client-corr-1');
  });

  it('forwards it to auth-service too', async () => {
    await fetch(`${baseUrl}/auth/me`, { headers: { 'X-Correlation-Id': 'client-corr-2' } });

    expect(auth.seen.at(-1)).toBe('client-corr-2');
  });

  it('generates one when the client sends none', async () => {
    const res = await fetch(`${baseUrl}/rooms`);

    const echoed = res.headers.get('x-correlation-id');
    expect(echoed).toMatch(/^[0-9a-f-]{36}$/);
    expect(chat.seen.at(-1)).toBe(echoed);
  });

  it('replaces an unsafe value with a generated one', async () => {
    const res = await fetch(`${baseUrl}/rooms`, { headers: { 'X-Correlation-Id': 'bad value; drop table' } });

    const echoed = res.headers.get('x-correlation-id');
    expect(echoed).toMatch(/^[0-9a-f-]{36}$/);
    expect(chat.seen.at(-1)).toBe(echoed);
  });
});
```

**Sửa file** `gateway/test/chat-stub.ts`:

```edit file=gateway/test/chat-stub.ts
<<<<<<< SEARCH
  /** Configures how POST /rooms/:roomId/messages responds: accept, or a given status + error body. */
  setSendMessageBehavior(fn: (roomId: string, userId: string, content: string) => StubSendResult): void;
  lastInternalHeaders(): { secret?: string; userId?: string } | undefined;
  close(): Promise<void>;
}

=======
  /** Configures how POST /rooms/:roomId/messages responds: accept, or a given status + error body. */
  setSendMessageBehavior(fn: (roomId: string, userId: string, content: string) => StubSendResult): void;
  lastInternalHeaders(): { secret?: string; userId?: string } | undefined;
  /** The x-correlation-id header of the most recent POST /rooms/:roomId/messages. */
  lastCorrelationId(): string | undefined;
  close(): Promise<void>;
}

>>>>>>> REPLACE
<<<<<<< SEARCH
    ok: true,
  });
  let lastHeaders: { secret?: string; userId?: string } | undefined;

  const server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const url = new URL(req.url ?? '/', 'http://stub');
=======
    ok: true,
  });
  let lastHeaders: { secret?: string; userId?: string } | undefined;
  let lastCorrelation: string | undefined;

  const server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const url = new URL(req.url ?? '/', 'http://stub');
>>>>>>> REPLACE
<<<<<<< SEARCH
    const messagesMatch = url.pathname.match(/^\/rooms\/([^/]+)\/messages$/);
    if (messagesMatch && req.method === 'POST') {
      const [, roomId] = messagesMatch;
      const userId = req.headers['x-internal-user-id'] as string;
      const body = JSON.parse((await readBody(req)) || '{}') as { content: string };
      const result = sendBehavior(roomId, userId, body.content);
=======
    const messagesMatch = url.pathname.match(/^\/rooms\/([^/]+)\/messages$/);
    if (messagesMatch && req.method === 'POST') {
      const [, roomId] = messagesMatch;
      lastCorrelation = req.headers['x-correlation-id'] as string | undefined;
      const userId = req.headers['x-internal-user-id'] as string;
      const body = JSON.parse((await readBody(req)) || '{}') as { content: string };
      const result = sendBehavior(roomId, userId, body.content);
>>>>>>> REPLACE
<<<<<<< SEARCH
      sendBehavior = fn;
    },
    lastInternalHeaders: () => lastHeaders,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
=======
      sendBehavior = fn;
    },
    lastInternalHeaders: () => lastHeaders,
    lastCorrelationId: () => lastCorrelation,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
>>>>>>> REPLACE
```

**Sửa file** `gateway/src/realtime/internal-chat.client.spec.ts`:

```edit file=gateway/src/realtime/internal-chat.client.spec.ts
<<<<<<< SEARCH
    expect(stub.lastInternalHeaders()?.userId).toBe(userId);
  });

  it("sendMessage surfaces the stub's error message on failure", async () => {
    const roomId = randomUUID();
    const userId = randomUUID();
=======
    expect(stub.lastInternalHeaders()?.userId).toBe(userId);
  });

  it('sendMessage sends x-correlation-id when given and omits it otherwise', async () => {
    stub.setSendMessageBehavior(() => ({ ok: true }));

    await client.sendMessage(randomUUID(), randomUUID(), 'hi', 'corr-9');
    expect(stub.lastCorrelationId()).toBe('corr-9');

    await client.sendMessage(randomUUID(), randomUUID(), 'hi');
    expect(stub.lastCorrelationId()).toBeUndefined();
  });

  it("sendMessage surfaces the stub's error message on failure", async () => {
    const roomId = randomUUID();
    const userId = randomUUID();
>>>>>>> REPLACE
```

**Sửa file** `gateway/src/realtime/events.gateway.spec.ts`:

```edit file=gateway/src/realtime/events.gateway.spec.ts
<<<<<<< SEARCH
      socket.disconnect();
    });

    it('rejects empty content without calling the internal client', async () => {
      const socket = await connectWithTicket(await wsTicketService.issue(randomUUID()));

=======
      socket.disconnect();
    });

    it('sends each message to chat-service with a fresh uuid correlation id', async () => {
      const userId = randomUUID();
      const roomId = randomUUID();
      stub.setSendMessageBehavior(() => ({ ok: true }));
      const socket = await connectWithTicket(await wsTicketService.issue(userId));
      const uuidRe = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

      await emitWithAck(socket, 'message:send', { roomId, content: 'one' });
      const first = stub.lastCorrelationId();
      await emitWithAck(socket, 'message:send', { roomId, content: 'two' });
      const second = stub.lastCorrelationId();

      expect(first).toMatch(uuidRe);
      expect(second).toMatch(uuidRe);
      expect(first).not.toBe(second);
      socket.disconnect();
    });

    it('rejects empty content without calling the internal client', async () => {
      const socket = await connectWithTicket(await wsTicketService.issue(randomUUID()));

>>>>>>> REPLACE
```

```bash run cwd=gateway expect=fail match="Cannot find module './correlation'" timeout=300
npx jest src/common/correlation
```

**Vì sao đỏ.** Chưa có `correlation.ts`: `TS2307: Cannot find module './correlation'`. (Các spec khác của gateway cũng đỏ cho tới khi sửa xong; ta chạy toàn bộ ở Bước 3.)

### Bước 2 — Viết code (GREEN)

**Tạo file** `gateway/src/common/correlation.ts`:

```typescript file=gateway/src/common/correlation.ts
import { randomUUID } from 'crypto';

const VALID = /^[A-Za-z0-9._-]{1,128}$/;

/** Keeps a client-supplied correlation id if it is safe, otherwise generates a fresh one. */
export function resolveCorrelationId(value: unknown): string {
  return typeof value === 'string' && VALID.test(value) ? value : randomUUID();
}
```

**Sửa file** `gateway/src/proxy/proxy.controller.ts`:

```edit file=gateway/src/proxy/proxy.controller.ts
<<<<<<< SEARCH
import { Request, Response } from 'express';
import { firstValueFrom } from 'rxjs';
import { AxiosRequestConfig } from 'axios';

@Controller()
export class ProxyController {
=======
import { Request, Response } from 'express';
import { firstValueFrom } from 'rxjs';
import { AxiosRequestConfig } from 'axios';
import { resolveCorrelationId } from '../common/correlation';

@Controller()
export class ProxyController {
>>>>>>> REPLACE
<<<<<<< SEARCH
  }

  private async forward(req: Request, res: Response, target: string): Promise<void> {
    const config: AxiosRequestConfig = {
      method: req.method,
      url: `${target}${req.originalUrl}`,
      data: req.body,
      headers: req.headers.authorization ? { authorization: req.headers.authorization } : {},
      validateStatus: () => true,
    };
    const response = await firstValueFrom(this.http.request(config));
    res.status(response.status).json(response.data);
  }
}
=======
  }

  private async forward(req: Request, res: Response, target: string): Promise<void> {
    const correlationId = resolveCorrelationId(req.headers['x-correlation-id']);
    const headers: Record<string, string> = { 'x-correlation-id': correlationId };
    if (req.headers.authorization) {
      headers.authorization = req.headers.authorization;
    }
    const config: AxiosRequestConfig = {
      method: req.method,
      url: `${target}${req.originalUrl}`,
      data: req.body,
      headers,
      validateStatus: () => true,
    };
    const response = await firstValueFrom(this.http.request(config));
    res.setHeader('X-Correlation-Id', correlationId);
    res.status(response.status).json(response.data);
  }
}
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* `forward` tính `correlationId = resolveCorrelationId(header)`, đặt `x-correlation-id` (cùng `authorization` nếu có) vào request chuyển tiếp, và `res.setHeader('X-Correlation-Id', …)` cho phản hồi.
2. *Vì sao cần:* sinh id **ngay tại cổng** để mọi service phía sau có id nhất quán dù client không gửi; echo lại để client (hoặc người debug) biết id cần tìm trong log.
3. *Vì sao chọn cách này:* id đã gửi nhưng không an toàn (có khoảng trắng, `;`, quá dài) bị **thay** chứ không từ chối request — correlation id chỉ là công cụ chẩn đoán, không đáng để làm hỏng request của người dùng.
4. *Hoạt động thế nào:* chuyển cho **cả auth-service lẫn chat-service**, vì cùng một hàm `forward` dùng cho mọi route proxy.

Đường WebSocket: tin nhắn gửi qua socket không có header HTTP để client mang theo, nên gateway tự sinh một UUID mới cho **mỗi lần** `message:send` rồi `InternalChatClient` đặt nó vào header khi gọi chat-service (chỉ gửi header khi có id).

**Sửa file** `gateway/src/realtime/internal-chat.client.ts`:

```edit file=gateway/src/realtime/internal-chat.client.ts
<<<<<<< SEARCH
    roomId: string,
    userId: string,
    content: string,
  ): Promise<{ success: true } | { success: false; error: string }> {
    const res = await fetch(`${this.baseUrl}/rooms/${encodeURIComponent(roomId)}/messages`, {
      method: 'POST',
=======
    roomId: string,
    userId: string,
    content: string,
    correlationId?: string,
  ): Promise<{ success: true } | { success: false; error: string }> {
    const res = await fetch(`${this.baseUrl}/rooms/${encodeURIComponent(roomId)}/messages`, {
      method: 'POST',
>>>>>>> REPLACE
<<<<<<< SEARCH
        'Content-Type': 'application/json',
        'x-internal-secret': this.secret,
        'x-internal-user-id': userId,
      },
      body: JSON.stringify({ content }),
      signal: AbortSignal.timeout(INTERNAL_REQUEST_TIMEOUT_MS),
=======
        'Content-Type': 'application/json',
        'x-internal-secret': this.secret,
        'x-internal-user-id': userId,
        ...(correlationId ? { 'x-correlation-id': correlationId } : {}),
      },
      body: JSON.stringify({ content }),
      signal: AbortSignal.timeout(INTERNAL_REQUEST_TIMEOUT_MS),
>>>>>>> REPLACE
```

**Sửa file** `gateway/src/realtime/events.gateway.ts`:

```edit file=gateway/src/realtime/events.gateway.ts
<<<<<<< SEARCH
  WebSocketGateway,
  WebSocketServer,
} from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
import { PRESENCE_OPTIONS, PresenceOptions, PresenceService } from './presence.service';
=======
  WebSocketGateway,
  WebSocketServer,
} from '@nestjs/websockets';
import { randomUUID } from 'crypto';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
import { PRESENCE_OPTIONS, PresenceOptions, PresenceService } from './presence.service';
>>>>>>> REPLACE
<<<<<<< SEARCH
    }

    try {
      return await this.internalChatClient.sendMessage(body.roomId, client.data.userId, body.content);
    } catch (err) {
      this.logger.error(`message:send failed: ${(err as Error).message}`);
      return { success: false, error: 'Service unavailable' };
=======
    }

    try {
      return await this.internalChatClient.sendMessage(
        body.roomId,
        client.data.userId,
        body.content,
        randomUUID(),
      );
    } catch (err) {
      this.logger.error(`message:send failed: ${(err as Error).message}`);
      return { success: false, error: 'Service unavailable' };
>>>>>>> REPLACE
```

```bash run cwd=gateway timeout=300 match="Tests:.*passed"
npx jest src/common src/proxy src/realtime/internal-chat src/realtime/events.gateway
```

### Bước 3 — Toàn bộ test và typecheck của gateway

```bash run cwd=gateway timeout=900 match="Tests:.*passed"
npx jest && npx tsc --noEmit
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "feat(gateway): forward and generate X-Correlation-Id (proxy and internal chat client)"
```

---
## Task 11: Củng cố sau review — năm lỗ hổng chỉ lộ ra khi soát lại cả nhánh

**Mục tiêu.** Vá năm điểm yếu mà test "đường vui" của Task 2–10 không chạm tới. **Vì sao ở lúc này:** chỉ khi *toàn bộ* phase đã chạy được (cả consumer lẫn publisher lẫn gateway) mới có thể soát lại cả nhánh từ ngoài vào. Trong lịch sử thật, một vòng review độc lập toàn nhánh (không có phát hiện mức Critical) cho ra đúng năm điểm này và được sửa trong một commit `fix:` cuối phase (ledger P6-R13). Plan giữ nguyên thứ tự đó: **đây là bước thật phải làm**, không phải phụ lục.

**File:** Sửa `notification-service/src/broker/event.schema.ts` (+spec), `src/consumer/notification.consumer.ts` (+spec), `src/delivery/webhook.client.ts` (+spec), `test/webhook-sink.ts`; `src/messaging/event.publisher.ts` ở chat-service.

**Hợp đồng sau task:** `notification-service` có **77 test** (72 → 77); bốn thay đổi đầu có test hồi quy, thay đổi thứ năm kiểm bằng lập luận (xem lý do ở chỗ đó).

| # | Điểm yếu | Mức độ | Có test hồi quy? |
|---|---|---|---|
| 1 | Consumer không kiểm `correlationId` ⇒ log/header injection từ producer khác | bảo mật | có (3 case) |
| 2 | Lỗi bất ngờ ⇒ `nack(requeue)` **vô hạn** | vận hành | có |
| 3 | Webhook client tự theo redirect | bảo mật | có |
| 4 | `inflight` là một ô đơn | đúng đắn khi reconnect | không (race khó dựng) |
| 5 | Timer confirm không được dọn khi `publish` ném đồng bộ | rò rỉ | không (xem dưới) |

### Sửa 1 — consumer không được tin `correlationId` của producer

#### ⚠ Lỗi: `parseEvent` chấp nhận mọi chuỗi không rỗng làm `correlationId`

- **Triệu chứng.** Một event publish thẳng vào broker với `correlationId: "abc\nINJECTED log line"` được `parseEvent` chấp nhận; giá trị đó bị ghi vào **log** của notification-service (`[abc\nINJECTED …]`) và gửi ra ngoài trong **header HTTP** `X-Correlation-Id` của webhook.
- **Nguyên nhân gốc.** Ở Task 8 và 10, *producer* của ta lọc id bằng regex `[A-Za-z0-9._-]{1,128}`. Nhưng consumer không được giả định mọi producer là mình: bất kỳ client nào có quyền publish vào `chat.events` (hoặc một phiên bản chat-service cũ) có thể gửi giá trị tuỳ ý. Tầng cuối cùng *đặt giá trị vào log và header* mới là nơi chịu hậu quả, nên phải tự kiểm.
- **Các phương án.**
  - **A. Chỉ tin producer** (như cũ). Không tốn mã; một producer sai là hở.
  - **B. Làm sạch tại điểm dùng** (thay ký tự lạ trước khi log/đặt header). Phải nhớ làm ở *mọi* nơi dùng; quên một nơi là hở.
  - **C. Kiểm ngay ở `parseEvent` bằng cùng regex; event vi phạm bị coi là `invalid-schema` và đi thẳng vào DLQ.** Một chỗ duy nhất, mọi code sau đó an toàn mặc định; event lạ được giữ lại trong DLQ cho con người xem.
- **Chọn gì & vì sao.** **C**: nguyên tắc "kiểm ở biên" — dữ liệu vào hệ thống qua *một* cổng (`parseEvent`) và chỉ đi tiếp khi đã hợp lệ. Cái giá: một event có id lạ bị đẩy vào DLQ thay vì được gửi đi; chấp nhận vì đó mới là hành vi an toàn.
- **Cách sửa.** Thêm `isCorrelationId` và dùng nó thay `isNonEmptyString(e.correlationId)`.
- **Cách kiểm chứng.** Ba case mới trong bảng `invalid-schema` của spec: id có xuống dòng, id có khoảng trắng, id dài 129 ký tự.

Viết test trước (RED):

**Sửa file** `notification-service/src/broker/event.schema.spec.ts`:

```edit file=notification-service/src/broker/event.schema.spec.ts
<<<<<<< SEARCH
    ['missing eventId', { ...valid, eventId: undefined }],
    ['empty eventId', { ...valid, eventId: '' }],
    ['missing correlationId', { ...valid, correlationId: undefined }],
    ['missing data', { ...valid, data: undefined }],
    ['missing recipientIds', { ...valid, data: { ...valid.data, recipientIds: undefined } }],
    ['non-string recipient', { ...valid, data: { ...valid.data, recipientIds: [1] } }],
=======
    ['missing eventId', { ...valid, eventId: undefined }],
    ['empty eventId', { ...valid, eventId: '' }],
    ['missing correlationId', { ...valid, correlationId: undefined }],
    ['correlationId with a newline (header/log injection)', { ...valid, correlationId: 'abc\ndef' }],
    ['correlationId with spaces', { ...valid, correlationId: 'has space' }],
    ['correlationId longer than 128 chars', { ...valid, correlationId: 'a'.repeat(129) }],
    ['missing data', { ...valid, data: undefined }],
    ['missing recipientIds', { ...valid, data: { ...valid.data, recipientIds: undefined } }],
    ['non-string recipient', { ...valid, data: { ...valid.data, recipientIds: [1] } }],
>>>>>>> REPLACE
```

```bash run cwd=notification-service expect=fail match="Tests:.*3 failed" timeout=300
npx jest src/broker/event.schema
```

Rồi sửa (GREEN):

**Sửa file** `notification-service/src/broker/event.schema.ts`:

```edit file=notification-service/src/broker/event.schema.ts
<<<<<<< SEARCH
  | { ok: false; reason: 'invalid-json' | 'invalid-schema' | 'unsupported-version' };

const isNonEmptyString = (v: unknown): v is string => typeof v === 'string' && v.length > 0;

export function parseEvent(content: Buffer): ParseResult {
  let raw: unknown;
=======
  | { ok: false; reason: 'invalid-json' | 'invalid-schema' | 'unsupported-version' };

const isNonEmptyString = (v: unknown): v is string => typeof v === 'string' && v.length > 0;
// Same alphabet the producers accept; keeps header/log injection out of everything downstream.
const isCorrelationId = (v: unknown): v is string =>
  typeof v === 'string' && /^[A-Za-z0-9._-]{1,128}$/.test(v);

export function parseEvent(content: Buffer): ParseResult {
  let raw: unknown;
>>>>>>> REPLACE
<<<<<<< SEARCH
  const valid =
    isNonEmptyString(e.eventId) &&
    typeof e.occurredAt === 'string' &&
    isNonEmptyString(e.correlationId) &&
    typeof data === 'object' &&
    data !== null &&
    isNonEmptyString(data.messageId) &&
=======
  const valid =
    isNonEmptyString(e.eventId) &&
    typeof e.occurredAt === 'string' &&
    isCorrelationId(e.correlationId) &&
    typeof data === 'object' &&
    data !== null &&
    isNonEmptyString(data.messageId) &&
>>>>>>> REPLACE
```

```bash run cwd=notification-service match="Tests:.*passed" timeout=300
npx jest src/broker/event.schema
```

### Sửa 2 và 4 — consumer: giới hạn số lần requeue và `inflight` thành `Set`

Hai sửa này cùng nằm trong `notification.consumer.ts` nên làm trong một lần chỉnh; test hồi quy chỉ có cho sửa 2.

Viết test trước (RED). Test làm lỗi **thật** thay vì mock: đặt trước ở Redis một khoá `notif:<eventId>:u1` kiểu **hash** — lệnh `GET` của `claim` sẽ gặp lỗi thật `WRONGTYPE`, đúng loại "lỗi bất ngờ của hạ tầng":

**Sửa file** `notification-service/src/consumer/notification.consumer.spec.ts`:

```edit file=notification-service/src/consumer/notification.consumer.spec.ts
<<<<<<< SEARCH
    expect(counts['notifications.retry.1']).toBe(0);
  });

  it('acknowledges an event with no recipients without calling the webhook', async () => {
    h = await createHarness();

=======
    expect(counts['notifications.retry.1']).toBe(0);
  });

  it('parks a message in the DLQ after repeated unexpected processing errors instead of looping forever', async () => {
    h = await createHarness({ reconnectDelayMs: 100 });
    const event = makeEvent({ recipientIds: ['u1'] });
    // A key of the wrong Redis type makes the claim's GET fail with a real WRONGTYPE error.
    await h.redis.hset(key(event.eventId, 'u1'), 'a', 'b');

    await h.publish(event);

    await waitFor(async () => (await h.counts())['notifications.dlq'] === 1, 10000);
    const [parked] = await h.dlqMessages();
    expect(parked.properties.headers?.['x-reason']).toBe('processing-error');
    expect(h.sink.requests).toHaveLength(0);
    expect((await h.counts())['notifications.work']).toBe(0);
  });

  it('acknowledges an event with no recipients without calling the webhook', async () => {
    h = await createHarness();

>>>>>>> REPLACE
```

```bash run cwd=notification-service expect=fail match="waitFor timed out" timeout=300
npx jest src/consumer/notification.consumer
```

**Vì sao đỏ.** Bản chưa sửa `nack(requeue)` sau mỗi `reconnectDelayMs` (100 ms trong test), mãi mãi: message không bao giờ vào DLQ nên `waitFor(... dlq === 1, 10000)` hết giờ.

#### ⚠ Lỗi: lỗi bất ngờ kéo dài làm `nack(requeue)` quay vòng vô hạn

- **Triệu chứng.** Một message luôn làm Redis (hoặc logic) ném lỗi bị giao đi giao lại ~1 lần/giây mãi mãi; log đầy `unexpected failure, requeueing`; vì `prefetch=1` nó **chiếm chỗ** và cả hàng đợi đứng sau nó không được xử lý.
- **Nguyên nhân gốc.** Nhánh `catch` ở Task 6 coi mọi lỗi bất ngờ là *tạm thời* và trả message về hàng đợi. Với lỗi *dai dẳng* (dữ liệu làm hỏng một bước, Redis hỏng kiểu khoá sai loại) thì "tạm thời" không bao giờ kết thúc — một **poison message** theo đường lỗi hạ tầng, khác với poison message do schema (đã được `parseEvent` chặn).
- **Các phương án.**
  - **A. Giữ nguyên** (requeue vô hạn). Đơn giản; hàng đợi có thể bị kẹt vĩnh viễn.
  - **B. Đếm số lần giao lại bằng header `x-delivery-count` của quorum queue.** Chính xác, nhưng cần đổi `notifications.work` sang quorum queue — đổi topology (Task 3), đổi khai báo và test, ngoài phạm vi sửa nhỏ này.
  - **C. Đếm trong RAM theo từng message (khoá = SHA-1 của nội dung), đủ `MAX_UNEXPECTED_FAILURES = 5` lần thì **publish có confirm vào DLQ** (`x-reason: processing-error`) rồi mới ack; nếu publish vào DLQ cũng lỗi thì vẫn requeue.**
  - **D. Đẩy ngay vào retry queue như lỗi webhook.** Tiêu hao bậc retry cho lỗi không liên quan tới provider và lỗi vẫn có thể tiếp diễn qua cả ba bậc.
- **Chọn gì & vì sao.** **C**: không đổi topology, có trần rõ ràng (5 lần ≈ vài giây ở cấu hình thật), message cuối cùng *được giữ lại* trong DLQ chứ không bị vứt. Đánh đổi chấp nhận: bộ đếm nằm trong RAM — process khởi động lại thì đếm lại từ 0 (chỉ làm chậm việc bỏ cuộc, không gây mất tin); khoá theo **nội dung** nên hai bản trùng nội dung chia sẻ bộ đếm (hiếm và vô hại).
- **Cách sửa.** `onUnexpectedFailure` (tách khỏi `catch`), hằng `MAX_UNEXPECTED_FAILURES`, `unexpectedFailures: Map`, và xoá mục đếm khi xử lý thành công.
- **Cách kiểm chứng.** Test `parks a message in the DLQ after repeated unexpected processing errors instead of looping forever`: sau khi sửa, message vào DLQ với `x-reason = processing-error`, webhook **không** bị gọi, `notifications.work` về 0.

#### ⚠ Lỗi: `inflight` chỉ là một ô — reconnect có thể làm mất dấu handler đang chạy

- **Triệu chứng.** (Lập luận từ mã, không có test hồi quy.) Tắt máy ngay sau một lần reconnect có thể **không chờ** một handler cũ còn đang gọi webhook ⇒ message đó không được ack trước khi channel đóng ⇒ bị giao lại ⇒ gửi trùng.
- **Nguyên nhân gốc.** Task 6 giữ `private inflight?: Promise<void>`. Với `prefetch=1` và *một* channel thì chỉ có tối đa một handler, nên ô đơn đủ. Nhưng sau một lần reconnect, handler của channel cũ có thể còn chạy cạnh handler đầu tiên của channel mới; handler mới **ghi đè** ô, handler cũ bị bỏ quên.
- **Các phương án.**
  - **A. Giữ một ô** (lý thuyết đủ nhờ `prefetch=1`). Sai ở đúng khoảng reconnect.
  - **B. Dùng một `Set<Promise<void>>`; mỗi handler tự xoá mình khi xong; shutdown chờ `Promise.allSettled([...inflight])`.**
  - **C. Một mutex toàn cục khiến handler mới chờ handler cũ xong.** Bảo đảm tuần tự tuyệt đối nhưng thêm chờ đợi ngay lúc đang cố hồi phục.
- **Chọn gì & vì sao.** **B**: ít thay đổi nhất, đúng ngữ nghĩa "đợi *mọi* việc đang dở". Không chọn C vì tuần tự giữa hai channel là việc của broker (`prefetch`), không của shutdown.
- **Cách sửa.** `inflight = new Set()`; `const task = this.handle(...).finally(() => this.inflight.delete(task)); this.inflight.add(task);`.
- **Cách kiểm chứng.** Không có test riêng vì phải dựng đúng race reconnect-giữa-chừng; toàn bộ test vòng đời (Task 7), trong đó có kiểm shutdown chờ message đang dở, vẫn phải xanh. *(Đây là lỗi suy ra từ mã và mô tả của commit, không phải do ta tái hiện được.)*

Áp dụng cả hai sửa vào consumer (GREEN):

**Sửa file** `notification-service/src/consumer/notification.consumer.ts`:

```edit file=notification-service/src/consumer/notification.consumer.ts
<<<<<<< SEARCH
import { BeforeApplicationShutdown, Inject, Injectable, Logger, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { CONFIG, NotificationConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { MessageCreatedEvent, parseEvent } from '../broker/event.schema';
=======
import { BeforeApplicationShutdown, Inject, Injectable, Logger, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { createHash } from 'crypto';
import { CONFIG, NotificationConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { MessageCreatedEvent, parseEvent } from '../broker/event.schema';
>>>>>>> REPLACE
<<<<<<< SEARCH

type RecipientOutcome = 'done' | 'retry';

@Injectable()
export class NotificationConsumer implements OnModuleInit, BeforeApplicationShutdown {
  private readonly logger = new Logger(NotificationConsumer.name);
  private current?: { channel: amqp.ConfirmChannel; tag: string };
  private inflight?: Promise<void>;

  constructor(
    private readonly broker: BrokerService,
=======

type RecipientOutcome = 'done' | 'retry';

/** After this many unexpected processing errors for the same message it is parked in the DLQ. */
const MAX_UNEXPECTED_FAILURES = 5;

@Injectable()
export class NotificationConsumer implements OnModuleInit, BeforeApplicationShutdown {
  private readonly logger = new Logger(NotificationConsumer.name);
  private current?: { channel: amqp.ConfirmChannel; tag: string };
  // A Set (not one slot): after a reconnect an old handler may still be running next to a new one.
  private readonly inflight = new Set<Promise<void>>();
  private readonly unexpectedFailures = new Map<string, number>();

  constructor(
    private readonly broker: BrokerService,
>>>>>>> REPLACE
<<<<<<< SEARCH
      await this.current.channel.cancel(this.current.tag).catch(() => undefined);
      this.current = undefined;
    }
    await this.inflight?.catch(() => undefined);
  }

  private async start(channel: amqp.ConfirmChannel): Promise<void> {
=======
      await this.current.channel.cancel(this.current.tag).catch(() => undefined);
      this.current = undefined;
    }
    await Promise.allSettled([...this.inflight]);
  }

  private async start(channel: amqp.ConfirmChannel): Promise<void> {
>>>>>>> REPLACE
<<<<<<< SEARCH
        void this.broker.restart();
        return;
      }
      this.inflight = this.handle(channel, msg).finally(() => {
        this.inflight = undefined;
      });
    });
    this.current = { channel, tag: consumerTag };
  }
=======
        void this.broker.restart();
        return;
      }
      const task = this.handle(channel, msg).finally(() => this.inflight.delete(task));
      this.inflight.add(task);
    });
    this.current = { channel, tag: consumerTag };
  }
>>>>>>> REPLACE
<<<<<<< SEARCH
        await this.retryOrPark(channel, msg, event);
      }
      channel.ack(msg);
    } catch (err) {
      // Unexpected failure (Redis/broker hiccup): give the broker the message back after a pause.
      this.logger.error(`unexpected failure, requeueing: ${(err as Error).message}`);
      await new Promise((r) => setTimeout(r, this.config.reconnectDelayMs));
      try {
        channel.nack(msg, false, true);
      } catch {
        /* channel already gone: the broker redelivers on its own */
      }
    }
  }

  private async deliverTo(event: MessageCreatedEvent, recipientId: string): Promise<RecipientOutcome> {
=======
        await this.retryOrPark(channel, msg, event);
      }
      channel.ack(msg);
      this.unexpectedFailures.delete(this.failureKey(msg));
    } catch (err) {
      await this.onUnexpectedFailure(channel, msg, err as Error);
    }
  }

  /**
   * Unexpected failure (Redis/broker hiccup). The message goes back to the broker after a pause,
   * but only a bounded number of times: after MAX_UNEXPECTED_FAILURES it is parked in the DLQ
   * (confirmed publish, then ack) so a persistent fault cannot spin forever at ~1 Hz.
   */
  private async onUnexpectedFailure(
    channel: amqp.ConfirmChannel,
    msg: amqp.ConsumeMessage,
    err: Error,
  ): Promise<void> {
    const id = this.failureKey(msg);
    const failures = (this.unexpectedFailures.get(id) ?? 0) + 1;
    this.logger.error(`unexpected failure #${failures}: ${err.message}`);

    if (failures >= MAX_UNEXPECTED_FAILURES) {
      try {
        await this.publishConfirmed(channel, DLQ, msg, { 'x-reason': 'processing-error' });
        channel.ack(msg);
        this.unexpectedFailures.delete(id);
        this.logger.error(`parked message in the DLQ after ${failures} unexpected failures`);
        return;
      } catch {
        /* DLQ publish failed as well: fall through and requeue */
      }
    }

    this.unexpectedFailures.set(id, failures);
    await new Promise((r) => setTimeout(r, this.config.reconnectDelayMs));
    try {
      channel.nack(msg, false, true);
    } catch {
      /* channel already gone: the broker redelivers on its own */
    }
  }

  private failureKey(msg: amqp.ConsumeMessage): string {
    return createHash('sha1').update(msg.content).digest('hex');
  }

  private async deliverTo(event: MessageCreatedEvent, recipientId: string): Promise<RecipientOutcome> {
>>>>>>> REPLACE
```

```bash run cwd=notification-service match="Tests:.*passed" timeout=300
npx jest src/consumer
```

### Sửa 3 — webhook client không được tự theo redirect

Viết test trước. Sink nhận thêm trường `location` để phản hồi `3xx`; đây là phần mở rộng của hạ tầng test, không phải mã sản phẩm:

**Sửa file** `notification-service/test/webhook-sink.ts`:

```edit file=notification-service/test/webhook-sink.ts
<<<<<<< SEARCH
  status?: number;
  delayMs?: number;
  destroy?: boolean;
}

export interface WebhookSink {
=======
  status?: number;
  delayMs?: number;
  destroy?: boolean;
  /** When set, respond with this Location header (use with a 3xx status). */
  location?: string;
}

export interface WebhookSink {
>>>>>>> REPLACE
<<<<<<< SEARCH
        return;
      }
      res.statusCode = response.status ?? 200;
      res.end('{}');
    });
  });
=======
        return;
      }
      res.statusCode = response.status ?? 200;
      if (response.location) res.setHeader('Location', response.location);
      res.end('{}');
    });
  });
>>>>>>> REPLACE
```

**Sửa file** `notification-service/src/delivery/webhook.client.spec.ts`:

```edit file=notification-service/src/delivery/webhook.client.spec.ts
<<<<<<< SEARCH
    expect(await client.deliver({ event, recipientId: 'u1' })).toBe(expected);
  });

  it('treats a timeout as retry', async () => {
    sink.setResponder(() => ({ status: 200, delayMs: 800 }));
    expect(await client.deliver({ event, recipientId: 'u1' })).toBe('retry');
=======
    expect(await client.deliver({ event, recipientId: 'u1' })).toBe(expected);
  });

  it('does not follow redirects: a 3xx is rejected and only one request is made', async () => {
    sink.setResponder(() => ({ status: 302, location: sink.url + '?again=1' }));

    expect(await client.deliver({ event, recipientId: 'u1' })).toBe('rejected');

    expect(sink.requests).toHaveLength(1);
  });

  it('treats a timeout as retry', async () => {
    sink.setResponder(() => ({ status: 200, delayMs: 800 }));
    expect(await client.deliver({ event, recipientId: 'u1' })).toBe('retry');
>>>>>>> REPLACE
```

```bash run cwd=notification-service expect=fail match="Received: .retry." timeout=300
npx jest src/delivery
```

**Vì sao đỏ.** `fetch` mặc định **tự theo redirect**: sink trả `302` về chính nó, client đi theo cho tới khi vượt giới hạn rồi ném lỗi ⇒ `'retry'`, trong khi ta muốn `'rejected'` và *đúng một* request.

#### ⚠ Lỗi: `fetch` tự theo redirect, kéo request đi tới host không định trước

- **Triệu chứng.** Provider (hoặc kẻ chiếm được URL webhook) trả `302 Location: http://…khác…`; client gửi tiếp request — kèm `Idempotency-Key` và nội dung thông báo — tới đó. Trong test: `requests.length` > 1.
- **Nguyên nhân gốc.** Mặc định của `fetch` là `redirect: 'follow'`. Một client mà *cấu hình quyết định đích gửi dữ liệu* thì không nên để máy chủ bên kia tự đổi đích (kiểu SSRF/rò rỉ dữ liệu).
- **Các phương án.**
  - **A. Để mặc định** (follow). Không tốn mã; mất kiểm soát đích.
  - **B. `redirect: 'error'`.** `fetch` ném lỗi khi gặp 3xx ⇒ rơi vào `catch` ⇒ `'retry'`: 3xx bị **retry** qua cả ba bậc rồi vào DLQ, trong khi retry không bao giờ sửa được một redirect.
  - **C. `redirect: 'manual'`.** `fetch` trả luôn phản hồi 3xx; vì không phải 2xx/429/5xx nên đi vào nhánh `rejected` (không retry, ghi `rejected`).
  - **D. Tự theo redirect nhưng chỉ khi cùng origin.** Phức tạp, dễ sai, và webhook hợp lệ không cần redirect.
- **Chọn gì & vì sao.** **C**: một dòng, hành vi đúng ngữ nghĩa ("đích sai vĩnh viễn ⇒ từ chối, đừng retry"), không cần thư viện.
- **Cách sửa.** Thêm `redirect: 'manual'` vào lời gọi `fetch`.
- **Cách kiểm chứng.** Test `does not follow redirects: a 3xx is rejected and only one request is made`.

**Sửa file** `notification-service/src/delivery/webhook.client.ts`:

```edit file=notification-service/src/delivery/webhook.client.ts
<<<<<<< SEARCH
          senderId: event.data.senderId,
          preview: event.data.preview,
        }),
        signal: AbortSignal.timeout(this.config.webhookTimeoutMs),
      });

=======
          senderId: event.data.senderId,
          preview: event.data.preview,
        }),
        redirect: 'manual', // never follow a redirect to another host; a 3xx counts as rejected
        signal: AbortSignal.timeout(this.config.webhookTimeoutMs),
      });

>>>>>>> REPLACE
```

```bash run cwd=notification-service match="Tests:.*passed" timeout=300
npx jest src/delivery
```

### Sửa 5 — chat-service: dọn timer confirm khi `publish` ném đồng bộ

#### ⚠ Lỗi: timer chờ confirm không được dọn nếu `channel.publish` ném ngay

- **Triệu chứng.** (Suy ra từ mã/commit, không có test.) Khi channel vừa đóng, `channel.publish(...)` có thể **ném đồng bộ**; promise bị reject nhưng timer `setTimeout(confirmTimeoutMs)` (2 giây) vẫn nằm trong event loop: Jest báo handle còn mở, hoặc một timer thừa chạy `reject` vô nghĩa.
- **Nguyên nhân gốc.** `clearTimeout` chỉ được gọi trong *callback confirm*; khi `publish` ném trước khi đăng ký callback thì callback không bao giờ chạy.
- **Các phương án.**
  - **A. Để timer tự hết hạn.** Vô hại nhưng giữ process/Jest sống thêm tới 2 giây và che lỗi.
  - **B. Bọc `channel.publish` trong `try/catch`: `catch` → `clearTimeout(timer); reject(err)`.**
  - **C. Dùng `finally` bao cả Promise.** Gọn hơn nhưng tách xa chỗ tạo timer, khó đọc.
- **Chọn gì & vì sao.** **B**: dọn đúng chỗ, đúng lúc, gần mã tạo timer.
- **Vì sao không có test.** Muốn `publish` ném đồng bộ phải đóng channel đúng lúc giữa hai lệnh — một thủ thuật mong manh hơn chính lỗi cần chứng minh. Test publisher hiện có (Task 8) vẫn phải xanh.
- **Cách sửa.**

**Sửa file** `src/messaging/event.publisher.ts`:

```edit file=src/messaging/event.publisher.ts
<<<<<<< SEARCH
          () => reject(new Error(`no broker confirm within ${this.options.confirmTimeoutMs}ms`)),
          this.options.confirmTimeoutMs,
        );
        channel.publish(
          EXCHANGE,
          ROUTING_KEY,
          Buffer.from(JSON.stringify(event)),
          {
            persistent: true,
            contentType: 'application/json',
            messageId: event.eventId,
            headers: { 'x-correlation-id': event.correlationId },
          },
          (err) => {
            clearTimeout(timer);
            if (err) reject(err);
            else resolve();
          },
        );
      });
      this.stats.published++;
    } catch (err) {
=======
          () => reject(new Error(`no broker confirm within ${this.options.confirmTimeoutMs}ms`)),
          this.options.confirmTimeoutMs,
        );
        try {
          channel.publish(
            EXCHANGE,
            ROUTING_KEY,
            Buffer.from(JSON.stringify(event)),
            {
              persistent: true,
              contentType: 'application/json',
              messageId: event.eventId,
              headers: { 'x-correlation-id': event.correlationId },
            },
            (err) => {
              clearTimeout(timer);
              if (err) reject(err);
              else resolve();
            },
          );
        } catch (err) {
          clearTimeout(timer);
          reject(err);
        }
      });
      this.stats.published++;
    } catch (err) {
>>>>>>> REPLACE
```

### Bước cuối — chạy lại mọi thứ và commit

```bash run cwd=notification-service match="Tests:.*77 passed" timeout=600
npx jest && npx tsc --noEmit
```

```bash run match="Tests:.*passed" timeout=300
npx jest src/messaging && npx tsc --noEmit
```

```bash run
test -z "$(rabbitmqctl list_connections -q -p chat_test)"
git add -A && git commit -qm "fix: validate correlationId in consumer, cap unexpected-failure requeues, no redirects, inflight set, publish timer cleanup"
```

---

## Task 12: Smoke test — chạy cả hệ thống thật

**Mục tiêu.** Chứng minh các mảnh ghép với nhau chạy đúng khi là **tiến trình thật**: auth-service, chat-service, gateway, notification-service và một webhook sink. **Vì sao ở lúc này:** test từng phần xanh *chưa đủ* — smoke bắt các lỗi ráp nối (cổng, biến môi trường, build, thứ tự khởi động) mà test đơn vị không thấy.

**File:** Tạo `scripts/smoke-phase6.sh` (thực thi), `scripts/smoke-sink.js`.

**Hợp đồng:** `./scripts/smoke-phase6.sh` in `ok …` cho từng kiểm tra và thoát mã 0; không để lại tiến trình hay cổng thừa.

### Bước 1 — Hai file smoke

`smoke-sink.js` là webhook sink siêu nhỏ chạy bằng `node`: ghi mỗi request thành một dòng JSON vào file và có endpoint `/__fail?n=2` bảo "2 request tiếp theo trả 500".

**Tạo file** `scripts/smoke-sink.js`:

```javascript file=scripts/smoke-sink.js
// Tiny webhook sink for the smoke test: records requests to a file, can be told to fail N times.
const http = require('http');
const fs = require('fs');

const out = process.argv[2];
const port = Number(process.argv[3]);
let failNext = 0;

http
  .createServer((req, res) => {
    let raw = '';
    req.on('data', (c) => (raw += c));
    req.on('end', () => {
      if (req.url.startsWith('/__fail')) {
        failNext = Number(new URL(req.url, 'http://x').searchParams.get('n') || 0);
        res.end('ok');
        return;
      }
      const status = failNext > 0 ? 500 : 200;
      if (failNext > 0) failNext--;
      fs.appendFileSync(
        out,
        JSON.stringify({ status, at: Date.now(), headers: req.headers, body: JSON.parse(raw || '{}') }) + '\n',
      );
      res.statusCode = status;
      res.end('{}');
    });
  })
  .listen(port, '127.0.0.1');
```

`smoke-phase6.sh` khởi động năm tiến trình rồi chạy bốn kịch bản:

**Tạo file** `scripts/smoke-phase6.sh`:

```bash file=scripts/smoke-phase6.sh exec
#!/usr/bin/env bash
# Boots auth-service(3010), chat-service(3000), gateway(3020), notification-service and a webhook
# sink against the test infra; walks REST + WS sends, correlation ids and broker-side retries.
# Requires: ./scripts/test-infra.sh and all projects built (npm run build in each).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
TMP="$(mktemp -d)"
SINK_OUT="$TMP/sink.jsonl"
touch "$SINK_OUT"

set -a; . ./.env.test; set +a
CHAT_DB="$DATABASE_URL"; unset DATABASE_URL
AUTH_DB="$(grep '^DATABASE_URL=' auth-service/.env.test | cut -d'"' -f2)"
KEY="$(./scripts/gen-jwt-keys.sh | cut -d'"' -f2)"
JWKS="http://localhost:3010/.well-known/jwks.json"
export INTERNAL_SECRET=smoke-internal-secret
FAIL=0; pids=()
cleanup() { for p in "${pids[@]:-}"; do kill -TERM "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; rabbitmqctl purge_queue -p chat_test notifications.work >/dev/null 2>&1 || true; }
trap cleanup EXIT

rabbitmqctl delete_queue -p chat_test notifications.work >/dev/null 2>&1 || true
for q in 1 2 3; do rabbitmqctl delete_queue -p chat_test notifications.retry.$q >/dev/null 2>&1 || true; done
rabbitmqctl delete_queue -p chat_test notifications.dlq >/dev/null 2>&1 || true
(cd auth-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >/dev/null)

node scripts/smoke-sink.js "$SINK_OUT" 3099 & pids+=($!)
PORT=3010 DATABASE_URL="$AUTH_DB" JWT_PRIVATE_KEY="$KEY" node auth-service/dist/main.js >"$TMP/auth.log" 2>&1 & pids+=($!)
PORT=3000 DATABASE_URL="$CHAT_DB" AUTH_JWKS_URL="$JWKS" AMQP_URL="$AMQP_URL" node dist/main.js >"$TMP/chat.log" 2>&1 & pids+=($!)
(cd gateway && PORT=3020 AUTH_JWKS_URL="$JWKS" AUTH_SERVICE_URL=http://localhost:3010 CHAT_SERVICE_URL=http://localhost:3000 exec node dist/main.js >"$TMP/gw.log" 2>&1) & pids+=($!)
(cd notification-service && AMQP_URL="$AMQP_URL" REDIS_URL=redis://localhost:6379/2 PUSH_WEBHOOK_URL=http://127.0.0.1:3099/hook RETRY_TTL_MS=500,1000,2000 exec node dist/main.js >"$TMP/notif.log" 2>&1) & pids+=($!)

for _ in $(seq 1 30); do curl -sf localhost:3010/.well-known/jwks.json >/dev/null && curl -s -o /dev/null localhost:3020/rooms && break; sleep 1; done
sleep 3

check() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1 (expected $2, got $3)"; FAIL=1; fi; }
count() { wc -l < "$SINK_OUT" | tr -d ' '; }
wait_count() { for _ in $(seq 1 40); do [ "$(count)" -ge "$1" ] && return 0; sleep 0.5; done; return 1; }
json() { node -pe "JSON.parse(require('fs').readFileSync(0)).$1"; }

STAMP=$(date +%s)
reg() { curl -s -X POST localhost:3020/auth/register -H 'Content-Type: application/json' -d "{\"email\":\"$1$STAMP@x.com\",\"password\":\"password123\",\"displayName\":\"$1\"}"; }
A=$(reg a); B=$(reg b)
TA=$(printf '%s' "$A" | json accessToken); TB=$(printf '%s' "$B" | json accessToken)
ROOM=$(curl -s -X POST localhost:3020/rooms -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -d '{"name":"smoke"}' | json id)
curl -s -o /dev/null -X POST "localhost:3020/rooms/$ROOM/join" -H "Authorization: Bearer $TB"
B_ID=$(curl -s localhost:3020/auth/me -H "Authorization: Bearer $TB" | json id)

# 1. REST send with a client correlation id -> exactly one webhook for B, same correlation id
curl -s -o /dev/null -X POST "localhost:3020/rooms/$ROOM/messages" -H "Authorization: Bearer $TA" \
  -H 'Content-Type: application/json' -H 'X-Correlation-Id: smoke-corr-1' -d '{"content":"hello via REST"}'
wait_count 1 || true
check "REST send -> 1 webhook" 1 "$(count)"
check "webhook recipient is B" "$B_ID" "$(sed -n 1p "$SINK_OUT" | json body.recipientId)"
check "correlation id preserved gateway->chat->event->webhook" smoke-corr-1 "$(sed -n 1p "$SINK_OUT" | json "headers['x-correlation-id']")"

# 2. WS send through the gateway -> a second webhook with a gateway-generated correlation id
TICKET=$(curl -s -X POST localhost:3020/ws-ticket -H "Authorization: Bearer $TA" | json ticket)
node -e '
const { io } = require("./web/node_modules/socket.io-client");
const s = io("http://localhost:3020", { transports: ["websocket"], auth: { ticket: process.argv[1] }, reconnection: false });
s.on("connect", () => s.emit("room:subscribe", { roomId: process.argv[2] }, () =>
  s.emit("message:send", { roomId: process.argv[2], content: "hello via WS" }, () => setTimeout(() => process.exit(0), 300))));
s.on("connect_error", (e) => { console.error(e.message); process.exit(1); });
' "$TICKET" "$ROOM"
wait_count 2 || true
check "WS send -> second webhook" 2 "$(count)"
CORR2=$(sed -n 2p "$SINK_OUT" | json "headers['x-correlation-id']")
check "WS send carries a generated correlation id" true "$([[ "$CORR2" =~ ^[0-9a-f-]{36}$ ]] && echo true || echo false)"

# 3. Provider failing twice -> broker-side retries (500ms, 1s tiers) -> eventually delivered once
curl -s "http://127.0.0.1:3099/__fail?n=2" >/dev/null
BEFORE=$(count)
curl -s -o /dev/null -X POST "localhost:3020/rooms/$ROOM/messages" -H "Authorization: Bearer $TA" \
  -H 'Content-Type: application/json' -d '{"content":"retry me"}'
wait_count $((BEFORE + 3)) || true
check "2 failures + 1 success recorded by the sink" 3 "$(( $(count) - BEFORE ))"
check "last attempt succeeded" 200 "$(tail -n 1 "$SINK_OUT" | json status)"
sleep 2
check "no extra deliveries afterwards" 3 "$(( $(count) - BEFORE ))"

# 4. Broker restart safety: RabbitMQ drops all connections, new messages still flow
rabbitmqctl close_all_connections --vhost chat_test smoke >/dev/null
sleep 4
BEFORE=$(count)
curl -s -o /dev/null -X POST "localhost:3020/rooms/$ROOM/messages" -H "Authorization: Bearer $TA" \
  -H 'Content-Type: application/json' -d '{"content":"after reconnect"}'
wait_count $((BEFORE + 1)) || true
check "delivery works after the broker dropped all connections" 1 "$(( $(count) - BEFORE ))"

grep -ciE "error|exception" "$TMP"/*.log | grep -v ":0" || echo "ok   no errors in service logs (see $TMP)"
exit $FAIL
```

| # | Làm gì | Kiểm tra |
|---|---|---|
| 1 | Gửi tin qua **REST** với `X-Correlation-Id: smoke-corr-1` | đúng 1 webhook, người nhận là B, correlation id **giữ nguyên** từ gateway tới webhook |
| 2 | Gửi tin qua **WebSocket** | webhook thứ hai; correlation id là **UUID do gateway sinh** |
| 3 | Bảo sink lỗi 2 lần rồi gửi tin | sink ghi 2 lỗi + 1 thành công (qua bậc retry 500 ms và 1 giây); lần cuối `200`; **không gửi thêm** |
| 4 | `rabbitmqctl close_all_connections --vhost chat_test` rồi gửi tin | vẫn giao được ⇒ reconnect hoạt động ở thực tế |

Điểm đáng chú ý trong script: `RETRY_TTL_MS=500,1000,2000` (nhờ cấu hình ở Task 2 mà smoke chạy ~2 giây thay vì chờ 5 giây/30 giây); `trap cleanup EXIT` luôn `kill -TERM` các tiến trình con; đầu script **xoá các queue `notifications.*`** để TTL đúng cấu hình (argument queue không đổi được — xem hộp lỗi ở Task 3); DB dùng là DB **test** của chat-service và auth-service.

### Bước 2 — Build mọi project và chạy

Smoke chạy các bản **đã build** (`node dist/main.js`), và kịch bản WebSocket dùng `socket.io-client` từ `web/node_modules`.

```bash run timeout=900
npm run build
(cd auth-service && npm run build)
(cd gateway && npm run build)
(cd notification-service && npm run build)
(cd web && npm ci)
```

```bash run timeout=300 match="ok   delivery works after the broker dropped all connections"
./scripts/smoke-phase6.sh
```

Mọi dòng phải bắt đầu bằng `ok`; dòng cuối kiểm log dịch vụ không có `error|exception`.

### Bước 3 — Dọn và xác nhận không còn gì sót

Smoke đã tắt các tiến trình của nó; ta xoá nốt queue của notification-service (không để rác cho phase sau) và kiểm cổng/kết nối:

```bash run
for q in work retry.1 retry.2 retry.3 dlq; do rabbitmqctl delete_queue -p chat_test notifications.$q >/dev/null 2>&1 || true; done
for port in 3000 3010 3020 3099; do ! curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$port/" || { echo "port $port still in use"; exit 1; }; done
test -z "$(rabbitmqctl list_connections -q -p chat_test)"
echo "no leftover processes, ports or connections"
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "docs: add Phase 6 smoke test and mark completion criteria"
```

---

## Task 13: Nghiệm thu

**Mục tiêu.** Xác nhận cả phase: biên dịch sạch, mọi test xanh trên hạ tầng thật, smoke đã chạy, và đối chiếu từng tiêu chí hoàn thành của spec. **Vì sao ở lúc này:** mọi mảnh đã có; đây là lần chạy tổng hợp cuối.

### Bước 1 — Typecheck, build, toàn bộ test của ba project

```bash run timeout=1800 match="Tests:.*77 passed"
npx tsc --noEmit
(cd gateway && npx tsc --noEmit)
(cd notification-service && npx tsc --noEmit)
npx jest
(cd gateway && npx jest)
(cd notification-service && npx jest)
```

Ba lệnh `jest` lần lượt kiểm chat-service (toàn bộ, kể cả publisher và `sendMessage`), gateway (kể cả correlation id) và notification-service (**77 test**).

### Bước 2 — Không còn tài nguyên thừa

```bash run
test -z "$(rabbitmqctl list_connections -q -p chat_test)"
for port in 3000 3010 3020 3099; do ! curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$port/" || { echo "port $port still in use"; exit 1; }; done
git status --short | (! grep .) && echo "working tree clean"
```

### Checklist tiêu chí hoàn thành (từ spec)

- [x] `message.created` được publish đúng schema (có `eventId`, `correlationId`, `recipientIds`) cho cả REST và WS; lỗi publish không làm hỏng việc gửi (Task 8, 9; smoke kịch bản 1–2).
- [x] notification-service giao đúng một lần cho mỗi người nhận; giao lại không gửi trùng (Task 6, test `does not call the webhook again…`).
- [x] Webhook lỗi ⇒ khoá idempotency được nhả, retry thật sự gửi lại — **lỗi gốc #1 đã tránh** (Task 4, 6).
- [x] Retry bền ở broker: 3 bậc TTL (5s / 30s / 5m, cấu hình được) rồi DLQ; không timer trong RAM; retry không làm consumer khác nhận trùng (Task 3, 6).
- [x] `prefetch=1`, tuần tự, thứ tự lần giao đầu xác định (Task 6).
- [x] `correlationId` xuyên gateway → chat-service → event → webhook (Task 8–10; smoke).
- [x] Event hỏng đi thẳng DLQ; 4xx vĩnh viễn không retry (Task 2, 6, 11).
- [x] Tự nối lại khi broker đóng kết nối; tắt máy êm (Task 3, 7; smoke kịch bản 4).
- [x] `tsc --noEmit` sạch cho mọi project; mọi test pass trên Postgres + Redis + RabbitMQ thật; smoke nhiều tiến trình pass.

---
## Bảng quyết định thiết kế

| Quyết định | Vì sao | Phương án đã loại | Task |
|---|---|---|---|
| Side-effect = gọi **webhook**; **không có DB riêng**; idempotency bằng Redis | Giữ phạm vi nhỏ; webhook dạy được lỗi/timeout/retry; Redis có `SET NX PX` atomic + TTL tự dọn | Lưu thông báo in-app vào DB (idempotency nhờ unique nhưng mất bài học); làm cả hai (quá lớn) | 4, 5 |
| Publish **best-effort** + confirm, không `await` trong request; **không outbox** | Lỗi broker không được làm hỏng/chậm việc gửi tin; outbox là một mảng kiến thức riêng (bảng, relay, retention) | Transactional outbox (đã viết vào spec rồi **hoàn nguyên** theo quyết định chủ dự án — ledger P6-R5); publish trong transaction DB | 8, 9 |
| Retry = **3 queue TTL cố định** (5s / 30s / 5m) + DLQ | Bền qua restart; tránh head-of-line blocking | 1 queue delay cố định; TTL theo từng message; `setTimeout` trong RAM | 3, 6 |
| Dead-letter qua **default exchange** (`""` + key = tên queue) | Không phát bản trùng cho queue khác cùng bind `message.created` | Dead-letter qua `chat.events` | 3 |
| `prefetch=1` | Tuần tự, thứ tự lần giao đầu xác định, không có hai webhook song song | prefetch lớn / không đặt (lỗi gốc #2) | 6 |
| Claim → gọi → `done` **sau**; lỗi thì **release** | Sửa lỗi gốc #1: không đốt khoá khi lỗi | Đặt cờ trước khi gọi | 4, 6 |
| Lua script cho `complete`/`release` | Đọc-ghi có điều kiện phải atomic | `GET` rồi `SET` rời | 4 |
| 4xx (≠ 429) → `rejected`, **không retry**; 3xx cũng `rejected` | Request sai vĩnh viễn, retry vô ích; không theo redirect | Retry mọi lỗi; `fetch` tự follow redirect | 5, 11 |
| Retry = **publish bản copy rồi mới ack**, ack sau confirm | Chết giữa chừng chỉ gây trùng, không gây mất | `nack`/requeue (vòng lặp nóng); ack trước rồi publish | 6 |
| Lỗi bất ngờ: requeue tối đa 5 lần rồi vào DLQ `processing-error` | Lỗi dai dẳng không được chặn cả hàng đợi | Requeue vô hạn; đổi sang quorum queue để đếm `x-delivery-count` | 11 |
| `correlationId` chỉ nhận `[A-Za-z0-9._-]{1,128}`, kiểm ở **cả ba tầng** (gateway, chat, consumer) | Chặn log/header injection; mỗi tầng không tin tầng trước | Tin mọi giá trị client gửi; chỉ lọc ở producer | 8, 10, 11 |
| `amqplib` ghim **0.10.9** (và `@types/amqplib` 0.10.8) | Bản đã kiểm chứng; `npm install` không số bản kéo 2.x | `^0.10.9`; nâng lên 2.x (phase riêng) | 1 |
| Test bằng I/O thật (RabbitMQ, Redis, HTTP); webhook sink là server thật lập trình được | Lỗi khó nằm ở biên giữa các hệ thống; mock chỉ kiểm giả định của mình | Mock broker/Redis/`fetch` | mọi task |
| `maxWorkers: 1` cho notification-service; Redis db 2 | Chung một vhost và một Redis db; chạy song song sẽ xoá queue của nhau | Mỗi worker một vhost/db riêng (phức tạp) | 1 |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Tình huống | Hệ thống phản ứng |
|---|---|
| Webhook trả 500 / timeout / ngắt kết nối | `deliver` → `'retry'` → `release` khoá → event vào `retry.1` (5s) → quay về `work` → thử lại; tối đa 3 lần rồi vào **DLQ** (khoá vẫn được nhả) |
| Webhook trả 400 / 404 / 422, hoặc 3xx | `rejected`: ghi `rejected` (7 ngày), **không retry**, ack luôn |
| Webhook trả 429 | Như 500: retry theo bậc |
| Event có 3 người nhận, 1 người lỗi | Cả event retry; hai người đã `done` bị bỏ qua nhờ khoá; chỉ người lỗi được gửi lại |
| Cùng event bị giao hai lần | Lần hai `claim` thấy `done` → bỏ qua → **không gọi webhook** |
| Worker khác đang xử lý (`busy`) | Coi như cần retry; khi khoá `processing` hết hạn, lần sau `claim` được |
| Worker chết khi đang gửi | Khoá `processing` tự hết hạn sau 60 giây; message chưa ack nên được giao lại |
| Worker chết **sau** webhook ok, **trước** `complete` | Sau khi `processing` hết hạn: gửi **lần hai** (giới hạn at-least-once). `Idempotency-Key` để provider khử trùng |
| Event JSON hỏng / sai schema / version lạ / `correlationId` lạ | Vào **DLQ** ngay với `x-reason`, **không retry**, không gọi webhook |
| Event không có người nhận | Ack luôn, không gọi webhook |
| Redis / broker chập chờn giữa chừng (lỗi bất ngờ) | Log → chờ `reconnectDelayMs` → `nack(requeue)`; đủ 5 lần ⇒ DLQ `processing-error` |
| RabbitMQ khởi động lại / đóng mọi kết nối | `BrokerService` nối lại, dựng lại topology, chạy lại `start()` |
| Queue `notifications.work` bị xoá | Consumer nhận `null` → `restart()` → dựng lại (xem lưu ý `isReady()` ở Task 7) |
| Broker chết lúc notification-service khởi động | App vẫn lên, `isReady() = false`, thử nối lại định kỳ |
| `SIGTERM` khi đang xử lý | Ngừng nhận mới, **xử lý xong + ack** message đang dở, rồi đóng channel và Redis |
| chat-service: broker chết lúc gửi tin | Tin **vẫn lưu và trả về**; event bị bỏ (`stats.skipped++`) |
| chat-service chết giữa "lưu DB" và "publish" | **Mất event** (giới hạn đã biết; cần outbox) |

---

## Giới hạn đã biết

1. **Mất event phía publisher** khi chat-service chết giữa lúc DB commit và lúc publish, hoặc broker chết lúc publish — cần *transactional outbox*; **cố ý không làm** (xem Task 8).
2. **Event publish trước khi notification-service từng chạy bị broker vứt**: queue `notifications.work` chỉ tồn tại sau khi notification-service khai báo nó; chat-service chỉ khai báo exchange.
3. **Có thể gửi trùng** nếu worker chết sau webhook thành công nhưng trước `complete` — giảm nhẹ bằng header `Idempotency-Key`.
4. **Một lần `busy` tiêu một bậc retry**; **đảo thứ tự** thông báo khi có retry — chấp nhận.
5. **Đổi TTL retry phải xoá/tạo lại queue** (argument queue không đổi được); nếu `assertTopology` cứ lỗi thì chưa có backoff mũ hay timeout kết nối.
6. **Bộ đếm lỗi bất ngờ nằm trong RAM** (mất khi khởi động lại; khoá theo nội dung message).
7. **`X-Correlation-Id` chỉ được gateway echo ở phản hồi proxy thành công**; chỉ nối đoạn gateway → chat → event → notification → webhook.
8. **`preview` (≤ 100 ký tự nội dung tin) được gửi ra webhook ngoài** — cân nhắc quyền riêng tư khi dùng provider thật.
9. `parseEvent` viết tay chưa kiểm `occurredAt` hay độ dài `preview`.
10. **Chưa lọc người nhận theo presence** (đang online vẫn bị thông báo), chưa có web push / unread count, chưa có provider thật, chưa có metrics/alert cho DLQ — message nằm trong DLQ chỉ có người nhìn mới thấy.
11. Tài khoản RabbitMQ `chat/chat` với quyền `.*` **chỉ dành cho môi trường test**; production phải thu hẹp quyền.
12. Một số test dùng khẳng định phủ định theo thời gian (ví dụ "không có request thứ hai sau 400 ms") — nếu máy rất tải và test đỏ ngẫu nhiên, chạy lại trước khi nghi ngờ code.

---

## Tự kiểm tra

Nếu trả lời được các câu sau mà không nhìn tài liệu, bạn đã hiểu Phase 6:

1. Vì sao chat-service **không** `await` việc publish event trong `sendMessage`? Điều gì hỏng nếu `await`?
2. Vì sao retry queue dead-letter qua `""` mà không qua `chat.events`? Nêu một ví dụ cụ thể về bản trùng.
3. Vì sao dùng **3 retry queue** thay vì 1 queue với TTL theo từng message?
4. Khoá idempotency có những trạng thái nào? `claim` / `complete` / `release` làm gì? Vì sao `complete` chỉ gọi **sau** webhook?
5. Vì sao `processing` có TTL 60 giây? Nếu không có thì chuyện gì xảy ra khi worker chết?
6. Vì sao `complete` và `release` viết bằng Lua?
7. Khi nào một người nhận bị `rejected` thay vì `retry`? Vì sao 3xx cũng là `rejected`?
8. Vì sao retry là **publish bản copy rồi mới ack** chứ không `nack`? Đảo thứ tự ack/publish thì mất gì?
9. `prefetch(1)` giải quyết vấn đề gì và đổi lại mất gì?
10. Vì sao `BrokerService` phải dựng lại topology và chạy lại các handler **mỗi lần** nối lại?
11. Vì sao tắt máy phải dùng `beforeApplicationShutdown` để chờ message đang dở? Vì sao `enableShutdownHooks()` là bắt buộc?
12. Correlation id đi qua những điểm nào từ client tới webhook? Vì sao phải lọc ký tự ở **cả ba** tầng?
13. Vì sao dự án chọn publish best-effort thay vì outbox? Ai chịu hậu quả khi mất event, và bạn sẽ thêm outbox ở đâu nếu cần?
14. Tại sao `rabbitmqctl close_all_connections` phải kèm `--vhost chat_test`, và `amqplib` phải ghim `0.10.9`?
