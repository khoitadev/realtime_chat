# Phase 6 — Giải thích chi tiết: RabbitMQ + notification-service

> Tài liệu này là **bản đọc hiểu** của plan
> [`2026-11-08-phase6-rabbitmq-notification-plan.md`](../plans/2026-11-08-phase6-rabbitmq-notification-plan.md)
> (spec: [`design`](../specs/2026-11-08-phase6-rabbitmq-notification-design.md)).
> Plan cho biết *làm gì, theo thứ tự nào*. Tài liệu này trả lời bốn câu hỏi cho từng đoạn code:
> **nó nghĩa là gì → tại sao cần → tại sao chọn cách này → hoạt động thế nào.**
>
> Cách đọc: đọc Phần 0–2 trước (bức tranh lớn + từ điển), sau đó đọc Task theo nhu cầu.
> Mỗi Task độc lập tương đối, nhưng Task 6 (consumer) là trái tim, nên đọc kỹ.

---

## Mục lục

0. [Bài toán Phase 6 giải quyết](#0-bài-toán-phase-6-giải-quyết)
1. [Từ điển RabbitMQ & khái niệm](#1-từ-điển-rabbitmq--khái-niệm)
2. [Bức tranh tổng thể và luồng đi của một message](#2-bức-tranh-tổng-thể-và-luồng-đi-của-một-message)
3. [Task 1 — Hạ tầng và scaffold](#task-1--hạ-tầng-và-scaffold)
4. [Task 2 — Config và validate event](#task-2--config-và-validate-event)
5. [Task 3 — Topology và BrokerService](#task-3--topology-và-brokerservice)
6. [Task 4 — IdempotencyService (Redis)](#task-4--idempotencyservice-redis)
7. [Task 5 — WebhookClient và webhook sink](#task-5--webhookclient-và-webhook-sink)
8. [Task 6 — NotificationConsumer (trái tim)](#task-6--notificationconsumer-trái-tim)
9. [Task 7 — Bootstrap, graceful shutdown, reconnect](#task-7--bootstrap-graceful-shutdown-reconnect)
10. [Task 8 — chat-service EventPublisher](#task-8--chat-service-eventpublisher)
11. [Task 9 — sendMessage publish event](#task-9--sendmessage-publish-event)
12. [Task 10 — Gateway và X-Correlation-Id](#task-10--gateway-và-x-correlation-id)
13. [Task 11 — Smoke test](#task-11--smoke-test)
13a. [Điều chỉnh sau khi triển khai](#điều-chỉnh-sau-khi-triển-khai) — **code thật khác plan ở 5 điểm**
14. [Bảng quyết định thiết kế](#bảng-quyết-định-thiết-kế)
15. [Chuyện gì xảy ra khi… (kịch bản lỗi)](#chuyện-gì-xảy-ra-khi-kịch-bản-lỗi)
16. [Giới hạn đã biết](#giới-hạn-đã-biết)
17. [Vì sao test bằng I/O thật](#vì-sao-test-bằng-io-thật)
18. [Tự kiểm tra](#tự-kiểm-tra)

---

## 0. Bài toán Phase 6 giải quyết

**Yêu cầu nghiệp vụ:** khi ai đó gửi tin nhắn trong phòng chat, những **thành viên khác** của phòng
phải nhận được thông báo (push/email).

**Vì sao không gọi thẳng provider trong `sendMessage`?**

| Cách làm "ngây thơ" | Hậu quả |
|---|---|
| `sendMessage` gọi webhook ngay trong request | Provider chậm 5s → người dùng chờ 5s mới thấy tin gửi xong |
| Provider chết → `sendMessage` lỗi | Một dịch vụ phụ làm hỏng chức năng chính (gửi tin) |
| Gọi xong mới lưu / lưu xong mới gọi | Dễ mất thông báo hoặc gửi trùng khi lỗi giữa chừng |

**Cách của Phase 6:** *tách rời bằng message broker.*

- chat-service chỉ **ghi lại sự kiện** "có tin nhắn mới" vào RabbitMQ rồi đi tiếp (không chờ).
- Một service riêng, **notification-service**, đọc sự kiện từ RabbitMQ và gọi webhook **theo tốc độ của riêng nó**.
- Provider lỗi → notification-service tự retry; chat-service không hề biết.

Phase này còn **sửa 4 lỗi** của bản thiết kế gốc (bảng ở đầu spec). Hãy nhớ 4 lỗi này, vì
gần như mọi quyết định bên dưới đều sinh ra từ chúng:

| # | Lỗi bản gốc | Cách sửa | Task chính |
|---|---|---|---|
| 1 | Đặt cờ idempotency **trước** khi gọi webhook → webhook lỗi, cờ vẫn còn → retry bị bỏ qua → **mất thông báo** | claim → gọi → đánh dấu `done` **sau** khi thành công; lỗi thì **nhả** cờ | 4, 6 |
| 2 | Không đặt `prefetch` → xử lý nhiều message cùng lúc, thứ tự lộn xộn | `prefetch=1` | 6 |
| 3 | Retry bằng `setTimeout` trong RAM → process chết là mất | Retry **bền ở broker** (queue có TTL + dead-letter) | 3, 6 |
| 4 | Không có `correlationId` → không lần vết được một request qua nhiều service | `correlationId` đi suốt gateway → chat → event → webhook | 8, 9, 10 |

---

## 1. Từ điển RabbitMQ & khái niệm

Đọc phần này trước vì mọi thứ phía sau dùng các từ này.

### Các thành phần của RabbitMQ

| Thuật ngữ | Giải thích đời thường | Trong dự án |
|---|---|---|
| **Broker** | Trạm bưu điện trung chuyển thư | Server RabbitMQ |
| **Producer / Publisher** | Người gửi thư | chat-service |
| **Consumer** | Người nhận thư | notification-service |
| **Message** | Một lá thư (bytes + vài thuộc tính) | Event `message.created` dạng JSON |
| **Queue** | Hòm thư, message xếp hàng chờ được lấy | `notifications.work`, … |
| **Exchange** | Bộ phận phân loại thư ở bưu điện: nhận thư rồi quyết định bỏ vào hòm nào | `chat.events` |
| **Binding** | Quy tắc "thư loại X thì bỏ vào hòm Y" | `notifications.work` ← `chat.events` (key `message.created`) |
| **Routing key** | Nhãn dán trên thư để exchange phân loại | `message.created` |
| **Virtual host (vhost)** | Một "chi nhánh" riêng của broker, tách biệt hoàn toàn | `chat_test` |
| **Channel** | Một "đường ống" nhẹ bên trong một kết nối TCP; mọi lệnh đi qua channel | `createChannel()` |

Producer **không bao giờ gửi thẳng vào queue** (trừ trường hợp đặc biệt bên dưới); nó gửi vào
**exchange**, exchange định tuyến theo binding.

### Loại exchange

| Kiểu | Hành vi |
|---|---|
| **topic** | Khớp routing key theo mẫu; **một message có thể vào nhiều queue** (fan-out theo mẫu). Dùng cho `chat.events`. |
| **default exchange** (tên `""`) | Có sẵn, không xóa được. Mỗi queue tự động được bind vào nó với key = **tên queue**. Gửi vào `""` với key `X` = **đưa thẳng vào queue tên `X`**. |

### Giao nhận tin cậy

| Thuật ngữ | Ý nghĩa |
|---|---|
| **ack** | Consumer báo "tôi xử lý xong, broker xóa message đi được" |
| **nack (requeue)** | Consumer báo "tôi không xử lý được, trả lại hàng đợi" |
| **prefetch(N)** | Broker chỉ giao tối đa N message *chưa ack* cho consumer. `prefetch(1)` = xong cái này mới nhận cái kế |
| **durable** | Queue/exchange còn sau khi broker khởi động lại |
| **persistent** | **Message** được ghi xuống đĩa (cần cả queue durable *và* message persistent) |
| **publisher confirm** | Broker xác nhận "tôi đã nhận message bạn publish". Không có confirm thì publish là "bắn rồi quên" |
| **TTL (`x-message-ttl`)** | Message nằm trong queue quá thời gian này thì "hết hạn" |
| **Dead-letter (DLX)** | Khi message *chết* (hết hạn / bị reject / queue đầy), broker tự chuyển nó sang một exchange khác |
| **DLQ** | Dead-Letter Queue — ở dự án này mang nghĩa "hòm đỗ": nơi để message bỏ cuộc, chờ người xem |

### Khái niệm thiết kế

| Thuật ngữ | Ý nghĩa |
|---|---|
| **Idempotency** | Làm cùng một việc N lần cho kết quả như làm 1 lần (gửi thông báo 2 lần ≠ idempotent, nên cần cơ chế chặn) |
| **At-least-once** | Đảm bảo message được xử lý **ít nhất một lần** (có thể trùng, nhưng không mất). Đối lập: at-most-once (có thể mất, không trùng) |
| **Poison message** | Message hỏng, xử lý kiểu gì cũng lỗi; nếu cứ retry vô hạn sẽ kẹt cả queue |
| **Correlation ID** | Một mã dán lên request từ đầu và đi theo nó qua mọi service, để tìm lại toàn bộ log của 1 request |
| **Application context (NestJS)** | Chạy DI container của NestJS mà **không mở HTTP server** — hợp với service chỉ làm consumer |

---

## 2. Bức tranh tổng thể và luồng đi của một message

```
 Client
   │  POST /rooms/:id/messages   (header X-Correlation-Id: tùy chọn)
   ▼
 ┌─────────┐  forward + đảm bảo có X-Correlation-Id      ┌──────────────┐
 │ gateway │ ───────────────────────────────────────────►│ chat-service │
 └─────────┘                                             └──────┬───────┘
                                                                │ 1. lưu message vào Postgres
                                                                │ 2. publish Redis (realtime, có sẵn)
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
                                                  │ hết 3 lượt retry / event hỏng
                                                  ▼
                                          ┌────────────────────┐
                                          │ notifications.dlq  │ (không ai đọc, chờ người xử lý)
                                          └────────────────────┘
```

**Thứ tự trên đường đi** (và vì sao chia Task như vậy):

1. Task 1: dựng RabbitMQ + khung project.
2. Task 2–5: các **viên gạch nhỏ** của consumer (config, schema, broker, idempotency, webhook), mỗi viên test riêng.
3. Task 6: **ráp** các viên gạch thành consumer hoàn chỉnh.
4. Task 7: chứng minh consumer sống sót khi tắt/reconnect.
5. Task 8–9: phía **chat-service** (người gửi event).
6. Task 10: **gateway** sinh/forward correlation id.
7. Task 11: chạy cả hệ thống thật để xác nhận.

Dùng **TDD** (viết test fail trước, rồi code cho pass) ở hầu hết task; Task 1 và Task 11 chủ yếu là hạ tầng/kiểm chứng nên không theo đúng nhịp đó.

---

## Task 1 — Hạ tầng và scaffold

**Mục tiêu:** có RabbitMQ chạy được, có project `notification-service` rỗng nhưng **biên dịch được**,
và chat-service có sẵn thư viện + helper để test với RabbitMQ.

### Vì sao cần task này riêng?

Các task sau đều cần broker thật (plan cấm mock broker). Nếu không dựng trước, từng task sẽ tự xoay xở môi trường và lệch nhau.

### 1.1 `scripts/test-infra.sh` thêm RabbitMQ

```bash
rabbitmqctl add_vhost chat_test
rabbitmqctl add_user chat chat
rabbitmqctl set_permissions -p chat_test chat ".*" ".*" ".*"
```

- **vhost `chat_test`:** một "chi nhánh" riêng. Test chạy ở đây nên không đụng dữ liệu broker dùng cho việc khác.
- **user `chat`:** tài khoản test, **chỉ có quyền trong `chat_test`**.
- **`".*" ".*" ".*"`:** ba regex = quyền *configure / write / read*. `.*` khớp mọi tên → được tạo-xóa queue, publish và consume tự do. Chấp nhận được vì đây là tài khoản test cục bộ; production phải thu hẹp.
- Mọi lệnh có `grep -q`/`command -v` kiểm tra trước → script **idempotent** (chạy hai lần vẫn an toàn). Plan còn yêu cầu chạy hai lần để chứng minh điều này.
- `.env.test` của notification-service trỏ **Redis db 2** (chat-service/gateway dùng db 1): test dọn Redis bằng `flushdb`, nên mỗi service một db để không xóa dữ liệu của nhau.

### 1.2 `docker-compose.yml`

Cho người dùng Docker thay vì cài RabbitMQ native. Image `rabbitmq:3-management` (có UI ở cổng 15672), user/vhost đặt qua biến môi trường, và `healthcheck` để service khác biết khi nào broker sẵn sàng.

### 1.3 Loại `notification-service` khỏi tsconfig gốc

Repo gồm nhiều project độc lập (`gateway`, `auth-service`, `web`, …) nằm chung thư mục. tsconfig gốc là của chat-service; nếu không `exclude`, TypeScript sẽ cố biên dịch cả code của service mới → lỗi lẫn lộn.

### 1.4 Scaffold `notification-service/`

| File | Vai trò / lý do |
|---|---|
| `package.json` | Dependency tối thiểu: NestJS, `amqplib`, `ioredis`, `reflect-metadata` |
| `tsconfig*.json`, `nest-cli.json` | **Copy từ `auth-service`** để cấu hình thống nhất giữa các service |
| `jest.config.js` | `maxWorkers: 1` → các file test chạy **tuần tự**, vì chung một vhost RabbitMQ và một Redis db; chạy song song sẽ dẫm chân nhau |
| `test/jest.env.ts` | Nạp `.env.test`, mặc định `REDIS_URL=.../2` (dùng `??=` = chỉ gán khi chưa có) |
| `test/redis-cleanup.ts` | `cleanRedis()` gọi `flushdb` nhưng **từ chối chạy trên db 0** — chốt an toàn tránh xóa nhầm dữ liệu dev |
| `src/app.module.ts`, `src/main.ts` | **Placeholder** — Task 6 và 7 sẽ thay thế |

`main.ts` dùng `NestFactory.createApplicationContext` (không phải `create`): service này **không có HTTP**, chỉ là consumer. (Phase 9: nay dùng `NestFactory.create` + `listen(HEALTH_PORT)` (mặc định 3050) cho một listener HTTP **chỉ có** `/health/live` và `/health/ready` — vẫn không có API nghiệp vụ; xem [`phase9-explain`](./2026-12-07-phase9-health-readiness-explain.md).) Dòng `import 'reflect-metadata'` ở đầu file cần thiết để NestJS đọc được metadata của decorator (nền tảng của dependency injection) — phải nạp **trước** khi các class có decorator được import.

### 1.5 `test/amqp.ts` cho chat-service

Hai hàm giúp test việc *publish* ở Task 8–9:

- `resetExchange()` — xóa exchange `chat.events` để mỗi spec bắt đầu từ trạng thái sạch. (Xóa exchange kéo theo xóa binding; **queue và message trong queue vẫn còn**.)
- `listenForEvents()` — dựng một **consumer giả**: tạo queue tạm (`exclusive` + `autoDelete`, tên do broker sinh), bind vào `chat.events` với key `message.created`, rồi ghi mọi message nhận được vào mảng `messages`. Test dùng nó để hỏi "chat-service có publish đúng event không?". Queue tự biến mất khi đóng connection → không để rác.

> **Lưu ý khi dùng:** message đến **bất đồng bộ**. Test phải `waitFor(() => listener.messages.length === 1)` rồi mới đọc, không đọc ngay.

### 1.6 Kiểm chứng

```bash
cd notification-service && npm install && npx tsc --noEmit && npx jest --passWithNoTests; cd ..
npx tsc --noEmit && npm test
```

- `tsc --noEmit`: chỉ kiểm tra kiểu, không sinh file.
- `--passWithNoTests`: chưa có test nào vẫn tính là pass.
- Dòng thứ hai xác nhận chat-service **chưa hỏng** (68 test cũ vẫn xanh).
- `&&` = chạy tiếp nếu bước trước thành công; `;` = chạy tiếp bất kể.
- Cuối cùng `rabbitmqctl list_connections` phải rỗng → test không rò rỉ kết nối.

---

## Task 2 — Config và validate event

**Mục tiêu:** hai thứ nền: (1) đọc cấu hình từ biến môi trường một cách an toàn, (2) kiểm tra message
nhận từ RabbitMQ có đúng định dạng không.

### 2.1 `loadConfig` — cấu hình

```ts
export const CONFIG = Symbol('NOTIFICATION_CONFIG');
export function loadConfig(env: NodeJS.ProcessEnv = process.env): NotificationConfig
```

**Vì sao viết thành hàm nhận `env` (mặc định `process.env`)?** Để test truyền object giả vào (`loadConfig({ AMQP_URL: 'x', ... })`) mà không phải sửa biến môi trường toàn cục.

**Vì sao `CONFIG` là `Symbol`?** Trong NestJS, DI cần một "token" để biết tiêm cái gì. `NotificationConfig` chỉ là **interface**, mà interface bị xóa sau khi biên dịch → không dùng làm token được. `Symbol` là token duy nhất, không trùng với gì khác.

| Giá trị | Mặc định | Ý nghĩa |
|---|---|---|
| `AMQP_URL`, `PUSH_WEBHOOK_URL` | **bắt buộc** | thiếu thì `throw` ngay lúc khởi động |
| `REDIS_URL` | `redis://localhost:6379` | |
| `RETRY_TTL_MS` | `5000,30000,300000` | TTL 3 bậc retry; **phải đúng 3 số nguyên dương** |
| `WEBHOOK_TIMEOUT_MS` | `3000` | quá hạn coi là lỗi |
| `PROCESSING_TTL_MS` | `60000` | cờ `processing` tự hết hạn sau 60s (phòng worker chết) |
| `DONE_TTL_SEC` | `604800` | giữ dấu `done` 7 ngày |
| `RECONNECT_DELAY_MS` | `1000` | chờ bao lâu trước khi nối lại broker |

**Fail-fast:** cấu hình sai → dừng ngay lúc khởi động với thông báo rõ ("`AMQP_URL is required`"), tốt hơn là chạy rồi lỗi khó hiểu sau đó. `RETRY_TTL_MS` đặc biệt: nếu chỉ có 2 phần tử, `retry.3` sẽ nhận TTL `undefined` ở Task 3 → bug âm thầm; nên kiểm tra nghiêm ngay tại đây (test thử `'1,2'`, `'1,2,3,4'`, `'a,b,c'`, `'1,0,3'`, `'1,-2,3'`).

Giá trị TTL cấu hình qua env để **test dùng giá trị ngắn** (200/400/600 ms) thay vì chờ 5 phút.

### 2.2 `parseEvent` — validate

Message nhận từ broker là **bytes thô**: không thể tin nội dung. `parseEvent(Buffer)` trả về:

```ts
{ ok: true, event }   |   { ok: false, reason: 'invalid-json' | 'invalid-schema' | 'unsupported-version' }
```

Đây là **discriminated union**: hàm *không throw*, mà trả kết quả; TypeScript buộc bạn kiểm tra `ok` trước khi dùng `event`.

Các tầng kiểm tra theo thứ tự:

1. `JSON.parse` được? Không → `invalid-json`.
2. Là object, không `null`? (nhớ `typeof null === 'object'`) → `invalid-schema`.
3. `type === 'message.created'`? → `invalid-schema`.
4. `version === 1`? Là số khác 1 → `unsupported-version`; không phải số → `invalid-schema`.
5. Từng field đúng kiểu (`eventId`, `correlationId`, `messageId`, `roomId`, `senderId` là string không rỗng; `recipientIds` là mảng string).

**Vì sao tách `unsupported-version`?** Để phân biệt "dữ liệu hỏng" với "producer đã lên v2 mà consumer chưa nâng cấp" — hai tình huống cần cách xử lý khác nhau.

**Vì sao validate quan trọng đến vậy?** Event không hợp lệ thì retry bao nhiêu lần cũng vẫn hỏng (**poison message**). Ở Task 6, consumer đẩy thẳng loại này vào DLQ, **không retry**. Nếu để nó ném exception rồi bị giao lại mãi, với `prefetch=1` nó sẽ chặn cả hàng đợi.

**`recipientIds` rỗng vẫn hợp lệ** (`[].every(...)` là `true`) — consumer sẽ chỉ ack, không gọi webhook.

**Giới hạn của validate viết tay:** `occurredAt` chỉ cần là string; `preview` không bị kiểm giới hạn 100 ký tự; field thừa không bị loại. Chấp nhận được vì consumer không phụ thuộc vào chúng. Dự án lớn hơn thường dùng thư viện schema (zod).

---

## Task 3 — Topology và BrokerService

**Mục tiêu:** (1) khai báo toàn bộ exchange/queue/binding, (2) quản lý kết nối RabbitMQ sao cho
**tự nối lại** khi đứt.

### 3.1 Topology — "bản vẽ" các hòm thư

```ts
await ch.assertExchange('chat.events', 'topic', { durable: true });
await ch.assertQueue('notifications.work', { durable: true });
await ch.bindQueue('notifications.work', 'chat.events', 'message.created');
await ch.assertQueue('notifications.dlq', { durable: true });
for (i = 0..2) await ch.assertQueue(`notifications.retry.${i+1}`, {
  durable: true,
  arguments: {
    'x-message-ttl': retryTtlMs[i],
    'x-dead-letter-exchange': '',                 // default exchange
    'x-dead-letter-routing-key': 'notifications.work',
  },
});
```

**`assert*` nghĩa là gì?** "Chưa có thì tạo; có rồi và cấu hình khớp thì thôi; có rồi nhưng khác cấu hình thì lỗi `PRECONDITION_FAILED`." Nhờ vậy gọi lại bao nhiêu lần cũng vô hại (**idempotent**) — và đó là lý do được gọi lại **mỗi lần reconnect**.

**Vì sao cần 3 retry queue + DLQ?** Đây là cách làm *retry có độ trễ bền vững* trên RabbitMQ (RabbitMQ không có "retry sau 30 giây" sẵn):

```
lỗi → publish vào retry.1 → nằm đó 5s (TTL) → hết hạn → dead-letter → quay về notifications.work
```

Retry queue **không có consumer**; việc đếm giờ do broker làm. So với `setTimeout` trong RAM (lỗi #3), thời gian chờ **sống sót qua việc crash/restart** của notification-service.

**Vì sao 3 queue chứ không phải 1 queue + TTL từng message?** TTL theo message trong *một* queue gây **head-of-line blocking**: RabbitMQ chỉ kiểm tra hết hạn ở **đầu** hàng. Nếu message đầu có TTL 5 phút, message sau có TTL 5 giây vẫn phải chờ sau nó. Mỗi bậc một queue với TTL **cố định theo queue** → thứ tự hết hạn luôn khớp thứ tự vào.

**Vì sao dead-letter qua default exchange (`''`) mà không qua `chat.events`?**

- Nếu qua `chat.events` (key `message.created`): **mọi queue khác** bind `message.created` (ví dụ analytics ở Phase 7) cũng nhận **bản trùng** mỗi lần notification retry. Retry đủ 3 lần → analytics nhận 1 + 3 = 4 bản.
- Qua default exchange với key `notifications.work`: message chui thẳng vào đúng queue đó, **không đi qua `chat.events`** nên không ai khác thấy.

```
Sai:   retry.1 ──hết TTL──► chat.events ──┬──► notifications.work
                                           └──► analytics.queue   (nhận trùng!)
Đúng:  retry.1 ──hết TTL──► "" (default) ──► notifications.work     (chỉ một)
```

Test `dead-letters an expired retry message straight back into the work queue (no fan-out…)` chứng minh điều này bằng cách bind thêm một queue thứ hai và khẳng định nó **không** nhận gì.

**Đánh đổi:** tên `notifications.work` bị gắn cứng trong cấu hình 3 retry queue; và **argument của queue không đổi được sau khi tạo** (đổi TTL phải xóa-tạo lại queue — đó là lý do test dùng `resetBroker()` trước mỗi spec).

**Ai tạo topology?** notification-service (chủ của các queue consumer). Hệ quả: nếu notification-service **chưa từng chạy**, queue `notifications.work` chưa tồn tại, và event publish vào `chat.events` sẽ bị broker vứt (không có binding nào). Chat-service cũng assert exchange để hai bên khởi động thứ tự nào cũng được.

### 3.2 Helper test `test/broker.ts`

- `withChannel(url, fn)` — mở connection + confirm channel, chạy `fn`, **luôn đóng** bằng `finally`. (`return await fn(ch)` chứ không phải `return fn(ch)`: nếu thiếu `await`, `finally` sẽ đóng connection *trước khi* `fn` làm xong.)
- `resetBroker(url)` — xóa 5 queue rồi xóa exchange (dùng **hai channel riêng**, vì một lệnh lỗi sẽ **đóng cả channel**).
- `queueCount(url, name)` — `checkQueue(...).messageCount`: số message *đang chờ* (không tính cái đã giao nhưng chưa ack).

### 3.3 `BrokerService` — kết nối biết tự hồi phục

**Vấn đề:** kết nối TCP tới RabbitMQ có thể đứt bất cứ lúc nào (broker restart, mạng chập chờn, admin đóng kết nối). Thư viện `amqplib` **không tự nối lại**. Nếu không xử lý, consumer chết lặng mà process vẫn "sống".

**Thiết kế:**

```
connect():
  amqp.connect → createConfirmChannel → assertTopology → chạy mọi ReadyHandler → "AMQP ready"
  (lỗi bất kỳ) → dọn dẹp → scheduleReconnect()
conn.on('close') → nếu không phải đang tắt → scheduleReconnect()   (sau reconnectDelayMs)
channel.on('close') → đóng luôn connection → kích hoạt reconnect
```

Những điểm đáng chú ý:

| Điểm | Lý do |
|---|---|
| `onReady(handler)` chạy handler cho **channel hiện tại và mọi channel tương lai** | Consumer cần "mỗi khi có channel mới, `prefetch(1)` + `consume` lại". Đăng ký một lần, tự chạy lại sau mỗi reconnect |
| Handler đăng ký **sau** khi đã kết nối vẫn chạy ngay | Thứ tự khởi tạo module của NestJS không đảm bảo |
| `onModuleInit` **không bao giờ throw** | App phải khởi động được kể cả khi broker chưa lên; nó chỉ lên lịch thử lại |
| Channel đóng ⇒ đóng cả connection | Channel đóng thường do lỗi không cứu được (vd `PRECONDITION_FAILED`) → dựng lại tất cả cho sạch |
| Cờ `closing` + `clearTimeout` khi shutdown | Không nối lại sau khi đã chủ động tắt |
| `if (this.reconnectTimer) return` trong `scheduleReconnect` | Tránh đặt nhiều timer nối lại chồng nhau |
| `restart()` | Chủ động đóng connection để vòng reconnect chạy; consumer dùng khi bị broker hủy |

Các test trong `broker.service.spec.ts` kể lại đúng các tình huống: kết nối + chạy handler; handler đăng ký muộn; broker không tới được vẫn không throw; `restart()`; broker đóng mọi kết nối bằng `rabbitmqctl close_all_connections` (tự **skip** nếu máy không có `rabbitmqctl`); dừng nối lại sau shutdown.

---

## Task 4 — IdempotencyService (Redis)

**Mục tiêu:** đảm bảo mỗi cặp **(eventId, recipientId)** chỉ gửi webhook *thành công* đúng một lần, *kể cả khi
message bị giao lại*.

### 4.1 Vì sao cần idempotency?

RabbitMQ bảo đảm **at-least-once**: message có thể bị giao nhiều lần (retry, worker crash trước khi ack, mạng
chập chờn). Nếu consumer không chống trùng, người dùng nhận 2–3 thông báo giống nhau.

Hơn nữa **retry xử lý lại cả event**, mà một event có nhiều recipient. Ví dụ event có `u1,u2,u3`; `u2` lỗi → cả event retry → `u1`,`u3` **không được gửi lại**. Vì thế khóa idempotency theo từng recipient:

```
notif:{eventId}:{recipientId}
```

### 4.2 Ba trạng thái của một khóa

| Giá trị | Ý nghĩa | TTL |
|---|---|---|
| (không có khóa) | Chưa ai xử lý | — |
| `processing` | Có worker đang gửi | 60s (`PX 60000`) |
| `done` | Gửi thành công | 7 ngày |
| `rejected` | Provider từ chối vĩnh viễn (4xx) | 7 ngày |

### 4.3 Ba thao tác

**`claim`** — giành quyền xử lý:

```ts
SET key 'processing' PX 60000 NX     // NX: chỉ set nếu khóa CHƯA tồn tại — atomic
```

- Set được → `'claimed'` (mình được phép gọi webhook).
- Không được → đọc giá trị: `done`/`rejected` → `'done'` (đã gửi rồi, bỏ qua); `processing` → `'busy'` (worker khác đang làm).

**`complete(status)`** — đánh dấu xong, **chỉ gọi sau khi webhook thành công**.

**`release`** — xóa khóa, gọi khi webhook lỗi để lần retry `claim` lại được.

### 4.4 Sửa lỗi #1 — đảo thứ tự

```
Bản gốc (SAI):   đặt khóa "done" → gọi webhook → webhook lỗi → retry → thấy khóa → BỎ QUA  ⇒ mất thông báo
Bản mới (ĐÚNG):  claim(processing) → gọi webhook → thành công: done │ lỗi: release → retry thật sự gửi lại
```

Test `release frees the key so the next attempt can claim it again (key is not burned)` chính là test chống lại lỗi này.

### 4.5 Vì sao `processing` có TTL 60s?

Worker `claim` xong rồi **crash**. Nếu `processing` sống mãi, không ai gửi được nữa (khóa kẹt). TTL 60s cho khóa **tự hết hạn**, lần giao lại sau đó `claim` được.
Test: đặt `processingTtlMs: 400`, claim → busy → chờ 500ms → claim lại thành công.

### 4.6 Vì sao `complete` và `release` dùng script Lua?

Cả hai là "đọc rồi ghi có điều kiện". Nếu làm bằng hai lệnh Redis rời (`GET` rồi `SET`), giữa hai lệnh có thể có worker khác chen vào. **Lua script chạy nguyên khối (atomic)** trong Redis.

```lua
-- idemComplete: không hạ cấp trạng thái cuối; khóa đã hết hạn giữa chừng vẫn ghi done
local v = redis.call('GET', KEYS[1])
if v == 'done' or v == 'rejected' then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
return 1

-- idemRelease: chỉ xóa khi còn 'processing'
if redis.call('GET', KEYS[1]) == 'processing' then redis.call('DEL', KEYS[1]) return 1 end
return 0
```

- `idemComplete` không ghi đè `done`/`rejected` đã có (test `complete does not downgrade…`), nhưng **vẫn ghi `done` nếu khóa đã mất** do `processing` hết hạn trong lúc webhook đang chạy chậm (test `complete still marks done if the processing claim expired mid-flight`).
- `idemRelease` **không bao giờ xóa dấu `done`** của worker khác (test `release never erases a completed mark`).

`defineCommand` là API của `ioredis` để đăng ký Lua script thành lệnh có tên; làm trong `onModuleInit`.

### 4.7 `RedisModule`

- `@Global()` + provider token `REDIS`: mọi module dùng chung một client.
- `maxRetriesPerRequest: 3`: lệnh Redis thất bại thì thử tối đa 3 lần rồi báo lỗi (không treo vô hạn).
- `onApplicationShutdown`: `quit()` rồi **chờ sự kiện `end`**. Lý do (comment trong code): `quit()` resolve ngay khi nhận `+OK`, *trước khi* socket thật sự đóng; không chờ thì Jest còn handle mở.

### 4.8 Giới hạn đã biết (rất quan trọng)

```
claim ✓ → webhook ✓ → [worker crash] → complete ✗
```

Sau 60s khóa `processing` hết hạn, lần giao lại sẽ gửi **lần hai**. Không thể bịt kín bằng Redis đơn thuần
(đây là bản chất at-least-once). **Giảm nhẹ:** header `Idempotency-Key` (Task 5) để *provider* tự khử trùng.

---

## Task 5 — WebhookClient và webhook sink

**Mục tiêu:** gọi webhook ngoài và **phân loại kết quả** thành 3 loại để consumer biết xử lý tiếp thế nào.

### 5.1 Webhook là gì, vì sao dùng?

**Webhook** = một URL HTTP của hệ thống khác; có sự kiện thì bạn `POST` tới đó. Ở Phase 6, webhook đóng vai
**provider push/email giả lập** (`PUSH_WEBHOOK_URL`). Dùng nó vì:
- Là một **side-effect thật** ra thế giới ngoài → dạy được timeout, retry, idempotency, phân loại lỗi.
- Không cần tích hợp FCM/SendGrid (ngoài phạm vi), nhưng cấu trúc đã sẵn để thay provider thật.

### 5.2 `WebhookClient.deliver`

```ts
fetch(url, {
  method: 'POST',
  headers: {
    'Content-Type': 'application/json',
    'Idempotency-Key': `${eventId}:${recipientId}`,
    'X-Correlation-Id': correlationId,
  },
  body: JSON.stringify({ eventId, type, recipientId, correlationId, messageId, roomId, senderId, preview }),
  signal: AbortSignal.timeout(webhookTimeoutMs),
});
```

| Thành phần | Lý do |
|---|---|
| `AbortSignal.timeout(3000)` | Không chờ provider vô hạn. Với `prefetch=1`, một webhook treo sẽ kẹt **cả queue** |
| `Idempotency-Key` | Tầng bảo vệ thứ hai: nếu vẫn lỡ gửi hai lần (khe hở ở 4.8), provider thấy cùng key và tự bỏ bản trùng |
| `X-Correlation-Id` | Lần vết xuyên service (lỗi #4) |
| Chỉ gửi `preview` (≤100 ký tự), không gửi cả nội dung tin | Giảm dữ liệu nhạy cảm gửi ra ngoài |

### 5.3 Phân loại kết quả — bảng quan trọng nhất của task

| Phản hồi | Kết quả | Vì sao |
|---|---|---|
| 2xx | `ok` | Thành công |
| 429 | `retry` | "Thử lại sau" — tạm thời |
| ≥500 | `retry` | Lỗi phía provider — có thể hết sau |
| timeout / lỗi mạng / ngắt kết nối | `retry` | Tạm thời |
| 4xx khác (400, 404, 422…) | `rejected` | **Lỗi vĩnh viễn**: request sai, thử lại vẫn sai → không retry |

```ts
if (res.ok) return 'ok';
if (res.status === 429 || res.status >= 500) return 'retry';
return 'rejected';
// catch (mọi exception: timeout, mạng...) → 'retry'
```

Hàm **không throw**: mọi lỗi mạng bị bắt và đổi thành `'retry'` (có log `warn` kèm correlationId).

### 5.4 Webhook sink — server giả để test

`test/webhook-sink.ts` là một **HTTP server thật** chạy trên localhost, có thể lập trình để lỗi:

```ts
sink.setResponder((req) => ({ status: req.n <= 2 ? 500 : 200 }));   // 2 lần đầu lỗi, rồi OK
sink.setResponder(() => ({ status: 200, delayMs: 800 }));           // chậm → test timeout
sink.setResponder(() => ({ destroy: true }));                       // ngắt kết nối giữa chừng
```

Nó ghi lại từng request (`requests[]` với `n`, `at`, `headers`, `body`) và đo `maxConcurrent()` (dùng để chứng minh `prefetch=1`). Dùng server thật thay vì mock `fetch` vì ta muốn test cả tầng mạng: timeout thật, socket bị ngắt thật.

---

## Task 6 — NotificationConsumer (trái tim)

**Mục tiêu:** ráp mọi thứ lại: nhận message từ `notifications.work`, gửi cho từng recipient với idempotency đúng,
retry/DLQ đúng cách, và tắt máy êm.

### 6.1 Ráp module (`ConfigModule` + `AppModule`)

```ts
@Global() @Module({ providers: [{ provide: CONFIG, useFactory: () => loadConfig() }], exports: [CONFIG] })
export class ConfigModule {}

@Module({ imports: [ConfigModule, RedisModule],
          providers: [BrokerService, IdempotencyService, WebhookClient, NotificationConsumer] })
export class AppModule {}
```

- `useFactory: () => loadConfig()`: config được tạo **một lần** khi khởi động; lỗi cấu hình làm app **không lên** (fail-fast).
- `@Global()` để `RedisModule`, các service đều `@Inject(CONFIG)` mà khỏi import lặp.
- Test chỉ cần `overrideProvider(CONFIG).useValue(config)` để đổi TTL/URL.

> (Phase 9: bốn provider consumer chuyển sang `ConsumerModule` (export `NotificationConsumer`) để `HealthModule` inject đúng instance; `AppModule` = `ConfigModule, RedisModule, ConsumerModule, HealthModule`.)

### 6.2 `harness.ts` — bộ dựng môi trường test

`createHarness(overrides?)` trong một lần gọi: reset broker → dựng webhook sink → ghép config (TTL retry `[200,400,600]` ms, timeout 1s) → tạo Nest app thật → dọn Redis → chờ broker ready. Trả về các tiện ích: `publish(event)`, `publishRaw(buf)`, `counts()` (số message mọi queue), `dlqMessages()`, `closeApp()`, `close()`. `publish` mở **kết nối ngắn hạn riêng** để chịu được việc broker bị restart giữa test.

### 6.3 Vòng đời một message trong `handle()`

```
msg từ notifications.work
 │
 ├─ parseEvent  ──── không hợp lệ ──► publish vào DLQ (x-reason) ──► ack ──► kết thúc
 │
 ├─ với MỖI recipient:  deliverTo()  →  'done' | 'retry'
 │
 ├─ có recipient 'retry'?  ──► retryOrPark()   (retry.N hoặc DLQ)
 │
 └─ ack(msg)            (luôn ack bản gốc sau khi đã xử lý xong/chuyển đi)

 (exception bất ngờ) ──► log → chờ reconnectDelayMs → nack(requeue)
```

### 6.4 `start()` — đăng ký consumer

```ts
await channel.prefetch(1);
const { consumerTag } = await channel.consume(WORK_QUEUE, (msg) => {
  if (!msg) { this.broker.restart(); return; }   // broker hủy consumer (vd queue bị xóa)
  this.inflight = this.handle(channel, msg).finally(() => (this.inflight = undefined));
});
```

- **`prefetch(1)` (sửa lỗi #2):** broker chỉ giao message kế khi message trước đã ack. Hệ quả: tuần tự, thứ tự lần giao đầu xác định, **không bao giờ có hai webhook song song** (test `prefetch=1` khẳng định `maxConcurrent() === 1` và thứ tự gửi bằng thứ tự publish). *Retry có thể làm đảo thứ tự — chấp nhận vì thông báo không cần chặt chẽ về thứ tự.*
- **`msg === null`:** amqplib gọi callback với `null` khi broker hủy consumer. Khi đó xây lại toàn bộ kết nối qua `restart()`. Test lifecycle xóa queue ngay dưới chân consumer để chứng minh.
- **`onReady(...)` được đăng ký trong `onModuleInit`:** nên sau mỗi reconnect, `start()` được chạy lại trên channel mới.
- `inflight` lưu Promise của message đang xử lý để shutdown biết mà chờ (đủ vì chỉ có tối đa 1 message cùng lúc).

### 6.5 `deliverTo()` — xử lý một recipient

```ts
const claim = await idempotency.claim(eventId, recipientId);
if (claim === 'done') return 'done';          // đã gửi trước đó: bỏ qua
if (claim === 'busy') return 'retry';         // worker khác đang làm: để lát thử lại

outcome = await webhook.deliver(...);
'ok'       → idempotency.complete('done')      ; return 'done'
'rejected' → idempotency.complete('rejected')  ; return 'done'   // 4xx: không retry
'retry'    → idempotency.release()             ; return 'retry'  // "never burn the key on failure"
```

Hai điểm tinh tế:

1. **`rejected` trả về `'done'`**, không phải `'retry'` — retry một request sai vĩnh viễn là vô ích và sẽ làm tốn 3 bậc + DLQ.
2. **`busy` đi vào retry** thay vì bỏ qua: nếu worker kia crash, khóa sẽ tự hết hạn; lần retry sau claim được và gửi. Test: đặt sẵn khóa `processing` 500ms → không gọi webhook ngay → sau khi khóa hết hạn, retry gửi đúng 1 lần.

### 6.6 `retryOrPark()` — retry hay bỏ cuộc

```ts
const attempt = Number(msg.properties.headers?.['x-attempt'] ?? 0);
if (attempt < 3) publishConfirmed(RETRY_QUEUES[attempt], msg, { 'x-attempt': attempt + 1 });
else             publishConfirmed(DLQ, msg, { 'x-reason': 'retries-exhausted' });
```

- Số lần đã thử nằm trong **header `x-attempt`** của chính message (không cần lưu ở đâu khác).
- Kết quả: lần giao đầu + 3 retry = **4 lần gọi webhook**, rồi vào DLQ (test `parks the event in the DLQ…` khẳng định đúng 4 request, `x-reason=retries-exhausted`, và khóa Redis **không bị đốt** — `null`).
- Cả event được retry (không tách riêng từng recipient); **recipient đã `done` bị bỏ qua** nhờ idempotency, nên chỉ người lỗi được gửi lại (test `after a partial failure only the failed recipient is re-sent`: `u1`,`u3` đúng 1 lần, `u2` đúng 3 lần).

### 6.7 `publishConfirmed()` — copy rồi mới ack

```ts
const { 'x-death': _death, ...headers } = msg.properties.headers ?? {};
channel.sendToQueue(queue, msg.content, { persistent: true, contentType: 'application/json',
                                          headers: { ...headers, ...extraHeaders } },
                    (err) => (err ? reject(err) : resolve()));
```

**Vì sao không nack/requeue mà phải publish một bản copy sang retry queue?** Vì nack đưa message về **đầu hàng ngay lập tức** (không có độ trễ) → vòng lặp nóng, bắn webhook liên tục vào provider đang lỗi. Muốn có độ trễ phải để message "ngủ" trong retry queue có TTL.

**Vì sao chờ confirm rồi *mới* ack bản gốc?**

```
publish retry.1 ──(đợi broker confirm)──► ack bản gốc
```

Thứ tự này đảm bảo: nếu crash ở giữa, ta chỉ có **trùng** (bản gốc chưa ack nên được giao lại) chứ **không mất**. Đảo thứ tự (ack trước, publish sau) thì crash ở giữa = **mất event**. Đây là nguyên tắc "thà trùng còn hơn mất" của at-least-once, và idempotency ở 4.x xử lý phần trùng.

`x-death` là header RabbitMQ tự thêm vào message đã bị dead-letter (ghi lịch sử); bỏ đi để bản copy sạch, không mang lịch sử cũ.

### 6.8 Khối `catch` và nack

```ts
catch (err) {
  await sleep(reconnectDelayMs);
  try { channel.nack(msg, false, true); } catch { /* channel đã chết: broker tự giao lại */ }
}
```

Lỗi *bất ngờ* (Redis chết, broker chập chờn) không do dữ liệu → **không phải lỗi của message** → trả lại hàng đợi. Phải **ngủ một nhịp trước khi nack** để tránh vòng lặp nóng khi hạ tầng đang sập. Webhook lỗi thì *không* vào đây (đã được `deliver` đổi thành `'retry'`).

### 6.9 Tắt máy êm: `beforeApplicationShutdown`

```ts
await channel.cancel(consumerTag);   // ngừng nhận message MỚI
await this.inflight;                  // chờ message đang xử lý làm xong
```

Dùng hook `BeforeApplicationShutdown` (chạy *trước* `onApplicationShutdown` của `BrokerService` — nơi đóng channel). Thứ tự này đảm bảo message đang dở được hoàn tất và ack **trước khi** channel bị đóng. Nếu không, message dở dang sẽ bị giao lại → gửi trùng.

---

## Task 7 — Bootstrap, graceful shutdown, reconnect

**Mục tiêu:** *chứng minh* các tính chất vận hành đã được thiết kế ở Task 3 và 6 — và viết `main.ts` thật.

> Task này **không có bước "RED"** vì hành vi đã được thiết kế sẵn; test ở đây là để *chứng minh*. Nếu test fail thì đó là lỗi thật cần sửa ở Task 3/6.

### 7.1 Bốn kịch bản trong `notification.lifecycle.spec.ts`

| Kịch bản | Cách tái hiện | Hành vi mong đợi |
|---|---|---|
| **Graceful shutdown** | Sink chậm 500ms → khi request đang bay thì `closeApp()` | Khóa Redis đã `done` trước khi tắt; **không giao lại** sau khi tắt |
| **Broker đóng mọi kết nối** | `rabbitmqctl close_all_connections` | Tự nối lại; message kế tiếp vẫn được gửi |
| **Queue bị xóa dưới chân consumer** | `ch.deleteQueue('notifications.work')` | Consumer nhận `msg === null` → `restart()` → topology dựng lại → hoạt động tiếp |
| **Khởi động khi broker chết** | `amqpUrl` trỏ cổng 5999 | App lên bình thường (`isReady() === false`), tắt không treo/không throw |

### 7.2 `main.ts`

```ts
const app = await NestFactory.createApplicationContext(AppModule);
app.enableShutdownHooks();   // SIGTERM/SIGINT → chạy chuỗi shutdown ở 6.9
...
bootstrap().catch((err) => { logger.error(...); process.exit(1); });
```

> (Phase 9: `createApplicationContext` → `NestFactory.create` + `app.listen(healthPort)` cho listener chỉ có `/health`; thêm `@nestjs/platform-express`. Chuỗi shutdown giữ nguyên.)

- `enableShutdownHooks()`: không có dòng này Nest **không** lắng nghe SIGTERM → vòng đời shutdown không bao giờ chạy.
- `.catch(... process.exit(1))`: lỗi cấu hình (thiếu `AMQP_URL`) thoát với mã khác 0 để Docker/systemd biết là lỗi.
- Bước 4 của plan chạy `node dist/main.js` thật, gửi SIGTERM, xác nhận mã thoát (143 là mã Nest re-raise SIGTERM) và không có stack trace.

---

## Task 8 — chat-service EventPublisher

**Mục tiêu:** phía **người gửi event** trong chat-service. Nguyên tắc vàng:
> **Sự cố của broker không bao giờ được làm hỏng hay làm chậm việc gửi tin nhắn của người dùng.**

Đó là lý do publish là **best-effort**: có thể không gửi được event, nhưng *tin nhắn vẫn được lưu và trả về*.

### 8.1 `buildMessageCreatedEvent`

Tạo event v1 chuẩn: `eventId` = UUID mới mỗi lần, `occurredAt` = bây giờ.

```ts
preview: Array.from(message.content).slice(0, 100).join('')
```

**Vì sao `Array.from` mà không `.slice(0, 100)` trực tiếp?** `string.slice` cắt theo *đơn vị UTF-16*. Emoji như `😀` chiếm **2 đơn vị** (surrogate pair); cắt giữa chừng cho ra ký tự hỏng `�`. `Array.from(str)` tách theo **code point**, nên không bao giờ xẻ đôi emoji (test dùng `'😀'.repeat(150)` rồi kiểm đúng 100 emoji).

### 8.2 `sanitizeCorrelationId`

```ts
const VALID = /^[A-Za-z0-9._-]{1,128}$/;
```

Correlation id có thể đến từ **header do client tự gửi** — không tin được. Giới hạn ký tự `[A-Za-z0-9._-]` và độ dài ≤128 nhằm:
- chặn **chèn xuống dòng / ký tự lạ** vào log (log injection) và vào header;
- chặn chuỗi dài vô lý.

Không hợp lệ → trả `undefined` (nơi gọi sẽ tự sinh UUID). Test từ chối: `''`, `'has space'`, `'semi;colon'`, `'new\nline'`, 129 ký tự, số, mảng, `null`.

### 8.3 `EventPublisher` — các quyết định

| Quyết định | Vì sao |
|---|---|
| **Confirm channel** + chờ confirm tối đa `confirmTimeoutMs` (2s) | Biết chắc broker đã nhận; nhưng **không chờ vô hạn** |
| `persistent: true`, `contentType`, `messageId = eventId`, header `x-correlation-id` | Sống sót qua restart broker; metadata giúp debug/dedupe |
| `publishMessageCreated` **không bao giờ reject** | Mọi lỗi bị bắt, ghi log, tăng bộ đếm; người gọi không cần try/catch |
| `stats = { published, failed, skipped }` | Bộ đếm để quan sát (metrics đầy đủ để Phase 9; Phase 9 không làm metrics — vẫn mở). `skipped` = broker không sẵn sàng; `failed` = đã thử nhưng lỗi/timeout |
| Không có `AMQP_URL` → **no-op im lặng** (có cảnh báo lúc khởi động) | Chạy dev cục bộ không cần RabbitMQ |
| `onModuleInit` chờ đúng một lần thử kết nối, **không throw** | App lên được dù broker chưa sẵn sàng; reconnect tự lo |
| `onApplicationShutdown`: chờ mọi publish đang bay (`Promise.allSettled([...inflight])`) rồi mới đóng | Không làm rơi event vừa gửi lúc tắt |
| Chỉ `assertExchange` (không tạo queue) | Queue là việc của consumer; publisher chỉ cần exchange tồn tại |

Logic reconnect giống `BrokerService` (cùng một khuôn: `closing`, `reconnectTimer`, channel đóng ⇒ đóng connection).

### 8.4 `MessagingModule`

`@Global()` nên `RoomsService` inject `EventPublisher` mà không cần import. Options đọc từ env `AMQP_URL` với mặc định `confirmTimeoutMs=2000`, `reconnectDelayMs=1000`.

---

## Task 9 — sendMessage publish event

**Mục tiêu:** nối `RoomsService.sendMessage` với `EventPublisher`, và đưa `X-Correlation-Id` từ HTTP vào event.

### 9.1 Luồng mới của `sendMessage`

```ts
await this.assertMember(userId, roomId);                         // kiểm quyền
const message = await prisma.message.create(...);                // 1. lưu DB
await redis.publish('chat:message:new', ...);                    // 2. realtime (có từ trước)
await this.announceMessageCreated(message, correlationId);       // 3. chuẩn bị + bắn event
return message;
```

### 9.2 `announceMessageCreated` — chi tiết

```ts
try {
  const memberIds = await this.listMemberIds(message.roomId);
  const recipientIds = memberIds.filter((id) => id !== message.senderId);   // trừ người gửi
  if (recipientIds.length === 0) return;                                     // phòng một mình → không publish
  const event = buildMessageCreatedEvent({ message, recipientIds, correlationId: correlationId ?? randomUUID() });
  void this.events.publishMessageCreated(event);                             // KHÔNG await
} catch (err) { this.logger.warn(...); }                                     // không bao giờ làm hỏng việc gửi
```

| Điểm | Lý do |
|---|---|
| Recipient = thành viên **trừ người gửi** | Không thông báo cho chính mình |
| `void ...publishMessageCreated(...)` (không `await`) | `sendMessage` **không chờ** broker; việc publish chạy nền. Broker chậm/chết không làm chậm người dùng |
| `try/catch` bao cả việc đọc thành viên | Ngay cả lỗi DB khi đọc thành viên cũng không được làm hỏng một tin nhắn đã lưu thành công |
| `correlationId ?? randomUUID()` | Gọi nội bộ không có header vẫn có id để lần vết |

Test đáng chú ý: *"still saves and returns the message when the broker is unavailable"* — làm "broker chết" bằng cách **gỡ channel của publisher** (đúng trạng thái thật khi broker down) thay vì mock publisher, rồi kiểm tra tin vẫn được lưu và `stats.skipped` tăng 1.

### 9.3 Controller

```ts
sendMessage(@Req() req, @Param('roomId') roomId, @Body() dto,
            @Headers('x-correlation-id') correlationId?: string) {
  return this.roomsService.sendMessage(req.user.id, roomId, dto, sanitizeCorrelationId(correlationId));
}
```

Controller đọc header, **làm sạch** (8.2), rồi truyền xuống service. Header không hợp lệ → `undefined` → service tự sinh UUID.

### 9.4 Sửa các spec cũ

`RoomsService` nay cần `EventPublisher` → mọi spec dựng `RoomsService` thủ công phải `imports: [MessagingModule]`, gọi `moduleRef.init()` nếu cần publisher kết nối, và `moduleRef.close()` ở `afterAll`. Plan dặn **"Do not change assertions"**: chỉ sửa phần dựng, không sửa chuẩn kiểm tra.

### 9.5 Giới hạn đã biết: mất event khi crash

```
lưu DB ✓ → [crash] → chưa kịp publish ✗      ⇒ tin nhắn có, thông báo không có
```

Vì DB commit và publish là **hai hệ thống khác nhau, không cùng transaction**. Giải pháp chuẩn là **transactional outbox** (ghi event vào bảng cùng transaction với message, rồi một tiến trình khác chuyển sang broker) — **cố tình ngoài phạm vi Phase 6**, ghi nhận là known limitation.

---

## Task 10 — Gateway và X-Correlation-Id

**Mục tiêu:** hoàn thiện **đầu chuỗi** của correlation id (lỗi #4): gateway là cửa vào, nên nó đảm bảo mọi request đều có id rồi chuyển tiếp xuống.

### 10.1 `resolveCorrelationId`

```ts
typeof value === 'string' && VALID.test(value) ? value : randomUUID()
```

Cùng regex với chat-service nhưng khác ở chỗ: ở đây **luôn trả về một id** (hợp lệ thì giữ, không thì sinh mới); còn bản ở chat-service trả `undefined` để nơi gọi tự quyết. Hai bản độc lập là chủ ý: chat-service **không tin gateway**, và cũng có thể được gọi trực tiếp (đường nội bộ `x-internal-secret`).

### 10.2 `ProxyController.forward`

```ts
const correlationId = resolveCorrelationId(req.headers['x-correlation-id']);
const headers = { 'x-correlation-id': correlationId, ...(authorization nếu có) };
...
res.setHeader('X-Correlation-Id', correlationId);     // trả lại cho client
```

- Chuyển xuống **cả auth-service lẫn chat-service**.
- **Echo lại trong response**: client (hoặc người debug) biết id để tìm log.
- Sinh id ngay tại cổng → mọi service phía sau có id nhất quán dù client không gửi.

### 10.3 `InternalChatClient` và `EventsGateway` (WebSocket)

Tin nhắn gửi qua **WebSocket** không có HTTP header để client mang theo, nên:

```ts
// events.gateway.ts — mỗi lần message:send
this.internalChatClient.sendMessage(roomId, userId, content, randomUUID());
```

Gateway sinh **một id mới cho mỗi lần gửi** và `InternalChatClient` đặt nó vào header `x-correlation-id` khi gọi chat-service (chỉ gửi header khi có id). Test khẳng định: hai lần gửi → hai id **khác nhau**, đều là UUID hợp lệ.

### 10.4 Đường đi của correlation id

```
client (có thể kèm X-Correlation-Id)
  → gateway: resolve (giữ/hoặc sinh) → header xuống chat-service, echo về client
  → chat-service controller: sanitize → RoomsService → event.correlationId
  → RabbitMQ message (payload + header x-correlation-id)
  → notification-service: có trong MỌI dòng log [corr]
  → webhook: header X-Correlation-Id
```

Phạm vi Phase 6 chỉ nối đoạn *gateway → chat-service → event → notification → webhook*; đưa nó qua **mọi** proxy/service là Phase 9. (Phase 9: gateway vốn đã forward header ở mọi route proxy; `scripts/smoke-phase9.sh` khoá cùng một id tới log của cả ba consumer và header webhook.)

---

## Task 11 — Smoke test

**Mục tiêu:** unit/integration test từng phần xanh **chưa đủ**; cần chạy **cả hệ thống thật** (auth, chat, gateway, notification-service, một sink) để chắc các phần ghép với nhau chạy đúng.

### 11.1 Thành phần

- `scripts/smoke-sink.js`: webhook sink siêu nhỏ, ghi mỗi request thành một dòng JSON vào file; endpoint `/__fail?n=2` bảo "2 request tiếp theo trả 500".
- `scripts/smoke-phase6.sh`: khởi động 5 tiến trình (sink, auth 3010, chat 3000, gateway 3020, notification), đăng ký 2 user, tạo phòng, rồi chạy 4 kịch bản. `trap cleanup EXIT` luôn dọn tiến trình.

### 11.2 Bốn kịch bản

| # | Làm gì | Kiểm tra |
|---|---|---|
| 1 | Gửi tin qua **REST** với `X-Correlation-Id: smoke-corr-1` | Đúng 1 webhook, recipient là B, correlation id **giữ nguyên** từ gateway tới webhook |
| 2 | Gửi tin qua **WebSocket** | Có webhook thứ hai; correlation id là **UUID do gateway sinh** |
| 3 | Bảo sink lỗi 2 lần rồi gửi tin | Sink ghi nhận 2 lỗi + 1 thành công (qua bậc retry 500ms, 1s); lần cuối trả 200; **không gửi thêm** sau đó |
| 4 | `rabbitmqctl close_all_connections` rồi gửi tin | Vẫn giao được → chứng minh reconnect ở thực tế |

Smoke dùng `RETRY_TTL_MS=500,1000,2000` để chạy nhanh (~2 giây cho phần retry).

### 11.3 Bước cuối: cập nhật spec và ledger

Tick các tiêu chí hoàn thành mà test/smoke đã chứng minh; tiêu chí chưa chứng minh thì **để trống kèm giải thích** (không tick bừa). Ledger đánh dấu task `done` và ghi các **Ruling** (quyết định phát sinh trong lúc làm, ví dụ nới ngưỡng thời gian của test nếu có flake thật).

---

## Điều chỉnh sau khi triển khai

Plan ở trên là bản **trước khi code**. Sau khi làm xong có một commit sửa (`4fba247`,
"fix: validate correlationId in consumer, cap unexpected-failure requeues, no redirects, inflight set,
publish timer cleanup"), nên **code thật khác plan ở 5 điểm**. Khi đọc code trong repo, hãy đối chiếu với bảng này:

| # | Trong plan | Code thật sau khi sửa | Vì sao sửa |
|---|---|---|---|
| 1 | `parseEvent` chỉ kiểm `correlationId` là chuỗi không rỗng | Kiểm bằng regex `[A-Za-z0-9._-]{1,128}` (`isCorrelationId`) | Producer đã lọc, nhưng consumer **không được tin producer**: một event độc hại publish thẳng vào broker có thể mang `correlationId` chứa xuống dòng, và giá trị này đi vào **log** và **header HTTP** gửi ra webhook (log/header injection). Event vi phạm bị đẩy vào DLQ (`invalid-schema`) |
| 2 | Lỗi bất ngờ ⇒ `nack(requeue)` **vô hạn** sau mỗi `reconnectDelayMs` | Đếm số lần lỗi bất ngờ theo từng message (khóa = SHA-1 của nội dung, `Map` trong RAM). Đủ **`MAX_UNEXPECTED_FAILURES = 5`** lần thì **đẩy vào DLQ** (`x-reason=processing-error`, publish có confirm rồi mới ack). Nếu publish vào DLQ cũng lỗi thì vẫn requeue | Một lỗi **kéo dài** (ví dụ message luôn làm Redis ném lỗi) sẽ quay vòng ~1 lần/giây mãi mãi và chiếm chỗ của `prefetch=1`. Giới hạn số lần giúp lỗi dai dẳng cuối cùng cũng "đỗ" ở DLQ để người xem |
| 3 | `WebhookClient` dùng `fetch` mặc định | Thêm `redirect: 'manual'`; mã 3xx coi là `rejected` | Mặc định `fetch` **tự theo redirect**. Provider (hoặc kẻ chiếm URL) có thể trả `302` sang một host khác, kéo request — kèm `Idempotency-Key` và nội dung thông báo — đi chỗ không định trước (SSRF/rò rỉ). Với `manual`, 3xx không phải 2xx/429/5xx nên rơi vào nhánh `rejected` |
| 4 | `inflight` là **một biến** `Promise` | `inflight` là một **`Set<Promise>`**; shutdown chờ `Promise.allSettled([...inflight])` | Sau một lần reconnect, handler **cũ** có thể còn đang chạy cạnh handler **mới**; một ô duy nhất sẽ bị ghi đè và shutdown không chờ hết. (Mục 6.4 ở trên viết "đủ vì tối đa 1 message" — đúng về lý thuyết `prefetch=1`, nhưng không đúng quanh thời điểm reconnect) |
| 5 | `EventPublisher.doPublish`: `channel.publish(...)` đặt trực tiếp trong `new Promise` | Bọc `try/catch`; nếu `publish` **ném đồng bộ** thì `clearTimeout(timer)` rồi `reject` | `channel.publish` có thể ném ngay (channel vừa đóng). Khi đó timer 2 giây của `confirmTimeoutMs` **không bị dọn** và còn treo trong event loop (Jest không thoát, hoặc rò rỉ). Bọc lại để luôn xóa timer |

Ý nghĩa tổng quát: các lỗi này đều là **"cửa sổ hẹp" mà test happy-path không chạm tới** (đầu vào độc hại, lỗi kéo dài,
redirect, reconnect giữa chừng, publish ném đồng bộ). Chúng chỉ lộ ra khi review lại sau khi code xong, và đó là
lý do plan có một vòng review cuối. Analytics-service ở Phase 7 đã áp dụng sẵn các điều chỉnh #1 và #4 ngay từ đầu
(`isCorrelationId` trong schema, `inflight` là `Set`).

---

## Bảng quyết định thiết kế

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| Side-effect = gọi webhook; **không có DB riêng** cho notification-service; idempotency bằng Redis | Giữ phạm vi nhỏ; webhook dạy được lỗi/timeout/retry; Redis có `SET NX PX` atomic + TTL tự dọn | Lưu in-app notification vào DB (idempotency nhờ unique nhưng mất bài học); làm cả hai (quá lớn) |
| Publish **best-effort** + confirm, không await | Lỗi broker không được làm hỏng/chậm việc gửi tin | Transactional outbox (đúng nhưng là sub-project riêng) |
| Retry = **3 queue TTL cố định** (5s/30s/5m) + DLQ | Bền qua restart; tránh head-of-line blocking | 1 queue delay cố định; TTL theo message |
| Dead-letter qua **default exchange** | Không phát bản trùng cho consumer khác cùng bind `message.created` | Dead-letter qua `chat.events` |
| `prefetch=1` | Tuần tự, thứ tự lần giao đầu xác định, không webhook song song | prefetch lớn |
| Claim → gọi → `done` **sau**; lỗi thì release | Sửa lỗi #1 (không đốt khóa khi lỗi) | Đặt khóa trước khi gọi |
| 4xx (≠429) → `rejected`, **không retry** | Request sai vĩnh viễn; retry vô ích | Retry mọi lỗi |
| Retry = publish copy rồi **mới ack** | Crash giữa chừng chỉ gây trùng, không mất | Ack trước rồi publish |
| Lua script cho `complete`/`release` | Đọc-ghi có điều kiện phải atomic | `GET` rồi `SET` rời |
| `correlationId` chỉ nhận `[A-Za-z0-9._-]{1,128}` | Chặn log/header injection, chặn chuỗi dài | Tin mọi giá trị client gửi |
| Test bằng I/O thật (RabbitMQ, Redis, HTTP) | Bug thật nằm ở biên giữa các hệ thống | Mock broker/Redis |

---

## Chuyện gì xảy ra khi… (kịch bản lỗi)

| Tình huống | Hệ thống phản ứng |
|---|---|
| Webhook trả 500 / timeout / ngắt kết nối | `deliver` → `'retry'` → `release` khóa → event vào `retry.1` (5s) → quay về `work` → thử lại. Tối đa 3 lần rồi vào **DLQ** (khóa vẫn được nhả) |
| Webhook trả 400/404/422 | `rejected`: ghi `rejected` (7 ngày), **không retry**, ack luôn |
| Webhook trả 429 | Như 500: retry theo bậc |
| Event có 3 recipient, 1 người lỗi | Cả event retry, 2 người đã `done` bị bỏ qua nhờ khóa, chỉ người lỗi gửi lại |
| Cùng event bị giao hai lần | Lần hai `claim` thấy `done` → bỏ qua → **không gọi webhook** |
| Worker khác đang xử lý (`busy`) | Coi như cần retry; khi khóa `processing` hết hạn, lần sau claim được |
| Worker crash khi đang gửi | Khóa `processing` tự hết hạn sau 60s; message chưa ack nên được giao lại |
| Worker crash **sau** webhook ok, **trước** `complete` | Sau khi `processing` hết hạn, gửi **lần hai** (giới hạn at-least-once). Header `Idempotency-Key` để provider khử trùng |
| Event JSON hỏng / sai schema / version lạ | Vào **DLQ** ngay với `x-reason`, **không retry**, không gọi webhook |
| Event không có recipient | Ack luôn, không gọi webhook |
| Redis/broker chập chờn giữa chừng (lỗi bất ngờ) | Log lỗi → chờ `reconnectDelayMs` → `nack(requeue)` |
| RabbitMQ khởi động lại / đóng mọi kết nối | `BrokerService` nối lại, assert lại topology, chạy lại `start()` |
| Queue `notifications.work` bị xóa | Consumer nhận `null` → `restart()` → dựng lại |
| Broker down lúc khởi động | App vẫn lên, `isReady()=false`, thử nối lại định kỳ |
| SIGTERM khi đang xử lý | Ngừng nhận mới, **xử lý xong + ack** message đang dở, rồi đóng channel và Redis |
| chat-service: broker down lúc gửi tin | Tin **vẫn lưu và trả về**; event bị bỏ (`stats.skipped++`) |
| chat-service crash giữa "lưu DB" và "publish" | **Mất event** (known limitation; cần outbox) |

---

## Giới hạn đã biết

1. **Mất event khi chat-service crash giữa DB commit và publish** — cần transactional outbox (ngoài phạm vi).
2. **Có thể gửi trùng** nếu worker crash sau webhook thành công nhưng trước `complete` — giảm nhẹ bằng `Idempotency-Key`.
3. **Đảo thứ tự** thông báo khi có retry — chấp nhận.
4. **Đổi TTL retry phải xóa/tạo lại queue** (argument queue không đổi được) — ghi trong runbook; test dùng vhost sạch.
5. **Chưa lọc người nhận theo presence** (đang online vẫn bị thông báo), chưa có web push/unread count → Phase 10.
6. **Chưa có metrics/alert cho DLQ** → Phase 9. Hiện message nằm trong DLQ chỉ có người nhìn mới thấy. (Phase 9: không làm; vẫn mở. Phase 9 thêm `/health/ready` cho notification-service — xem [`phase9-explain`](./2026-12-07-phase9-health-readiness-explain.md).)
7. **Provider là giả lập**, chưa có FCM/email thật.
8. **Correlation id mới nối một đoạn** (gateway → chat → event → notification → webhook); nối xuyên mọi service → Phase 9. (Phase 9: đã khoá bằng smoke đầu-cuối gateway → chat → event → notification/analytics/search → webhook.)
9. `validate` event viết tay chưa kiểm `occurredAt`/giới hạn `preview`.
10. `RabbitMQ` tài khoản test `chat/chat` với quyền `.*` **chỉ dành cho môi trường test** — không dùng production.

---

## Vì sao test bằng I/O thật

Plan cấm mock RabbitMQ, Redis, Prisma, hay consumer logic. Vì sao?

- Các bug khó nhất của Phase này nằm ở **biên giữa các hệ thống**: TTL có thực sự hết hạn và dead-letter đúng queue không; `x-dead-letter-exchange: ''` có thật sự không phát bản trùng không; Redis `SET NX PX` có atomic như mong đợi không; channel đóng thì reconnect có chạy không. Mock sẽ chỉ kiểm tra *giả định của mình về* các hành vi đó, không kiểm tra chính chúng.
- Ngoại lệ có chủ đích: **webhook sink** là HTTP server thật chạy local nhưng *lập trình được lỗi* (đây là hạ tầng test ở tầng mạng, tương tự JWKS server ở Phase 4).
- Hệ quả vận hành của cách này:
  - Test chạy **tuần tự** (`maxWorkers: 1`) vì chung vhost/Redis.
  - Mỗi spec **reset broker** và **flush Redis db 2** trước khi chạy.
  - Test cần `rabbitmqctl` tự `skip` nếu máy không có.
  - Sau mỗi lần chạy, `rabbitmqctl list_connections` phải rỗng (không rò rỉ).
  - Test phụ thuộc thời gian (TTL 200/400/600ms) dùng ngưỡng nới nhẹ và được chạy nhiều lần để phát hiện flaky; chỉ nới khi flake **thật** và phải ghi Ruling.

---

## Tự kiểm tra

Nếu trả lời được các câu sau mà không nhìn tài liệu, bạn đã hiểu Phase 6:

1. Vì sao chat-service **không** `await` việc publish event trong `sendMessage`? Điều gì sẽ hỏng nếu `await`?
2. Vì sao retry queue dead-letter qua `''` mà không qua `chat.events`? Cho một ví dụ cụ thể về bản trùng.
3. Vì sao dùng **3 retry queue** thay vì 1 queue với TTL theo message?
4. Khóa idempotency có 3 trạng thái nào? Mỗi thao tác `claim`/`complete`/`release` làm gì? Vì sao `complete` chỉ gọi **sau** webhook?
5. Vì sao `processing` có TTL 60s? Nếu không có thì chuyện gì xảy ra khi worker crash?
6. Vì sao `complete` và `release` viết bằng Lua?
7. Khi nào một recipient bị `rejected` thay vì `retry`? Vì sao không retry?
8. Vì sao retry là **publish copy rồi mới ack** chứ không `nack`? Nếu đảo thứ tự ack/publish thì mất gì?
9. `prefetch(1)` giải quyết vấn đề gì và đổi lại mất gì?
10. Vì sao `BrokerService` phải gọi lại `assertTopology` và chạy lại các handler **mỗi lần** reconnect?
11. Vì sao tắt máy phải dùng `beforeApplicationShutdown` để chờ message đang dở?
12. Correlation id đi qua những điểm nào từ client đến webhook? Vì sao phải lọc ký tự?
13. Hai giới hạn nào của Phase 6 có thể gây **mất** hoặc **trùng** thông báo? Mỗi cái được giảm nhẹ ra sao (hoặc để dành cho phase nào)?
