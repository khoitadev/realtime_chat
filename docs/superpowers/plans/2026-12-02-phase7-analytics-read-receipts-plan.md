# Phase 7 — analytics-service + read receipt "đã đọc tới tin X"
<!-- replay: base=4fba247 end=47df049 -->

> **Phase này làm gì.** Thêm tính năng **"đã đọc tới tin nhắn X"** (read receipt): mỗi thành viên trong mỗi phòng có **một con trỏ đọc** cho biết họ đã đọc đến đâu.
> chat-service nhận `POST /rooms/:roomId/read` và phát event `message.read`; một service **mới**, `analytics-service`, là consumer thứ hai trên exchange `chat.events`,
> lưu con trỏ vào Postgres **riêng** (`analytics_db`) và trả thống kê (số tin, số tin chưa đọc) qua một API nội bộ.
> Điểm đáng học: đây là side-effect **không giao hoán** — nếu làm ngây thơ ("ai tới sau ghi đè") thì con trỏ bị kéo lùi. Phase này làm cho nó **chỉ tiến, không bao giờ lùi** bằng **một câu SQL atomic**, nhờ vậy consumer chạy **song song** (`prefetch=10`) mà vẫn đúng.
>
> - **Spec:** [`2026-12-02-phase7-analytics-read-receipts-design.md`](../specs/2026-12-02-phase7-analytics-read-receipts-design.md)
> - **Điều kiện đọc trước:** Phase 6 ([`plan`](./2026-11-08-phase6-rabbitmq-notification-plan.md)) — exchange `chat.events`, publisher best-effort, notification-service (retry/DLQ qua default exchange, ack sau confirm). Ở đây chỉ giải thích kỹ **phần mới**; phần giống Phase 6 sẽ chỉ ra điểm khác.
> - **Trạng thái xác minh:** plan được kiểm chứng bằng công cụ replay (`scripts/plan-replay`): áp dụng từng bước lên commit nền `4fba247` (kết thúc Phase 6), chạy lệnh thật trên Postgres / Redis / RabbitMQ thật, rồi so cây file với commit cuối phase `47df049`. Lần replay xanh gần nhất: **2026-12-22**.
> - **Cách đọc:** làm lần lượt từ Task 1 đến hết. Mỗi task kết thúc bằng một commit và ở trạng thái xanh. Các hộp "⚠ Lỗi hay gặp" ghi lại những chỗ dễ vấp kèm lý do và các phương án — đừng bỏ qua.

---

## 0. Bài toán

**Tính năng.** Người dùng mở phòng, kéo xuống cuối và client báo "tôi đã đọc tới tin X". Hệ thống nhớ vị trí đó cho từng (phòng, người) để về sau tính được **số tin chưa đọc**.

**Vì sao phase này đáng làm — bài học thật sự.** Ở Phase 6, việc "gửi thông báo" là *giao hoán* theo thứ tự: gửi cho u1 trước hay u2 trước đều được. **Con trỏ đọc thì không giao hoán**:

```
Người dùng đọc tới tin #50 (lúc 10:00:00.100), rồi đọc tới tin #80 (lúc 10:00:00.200).
Hai event bị đảo thứ tự khi tới consumer:   [đọc #80] rồi [đọc #50]

Nếu "ai tới sau ghi đè":   con trỏ cuối cùng = #50     ← SAI, người này đã đọc tới #80
```

Đây là lỗi **last-write-wins** (ghi sau thắng) — rất phổ biến trong hệ thống bất đồng bộ, và nó **không tự lộ** khi test tuần tự: chỉ xuất hiện khi event đến sai thứ tự hoặc được xử lý đồng thời.

| # | Vấn đề | Hậu quả nếu làm sai | Cách giải ở Phase 7 | Task |
|---|---|---|---|---|
| 1 | Event đọc đến **sai thứ tự** hoặc xử lý **đồng thời**, last-write-wins | Con trỏ **lùi**: tin đã đọc hiện lại là chưa đọc | Ghi **có điều kiện, atomic ngay ở DB**: `INSERT … ON CONFLICT DO UPDATE … WHERE (vị trí cũ) < (vị trí mới)` — một câu SQL | 7 |
| 2 | So sánh bằng `readAt` (giờ đọc) | Đồng hồ nhiều instance lệch nhau; đọc tin **cũ** sau tin mới vẫn có `readAt` **mới hơn** ⇒ vẫn lùi | So theo **vị trí của tin** `(messageCreatedAt, messageId)` | 1, 7 |
| 3 | Chống trùng bằng bảng/khoá riêng (`processed_events`) | Bảng dedupe có thể **lệch** với side-effect (ghi dedupe xong mà side-effect chưa ghi, hoặc ngược lại) | Side-effect **tự idempotent** (khoá chính + upsert có điều kiện), không cần dedupe | 7 |
| 4 | Hạn chế consumer ở `prefetch=1` cho "an toàn" | Che giấu lỗi race thay vì giải quyết nó; thông lượng thấp | Làm cho handler an toàn rồi cho **`prefetch=10` song song** | 7, 9 |
| 5 | Thêm consumer thứ hai trên `chat.events` | Retry của consumer này có thể **nhân bản message cho consumer kia** | Retry queue dead-letter qua **default exchange** (không đi lại `chat.events`) | 8 |

**Phạm vi — không làm ở phase này:** UI web đánh dấu đã đọc / hiển thị unread; route gateway riêng cho analytics (`/rooms/:id/read` đã đi qua proxy `rooms/*` sẵn có); `message.created` cho phòng chỉ có 1 người (Phase 6 không publish khi không có người nhận); health/readiness và metrics DLQ; outbox (chat-service crash giữa lưu DB và publish vẫn mất event — giống Phase 6).

---

## 1. Khái niệm cần nắm

| Thuật ngữ | Giải thích |
|---|---|
| **Giao hoán (commutative)** | Thứ tự xử lý không ảnh hưởng kết quả cuối. Đếm tin nhắn: giao hoán. Ghi con trỏ: **không** (nếu làm ngây thơ). |
| **Monotonic (đơn điệu)** | Giá trị chỉ tiến, không lùi. "Con trỏ đọc monotonic" = không bao giờ nhảy về tin cũ hơn. |
| **Last-write-wins** | Ai ghi sau thì thắng — nguồn gốc lỗi ở mục 0. |
| **Đọc–so sánh–ghi trong app** | `SELECT` giá trị cũ, so sánh trong code, rồi `UPDATE`. **Có race**: giữa hai bước, người khác có thể ghi chen vào. |
| **Upsert** | `INSERT` nếu chưa có, `UPDATE` nếu đã có (`ON CONFLICT … DO UPDATE`). |
| **Conditional upsert** | Upsert chỉ cập nhật **khi thoả điều kiện** (`… DO UPDATE … WHERE …`). Prisma `upsert()` **không** biểu diễn được điều kiện này ⇒ dùng `$executeRaw`. |
| **Row-value comparison** | So sánh bộ giá trị theo thứ tự từ điển: `(a, b) < (c, d)` ⇔ `a < c` hoặc (`a = c` và `b < d`). |
| **Idempotent + order-independent** | Chạy bao nhiêu lần, theo thứ tự nào, kết quả cuối vẫn vậy ⇒ consumer chạy song song / nhận trùng đều an toàn. |
| **Mutation check** | Cố ý phá code (bỏ một điều kiện) để xem test có thật sự **đỏ** không — chứng minh test *bảo vệ* hành vi đó, không phải "xanh cho có". |
| **Additive change** | Thêm field mới vào event mà không đổi `version`: consumer cũ bỏ qua field lạ nên không hỏng. Đổi cấu trúc *không* tương thích mới phải lên `version: 2`. |
| **`prefetch`** | Số message chưa `ack` mà broker cho phép giao cho một consumer cùng lúc. `1` = tuần tự; `10` = tối đa 10 handler chạy song song. |
| **Default exchange** | Exchange có tên rỗng `''` của RabbitMQ: `publish('', 'tên-queue', …)` đưa thẳng message vào queue đó (routing key = tên queue). |

---

## 2. Bức tranh tổng thể

```
 Client ──POST /rooms/:id/read {messageId}──► gateway (proxy rooms/*, có sẵn từ Phase 5/6)
                                                   │
                                                   ▼
                                             chat-service  (Task 1–2)
                                   1. là thành viên?            (403 nếu không)
                                   2. tin thuộc phòng này?      (404 nếu không)
                                   3. publish message.read      (best-effort, không chờ)
                                                   │
                                                   ▼
                                      ┌───────────────────────┐
   message.created (Phase 6) ───────► │  exchange chat.events │ ◄─────── message.read
                                      └───┬───────────────┬───┘
                        bind message.created      bind message.created + message.read
                                          │                       │
                                          ▼                       ▼
                             notifications.work           analytics.work
                             (Phase 6, prefetch=1)        (prefetch=10, SONG SONG)  (Task 8–9)
                                                                  │
                                                                  ▼
                                                        analytics-service
                                       message.created → INSERT … ON CONFLICT DO NOTHING
                                       message.read    → upsert CÓ ĐIỀU KIỆN (chỉ tiến)   (Task 7)
                                                                  │
                                                                  ▼
                                          Postgres analytics_db (AnalyticsMessage, ReadState)
                                                                  ▲
                              GET /rooms/:id/stats (nội bộ, header x-internal-secret)   (Task 10)
```

Hai điểm khác lớn so với Phase 6:

1. analytics-service có **DB riêng** (`analytics_db`) và **API HTTP nội bộ** — không chỉ là consumer thuần.
2. Consumer chạy **`prefetch=10` (song song có chủ đích)** thay vì `prefetch=1` — hệ quả trực tiếp của việc làm cho side-effect an toàn với song song (Task 7).

**Cây thư mục thêm/đổi sau Phase 7** (`node_modules/`, `dist/`, `.env*` không nằm trong git):

```
analytics-service/                                  # MỚI
├── package.json  tsconfig.json  tsconfig.build.json  nest-cli.json  jest.config.js
├── .env.test                                       # KHÔNG commit (do scripts/test-infra.sh tạo)
├── prisma/schema.prisma
├── prisma/migrations/20261202000000_init/migration.sql   +  migration_lock.toml
├── src/main.ts  app.module.ts  config.ts(+spec)  config.module.ts
│   ├── prisma/{prisma.service.ts, prisma.module.ts}
│   ├── events/{event.schema.ts, event.schema.spec.ts}
│   ├── analytics/{analytics.repository.ts, analytics.repository.spec.ts}
│   ├── broker/{topology.ts, topology.spec.ts, broker.service.ts}
│   ├── consumer/{analytics.consumer.ts, analytics.consumer.spec.ts, analytics.lifecycle.spec.ts}
│   └── stats/{stats.controller.ts, stats.controller.spec.ts, internal-secret.guard.ts}
└── test/{jest.env.ts, db-cleanup.ts, broker.ts, harness.ts}

src/messaging/{events.ts, event.publisher.ts}   (+ specs)    # SỬA (chat-service)
src/rooms/{rooms.service.ts, rooms.controller.ts}  (+ specs) # SỬA;  src/rooms/dto/mark-read.dto.ts  MỚI
test/amqp.ts   tsconfig.json   tsconfig.build.json   docker-compose.yml
scripts/test-infra.sh   scripts/smoke-phase7.sh (mới)
```

**Nhịp TDD của plan:** Task 1–2 là phía chat-service (TDD từng thay đổi). Task 3 là scaffold + hạ tầng (chưa có logic để test trước). Task 4–10 là analytics-service (TDD với Postgres + RabbitMQ thật). Task 11 là smoke test đầu-cuối. Task 12 nghiệm thu.

---

## 3. Quy ước & ràng buộc (không được phá)

- **TDD với I/O thật.** Postgres, RabbitMQ, HTTP đều thật. **Không mock** Prisma hay broker. Ngoại lệ duy nhất: hai test của consumer dùng `jest.spyOn` trên *repository* chỉ để **tiêm lỗi DB giả** (để kiểm retry/DLQ) — lỗi DB thật không thể sinh theo yêu cầu. Việc ghi/đọc vẫn đi qua Postgres và RabbitMQ thật.
- **Event `message.read` v1:** `{ eventId, type, version: 1, occurredAt, correlationId, data: { roomId, userId, messageId, messageCreatedAt, readAt } }`. `message.created` thêm `data.createdAt` (**additive**, vẫn `version: 1`).
- **Khoá so sánh con trỏ là vị trí tin `(createdAt, id)`, không bao giờ là `readAt`.** `readAt` là giờ *server* nhận yêu cầu (client không gửi), chỉ để hiển thị.
- **Ngày giờ qua ranh giới SQL** là chuỗi ISO-UTC chặt (`2026-12-02T10:00:00.123Z`) ép bằng `::timestamp(3)`; `parseEvent` từ chối mọi định dạng khác.
- **Topology analytics:** queue `analytics.work` bind `message.created` + `message.read`; `analytics.retry` (TTL cố định, dead-letter qua **default exchange**); `analytics.dlq`. Event sai schema → DLQ ngay; lỗi xử lý → retry tối đa `MAX_ATTEMPTS` (3) lần xử lý rồi DLQ.
- **Stats API là nội bộ** (`x-internal-secret`, so sánh thời gian không đổi), **không** đi qua gateway.
- **Jest chạy tuần tự** (`maxWorkers: 1`): các spec dùng chung một DB test và một vhost RabbitMQ (`chat_test`).
- Code, tên file, lệnh và comment trong code viết tiếng Anh ngắn gọn; giải thích bằng tiếng Việt.
- **Không** thêm dòng `Co-Authored-By` vào commit khi làm theo plan này.

---

## 4. Chuẩn bị môi trường

### 4.1 Công cụ

| Công cụ | Phiên bản | Ghi chú |
|---|---|---|
| Node.js | **20 LTS trở lên** (plan được replay trên Node 22) | |
| npm | 10.x | |
| PostgreSQL | **16** | Phase này thêm hai database: `analytics_dev`, `analytics_test`. |
| Redis | 7 | Dùng cho chat-service / notification-service (đã có từ Phase 3/6). |
| RabbitMQ | 3.12+ | vhost `chat_test`, user `chat`/`chat`. Đã có từ Phase 6. |

Bạn đang ở **thư mục gốc repo, tại commit nền `4fba247`** (kết thúc Phase 6: có chat-service ở gốc, `auth-service/`, `gateway/`, `notification-service/`).

```bash run
node -e 'const [major] = process.versions.node.split(".").map(Number); if (major < 20) { console.error("need Node >= 20, got " + process.version); process.exit(1); }'
npm --version
```

### 4.2 Hạ tầng — hai đường

Cả hai đường cho cùng kết quả: Postgres + Redis + RabbitMQ chạy sẵn. **Phase 7 thêm hai Postgres cho analytics** (xem Task 3).

**Đường A — Docker (minh hoạ, máy của bạn nếu có Docker).** `docker-compose.yml` đã có sẵn từ các phase trước (Task 3 sẽ thêm hai service analytics):

```bash
docker compose up -d postgres-test redis rabbitmq         # chat-service: Postgres 5433, Redis 6379, RabbitMQ 5672
docker compose up -d postgres-analytics-dev postgres-analytics-test    # sau Task 3: analytics_dev 5437 · analytics_test 5438
```

Với đường Docker, `.env.test` của analytics-service trỏ vào **cổng 5438** (xem Task 3):

```bash
# analytics-service/.env.test  (đường Docker)
DATABASE_URL="postgresql://postgres:postgres@localhost:5438/analytics_test"
AMQP_URL="amqp://chat:chat@localhost:5672/chat_test"
INTERNAL_SECRET="test-internal-secret"
```

**Đường B — native (đường replay chạy thật).** `scripts/test-infra.sh` (có từ Phase 3, mở rộng ở Phase 6) khởi động Postgres 16 / Redis / RabbitMQ native, tạo database và các file `.env.test`. Nó **idempotent**: chạy lại không lỗi, không ghi đè `.env.test` đã có.

```bash run match="rabbitmq:5672 ready"
./scripts/test-infra.sh
```

Lệnh này (ở trạng thái commit nền) tạo `chat_dev`, `chat_test`, `auth_dev`, `auth_test`, các file `.env.test` của chat-service / notification-service / auth-service, và vhost `chat_test` trên RabbitMQ. Sang **Task 3** ta mở rộng nó cho analytics.

### 4.3 Dependency của các project đã có

Phase 7 sửa chat-service (ở gốc) và dùng `auth-service`, `gateway` trong smoke test (Task 11), `notification-service` để kiểm tra thay đổi additive không làm vỡ consumer cũ (Task 1, Task 12). Cài dependency đúng theo lockfile (`npm ci`) và áp migration cho DB test của chat-service:

```bash run timeout=1500
npm ci
npm run prisma:migrate:test
for p in auth-service gateway notification-service; do (cd "$p" && npm ci); done
```

> `npm ci` (không phải `npm install`) vì lockfile của các project cũ đã có trong git — cài đúng phiên bản đã dùng ở phase trước. `npm run prisma:migrate:test` chạy `prisma migrate deploy` lên `chat_test` (dùng `dotenv -e .env.test`).

---

## Task 1: Hợp đồng event `message.read` và publisher tổng quát (chat-service)

**Mục tiêu.** Định nghĩa event `message.read`, bổ sung `data.createdAt` cho `message.created`, và cho `EventPublisher` publish được **nhiều loại event** (routing key = `event.type`). **Vì sao ở lúc này:** mọi thứ phía sau (endpoint `POST /read`, analytics-service) đều dựa vào *hình dạng* của event, nên chốt hợp đồng trước.

**File:** Sửa `src/messaging/events.ts`, `src/messaging/events.spec.ts`, `src/messaging/event.publisher.ts`, `src/messaging/event.publisher.spec.ts`.

**Hợp đồng tạo ra:**

- `MessageReadEvent` (v1) và `ChatEvent = MessageCreatedEvent | MessageReadEvent`.
- `buildMessageReadEvent({ roomId, userId, message: { id, createdAt }, readAt, correlationId })`.
- `EventPublisher.publishMessageRead(event)` — cùng tính chất với `publishMessageCreated`: **không bao giờ reject**.
- `MessageCreatedEvent.data.createdAt` (chuỗi ISO) — thay đổi **additive**.

### Thiết kế event — vì sao có `messageCreatedAt`, và so sánh theo gì?

```json
{
  "eventId": "uuid", "type": "message.read", "version": 1,
  "occurredAt": "ISO", "correlationId": "...",
  "data": { "roomId": "...", "userId": "...",
            "messageId": "...", "messageCreatedAt": "ISO", "readAt": "ISO" }
}
```

Cùng "phong bì" (envelope) với `message.created` — `eventId / type / version / occurredAt / correlationId` — chỉ khác phần `data`.

**Vì sao event mang `messageCreatedAt`?** Con trỏ được so sánh theo **vị trí tin nhắn** `(createdAt, id)`. Nếu event chỉ mang `messageId`, analytics-service phải tra thời điểm tạo từ bảng `AnalyticsMessage` — nhưng event `message.created` của tin đó **có thể chưa tới, tới sau, hoặc đã mất** (RabbitMQ không đảm bảo thứ tự giữa hai loại event, và publish là best-effort). Mang sẵn `messageCreatedAt` thì consumer **tự đủ thông tin**. Nguyên tắc: *consumer không nên phụ thuộc vào việc đã thấy event khác trước đó.*

**Vì sao so theo vị trí tin chứ không theo `readAt`?**

| Cách so sánh | Đánh giá |
|---|---|
| ❌ Theo `readAt` (giờ đọc) | Đồng hồ của nhiều instance chat-service lệch nhau; và quan trọng hơn: **đọc tin cũ sau tin mới vẫn có `readAt` mới hơn** ⇒ con trỏ vẫn bị kéo lùi. |
| ✅ Theo `(messageCreatedAt, messageId)` | Là *vị trí thật* của tin trong phòng; đọc tin cũ sau tin mới có vị trí **nhỏ hơn** ⇒ bị từ chối. |

`readAt` vẫn được gửi và lưu, nhưng **chỉ để hiển thị**. Nó là giờ *server* nhận yêu cầu (client không tự gửi ⇒ không giả mạo được). Kèm `messageId` trong khoá vì hai tin có thể cùng `createdAt` (độ phân giải mili-giây): `messageId` là **tiêu chí phá hoà** để thứ tự là *toàn phần*.

**Vì sao `message.created` thêm `createdAt` mà không lên `version: 2`?** Thêm field là thay đổi **additive**: consumer cũ (notification-service) bỏ qua field lạ nên không hỏng. Chỉ khi đổi cấu trúc *không tương thích* mới cần `version: 2`. Ta sẽ kiểm chứng điều này ở Task 12 (75 test của notification-service vẫn xanh).

### Bước 1 — Viết test trước (RED)

Ba thay đổi test: (1) `events.spec.ts` — `message.created` phải mang `data.createdAt`, và `buildMessageReadEvent` dựng đúng event v1 có `messageCreatedAt`/`readAt`; (2) `event.publisher.spec.ts` — dữ liệu mẫu có `createdAt` (vì kiểu của `buildMessageCreatedEvent` sẽ yêu cầu nó).

**Sửa file** `src/messaging/events.spec.ts`:

```edit file=src/messaging/events.spec.ts
<<<<<<< SEARCH
import { buildMessageCreatedEvent } from './events';

const message = { id: 'm1', roomId: 'r1', senderId: 's1', content: 'hello' };

describe('buildMessageCreatedEvent', () => {
  it('builds a v1 event', () => {
=======
import { buildMessageCreatedEvent, buildMessageReadEvent } from './events';

const createdAt = new Date('2026-12-01T10:00:00.123Z');
const message = { id: 'm1', roomId: 'r1', senderId: 's1', content: 'hello', createdAt };

describe('buildMessageCreatedEvent', () => {
  it('builds a v1 event', () => {
>>>>>>> REPLACE
<<<<<<< SEARCH
      type: 'message.created',
      version: 1,
      correlationId: 'c1',
      data: { messageId: 'm1', roomId: 'r1', senderId: 's1', preview: 'hello', recipientIds: ['u1', 'u2'] },
    });
    expect(e.eventId).toMatch(/^[0-9a-f-]{36}$/);
    expect(new Date(e.occurredAt).toString()).not.toBe('Invalid Date');
=======
      type: 'message.created',
      version: 1,
      correlationId: 'c1',
      data: {
        messageId: 'm1',
        roomId: 'r1',
        senderId: 's1',
        preview: 'hello',
        recipientIds: ['u1', 'u2'],
        createdAt: '2026-12-01T10:00:00.123Z',
      },
    });
    expect(e.eventId).toMatch(/^[0-9a-f-]{36}$/);
    expect(new Date(e.occurredAt).toString()).not.toBe('Invalid Date');
>>>>>>> REPLACE
<<<<<<< SEARCH
    expect(e.data.preview).toBe('😀'.repeat(100));
  });
});
=======
    expect(e.data.preview).toBe('😀'.repeat(100));
  });
});

describe('buildMessageReadEvent', () => {
  const readAt = new Date('2026-12-01T10:05:00.000Z');

  it('builds a v1 message.read event carrying the message position', () => {
    const e = buildMessageReadEvent({
      roomId: 'r1',
      userId: 'u1',
      message: { id: 'm1', createdAt },
      readAt,
      correlationId: 'c9',
    });

    expect(e).toMatchObject({
      type: 'message.read',
      version: 1,
      correlationId: 'c9',
      data: {
        roomId: 'r1',
        userId: 'u1',
        messageId: 'm1',
        messageCreatedAt: '2026-12-01T10:00:00.123Z',
        readAt: '2026-12-01T10:05:00.000Z',
      },
    });
    expect(e.eventId).toMatch(/^[0-9a-f-]{36}$/);
  });
});
>>>>>>> REPLACE
```

**Sửa file** `src/messaging/event.publisher.spec.ts`:

```edit file=src/messaging/event.publisher.spec.ts
<<<<<<< SEARCH

function makeEvent(correlationId = 'corr-1') {
  return buildMessageCreatedEvent({
    message: { id: 'm1', roomId: 'r1', senderId: 's1', content: 'hello' },
    recipientIds: ['u1'],
    correlationId,
  });
=======

function makeEvent(correlationId = 'corr-1') {
  return buildMessageCreatedEvent({
    message: { id: 'm1', roomId: 'r1', senderId: 's1', content: 'hello', createdAt: new Date('2026-12-01T10:00:00.000Z') },
    recipientIds: ['u1'],
    correlationId,
  });
>>>>>>> REPLACE
```

```bash run expect=fail match="TS2305|TS2724|TS2353|TS2339"
npx jest src/messaging/events
```

**Vì sao đỏ, và đỏ đúng lý do.** Test nhập `buildMessageReadEvent` từ `./events` — hàm này chưa tồn tại, và dữ liệu mẫu có `createdAt` mà kiểu hiện tại chưa cho phép. `ts-jest` kiểm kiểu trước khi chạy nên báo lỗi biên dịch TypeScript (`TS2724: "./events" has no exported member named 'buildMessageReadEvent'`), không phải một khẳng định sai.

### Bước 2 — Viết code (GREEN)

**`events.ts`** — thêm `createdAt` vào `message.created`, định nghĩa `MessageReadEvent`, `ChatEvent` và `buildMessageReadEvent`:

**Sửa file** `src/messaging/events.ts`:

```edit file=src/messaging/events.ts
<<<<<<< SEARCH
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
=======
    senderId: string;
    preview: string;
    recipientIds: string[];
    /** When the message was stored (ISO). Lets consumers order messages without a lookup. */
    createdAt: string;
  };
}

export interface MessageReadEvent {
  eventId: string;
  type: 'message.read';
  version: 1;
  occurredAt: string;
  correlationId: string;
  data: {
    roomId: string;
    userId: string;
    /** The member has read the room up to and including this message. */
    messageId: string;
    /** Position of that message (ISO), so consumers need not have seen message.created. */
    messageCreatedAt: string;
    /** Server time of the read request. Informational: never used to order reads. */
    readAt: string;
  };
}

export type ChatEvent = MessageCreatedEvent | MessageReadEvent;

const PREVIEW_CHARS = 100;

export function buildMessageCreatedEvent(input: {
  message: { id: string; roomId: string; senderId: string; content: string; createdAt: Date };
  recipientIds: string[];
  correlationId: string;
}): MessageCreatedEvent {
>>>>>>> REPLACE
<<<<<<< SEARCH
      // Code points, not UTF-16 units: never cut a surrogate pair in half.
      preview: Array.from(message.content).slice(0, PREVIEW_CHARS).join(''),
      recipientIds,
    },
  };
}
=======
      // Code points, not UTF-16 units: never cut a surrogate pair in half.
      preview: Array.from(message.content).slice(0, PREVIEW_CHARS).join(''),
      recipientIds,
      createdAt: message.createdAt.toISOString(),
    },
  };
}

export function buildMessageReadEvent(input: {
  roomId: string;
  userId: string;
  message: { id: string; createdAt: Date };
  readAt: Date;
  correlationId: string;
}): MessageReadEvent {
  const { roomId, userId, message, readAt, correlationId } = input;
  return {
    eventId: randomUUID(),
    type: 'message.read',
    version: 1,
    occurredAt: new Date().toISOString(),
    correlationId,
    data: {
      roomId,
      userId,
      messageId: message.id,
      messageCreatedAt: message.createdAt.toISOString(),
      readAt: readAt.toISOString(),
    },
  };
}
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* `MessageReadEvent` là hợp đồng event đọc; `ChatEvent` là union để publisher nhận cả hai loại; `buildMessageReadEvent` dựng event từ vị trí tin (`message.createdAt`) lấy **từ DB**, không từ client.
2. *Vì sao cần:* publisher và consumer cần một kiểu dùng chung; builder gom việc tạo `eventId`/`occurredAt`/ISO vào một nơi để test được.
3. *Vì sao chọn cách này:* dùng `Date#toISOString()` cho cả hai mốc thời gian vì consumer sẽ **chỉ chấp nhận đúng định dạng này** (Task 6).
4. *Hoạt động thế nào:* `markRead` (Task 2) tìm tin trong DB, rồi gọi builder với `message` chứa `id` + `createdAt` thật.

**`event.publisher.ts`** — publish theo `event.type`:

**Sửa file** `src/messaging/event.publisher.ts`:

```edit file=src/messaging/event.publisher.ts
<<<<<<< SEARCH
import { Inject, Injectable, Logger, OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { MessageCreatedEvent } from './events';

export const MESSAGING_OPTIONS = Symbol('MESSAGING_OPTIONS');

=======
import { Inject, Injectable, Logger, OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { ChatEvent, MessageCreatedEvent, MessageReadEvent } from './events';

export const MESSAGING_OPTIONS = Symbol('MESSAGING_OPTIONS');

>>>>>>> REPLACE
<<<<<<< SEARCH
}

export const EXCHANGE = 'chat.events';
const ROUTING_KEY = 'message.created';

/**
 * Best-effort publisher: confirm channel, persistent messages, errors swallowed (logged and
=======
}

export const EXCHANGE = 'chat.events';

/**
 * Best-effort publisher: confirm channel, persistent messages, errors swallowed (logged and
>>>>>>> REPLACE
<<<<<<< SEARCH

  /** Never rejects. */
  publishMessageCreated(event: MessageCreatedEvent): Promise<void> {
    const promise = this.doPublish(event).finally(() => this.inflight.delete(promise));
    this.inflight.add(promise);
    return promise;
=======

  /** Never rejects. */
  publishMessageCreated(event: MessageCreatedEvent): Promise<void> {
    return this.publish(event);
  }

  /** Never rejects. */
  publishMessageRead(event: MessageReadEvent): Promise<void> {
    return this.publish(event);
  }

  /** The routing key is the event type. Never rejects. */
  private publish(event: ChatEvent): Promise<void> {
    const promise = this.doPublish(event).finally(() => this.inflight.delete(promise));
    this.inflight.add(promise);
    return promise;
>>>>>>> REPLACE
<<<<<<< SEARCH
    await connection?.close().catch(() => undefined);
  }

  private async doPublish(event: MessageCreatedEvent): Promise<void> {
    const channel = this.channel;
    if (!channel) {
      this.stats.skipped++;
=======
    await connection?.close().catch(() => undefined);
  }

  private async doPublish(event: ChatEvent): Promise<void> {
    const channel = this.channel;
    if (!channel) {
      this.stats.skipped++;
>>>>>>> REPLACE
<<<<<<< SEARCH
        try {
          channel.publish(
            EXCHANGE,
            ROUTING_KEY,
            Buffer.from(JSON.stringify(event)),
            {
              persistent: true,
=======
        try {
          channel.publish(
            EXCHANGE,
            event.type,
            Buffer.from(JSON.stringify(event)),
            {
              persistent: true,
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* `publish()` riêng tư nhận mọi `ChatEvent` và dùng **`event.type` làm routing key** (trước đây hằng số `ROUTING_KEY = 'message.created'`). `publishMessageCreated` / `publishMessageRead` chỉ là hai lối vào có kiểu chặt.
2. *Vì sao cần:* thêm loại event mới không phải sửa logic định tuyến — consumer chỉ việc `bind` đúng key.
3. *Vì sao chọn cách này:* giữ nguyên **mọi tính chất cũ** (best-effort, không bao giờ reject, chờ confirm, đếm `stats`, theo dõi `inflight` để shutdown sạch) bằng cách dùng chung đường `doPublish`, thay vì nhân đôi code cho từng loại event.
4. *Hoạt động thế nào:* `publish` đăng ký promise vào `inflight`; `doPublish` gọi `channel.publish(EXCHANGE, event.type, …)` và chờ confirm; lỗi chỉ được log + đếm.

```bash run match="Tests:\s+\d+ passed"
npx jest src/messaging && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add message.read event and generalize EventPublisher by event type; add createdAt to message.created"
```

## Task 2: `POST /rooms/:roomId/read` — nhận "đã đọc tới tin X" và phát `message.read`

**Mục tiêu.** Endpoint cho client báo "tôi đã đọc tới tin X trong phòng này". chat-service **không lưu** trạng thái đọc: nó kiểm tra yêu cầu rồi phát `message.read`; analytics-service (Task 4–10) sở hữu con trỏ. **Vì sao ở lúc này:** Task 1 đã có `buildMessageReadEvent` và `publishMessageRead`.

**File:** Tạo `src/rooms/dto/mark-read.dto.ts`; sửa `src/rooms/rooms.service.ts`, `src/rooms/rooms.controller.ts`, `src/rooms/rooms.service.spec.ts`, `src/rooms/rooms.controller.spec.ts`, `test/amqp.ts`.

**Hợp đồng tạo ra:**

- `RoomsService.markRead(userId, roomId, messageId, correlationId?) → { roomId, messageId, readAt }`
  - `403 Forbidden` nếu không phải thành viên; `404 Not Found` nếu tin không tồn tại **trong phòng này**;
  - publish `message.read` best-effort (broker lỗi **không** làm hỏng request).
- `POST /rooms/:roomId/read` body `{ messageId }`, chỉ chấp nhận **JWT thật** (không chấp nhận header nội bộ) → `201`; thiếu `messageId` → `400`.
- `listenForEvents(routingKeys)` trong `test/amqp.ts` nhận **danh sách** routing key (mặc định `['message.created']`).

### Bước 1 — Viết test trước (RED)

Test dùng RabbitMQ thật: `listenForEvents(['message.read'])` bind một queue tạm vào `chat.events` và ghi lại mọi event, đóng vai "một consumer nào đó".

**Helper test** — cho phép lắng nghe nhiều routing key:

**Sửa file** `test/amqp.ts`:

```edit file=test/amqp.ts
<<<<<<< SEARCH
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
=======
 * Binds an exclusive auto-delete queue to chat.events for `message.created` and records
 * everything published (a stand-in for "some consumer").
 */
export async function listenForEvents(routingKeys: string[] = ['message.created']): Promise<EventListener> {
  const connection = await amqp.connect(amqpUrl());
  const channel = await connection.createChannel();
  await channel.assertExchange(EXCHANGE, 'topic', { durable: true });
  const { queue } = await channel.assertQueue('', { exclusive: true, autoDelete: true });
  for (const key of routingKeys) await channel.bindQueue(queue, EXCHANGE, key);
  const messages: amqp.ConsumeMessage[] = [];
  await channel.consume(
    queue,
>>>>>>> REPLACE
```

**Test service + controller.** Các case của `markRead`: publish đúng vị trí tin; **403** với người ngoài (và không publish gì); **404** với tin không tồn tại; **404** với tin của **phòng khác** (không publish gì); vẫn **thành công** khi broker down. Test controller kiểm 201 (JWT thật), 400 (thiếu `messageId`), 401 (chỉ có header nội bộ).

**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
import { listenForEvents, resetExchange, EventListener } from '../../test/amqp';
import { waitFor } from '../../test/helpers';

describe('RoomsService', () => {
  let roomsService: RoomsService;
  let prisma: PrismaService;
=======
import { listenForEvents, resetExchange, EventListener } from '../../test/amqp';
import { waitFor } from '../../test/helpers';

/** Drops the publisher's channel so it behaves as if the broker were down; returns an undo. */
function simulateBrokerDown(publisher: EventPublisher): () => void {
  const holder = publisher as unknown as { channel: unknown };
  const saved = holder.channel;
  holder.channel = undefined;
  return () => {
    holder.channel = saved;
  };
}

describe('RoomsService', () => {
  let roomsService: RoomsService;
  let prisma: PrismaService;
>>>>>>> REPLACE
<<<<<<< SEARCH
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
=======
      const room = await roomsService.createRoom(sender.id, { name: 'Down' });
      await roomsService.joinRoom(other.id, room.id);
      const before = { ...publisher.stats };
      // Simulate an unavailable broker: the publisher has no channel (restored afterwards).
      const restore = simulateBrokerDown(publisher);
      try {
        const message = await roomsService.sendMessage(sender.id, room.id, { content: 'offline' });

        expect(message.content).toBe('offline');
        expect(await prisma.message.findUnique({ where: { id: message.id } })).not.toBeNull();
        await waitFor(() => publisher.stats.skipped === before.skipped + 1);
      } finally {
        restore();
      }
    });
  });

  describe('markRead (message.read event)', () => {
    let listener: EventListener;

    beforeEach(async () => {
      await resetExchange();
      await new Promise((r) => setTimeout(r, 50));
      listener = await listenForEvents(['message.read']);
    });

    afterEach(async () => {
      await listener.close();
    });

    async function roomWithMessage() {
      const sender = await createUser('rd-sender@example.com');
      const reader = await createUser('rd-reader@example.com');
      const room = await roomsService.createRoom(sender.id, { name: 'Read' });
      await roomsService.joinRoom(reader.id, room.id);
      const message = await roomsService.sendMessage(sender.id, room.id, { content: 'read me' });
      return { sender, reader, room, message };
    }

    it('publishes message.read with the message position and returns the receipt', async () => {
      const { reader, room, message } = await roomWithMessage();

      const receipt = await roomsService.markRead(reader.id, room.id, message.id, 'corr-read');

      expect(receipt).toMatchObject({ roomId: room.id, messageId: message.id });
      expect(new Date(receipt.readAt).toString()).not.toBe('Invalid Date');
      await waitFor(() => listener.messages.length === 1);
      const event = JSON.parse(listener.messages[0].content.toString());
      expect(event).toMatchObject({
        type: 'message.read',
        version: 1,
        correlationId: 'corr-read',
        data: {
          roomId: room.id,
          userId: reader.id,
          messageId: message.id,
          messageCreatedAt: message.createdAt.toISOString(),
          readAt: receipt.readAt,
        },
      });
      expect(listener.messages[0].fields.routingKey).toBe('message.read');
    });

    it('throws ForbiddenException for a non-member and publishes nothing', async () => {
      const { room, message } = await roomWithMessage();
      const outsider = await createUser('rd-out@example.com');

      await expect(roomsService.markRead(outsider.id, room.id, message.id)).rejects.toThrow(
        ForbiddenException,
      );
      await new Promise((r) => setTimeout(r, 300));
      expect(listener.messages).toHaveLength(0);
    });

    it('throws NotFoundException for an unknown message', async () => {
      const { reader, room } = await roomWithMessage();

      await expect(roomsService.markRead(reader.id, room.id, randomUUID())).rejects.toThrow(
        NotFoundException,
      );
    });

    it('throws NotFoundException for a message that belongs to another room', async () => {
      const { reader, room } = await roomWithMessage();
      const other = await roomsService.createRoom(reader.id, { name: 'Other' });
      const foreign = await roomsService.sendMessage(reader.id, other.id, { content: 'elsewhere' });

      await expect(roomsService.markRead(reader.id, room.id, foreign.id)).rejects.toThrow(
        NotFoundException,
      );
      await new Promise((r) => setTimeout(r, 300));
      expect(listener.messages).toHaveLength(0);
    });

    it('still succeeds when the broker is unavailable', async () => {
      const { reader, room, message } = await roomWithMessage();
      const before = { ...publisher.stats };
      const restore = simulateBrokerDown(publisher);
      try {
        const receipt = await roomsService.markRead(reader.id, room.id, message.id);

        expect(receipt.messageId).toBe(message.id);
        await waitFor(() => publisher.stats.skipped === before.skipped + 1);
      } finally {
        restore();
      }
    });
  });
});
>>>>>>> REPLACE
```

**Sửa file** `src/rooms/rooms.controller.spec.ts`:

```edit file=src/rooms/rooms.controller.spec.ts
<<<<<<< SEARCH
      expect(event.correlationId).toMatch(/^[0-9a-f-]{36}$/);
    });
  });
});
=======
      expect(event.correlationId).toMatch(/^[0-9a-f-]{36}$/);
    });
  });

  describe('POST /rooms/:roomId/read', () => {
    function postRead(roomId: string, body: unknown, headers: Record<string, string> = {}) {
      return fetch(`${app.url}/rooms/${roomId}/read`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...headers },
        body: JSON.stringify(body),
      });
    }

    it('records a read for a member with a real JWT', async () => {
      const owner = randomUUID();
      const room = await rooms.createRoom(owner, { name: 'Read room' });
      const message = await rooms.sendMessage(owner, room.id, { content: 'hi' });

      const res = await postRead(room.id, { messageId: message.id }, {
        Authorization: `Bearer ${signToken(owner)}`,
      });

      expect(res.status).toBe(201);
      expect(await res.json()).toMatchObject({ roomId: room.id, messageId: message.id });
    });

    it('rejects a body without messageId with 400', async () => {
      const owner = randomUUID();
      const room = await rooms.createRoom(owner, { name: 'Bad body' });

      const res = await postRead(room.id, {}, { Authorization: `Bearer ${signToken(owner)}` });

      expect(res.status).toBe(400);
    });

    it('requires a real JWT: internal headers are not accepted', async () => {
      const owner = randomUUID();
      const room = await rooms.createRoom(owner, { name: 'JWT only' });
      const message = await rooms.sendMessage(owner, room.id, { content: 'hi' });

      const res = await postRead(room.id, { messageId: message.id }, {
        'x-internal-secret': 'test-internal-secret',
        'x-internal-user-id': owner,
      });

      expect(res.status).toBe(401);
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="TS2339"
npx jest src/rooms/rooms.service
```

**Vì sao đỏ.** `roomsService.markRead` chưa tồn tại: `TS2339: Property 'markRead' does not exist on type 'RoomsService'`. (Test controller cũng sẽ đỏ — route `POST /rooms/:id/read` trả `404` — nhưng ta chỉ cần một lý do đỏ rõ ràng.)

### Bước 2 — Viết code (GREEN)

**DTO** — thân request chỉ có `messageId`:

**Tạo file** `src/rooms/dto/mark-read.dto.ts`:

```typescript file=src/rooms/dto/mark-read.dto.ts
import { IsString, MinLength } from 'class-validator';

export class MarkReadDto {
  @IsString()
  @MinLength(1)
  messageId!: string;
}
```

`ValidationPipe` toàn cục (đã có từ Phase 1) dùng DTO này: thiếu `messageId` hoặc rỗng ⇒ `400`.

**Service** — `markRead`:

**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';
import { EventPublisher } from '../messaging/event.publisher';
import { buildMessageCreatedEvent } from '../messaging/events';

@Injectable()
export class RoomsService {
=======
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';
import { EventPublisher } from '../messaging/event.publisher';
import { buildMessageCreatedEvent, buildMessageReadEvent } from '../messaging/events';

@Injectable()
export class RoomsService {
>>>>>>> REPLACE
<<<<<<< SEARCH
    }
  }

  async getMessages(
    userId: string,
    roomId: string,
=======
    }
  }

  /**
   * "I have read this room up to message X". Chat-service keeps no read state: it validates the
   * request and emits `message.read`; analytics-service owns the (monotonic) read pointer.
   * Best-effort publish, same as message.created.
   */
  async markRead(
    userId: string,
    roomId: string,
    messageId: string,
    correlationId?: string,
  ): Promise<{ roomId: string; messageId: string; readAt: string }> {
    await this.assertMember(userId, roomId);
    const message = await this.prisma.message.findFirst({
      where: { id: messageId, roomId },
      select: { id: true, createdAt: true },
    });
    if (!message) {
      throw new NotFoundException('Message not found in this room');
    }

    const readAt = new Date();
    const event = buildMessageReadEvent({
      roomId,
      userId,
      message,
      readAt,
      correlationId: correlationId ?? randomUUID(),
    });
    void this.events.publishMessageRead(event);
    return { roomId, messageId, readAt: readAt.toISOString() };
  }

  async getMessages(
    userId: string,
    roomId: string,
>>>>>>> REPLACE
```

| Dòng | Vì sao |
|---|---|
| `assertMember(userId, roomId)` | Chỉ **thành viên** mới đánh dấu đọc được ⇒ `403`. Dùng lại hàm kiểm quyền có sẵn của phòng. |
| `findFirst({ where: { id: messageId, roomId } })` | Điều kiện **kép**: tin phải *thuộc phòng này*. Tin tồn tại nhưng ở phòng khác ⇒ `404` và **không publish**. Chặn việc dùng `messageId` của phòng khác để làm bẩn dữ liệu. |
| `select: { id, createdAt }` | Lấy `createdAt` từ **DB** (nguồn sự thật), không tin client — client chỉ gửi `messageId`. |
| `readAt = new Date()` | Do **server** quyết định. |
| `void this.events.publishMessageRead(event)` | **Không `await`** (cùng nguyên tắc `sendMessage` ở Phase 6): broker chậm/lỗi không làm hỏng hay làm chậm request. `publishMessageRead` không bao giờ reject nên `void` an toàn. |

**Controller** — route mới, **chỉ JWT**:

**Sửa file** `src/rooms/rooms.controller.ts`:

```edit file=src/rooms/rooms.controller.ts
<<<<<<< SEARCH
import { RoomsService } from './rooms.service';
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';
import { sanitizeCorrelationId } from '../messaging/correlation';

@Controller('rooms')
=======
import { RoomsService } from './rooms.service';
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';
import { MarkReadDto } from './dto/mark-read.dto';
import { sanitizeCorrelationId } from '../messaging/correlation';

@Controller('rooms')
>>>>>>> REPLACE
<<<<<<< SEARCH
  ) {
    return this.roomsService.sendMessage(req.user.id, roomId, dto, sanitizeCorrelationId(correlationId));
  }
}
=======
  ) {
    return this.roomsService.sendMessage(req.user.id, roomId, dto, sanitizeCorrelationId(correlationId));
  }

  @Post(':roomId/read')
  @UseGuards(JwtAuthGuard)
  markRead(
    @Req() req: { user: { id: string } },
    @Param('roomId') roomId: string,
    @Body() dto: MarkReadDto,
    @Headers('x-correlation-id') correlationId?: string,
  ) {
    return this.roomsService.markRead(
      req.user.id,
      roomId,
      dto.messageId,
      sanitizeCorrelationId(correlationId),
    );
  }
}
>>>>>>> REPLACE
```

`@UseGuards(JwtAuthGuard)` *riêng* cho route này — khác với `sendMessage` dùng `JwtOrInternalAuthGuard` (cho phép gateway gọi hộ bằng header nội bộ). "Đánh dấu đã đọc" là hành động **của một người dùng thật**; không có lý do để đường nội bộ gọi thay, nên test khẳng định chỉ có header nội bộ ⇒ `401`. `X-Correlation-Id` đi qua `sanitizeCorrelationId` như `sendMessage`. **Gateway không cần sửa:** route `rooms/*` đã được proxy sẵn và đã forward `X-Correlation-Id`.

```bash run match="Tests:\s+\d+ passed"
npx jest src/rooms && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add POST /rooms/:roomId/read that publishes message.read"
```

### ⚠ Lỗi hay gặp: test "broker down" cũ làm hỏng mọi test thêm phía sau (trạng thái dùng chung)

- **Triệu chứng.** Không có thông báo lỗi lúc đầu — test cũ vẫn xanh. Nhưng nếu bạn **thêm test mới sau** test "broker unavailable" mà dùng publisher thật (ví dụ test `markRead` publish rồi chờ `listener.messages.length === 1`), chúng sẽ đỏ **một cách khó hiểu**: event không bao giờ tới broker. Mô tả triệu chứng này **suy luận từ diff** (commit chỉ ghi "simulateBrokerDown"), không phải output đã chụp.
- **Nguyên nhân gốc.** Test cũ giả lập "broker down" bằng cách gán `publisher.channel = undefined` **mà không khôi phục**. `EventPublisher` là *một instance dùng chung* cho cả file spec nên mọi test chạy sau đó thấy `channel === undefined` (publisher tự bỏ qua, `stats.skipped++`). Lỗi chỉ không lộ vì nó **là test cuối cùng** của file. Đây là lỗi *test dùng chung trạng thái* điển hình: bug nằm im đến khi ai đó thêm test phía sau.
- **Các phương án.**
  - **A. Giữ nguyên, đặt test mới *trước* test "broker down".** Không sửa gì; nhưng chỉ là né: thứ tự test trở thành ràng buộc ngầm, ai đó đổi thứ tự là vỡ.
  - **B. Khôi phục thủ công trong từng test** (`const saved = …; try { … } finally { restore }`). Đúng nhưng lặp code, dễ quên ở test sau.
  - **C. Helper `simulateBrokerDown(publisher)` trả về hàm hoàn tác**, dùng trong `try/finally`. Một chỗ duy nhất giữ logic "lấy channel – đặt `undefined` – khôi phục".
  - **D. Tạo `EventPublisher` mới cho mỗi test.** Cô lập tuyệt đối nhưng chậm (mở kết nối AMQP mỗi test) và đổi cấu trúc cả spec.
- **Chọn gì & vì sao.** **C** — sửa đúng gốc (khôi phục trạng thái) với chi phí nhỏ nhất, dùng lại được cho cả test cũ và test `markRead` mới. D quá nặng; A/B để mầm lỗi.
- **Cách sửa.** Khối `edit` của `rooms.service.spec.ts` ở Bước 1: thêm `simulateBrokerDown` và dùng nó (kèm `try/finally`) ở **cả** test cũ lẫn test `markRead` mới.
- **Cách kiểm chứng.** `npx jest src/rooms` xanh với cả hai test "broker unavailable" nằm cạnh nhau và các test publish thật chạy phía sau chúng.

## Task 3: Dựng khung `analytics-service` và hạ tầng Postgres riêng

**Mục tiêu.** Một project NestJS **trống** `analytics-service/` có `package.json` ghim phiên bản, cấu hình TypeScript/Jest, và **hạ tầng DB riêng** (`analytics_dev`, `analytics_test`) cho cả đường Docker lẫn native; đồng thời loại thư mục mới khỏi `tsconfig` của chat-service. **Vì sao ở lúc này:** các task 4–10 cần `package.json`, `jest` và một database test có sẵn; chưa có logic nên chưa có gì để TDD.

**File:** Tạo `analytics-service/{package.json,tsconfig.json,tsconfig.build.json,nest-cli.json,jest.config.js,test/jest.env.ts}`; sửa `docker-compose.yml`, `scripts/test-infra.sh`, `tsconfig.json`, `tsconfig.build.json`.

**Hợp đồng tạo ra:** script `build` (`prisma generate && nest build`), `test`, `typecheck`, `prisma:migrate:test`; database `analytics_test` (và `analytics_dev`) tồn tại; `analytics-service/.env.test` chứa `DATABASE_URL`, `AMQP_URL`, `INTERNAL_SECRET`.

> **Về thứ tự so với lịch sử git.** Trong git, phần hạ tầng (docker-compose, `test-infra.sh`) được commit ở **cuối** phase (commit `chore: add analytics databases…`) và tsconfig được loại trừ sớm hơn (cùng commit với endpoint). Ở plan này ta gom chúng vào **đây**, vì không thể chạy test của analytics-service mà chưa có database — đúng nguyên tắc "mỗi task tự đủ và xanh". Cây file cuối cùng là như nhau.

### Bước 1 — `docker-compose.yml`: hai Postgres cho analytics (đường Docker)

Mỗi service có Postgres **riêng** (nguyên tắc microservice: sở hữu dữ liệu của mình, không chọc vào DB của chat-service). Hai service mới dùng cổng **5437** (dev) và **5438** (test) — các cổng 5433–5436 đã bị chat/auth chiếm.

**Sửa file** `docker-compose.yml`:

```edit file=docker-compose.yml
<<<<<<< SEARCH
      - "5436:5432"
    volumes:
      - pgdata_auth_test:/var/lib/postgresql/data
  redis:
    image: redis:7-alpine
    ports:
=======
      - "5436:5432"
    volumes:
      - pgdata_auth_test:/var/lib/postgresql/data
  postgres-analytics-dev:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: analytics_dev
    ports:
      - "5437:5432"
    volumes:
      - pgdata_analytics_dev:/var/lib/postgresql/data
  postgres-analytics-test:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: analytics_test
    ports:
      - "5438:5432"
    volumes:
      - pgdata_analytics_test:/var/lib/postgresql/data
  redis:
    image: redis:7-alpine
    ports:
>>>>>>> REPLACE
<<<<<<< SEARCH
  pgdata_test:
  pgdata_auth_dev:
  pgdata_auth_test:
=======
  pgdata_test:
  pgdata_auth_dev:
  pgdata_auth_test:
  pgdata_analytics_dev:
  pgdata_analytics_test:
>>>>>>> REPLACE
```

### Bước 2 — `package.json` với phiên bản **ghim chính xác**

Phiên bản lấy từ lockfile của commit cuối phase (`node scripts/plan-replay/pins.mjs 47df049 analytics-service`). Ghim chính xác (không `^`/`~`) vì ví dụ `amqplib` đã ra bản 2.x phá API trong khi code viết cho 0.10 — dùng khoảng `^` thì người làm sau sẽ nhận bản khác và code mẫu không chạy.

**Tạo file** `analytics-service/package.json`:

```json file=analytics-service/package.json
{
  "name": "realtime-chat-analytics-service",
  "version": "0.1.0",
  "private": true,
  "scripts": {
    "build": "prisma generate && nest build",
    "start": "node dist/main.js",
    "start:dev": "nest start --watch",
    "prisma:generate": "prisma generate",
    "prisma:migrate:dev": "prisma migrate dev",
    "prisma:migrate:deploy": "prisma migrate deploy",
    "prisma:migrate:test": "dotenv -e .env.test -- prisma migrate deploy",
    "test": "jest",
    "typecheck": "tsc --noEmit"
  },
  "dependencies": {
    "@nestjs/common": "10.4.22",
    "@nestjs/core": "10.4.22",
    "@nestjs/platform-express": "10.4.22",
    "@prisma/client": "5.22.0",
    "amqplib": "0.10.9",
    "reflect-metadata": "0.2.2",
    "rxjs": "7.8.2"
  },
  "devDependencies": {
    "@nestjs/cli": "10.4.9",
    "@nestjs/testing": "10.4.22",
    "@types/amqplib": "0.10.8",
    "@types/express": "4.17.25",
    "@types/jest": "29.5.14",
    "@types/node": "20.19.43",
    "dotenv": "16.6.1",
    "dotenv-cli": "7.4.4",
    "jest": "29.7.0",
    "prisma": "5.22.0",
    "ts-jest": "29.4.15",
    "ts-node": "10.9.2",
    "typescript": "5.9.3"
  }
}
```

Khác với notification-service, project này **có** `prisma` / `@prisma/client` (có DB riêng) nhưng **không** có Redis, `class-validator` hay `@nestjs/passport`. Script `build` là `prisma generate && nest build`: sinh Prisma Client **trước** khi biên dịch, để `nest build` không đỏ trên máy vừa clone về.

### Bước 3 — Cấu hình TypeScript, Nest CLI, Jest

**Tạo file** `analytics-service/tsconfig.json`:

```json file=analytics-service/tsconfig.json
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

**Tạo file** `analytics-service/tsconfig.build.json`:

```json file=analytics-service/tsconfig.build.json
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "**/*spec.ts", "test", "scripts"]
}
```

**Tạo file** `analytics-service/nest-cli.json`:

```json file=analytics-service/nest-cli.json
{
  "$schema": "https://json.schemastore.org/nest-cli",
  "collection": "@nestjs/schematics",
  "sourceRoot": "src"
}
```

**Tạo file** `analytics-service/jest.config.js`:

```javascript file=analytics-service/jest.config.js
module.exports = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  rootDir: '.',
  roots: ['<rootDir>/src'],
  testRegex: '.*\\.spec\\.ts$',
  setupFiles: ['<rootDir>/test/jest.env.ts'],
  testTimeout: 20000,
  // Specs share one Postgres database and one RabbitMQ vhost; run files serially.
  maxWorkers: 1,
};
```

Hai chỗ đáng chú ý trong `jest.config.js`: **`maxWorkers: 1`** — các spec dùng chung một Postgres test và một vhost RabbitMQ (`chat_test`); chạy song song sẽ xoá dữ liệu / queue của nhau (xem hộp lỗi ở Task 7 của Phase 1 về lỗi khoá ngoại ngẫu nhiên khi chạy song song). **`testTimeout: 20000`** — cao hơn chat-service (15000) vì test consumer chờ vòng retry qua broker.

`test/jest.env.ts` nạp `.env.test` và đặt giá trị mặc định cho các biến mà test cần:

**Tạo file** `analytics-service/test/jest.env.ts`:

```typescript file=analytics-service/test/jest.env.ts
import { config } from 'dotenv';
import { resolve } from 'path';

config({ path: resolve(__dirname, '../.env.test') });

process.env.AMQP_URL ??= 'amqp://chat:chat@localhost:5672/chat_test';
process.env.INTERNAL_SECRET ??= 'test-internal-secret';
```

`AMQP_URL` mặc định trỏ vào vhost **`chat_test`** (không bao giờ đụng vhost dev); `INTERNAL_SECRET` mặc định để test API nội bộ.

### Bước 4 — Hạ tầng native: DB và `.env.test`

Mở rộng `scripts/test-infra.sh` để (a) tạo thêm hai database và (b) sinh `analytics-service/.env.test` nếu chưa có:

**Sửa file** `scripts/test-infra.sh`:

```edit file=scripts/test-infra.sh
<<<<<<< SEARCH
fi

su postgres -c "psql -p $PG_PORT -qtc \"ALTER USER postgres PASSWORD 'postgres'\"" >/dev/null
for db in chat_dev chat_test auth_dev auth_test; do
  su postgres -c "psql -p $PG_PORT -tAc \"SELECT 1 FROM pg_database WHERE datname='$db'\"" | grep -q 1 \
    || su postgres -c "createdb -p $PG_PORT $db"
done
=======
fi

su postgres -c "psql -p $PG_PORT -qtc \"ALTER USER postgres PASSWORD 'postgres'\"" >/dev/null
for db in chat_dev chat_test auth_dev auth_test analytics_dev analytics_test; do
  su postgres -c "psql -p $PG_PORT -tAc \"SELECT 1 FROM pg_database WHERE datname='$db'\"" | grep -q 1 \
    || su postgres -c "createdb -p $PG_PORT $db"
done
>>>>>>> REPLACE
<<<<<<< SEARCH
ENV
fi

if [ ! -f "$ROOT/auth-service/.env.test" ]; then
  cat > "$ROOT/auth-service/.env.test" <<ENV
DATABASE_URL="postgresql://postgres:postgres@localhost:${PG_PORT}/auth_test"
=======
ENV
fi

if [ ! -f "$ROOT/analytics-service/.env.test" ]; then
  cat > "$ROOT/analytics-service/.env.test" <<ENV
DATABASE_URL="postgresql://postgres:postgres@localhost:${PG_PORT}/analytics_test"
AMQP_URL="amqp://chat:chat@localhost:5672/chat_test"
INTERNAL_SECRET="test-internal-secret"
ENV
fi

if [ ! -f "$ROOT/auth-service/.env.test" ]; then
  cat > "$ROOT/auth-service/.env.test" <<ENV
DATABASE_URL="postgresql://postgres:postgres@localhost:${PG_PORT}/auth_test"
>>>>>>> REPLACE
```

```bash run match="rabbitmq:5672 ready"
./scripts/test-infra.sh
```

Kiểm tra database và file `.env.test` đã có (đây là bước **chặn lỗi sớm**, xem hộp lỗi bên dưới):

```bash run match="analytics_test"
su postgres -c "psql -p 5432 -Atc \"select datname from pg_database where datname like 'analytics_%' order by 1\""
cat analytics-service/.env.test
```

> **Đường Docker** — với `docker compose up -d postgres-analytics-dev postgres-analytics-test`, hai DB nằm ở cổng 5437/5438 và `.env.test` phải dùng `localhost:5438/analytics_test` (xem mục 4.2). Đường native dùng cùng cổng 5432 với tên DB khác.

### Bước 5 — Cài dependency

```bash run cwd=analytics-service timeout=900
npm install
```

(Lần đầu không có lockfile nên dùng `npm install`; nó sinh `package-lock.json` — file này **được commit** ở bước cuối, để người sau dùng `npm ci`.)

### Bước 6 — Loại `analytics-service` khỏi `tsconfig` của chat-service

**Sửa file** `tsconfig.json`:

```edit file=tsconfig.json
<<<<<<< SEARCH
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true
  },
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service"]
}
=======
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true
  },
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service", "analytics-service"]
}
>>>>>>> REPLACE
```

**Sửa file** `tsconfig.build.json`:

```edit file=tsconfig.build.json
<<<<<<< SEARCH
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service", "**/*spec.ts", "test"]
}
=======
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service", "analytics-service", "**/*spec.ts", "test"]
}
>>>>>>> REPLACE
```

Cả hai file đã loại sẵn `auth-service`, `gateway`, `notification-service` — mỗi service con có `node_modules` và `tsconfig` riêng. Thêm `analytics-service` vào cùng danh sách.

### Bước 7 — Kiểm tra và commit

```bash run
(cd analytics-service && npx tsc --noEmit) && npx tsc --noEmit && echo "typecheck ok"
```

```bash run
git add -A && git commit -qm "chore(analytics-service): scaffold project, test infrastructure and tsconfig exclusion"
```

### ⚠ Lỗi hay gặp: không loại thư mục service con khỏi `tsconfig` gốc

- **Triệu chứng.** Ngay ở Task 3 chưa thấy gì (project mới chưa có mã Nest). Về sau, khi `analytics-service/` đã có `node_modules` **và** mã nguồn, `npx tsc --noEmit` ở **thư mục gốc** báo hàng loạt lỗi trong spec của chat-service, ví dụ (đã chụp khi thử bỏ `exclude`):
  `src/rooms/internal.controller.spec.ts(35,5): error TS2322: Type 'import(".../analytics-service/node_modules/@nestjs/common/interfaces/nest-application.interface").INestApplication<any>' is not assignable to type 'import(".../node_modules/@nestjs/common/interfaces/nest-application.interface").INestApplication<any>'`
  (cùng kiểu lỗi ở `presence.controller.spec.ts`, …). Bạn sẽ **tự tái hiện** ở Task 12 bằng cách tạm bỏ `exclude`.
- **Nguyên nhân gốc.** `tsconfig.json` gốc không có `include`, nên TypeScript quét **mọi** `.ts` dưới thư mục gốc, kể cả `analytics-service/src`. Khi đó chương trình TypeScript của chat-service nạp **hai bản** `@nestjs/common` (một ở `node_modules` gốc, một ở `analytics-service/node_modules`); các kiểu `class` có thành viên `private` của hai bản không tương thích nhau. Ghi chép trong ledger của phase (P7-R12): *"với `node_modules` của nó, TypeScript nạp hai bản `@nestjs/common` và các spec của chat-service không biên dịch được"*.
- **Các phương án.**
  - **A. Thêm `analytics-service` vào `exclude`** của `tsconfig.json` và `tsconfig.build.json` (cách đã dùng cho `auth-service`, `gateway`, `notification-service`). Một dòng, nhất quán; nhược: phải nhớ làm mỗi khi thêm service con.
  - **B. Thêm `include: ["src", "test"]` cho chat-service** — loại mọi service con *một lần*. Nhưng đổi cấu hình dùng chung cho cả các phase cũ, và `nest build` có thể lấy `rootDir` khác.
  - **C. TypeScript project references / npm workspaces** — đúng về lâu dài nhưng thay đổi cấu trúc repo (Phase 1 chọn monolith phẳng, không workspace).
- **Chọn gì & vì sao.** **A** — nhỏ, đồng nhất với các service con có sẵn, không đổi hành vi của phase cũ.
- **Cách sửa.** Hai khối `edit` ở Bước 6.
- **Cách kiểm chứng.** `npx tsc --noEmit` ở **thư mục gốc** sạch (Bước 7); ở Task 12 cả bộ test của chat-service chạy xanh.

## Task 4: Cấu hình `loadConfig` — thiếu cấu hình thì dừng ngay

**Mục tiêu.** Một hàm thuần `loadConfig(env)` đọc biến môi trường, áp mặc định, và **ném lỗi rõ ràng** nếu thiếu/sai giá trị. **Vì sao ở lúc này:** consumer (Task 9) và guard (Task 10) cần một đối tượng cấu hình có kiểu; viết và test nó trước khi dựa vào nó.

**File:** Tạo `analytics-service/src/config.spec.ts`, `src/config.ts`, `src/config.module.ts`.

**Hợp đồng tạo ra:** `AnalyticsConfig` (`amqpUrl`, `internalSecret`, `retryTtlMs`, `prefetch`, `maxAttempts`, `reconnectDelayMs`), token `CONFIG` để inject, `ConfigModule` toàn cục.

Cùng khuôn `loadConfig(env)` như notification-service. Khác biệt:

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `AMQP_URL`, `INTERNAL_SECRET` | **bắt buộc** | thiếu ⇒ dừng ngay với `X is required` |
| `RETRY_TTL_MS` | `10000` | **một** retry queue ⇒ **một** số (không phải mảng 3 bậc như Phase 6) |
| `PREFETCH` | `10` | số message chưa ack được xử lý cùng lúc |
| `MAX_ATTEMPTS` | `3` | số lần **xử lý** tối đa trước khi vào DLQ |
| `RECONNECT_DELAY_MS` | `1000` | chờ trước khi nối lại broker |

Không có `REDIS_URL` hay `PUSH_WEBHOOK_URL`: service này dùng Postgres, không dùng Redis/webhook. `DATABASE_URL` do Prisma tự đọc nên không nằm trong `loadConfig`.

### Bước 1 — Viết test trước (RED)

Test kiểm: mặc định; ghi đè; hai biến bắt buộc; và **mọi** biến số phải là số nguyên **dương** (`'0'` và `'abc'` đều bị từ chối). Chặn `0` quan trọng: `PREFETCH=0` trong RabbitMQ nghĩa là *không giới hạn*, `MAX_ATTEMPTS=0` làm vòng retry vô nghĩa.

**Tạo file** `analytics-service/src/config.spec.ts`:

```typescript file=analytics-service/src/config.spec.ts
import { loadConfig } from './config';

const base = { AMQP_URL: 'amqp://x', INTERNAL_SECRET: 's' };

describe('loadConfig', () => {
  it('applies defaults', () => {
    expect(loadConfig(base)).toEqual({
      amqpUrl: 'amqp://x',
      internalSecret: 's',
      retryTtlMs: 10000,
      prefetch: 10,
      maxAttempts: 3,
      reconnectDelayMs: 1000,
    });
  });

  it('reads overrides', () => {
    expect(loadConfig({ ...base, RETRY_TTL_MS: '200', PREFETCH: '4', MAX_ATTEMPTS: '2' })).toMatchObject({
      retryTtlMs: 200,
      prefetch: 4,
      maxAttempts: 2,
    });
  });

  it.each(['AMQP_URL', 'INTERNAL_SECRET'])('requires %s', (name) => {
    const env: Record<string, string> = { ...base };
    delete env[name];
    expect(() => loadConfig(env)).toThrow(`${name} is required`);
  });

  it.each(['RETRY_TTL_MS', 'PREFETCH', 'MAX_ATTEMPTS', 'RECONNECT_DELAY_MS'])('rejects a bad %s', (name) => {
    expect(() => loadConfig({ ...base, [name]: '0' })).toThrow(`${name} must be a positive integer`);
    expect(() => loadConfig({ ...base, [name]: 'abc' })).toThrow(`${name} must be a positive integer`);
  });
});
```

```bash run cwd=analytics-service expect=fail match="Cannot find module './config'"
npx jest src/config
```

Đỏ vì `./config` chưa tồn tại (TypeScript: `TS2307`/`Cannot find module './config'`).

### Bước 2 — Viết code (GREEN)

**Tạo file** `analytics-service/src/config.ts`:

```typescript file=analytics-service/src/config.ts
export const CONFIG = Symbol('ANALYTICS_CONFIG');

export interface AnalyticsConfig {
  amqpUrl: string;
  internalSecret: string;
  /** Fixed TTL of the single retry queue (ms). */
  retryTtlMs: number;
  /** Unacked messages in flight. > 1 on purpose: the handlers are order-independent. */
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

export function loadConfig(env: NodeJS.ProcessEnv = process.env): AnalyticsConfig {
  return {
    amqpUrl: required(env, 'AMQP_URL'),
    internalSecret: required(env, 'INTERNAL_SECRET'),
    retryTtlMs: positiveInt(env, 'RETRY_TTL_MS', 10000),
    prefetch: positiveInt(env, 'PREFETCH', 10),
    maxAttempts: positiveInt(env, 'MAX_ATTEMPTS', 3),
    reconnectDelayMs: positiveInt(env, 'RECONNECT_DELAY_MS', 1000),
  };
}
```

1. *Nghĩa là gì:* `required` ném lỗi khi thiếu; `positiveInt` ép số nguyên dương hoặc trả giá trị mặc định khi biến vắng mặt/rỗng.
2. *Vì sao cần:* **fail fast** — dịch vụ thiếu `AMQP_URL` mà vẫn chạy "im lặng" thì chỉ phát hiện khi không có message nào được xử lý.
3. *Vì sao chọn cách này:* `loadConfig(env)` nhận `env` làm tham số (mặc định `process.env`) ⇒ test truyền đối tượng giả, không cần đụng biến môi trường thật.
4. *Hoạt động thế nào:* kiểm từng biến theo thứ tự, ném `Error` với tên biến trong thông báo.

`ConfigModule` đăng ký cấu hình dưới token `CONFIG` và là `@Global()` để mọi provider `@Inject(CONFIG)` mà không phải import lặp:

**Tạo file** `analytics-service/src/config.module.ts`:

```typescript file=analytics-service/src/config.module.ts
import { Global, Module } from '@nestjs/common';
import { CONFIG, loadConfig } from './config';

@Global()
@Module({
  providers: [{ provide: CONFIG, useFactory: () => loadConfig() }],
  exports: [CONFIG],
})
export class ConfigModule {}
```

Test của consumer ở Task 9 ghi đè token `CONFIG` (`overrideProvider(CONFIG)`) để rút ngắn thời gian retry — nhờ cấu hình là một provider chứ không phải biến toàn cục.

```bash run cwd=analytics-service match="Tests:\s+\d+ passed"
npx jest src/config && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(analytics-service): load and validate configuration"
```

## Task 5: Schema Prisma, migration viết tay và `PrismaService`

**Mục tiêu.** Hai bảng của analytics — `AnalyticsMessage` và `ReadState` — cùng migration và `PrismaService`. **Vì sao ở lúc này:** Task 6–7 cần DB để ghi/đọc; Task 3 đã tạo database `analytics_test`.

**File:** Tạo `analytics-service/prisma/schema.prisma`, `prisma/migrations/20261202000000_init/migration.sql`, `prisma/migrations/migration_lock.toml`, `src/prisma/prisma.service.ts`, `src/prisma/prisma.module.ts`.

**Hợp đồng tạo ra:** model `AnalyticsMessage` (`messageId` PK) và `ReadState` (PK kép `(roomId, userId)`); `PrismaService` (extends `PrismaClient`, `@Global` module).

### Hai bảng, và vì sao khoá chính chính là cơ chế chống trùng

```prisma
model AnalyticsMessage {   // mỗi dòng = một message.created
  messageId String @id     // khoá chính  ⇒  INSERT idempotent
  roomId, senderId String
  createdAt DateTime
  @@index([roomId, createdAt, messageId])   // phục vụ đếm/unread theo phòng
}

model ReadState {          // mỗi dòng = con trỏ của một thành viên trong một phòng
  roomId, userId String
  lastReadMessageId        String
  lastReadMessageCreatedAt DateTime
  readAt                   DateTime
  @@id([roomId, userId])   // khoá chính kép ⇒ mỗi (phòng, người) đúng MỘT dòng
}
```

- **Khoá chính là cơ chế chống trùng:** `messageId` unique ⇒ cùng một `message.created` tới hai lần chỉ tạo một dòng; `(roomId, userId)` ⇒ chỉ có một con trỏ. Nhờ vậy **không cần bảng `processed_events`** (xem bảng quyết định ở cuối).
- **Index `(roomId, createdAt, messageId)`** khớp đúng thứ tự so sánh mà `unreadCount` dùng.
- **DB riêng** (`analytics_db`): microservice sở hữu dữ liệu của mình, không chọc vào DB của chat-service.

### Bước 1 — Schema

**Tạo file** `analytics-service/prisma/schema.prisma`:

```prisma file=analytics-service/prisma/schema.prisma
generator client {
  provider = "prisma-client-js"
}

datasource db {
  provider = "postgresql"
  url      = env("DATABASE_URL")
}

// One row per message.created event. The primary key makes the insert idempotent.
model AnalyticsMessage {
  messageId String   @id
  roomId    String
  senderId  String
  createdAt DateTime

  @@index([roomId, createdAt, messageId])
}

// "Read up to message X" pointer, one per member per room. Only ever moves forward
// (see AnalyticsRepository.recordRead).
model ReadState {
  roomId                   String
  userId                   String
  lastReadMessageId        String
  lastReadMessageCreatedAt DateTime
  readAt                   DateTime

  @@id([roomId, userId])
}
```

### Bước 2 — Migration viết thẳng thành file

Thông thường bạn chạy `prisma migrate dev` và Prisma sinh thư mục `<giờ>_init`. Để **tái lập được** (mỗi người một tên thư mục là không chấp nhận được), ta **viết sẵn** file đúng như Prisma sẽ sinh, rồi áp bằng `migrate deploy`:

**Tạo file** `analytics-service/prisma/migrations/20261202000000_init/migration.sql`:

```sql file=analytics-service/prisma/migrations/20261202000000_init/migration.sql
-- CreateTable
CREATE TABLE "AnalyticsMessage" (
    "messageId" TEXT NOT NULL,
    "roomId" TEXT NOT NULL,
    "senderId" TEXT NOT NULL,
    "createdAt" TIMESTAMP(3) NOT NULL,

    CONSTRAINT "AnalyticsMessage_pkey" PRIMARY KEY ("messageId")
);

-- CreateTable
CREATE TABLE "ReadState" (
    "roomId" TEXT NOT NULL,
    "userId" TEXT NOT NULL,
    "lastReadMessageId" TEXT NOT NULL,
    "lastReadMessageCreatedAt" TIMESTAMP(3) NOT NULL,
    "readAt" TIMESTAMP(3) NOT NULL,

    CONSTRAINT "ReadState_pkey" PRIMARY KEY ("roomId","userId")
);

-- CreateIndex
CREATE INDEX "AnalyticsMessage_roomId_createdAt_messageId_idx" ON "AnalyticsMessage"("roomId", "createdAt", "messageId");
```

**Tạo file** `analytics-service/prisma/migrations/migration_lock.toml`:

```toml file=analytics-service/prisma/migrations/migration_lock.toml noeol
# Please do not edit this file manually
# It should be added in your version-control system (i.e. Git)
provider = "postgresql"
```

`migration_lock.toml` **không có dấu xuống dòng cuối** (Prisma sinh đúng như vậy) — vì thế khối ở trên có cờ `noeol`.

### Bước 3 — `PrismaService` và module

**Tạo file** `analytics-service/src/prisma/prisma.service.ts`:

```typescript file=analytics-service/src/prisma/prisma.service.ts
import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { PrismaClient } from '@prisma/client';

@Injectable()
export class PrismaService extends PrismaClient implements OnModuleInit, OnModuleDestroy {
  async onModuleInit() {
    await this.$connect();
  }

  async onModuleDestroy() {
    await this.$disconnect();
  }
}
```

**Tạo file** `analytics-service/src/prisma/prisma.module.ts`:

```typescript file=analytics-service/src/prisma/prisma.module.ts
import { Global, Module } from '@nestjs/common';
import { PrismaService } from './prisma.service';

@Global()
@Module({
  providers: [PrismaService],
  exports: [PrismaService],
})
export class PrismaModule {}
```

`PrismaService` kết nối khi module khởi động (`onModuleInit`) và ngắt khi tắt (`onModuleDestroy`) — shutdown sạch không để lại connection. `@Global()` để một client duy nhất, một connection pool, không phải import lặp.

### Bước 4 — Áp migration, sinh client, và **chứng minh migration khớp schema**

```bash run cwd=analytics-service match="1 migration found|Applying migration|No pending migrations"
npx prisma generate
npm run prisma:migrate:test
```

Vì migration được viết tay, ta phải chứng minh nó **khớp** `schema.prisma`: so sánh DB sau khi áp migration với schema — không được có sai khác (`--exit-code` trả `0` khi không khác, `2` khi khác):

```bash run cwd=analytics-service match="No difference detected"
set -a; . ./.env.test; set +a
npx prisma migrate diff --from-url "$DATABASE_URL" --to-schema-datamodel prisma/schema.prisma --exit-code
```

```bash run cwd=analytics-service
npx tsc --noEmit
```

### Bước 5 — Commit

```bash run
git add -A && git commit -qm "feat(analytics-service): Prisma schema, hand-written migration and PrismaService"
```

### ⚠ Lỗi hay gặp: dùng `prisma migrate dev` thay vì migration viết tay

- **Triệu chứng.** Thư mục migration của bạn có tên khác (`20261215093012_init`) so với commit gốc; hai người làm theo plan nhận hai tên khác nhau, và `migrate deploy` trên máy người thứ ba thấy "migration lạ".
- **Nguyên nhân gốc.** `prisma migrate dev` đặt tên thư mục theo **giờ hiện tại** ⇒ không tái lập được.
- **Các phương án.** **A.** `migrate dev` mỗi người một lần (đơn giản, không tái lập). **B.** Viết sẵn file migration với tên cố định rồi `migrate deploy` (tái lập; nhược: phải chắc nó khớp schema). **C.** `prisma db push` (không có lịch sử migration — không dùng cho dịch vụ có DB thật).
- **Chọn gì & vì sao.** **B**, kèm bước kiểm `migrate diff` để bù nhược điểm "viết tay có thể lệch".
- **Cách sửa.** Hai khối `file=` ở Bước 2.
- **Cách kiểm chứng.** Lệnh `migrate diff … --exit-code` ở Bước 4 in `No difference detected`.

## Task 6: `parseEvent` — kiểm tra event ở "cửa vào"

**Mục tiêu.** Một hàm thuần `parseEvent(Buffer)` trả `{ ok: true, event }` hoặc `{ ok: false, reason }` cho **hai loại event** (`message.created`, `message.read`). **Vì sao ở lúc này:** consumer (Task 9) phải biết một message là *hỏng vĩnh viễn* (đẩy thẳng vào DLQ, không retry) hay là *lỗi xử lý tạm thời* (retry); `parseEvent` là nơi phân biệt hai trường hợp đó. Và repository (Task 7) **tin** dữ liệu đã được kiểm tra.

**File:** Tạo `analytics-service/src/events/event.schema.spec.ts`, `src/events/event.schema.ts`.

**Hợp đồng tạo ra:** `parseEvent(content: Buffer): ParseResult` với `reason ∈ { 'invalid-json', 'invalid-schema', 'unsupported-version' }`; các kiểu `MessageCreatedEvent`, `MessageReadEvent`, `AnalyticsEvent`.

Cùng kiểu kết quả `{ ok, … } | { ok: false, reason }` như Phase 6, nhưng xử lý **hai loại event** và **chặt hơn ở ngày giờ**.

### Bước 1 — Viết test trước (RED)

Test kiểm: chấp nhận cả hai loại event; **bỏ qua field thừa** (`message.created` thật có `preview`, `recipientIds` dành cho notification — analytics không dùng nhưng không được từ chối); JSON hỏng; payload không phải object; `type` lạ; phân biệt `version: 2` (số, *không hỗ trợ*) với `version: '1'` (sai kiểu, *schema hỏng*); các field thiếu/sai; và ngày giờ **không đúng ISO-UTC**.

**Tạo file** `analytics-service/src/events/event.schema.spec.ts`:

```typescript file=analytics-service/src/events/event.schema.spec.ts
import { parseEvent } from './event.schema';

const iso = '2026-12-01T10:00:00.123Z';

const created = () => ({
  eventId: 'e1',
  type: 'message.created',
  version: 1,
  occurredAt: iso,
  correlationId: 'corr-1',
  data: { messageId: 'm1', roomId: 'r1', senderId: 's1', createdAt: iso },
});

const read = () => ({
  eventId: 'e2',
  type: 'message.read',
  version: 1,
  occurredAt: iso,
  correlationId: 'corr-2',
  data: { roomId: 'r1', userId: 'u1', messageId: 'm1', messageCreatedAt: iso, readAt: iso },
});

const buf = (v: unknown) => Buffer.from(JSON.stringify(v));

describe('parseEvent', () => {
  it('accepts message.created and message.read', () => {
    expect(parseEvent(buf(created()))).toMatchObject({ ok: true, event: { type: 'message.created' } });
    expect(parseEvent(buf(read()))).toMatchObject({ ok: true, event: { type: 'message.read' } });
  });

  it('ignores extra fields (producers may add data additively)', () => {
    const e = created();
    (e.data as Record<string, unknown>).preview = 'hello';
    (e.data as Record<string, unknown>).recipientIds = ['u1'];
    expect(parseEvent(buf(e)).ok).toBe(true);
  });

  it('rejects invalid json', () => {
    expect(parseEvent(Buffer.from('{nope'))).toEqual({ ok: false, reason: 'invalid-json' });
  });

  it.each([null, 'x', 42, []])('rejects a non-object payload %p', (v) => {
    expect(parseEvent(buf(v))).toEqual({ ok: false, reason: 'invalid-schema' });
  });

  it('rejects an unknown type', () => {
    expect(parseEvent(buf({ ...created(), type: 'message.deleted' }))).toEqual({
      ok: false,
      reason: 'invalid-schema',
    });
  });

  it('distinguishes an unsupported numeric version from a missing one', () => {
    expect(parseEvent(buf({ ...created(), version: 2 }))).toEqual({ ok: false, reason: 'unsupported-version' });
    expect(parseEvent(buf({ ...created(), version: '1' }))).toEqual({ ok: false, reason: 'invalid-schema' });
  });

  it.each([
    ['eventId', (e: any) => delete e.eventId],
    ['correlationId charset', (e: any) => (e.correlationId = 'bad id\n')],
    ['data.messageId', (e: any) => delete e.data.messageId],
    ['data.createdAt not ISO', (e: any) => (e.data.createdAt = '2026-12-01 10:00:00')],
    ['data.createdAt with offset', (e: any) => (e.data.createdAt = '2026-12-01T10:00:00.123+07:00')],
    ['data missing', (e: any) => delete e.data],
  ])('rejects message.created with bad %s', (_name, mutate) => {
    const e: any = created();
    mutate(e);
    expect(parseEvent(buf(e))).toEqual({ ok: false, reason: 'invalid-schema' });
  });

  it.each([
    ['data.userId', (e: any) => delete e.data.userId],
    ['data.messageCreatedAt', (e: any) => (e.data.messageCreatedAt = 'yesterday')],
    ['data.readAt', (e: any) => (e.data.readAt = 123)],
  ])('rejects message.read with bad %s', (_name, mutate) => {
    const e: any = read();
    mutate(e);
    expect(parseEvent(buf(e))).toEqual({ ok: false, reason: 'invalid-schema' });
  });
});
```

```bash run cwd=analytics-service expect=fail match="Cannot find module './event.schema'"
npx jest src/events
```

### Bước 2 — Viết code (GREEN)

**Tạo file** `analytics-service/src/events/event.schema.ts`:

```typescript file=analytics-service/src/events/event.schema.ts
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
    createdAt: string;
  };
}

export interface MessageReadEvent {
  eventId: string;
  type: 'message.read';
  version: 1;
  occurredAt: string;
  correlationId: string;
  data: {
    roomId: string;
    userId: string;
    messageId: string;
    messageCreatedAt: string;
    readAt: string;
  };
}

export type AnalyticsEvent = MessageCreatedEvent | MessageReadEvent;

export type ParseResult =
  | { ok: true; event: AnalyticsEvent }
  | { ok: false; reason: 'invalid-json' | 'invalid-schema' | 'unsupported-version' };

const isNonEmptyString = (v: unknown): v is string => typeof v === 'string' && v.length > 0;
// Strict ISO-8601 UTC with milliseconds, i.e. what Date#toISOString() produces. Anything else
// could be parsed differently by Postgres than by JS and corrupt the ordering.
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

  if (e.type !== 'message.created' && e.type !== 'message.read') {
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
    e.type === 'message.created'
      ? isNonEmptyString(data.messageId) &&
        isNonEmptyString(data.roomId) &&
        isNonEmptyString(data.senderId) &&
        isIsoDate(data.createdAt)
      : isNonEmptyString(data.roomId) &&
        isNonEmptyString(data.userId) &&
        isNonEmptyString(data.messageId) &&
        isIsoDate(data.messageCreatedAt) &&
        isIsoDate(data.readAt);

  return dataOk ? { ok: true, event: raw as AnalyticsEvent } : { ok: false, reason: 'invalid-schema' };
}
```

**Vì sao ngày giờ chỉ được đúng một định dạng — nghiêm đến vậy?**

1. *Nghĩa là gì:* regex `ISO_UTC` chỉ chấp nhận `2026-12-02T10:00:00.123Z` (UTC, có mili-giây, có `Z`) — đúng cái `Date#toISOString()` sinh ra; thêm `Date.parse(...)` không `NaN` để loại ngày vô lý (`2026-13-45T…`).
2. *Vì sao cần:* các chuỗi này được **đưa thẳng vào SQL để so sánh thứ tự** (Task 7). Nếu cho phép định dạng khác (múi giờ `+07:00`, thiếu mili-giây, `12/02/2026`), JavaScript và Postgres có thể **hiểu khác nhau** ⇒ thứ tự sai ⇒ con trỏ hỏng *một cách âm thầm* (không lỗi, chỉ sai dữ liệu).
3. *Vì sao chọn cách này:* **nghiêm ở cửa vào** để khỏi phải đoán ở phía sau. Phương án khác — chấp nhận mọi định dạng rồi chuẩn hoá — cần một thư viện ngày giờ và vẫn phải quyết định "ngày không có múi giờ là múi nào".
4. *Hoạt động thế nào:* event vi phạm ⇒ `invalid-schema` ⇒ consumer đẩy thẳng vào DLQ kèm `x-reason`; không retry vì thử lại bao nhiêu lần cũng sai.

Các điểm nhỏ khác: `correlationId` cũng được kiểm bằng regex an toàn `[A-Za-z0-9._-]{1,128}` ngay ở schema (analytics-service không tin ai, vì id này đi vào log); `e.version !== 1` tách `unsupported-version` (số khác 1) khỏi `invalid-schema` (không phải số); field thừa **không** bị từ chối — đó là điều kiện để thay đổi *additive* của producer an toàn.

```bash run cwd=analytics-service match="Tests:\s+\d+ passed"
npx jest src/events && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(analytics-service): validate message.created and message.read events"
```

## Task 7: `AnalyticsRepository` — con trỏ đọc **chỉ tiến**

**Mục tiêu.** Lớp truy cập dữ liệu với ba hàm: `recordMessageCreated`, `recordRead`, `getRoomStats`. Mọi thao tác ghi **idempotent** và **không phụ thuộc thứ tự**. **Vì sao ở lúc này:** đã có bảng (Task 5) và event đã được kiểm tra (Task 6); consumer (Task 9) chỉ việc gọi hai hàm `record*`.

**File:** Tạo `analytics-service/src/analytics/analytics.repository.spec.ts`, `src/analytics/analytics.repository.ts`, `test/db-cleanup.ts`.

**Hợp đồng tạo ra:**

- `recordMessageCreated({ messageId, roomId, senderId, createdAt })` — insert nếu chưa có.
- `recordRead({ roomId, userId, messageId, messageCreatedAt, readAt })` — đưa con trỏ **tiến** tới tin đó, **không bao giờ lùi**.
- `getRoomStats(roomId) → { roomId, messageCount, lastMessageAt, readers: [{ userId, lastReadMessageId, readAt, unreadCount }] }`.

**Đây là trái tim của Phase 7.**

### Bước 1 — Viết test trước (RED)

Bộ test chạy trên **Postgres thật** và dựng đúng các tình huống mà bản "ngây thơ" làm sai:

| Test | Chứng minh điều gì |
|---|---|
| tạo con trỏ ở lần đọc đầu; tiến tới tin mới hơn | đường hạnh phúc |
| **tin cũ hơn đến muộn bị bỏ qua** | lỗi last-write-wins kinh điển |
| tin cũ hơn nhưng **`readAt` mới hơn** vẫn không thắng | khoá so sánh là vị trí tin, không phải `readAt` |
| replay cùng vị trí là no-op, **giữ `readAt` lần đầu** | idempotent |
| hai tin **cùng `createdAt`**: phá hoà bằng `messageId` | thứ tự toàn phần |
| mỗi (người, phòng) một con trỏ riêng | cô lập |
| **40 lần đọc xáo trộn, chạy đồng thời → con trỏ cuối là tin mới nhất** | an toàn khi song song |
| `getRoomStats`: đếm tin, `unreadCount` bỏ tin của chính mình, tie-break theo id | thống kê |

`test/db-cleanup.ts` xoá hai bảng trước mỗi test (thứ tự không quan trọng vì không có khoá ngoại):

**Tạo file** `analytics-service/test/db-cleanup.ts`:

```typescript file=analytics-service/test/db-cleanup.ts
import { PrismaService } from '../src/prisma/prisma.service';

export async function cleanDatabase(prisma: PrismaService): Promise<void> {
  await prisma.readState.deleteMany();
  await prisma.analyticsMessage.deleteMany();
}
```

**Tạo file** `analytics-service/src/analytics/analytics.repository.spec.ts`:

```typescript file=analytics-service/src/analytics/analytics.repository.spec.ts
import { Test, TestingModule } from '@nestjs/testing';
import { PrismaService } from '../prisma/prisma.service';
import { AnalyticsRepository } from './analytics.repository';
import { cleanDatabase } from '../../test/db-cleanup';

const T0 = Date.parse('2026-12-01T10:00:00.000Z');
const at = (offsetMs: number) => new Date(T0 + offsetMs).toISOString();

describe('AnalyticsRepository', () => {
  let moduleRef: TestingModule;
  let prisma: PrismaService;
  let repo: AnalyticsRepository;

  beforeAll(async () => {
    moduleRef = await Test.createTestingModule({ providers: [PrismaService, AnalyticsRepository] }).compile();
    await moduleRef.init();
    prisma = moduleRef.get(PrismaService);
    repo = moduleRef.get(AnalyticsRepository);
  });

  afterAll(async () => {
    await moduleRef.close();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });

  const msg = (id: string, offsetMs: number, senderId = 'sender', roomId = 'r1') => ({
    messageId: id,
    roomId,
    senderId,
    createdAt: at(offsetMs),
  });
  const read = (id: string, offsetMs: number, readAtOffsetMs = offsetMs + 1000, userId = 'u1', roomId = 'r1') => ({
    roomId,
    userId,
    messageId: id,
    messageCreatedAt: at(offsetMs),
    readAt: at(readAtOffsetMs),
  });
  const state = (userId = 'u1', roomId = 'r1') =>
    prisma.readState.findUnique({ where: { roomId_userId: { roomId, userId } } });

  describe('recordMessageCreated', () => {
    it('stores the message once even when the same event is replayed', async () => {
      await repo.recordMessageCreated(msg('m1', 0));
      await repo.recordMessageCreated(msg('m1', 0));
      await Promise.all([repo.recordMessageCreated(msg('m1', 0)), repo.recordMessageCreated(msg('m1', 0))]);

      expect(await prisma.analyticsMessage.count()).toBe(1);
      const row = await prisma.analyticsMessage.findUniqueOrThrow({ where: { messageId: 'm1' } });
      expect(row.createdAt.toISOString()).toBe(at(0));
    });
  });

  describe('recordRead: the pointer only moves forward', () => {
    it('creates the pointer on the first read', async () => {
      await repo.recordRead(read('m5', 5000));

      const row = await state();
      expect(row?.lastReadMessageId).toBe('m5');
      expect(row?.lastReadMessageCreatedAt.toISOString()).toBe(at(5000));
      expect(row?.readAt.toISOString()).toBe(at(6000));
    });

    it('advances to a later message', async () => {
      await repo.recordRead(read('m1', 1000));
      await repo.recordRead(read('m2', 2000));

      expect((await state())?.lastReadMessageId).toBe('m2');
    });

    it('ignores an earlier message arriving late (the classic last-write-wins bug)', async () => {
      await repo.recordRead(read('m9', 9000));
      await repo.recordRead(read('m3', 3000));

      const row = await state();
      expect(row?.lastReadMessageId).toBe('m9');
      expect(row?.readAt.toISOString()).toBe(at(10000));
    });

    it('does not let a later readAt of an older message win: ordering is by message position', async () => {
      await repo.recordRead(read('m9', 9000, 9100));
      // Read of an OLDER message that happens to carry a LATER readAt (clock skew, slow client).
      await repo.recordRead(read('m3', 3000, 99000));

      expect((await state())?.lastReadMessageId).toBe('m9');
    });

    it('is a no-op for a replay of the same position and keeps the first readAt', async () => {
      await repo.recordRead(read('m4', 4000, 4100));
      await repo.recordRead(read('m4', 4000, 8800));

      expect((await state())?.readAt.toISOString()).toBe(at(4100));
    });

    it('breaks a tie on identical createdAt by message id', async () => {
      await repo.recordRead(read('a', 7000));
      await repo.recordRead(read('b', 7000));
      expect((await state())?.lastReadMessageId).toBe('b');

      await repo.recordRead(read('a', 7000));
      expect((await state())?.lastReadMessageId).toBe('b');
    });

    it('keeps one pointer per user and per room', async () => {
      await repo.recordRead(read('m1', 1000, 1100, 'u1', 'r1'));
      await repo.recordRead(read('m2', 2000, 2100, 'u2', 'r1'));
      await repo.recordRead(read('m3', 3000, 3100, 'u1', 'r2'));

      expect((await state('u1', 'r1'))?.lastReadMessageId).toBe('m1');
      expect((await state('u2', 'r1'))?.lastReadMessageId).toBe('m2');
      expect((await state('u1', 'r2'))?.lastReadMessageId).toBe('m3');
    });

    it('ends at the newest position when many reads are processed concurrently in any order', async () => {
      const ids = Array.from({ length: 40 }, (_, i) => i);
      const shuffled = [...ids].sort(() => Math.random() - 0.5);

      await Promise.all(shuffled.map((i) => repo.recordRead(read(`m${String(i).padStart(2, '0')}`, i * 1000))));

      const row = await state();
      expect(row?.lastReadMessageId).toBe('m39');
      expect(row?.lastReadMessageCreatedAt.toISOString()).toBe(at(39000));
    });
  });

  describe('getRoomStats', () => {
    it('returns zeros for an unknown room', async () => {
      expect(await repo.getRoomStats('nope')).toEqual({
        roomId: 'nope',
        messageCount: 0,
        lastMessageAt: null,
        readers: [],
      });
    });

    it('counts messages and computes unread per reader, excluding their own messages', async () => {
      // u1 sent m1 and m4; u2 sent m2 and m3.
      await repo.recordMessageCreated(msg('m1', 1000, 'u1'));
      await repo.recordMessageCreated(msg('m2', 2000, 'u2'));
      await repo.recordMessageCreated(msg('m3', 3000, 'u2'));
      await repo.recordMessageCreated(msg('m4', 4000, 'u1'));
      await repo.recordMessageCreated(msg('x', 500, 'u2', 'other-room'));
      await repo.recordRead(read('m2', 2000, 2500, 'u1')); // u1 read up to m2 -> unread from others: m3
      await repo.recordRead(read('m4', 4000, 4500, 'u2')); // u2 read everything

      const stats = await repo.getRoomStats('r1');

      expect(stats.messageCount).toBe(4);
      expect(stats.lastMessageAt).toBe(at(4000));
      const byUser = Object.fromEntries(stats.readers.map((r) => [r.userId, r]));
      expect(byUser.u1).toEqual({ userId: 'u1', lastReadMessageId: 'm2', readAt: at(2500), unreadCount: 1 });
      expect(byUser.u2).toEqual({ userId: 'u2', lastReadMessageId: 'm4', readAt: at(4500), unreadCount: 0 });
    });

    it('counts a message with the same createdAt but a greater id as unread', async () => {
      await repo.recordMessageCreated(msg('a', 1000, 'other'));
      await repo.recordMessageCreated(msg('b', 1000, 'other'));
      await repo.recordRead(read('a', 1000, 1100, 'u1'));

      expect((await repo.getRoomStats('r1')).readers[0].unreadCount).toBe(1);
    });
  });
});
```

```bash run cwd=analytics-service expect=fail match="Cannot find module './analytics.repository'"
npx jest src/analytics
```

### Bước 2 — Viết code (GREEN)

**Tạo file** `analytics-service/src/analytics/analytics.repository.ts`:

```typescript file=analytics-service/src/analytics/analytics.repository.ts
import { Injectable } from '@nestjs/common';
import { PrismaService } from '../prisma/prisma.service';

export interface MessageRecord {
  messageId: string;
  roomId: string;
  senderId: string;
  /** ISO-8601 UTC (Date#toISOString). */
  createdAt: string;
}

export interface ReadRecord {
  roomId: string;
  userId: string;
  messageId: string;
  /** Position of the message that was read. This, not readAt, orders reads. */
  messageCreatedAt: string;
  readAt: string;
}

export interface RoomStats {
  roomId: string;
  messageCount: number;
  lastMessageAt: string | null;
  readers: Array<{ userId: string; lastReadMessageId: string; readAt: string; unreadCount: number }>;
}

/**
 * Every write here is idempotent AND order-independent, so the consumer may process events
 * concurrently, out of order, and more than once. No dedupe table, no application-side locks.
 *
 * Timestamps cross the SQL boundary as ISO strings cast to `timestamp(3)`: the column stores
 * the UTC wall time (as Prisma does), and the cast drops the trailing Z instead of applying
 * the session time zone.
 */
@Injectable()
export class AnalyticsRepository {
  constructor(private readonly prisma: PrismaService) {}

  /** Insert-if-absent: a replayed message.created changes nothing. */
  async recordMessageCreated(m: MessageRecord): Promise<void> {
    await this.prisma.$executeRaw`
      INSERT INTO "AnalyticsMessage" ("messageId", "roomId", "senderId", "createdAt")
      VALUES (${m.messageId}, ${m.roomId}, ${m.senderId}, ${m.createdAt}::timestamp(3))
      ON CONFLICT ("messageId") DO NOTHING`;
  }

  /**
   * Moves the member's "read up to" pointer forward, never back. One atomic statement: the
   * WHERE of the DO UPDATE is evaluated against the row version the statement holds the lock
   * on, so two concurrent reads cannot overwrite each other with the older one. Equal
   * positions are a no-op (the first readAt is kept), which also makes replays harmless.
   */
  async recordRead(r: ReadRecord): Promise<void> {
    await this.prisma.$executeRaw`
      INSERT INTO "ReadState"
        ("roomId", "userId", "lastReadMessageId", "lastReadMessageCreatedAt", "readAt")
      VALUES
        (${r.roomId}, ${r.userId}, ${r.messageId}, ${r.messageCreatedAt}::timestamp(3), ${r.readAt}::timestamp(3))
      ON CONFLICT ("roomId", "userId") DO UPDATE SET
        "lastReadMessageId" = EXCLUDED."lastReadMessageId",
        "lastReadMessageCreatedAt" = EXCLUDED."lastReadMessageCreatedAt",
        "readAt" = EXCLUDED."readAt"
      WHERE ("ReadState"."lastReadMessageCreatedAt", "ReadState"."lastReadMessageId")
          < (EXCLUDED."lastReadMessageCreatedAt", EXCLUDED."lastReadMessageId")`;
  }

  async getRoomStats(roomId: string): Promise<RoomStats> {
    const [messageCount, newest, states] = await Promise.all([
      this.prisma.analyticsMessage.count({ where: { roomId } }),
      this.prisma.analyticsMessage.aggregate({ where: { roomId }, _max: { createdAt: true } }),
      this.prisma.readState.findMany({ where: { roomId }, orderBy: { userId: 'asc' } }),
    ]);

    const readers = await Promise.all(
      states.map(async (s) => ({
        userId: s.userId,
        lastReadMessageId: s.lastReadMessageId,
        readAt: s.readAt.toISOString(),
        // Messages from other people that sit after the pointer, same ordering as recordRead.
        unreadCount: await this.prisma.analyticsMessage.count({
          where: {
            roomId,
            senderId: { not: s.userId },
            OR: [
              { createdAt: { gt: s.lastReadMessageCreatedAt } },
              { createdAt: s.lastReadMessageCreatedAt, messageId: { gt: s.lastReadMessageId } },
            ],
          },
        }),
      })),
    );

    return {
      roomId,
      messageCount,
      lastMessageAt: newest._max.createdAt?.toISOString() ?? null,
      readers,
    };
  }
}
```

#### 2.1 `recordMessageCreated` — insert-if-absent

```sql
INSERT INTO "AnalyticsMessage" ("messageId","roomId","senderId","createdAt")
VALUES (…)
ON CONFLICT ("messageId") DO NOTHING
```

Đã có `messageId` đó rồi thì **không làm gì**. Nhận event hai lần, ba lần, hay hai lần *đồng thời* (test dùng `Promise.all`) vẫn chỉ một dòng. Không phải `SELECT` rồi `INSERT` (có race) mà để **khoá chính** quyết định.

#### 2.2 `recordRead` — một câu SQL atomic, chỉ tiến

```sql
INSERT INTO "ReadState" ("roomId","userId","lastReadMessageId","lastReadMessageCreatedAt","readAt")
VALUES (…)
ON CONFLICT ("roomId","userId") DO UPDATE SET
  "lastReadMessageId" = EXCLUDED."lastReadMessageId",
  "lastReadMessageCreatedAt" = EXCLUDED."lastReadMessageCreatedAt",
  "readAt" = EXCLUDED."readAt"
WHERE ("ReadState"."lastReadMessageCreatedAt","ReadState"."lastReadMessageId")
    < (EXCLUDED."lastReadMessageCreatedAt", EXCLUDED."lastReadMessageId")
```

| Phần | Nghĩa |
|---|---|
| `INSERT … VALUES` | Chưa có con trỏ ⇒ tạo mới |
| `ON CONFLICT (roomId, userId) DO UPDATE` | Đã có con trỏ ⇒ thử cập nhật |
| `EXCLUDED.x` | Giá trị **mới** mà ta đang cố ghi |
| `ReadState.x` | Giá trị **cũ** đang nằm trong bảng |
| `WHERE (cũ) < (mới)` | **Chỉ cập nhật nếu vị trí cũ nhỏ hơn vị trí mới** — so sánh bộ `(createdAt, id)` theo thứ tự từ điển |

| Tình huống | Kết quả |
|---|---|
| Chưa có con trỏ | Tạo mới |
| Đọc tới tin **mới hơn** con trỏ | `cũ < mới` đúng ⇒ cập nhật |
| Đọc tới tin **cũ hơn** (event đến muộn) | `cũ < mới` sai ⇒ **bỏ qua** (con trỏ không lùi) |
| Replay đúng vị trí đã có | `cũ < mới` sai (bằng nhau) ⇒ bỏ qua; **giữ `readAt` của lần đầu** |
| Tin cũ hơn nhưng `readAt` mới hơn | Vẫn bị bỏ qua (so vị trí, không so `readAt`) |
| Hai tin cùng `createdAt` | `messageId` phá hoà |

**Vì sao *một câu SQL* chứ không "đọc – so sánh – ghi" trong code?**

```
Cách SAI (race):
   Worker A: SELECT con trỏ → #50
   Worker B: SELECT con trỏ → #50
   Worker A: #80 > #50 → UPDATE ghi #80
   Worker B: #60 > #50 → UPDATE ghi #60      ← ghi đè #80 bằng #60!  (A và B đọc cùng giá trị cũ)
```

Với câu SQL trên, điều kiện `WHERE` được kiểm **bên trong cùng một câu lệnh**, ngay lúc Postgres giữ khoá dòng. Khi hai câu chạy đồng thời trên cùng dòng, câu thứ hai **chờ** câu thứ nhất xong rồi đánh giá `WHERE` trên *phiên bản dòng mới nhất* (đây là hành vi của `ON CONFLICT DO UPDATE` ở mức cô lập mặc định `READ COMMITTED`) ⇒ thấy `#80` ⇒ từ chối `#60`. Không cần khoá ở tầng ứng dụng, không cần transaction `SERIALIZABLE`, không cần bảng dedupe.

| Phương án | Ưu | Nhược |
|---|---|---|
| **A. Đọc–so sánh–ghi trong app** | Dễ hiểu | **Race** (sơ đồ trên). Không chấp nhận được khi consumer song song. |
| **B. `SELECT … FOR UPDATE` trong transaction / `SERIALIZABLE`** | Đúng | Nhiều round-trip, giữ khoá lâu, phải xử lý retry khi xung đột; phức tạp hơn nhiều. |
| **C. Bảng dedupe `processed_events`** | Chống *trùng* | **Không** chống *đảo thứ tự*; còn có thể lệch với side-effect. |
| **D. Một câu `INSERT … ON CONFLICT DO UPDATE … WHERE` (đã chọn)** | Atomic ở DB, một round-trip, idempotent, không phụ thuộc thứ tự | Phải viết SQL thô (`$executeRaw`) vì `upsert()` của Prisma không biểu diễn được phần `WHERE`. |

Tham số được chèn bằng `${…}` bên trong **template tag** `$executeRaw` nên Prisma tự **tham số hoá** (chống SQL injection) — không bao giờ nối chuỗi.

#### 2.3 Vì sao ép kiểu `::timestamp(3)`?

Ngày giờ vào SQL dưới dạng chuỗi ISO có `Z`, rồi ép bằng `${…}::timestamp(3)`. Cột là `TIMESTAMP(3)` **không có múi giờ** (Prisma lưu giờ UTC "trần"). Phép ép `::timestamp` (không `tz`) **bỏ phần `Z`** mà *không* áp múi giờ của session Postgres, nên giờ UTC được lưu nguyên. Bạn có thể tự kiểm: với session đặt múi giờ `Asia/Ho_Chi_Minh` (UTC+7), ép qua `timestamptz` sẽ **lệch 7 giờ**, còn ép thẳng thì không:

```bash run match="10:00:00.123\|2026-12-01 17:00:00.123"
PGPASSWORD=postgres psql -h localhost -p 5432 -U postgres -d analytics_test -Atc \
  "SET TIME ZONE 'Asia/Ho_Chi_Minh'; SELECT '2026-12-01T10:00:00.123Z'::timestamp(3) || '|' || ('2026-12-01T10:00:00.123Z'::timestamptz)::timestamp(3)"
```

Kết hợp với Task 6 (chỉ nhận đúng ISO-UTC) là đủ chặt.

#### 2.4 `getRoomStats` và quy tắc "chưa đọc"

Ba truy vấn chạy song song (`Promise.all`): đếm tin, `createdAt` lớn nhất, các `ReadState` của phòng. Với mỗi người đọc, đếm `unreadCount`:

```typescript
where: {
  roomId,
  senderId: { not: s.userId },                       // tin của chính mình không tính là chưa đọc
  OR: [
    { createdAt: { gt: s.lastReadMessageCreatedAt } },                                  // sau con trỏ theo thời gian
    { createdAt: s.lastReadMessageCreatedAt, messageId: { gt: s.lastReadMessageId } },  // cùng thời điểm: theo id
  ],
}
```

Biểu thức `OR` chính là **cùng quy tắc** `(createdAt, messageId) > con trỏ` của `recordRead`, viết lại thành điều kiện Prisma ⇒ "chưa đọc" và "con trỏ" dùng **một thứ tự nhất quán**. Lưu ý: chỉ thành viên **đã từng đọc** mới có dòng `ReadState`, nên người chưa đọc lần nào **không xuất hiện** trong `readers` (xem "Giới hạn đã biết").

```bash run cwd=analytics-service match="Tests:\s+\d+ passed"
npx jest src/analytics && npx tsc --noEmit
```

### Bước 3 — **Mutation check**: chứng minh test thật sự bảo vệ hành vi

Test xanh chưa đủ — phải biết nó **đỏ khi code sai**. Ta tạm xoá mệnh đề `WHERE` của upsert (biến nó thành last-write-wins) và chạy lại test; lệnh dưới **tự khôi phục** file bằng `trap` dù test đỏ:

```bash run cwd=analytics-service expect=fail match="Tests:\s+\d+ failed"
f=src/analytics/analytics.repository.ts
bak="$(mktemp)"; cp "$f" "$bak"; trap 'cp "$bak" "$f"' EXIT
perl -0pi -e 's/\n\s+WHERE \("ReadState".*?EXCLUDED\."lastReadMessageId"\)`/`/s' "$f"
! grep -q 'WHERE ("ReadState"' "$f"
npx jest src/analytics
```

Kỳ vọng: **nhiều test chuyển đỏ** (tin cũ đến muộn, `readAt` mới hơn, replay giữ `readAt`, phá hoà theo id, 40 lần đọc song song…). Xác nhận file đã được khôi phục:

```bash run
grep -q 'WHERE ("ReadState"' analytics-service/src/analytics/analytics.repository.ts && echo "restored"
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "feat(analytics-service): add repository with idempotent inserts and a monotonic read pointer"
```

## Task 8: Topology RabbitMQ — một retry queue, dead-letter qua default exchange

**Mục tiêu.** Hàm `assertTopology(channel, retryTtlMs)` khai báo exchange, ba queue và các `binding`, idempotent. **Vì sao ở lúc này:** consumer (Task 9) cần topology tồn tại; ta test nó riêng trước, trên RabbitMQ thật, đặc biệt tính chất "retry **không** làm consumer khác nhận bản trùng".

**File:** Tạo `analytics-service/test/broker.ts`, `src/broker/topology.spec.ts`, `src/broker/topology.ts`.

**Hợp đồng tạo ra:** hằng số `EXCHANGE = 'chat.events'`, `ROUTING_KEYS`, `WORK_QUEUE = 'analytics.work'`, `RETRY_QUEUE = 'analytics.retry'`, `DLQ = 'analytics.dlq'`, `assertTopology`; helper test `withChannel`, `resetBroker`.

```
exchange chat.events (topic, durable)
   ├─ bind message.created ─┐
   └─ bind message.read ────┴──►  queue analytics.work   (durable)
queue analytics.retry : x-message-ttl = retryTtlMs
                        x-dead-letter-exchange    = ''            (default exchange)
                        x-dead-letter-routing-key = 'analytics.work'
queue analytics.dlq   (durable)
```

So với notification-service (Phase 6):

| | notification | analytics |
|---|---|---|
| Queue làm việc | `notifications.work` (bind `message.created`) | `analytics.work` (bind **cả hai** key) |
| Retry | **3 bậc** (5s / 30s / 5m) | **1 queue** TTL cố định |
| Dead-letter | default exchange | default exchange (**giữ nguyên mẹo này**) |

**Vì sao một retry queue là đủ?** Ở Phase 6, ba bậc backoff dài ra (tới 5 phút) là để *chờ provider webhook hồi phục* — gọi dồn dập sẽ làm provider quá tải. Ở analytics, side-effect là **ghi DB idempotent**; lỗi thường chỉ là DB chập chờn thoáng qua, không cần chờ lâu và tăng dần. (Quyết định này ghi trong ledger P7-R9.)

**Vì sao vẫn dead-letter qua default exchange?** Y hệt lý do Phase 6, giờ trở thành **vấn đề thật**: hai consumer cùng `bind` `message.created`. Nếu analytics dead-letter qua `chat.events` với routing key `message.created`, thì message retry được **phát lại cho mọi queue đang bind key đó** — notification-service sẽ nhận **bản trùng** (và gửi thông báo lần hai). Dead-letter qua default exchange (`''`) với routing key = tên queue đưa message **thẳng** về `analytics.work`, không đi qua `chat.events`.

### Bước 1 — Viết test trước (RED)

Helper dùng chung cho test broker — xoá các queue của service để mỗi test dựng topology từ đầu (`deleteQueue` thất bại làm **đóng channel**, nên mỗi lệnh dùng một channel riêng):

**Tạo file** `analytics-service/test/broker.ts`:

```typescript file=analytics-service/test/broker.ts
import * as amqp from 'amqplib';

export const QUEUES = ['analytics.work', 'analytics.retry', 'analytics.dlq'];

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
    // A failed deleteQueue closes its channel, hence one channel per call.
    await withChannel(url, (ch) => ch.deleteQueue(q).catch(() => undefined));
  }
}
```

Ba test: (1) khai báo đủ queue và **idempotent** (gọi hai lần không lỗi); (2) chỉ nhận `message.created` và `message.read`, **không** nhận `message.deleted`; (3) **một message retry quay về queue làm việc và không tới consumer khác của `chat.events`** — test dựng một "consumer giả" (queue tạm bind `message.created`, đóng vai notification-service), mô phỏng đúng việc consumer làm khi retry (copy vào `analytics.retry`, ack bản gốc), đợi TTL hết, rồi khẳng định queue giả chỉ nhận **đúng một** bản (bản gốc).

**Tạo file** `analytics-service/src/broker/topology.spec.ts`:

```typescript file=analytics-service/src/broker/topology.spec.ts
import * as amqp from 'amqplib';
import { assertTopology, DLQ, EXCHANGE, RETRY_QUEUE, WORK_QUEUE } from './topology';
import { resetBroker, withChannel } from '../../test/broker';

describe('analytics topology', () => {
  const url = process.env.AMQP_URL!;

  beforeEach(() => resetBroker(url));
  afterAll(() => resetBroker(url));

  it('declares every queue and is idempotent', async () => {
    await withChannel(url, async (ch) => {
      await assertTopology(ch, 500);
      await assertTopology(ch, 500);
      for (const q of [WORK_QUEUE, RETRY_QUEUE, DLQ]) {
        await expect(ch.checkQueue(q)).resolves.toBeDefined();
      }
    });
  });

  it('receives message.created and message.read, nothing else', async () => {
    await withChannel(url, async (ch) => {
      await assertTopology(ch, 500);
      for (const key of ['message.created', 'message.read', 'message.deleted']) {
        ch.publish(EXCHANGE, key, Buffer.from(key));
      }
      await ch.waitForConfirms();
      await new Promise((r) => setTimeout(r, 200));
      expect((await ch.checkQueue(WORK_QUEUE)).messageCount).toBe(2);
    });
  });

  it('a retried message returns to the work queue only, never to another consumer of chat.events', async () => {
    const otherUrl = url;
    const connection = await amqp.connect(otherUrl);
    try {
      const ch = await connection.createConfirmChannel();
      await assertTopology(ch, 300);
      // Stand-in for notification-service: its own queue bound to the same routing key.
      await ch.assertQueue('probe.other-consumer', { exclusive: true, autoDelete: true });
      await ch.bindQueue('probe.other-consumer', EXCHANGE, 'message.created');

      ch.publish(EXCHANGE, 'message.created', Buffer.from('once'));
      await ch.waitForConfirms();
      const msg = await waitGet(ch, WORK_QUEUE);
      // Retry the way the consumer does: copy into the retry queue, ack the original.
      ch.sendToQueue(RETRY_QUEUE, msg.content, { persistent: true });
      await ch.waitForConfirms();
      ch.ack(msg);

      await waitGet(ch, WORK_QUEUE); // TTL expired, dead-lettered back into the work queue
      await new Promise((r) => setTimeout(r, 200));
      expect((await ch.checkQueue('probe.other-consumer')).messageCount).toBe(1); // the original only
    } finally {
      await connection.close().catch(() => undefined);
    }
  });
});

async function waitGet(ch: amqp.Channel, queue: string, timeoutMs = 5000): Promise<amqp.GetMessage> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const m = await ch.get(queue, { noAck: false });
    if (m) return m;
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error(`no message on ${queue}`);
}
```

```bash run cwd=analytics-service expect=fail match="Cannot find module './topology'"
npx jest src/broker/topology
```

### Bước 2 — Viết code (GREEN)

**Tạo file** `analytics-service/src/broker/topology.ts`:

```typescript file=analytics-service/src/broker/topology.ts
import { Channel } from 'amqplib';

export const EXCHANGE = 'chat.events';
export const ROUTING_KEYS = ['message.created', 'message.read'] as const;
export const WORK_QUEUE = 'analytics.work';
export const RETRY_QUEUE = 'analytics.retry';
export const DLQ = 'analytics.dlq';

/**
 * Idempotent topology declaration. The retry queue has a fixed TTL and dead-letters through the
 * DEFAULT exchange straight back into the work queue, so other consumers bound to chat.events
 * (notification-service) never receive a retried duplicate.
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

1. *Nghĩa là gì:* `x-message-ttl` làm message trong `analytics.retry` **hết hạn sau `retryTtlMs`**; khi hết hạn broker "dead-letter" nó sang `x-dead-letter-exchange` với `x-dead-letter-routing-key`. Đặt exchange = `''` (default) và key = `analytics.work` ⇒ message tự quay về queue làm việc.
2. *Vì sao cần:* đây là cách **retry bền ở broker** — không có `setTimeout` trong RAM, nên crash/restart service không làm mất lịch retry.
3. *Vì sao chọn cách này:* so với `setTimeout` trong process (mất khi crash) hoặc re-queue ngay (vòng lặp nóng); so với đường vòng qua `chat.events` (nhân bản message cho consumer khác — xem trên).
4. *Hoạt động thế nào:* consumer lỗi ⇒ publish bản sao vào `analytics.retry` rồi ack bản gốc; hết TTL ⇒ broker đẩy về `analytics.work` ⇒ consumer nhận lại. `assertTopology` dùng `assertExchange`/`assertQueue`/`bindQueue` nên **idempotent**.

```bash run cwd=analytics-service match="Tests:\s+\d+ passed"
npx jest src/broker/topology && npx tsc --noEmit
```

### Bước 3 — Thử phá: dead-letter qua `chat.events` (tiêu chí #7 của spec)

Để chắc test thứ ba *thật sự* bảo vệ, tạm đổi dead-letter sang `chat.events` + `message.created` rồi chạy lại — kỳ vọng test **đỏ** vì consumer giả nhận **2** bản thay vì 1 (lệnh tự khôi phục file):

```bash run cwd=analytics-service expect=fail match="Expected: 1\s+Received: 2"
f=src/broker/topology.ts
bak="$(mktemp)"; cp "$f" "$bak"; trap 'cp "$bak" "$f"' EXIT
perl -0pi -e "s/'x-dead-letter-exchange': ''/'x-dead-letter-exchange': EXCHANGE/; s/'x-dead-letter-routing-key': WORK_QUEUE/'x-dead-letter-routing-key': 'message.created'/" "$f"
npx jest src/broker/topology
```

```bash run cwd=analytics-service
grep -q "'x-dead-letter-exchange': ''" src/broker/topology.ts && echo "restored"
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "feat(analytics-service): add broker topology with a single retry queue dead-lettering via the default exchange"
```

## Task 9: `BrokerService`, `AnalyticsConsumer` song song, ráp `AppModule`

**Mục tiêu.** Dịch vụ thật sự **chạy**: kết nối RabbitMQ (tự nối lại), tiêu thụ `analytics.work` với **`prefetch=10`**, gọi repository, retry / DLQ đúng quy tắc, tắt sạch. **Vì sao ở lúc này:** đã có topology (Task 8), repository an toàn với song song (Task 7) và `parseEvent` (Task 6) — đủ mảnh để ráp.

**File:** Tạo `analytics-service/test/harness.ts`, `src/consumer/analytics.consumer.spec.ts`, `src/consumer/analytics.lifecycle.spec.ts`, `src/broker/broker.service.ts`, `src/consumer/analytics.consumer.ts`, `src/app.module.ts`, `src/main.ts`.

**Hợp đồng tạo ra:** `BrokerService` (`onReady(handler)`, `isReady()`, `restart()`), `AnalyticsConsumer`, `AppModule`; `createHarness()` cho test.

### Bước 1 — Viết test trước (RED)

**Harness.** Test của consumer là test *tích hợp thật*: dựng `AppModule` đầy đủ, nối RabbitMQ + Postgres thật. `createHarness()` ghi đè cấu hình (TTL retry 200ms thay vì 10s) và cung cấp các hàm tiện: `publish(event)`, `publishRaw`, `counts()` (số message mỗi queue), `dlqMessages()`, `drained()`:

**Tạo file** `analytics-service/test/harness.ts`:

```typescript file=analytics-service/test/harness.ts
import * as amqp from 'amqplib';
import { randomUUID } from 'crypto';
import { INestApplication } from '@nestjs/common';
import { Test, TestingModule } from '@nestjs/testing';
import { AppModule } from '../src/app.module';
import { AnalyticsConfig, CONFIG, loadConfig } from '../src/config';
import { BrokerService } from '../src/broker/broker.service';
import { PrismaService } from '../src/prisma/prisma.service';
import { AnalyticsRepository } from '../src/analytics/analytics.repository';
import { cleanDatabase } from './db-cleanup';
import { resetBroker, withChannel } from './broker';

export const T0 = Date.parse('2026-12-01T10:00:00.000Z');
export const at = (offsetMs: number) => new Date(T0 + offsetMs).toISOString();

export function createdEvent(o: { messageId?: string; roomId?: string; senderId?: string; offsetMs?: number; eventId?: string } = {}) {
  return {
    eventId: o.eventId ?? randomUUID(),
    type: 'message.created',
    version: 1,
    occurredAt: at(o.offsetMs ?? 0),
    correlationId: 'corr-test',
    data: {
      messageId: o.messageId ?? randomUUID(),
      roomId: o.roomId ?? 'room-1',
      senderId: o.senderId ?? 'sender-1',
      createdAt: at(o.offsetMs ?? 0),
    },
  };
}

export function readEvent(o: { messageId: string; roomId?: string; userId?: string; offsetMs: number; eventId?: string }) {
  return {
    eventId: o.eventId ?? randomUUID(),
    type: 'message.read',
    version: 1,
    occurredAt: at(o.offsetMs),
    correlationId: 'corr-test',
    data: {
      roomId: o.roomId ?? 'room-1',
      userId: o.userId ?? 'reader-1',
      messageId: o.messageId,
      messageCreatedAt: at(o.offsetMs),
      readAt: at(o.offsetMs + 1000),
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
  app: INestApplication;
  url: string;
  config: AnalyticsConfig;
  moduleRef: TestingModule;
  prisma: PrismaService;
  repository: AnalyticsRepository;
  publish(event: { type: string }): Promise<void>;
  publishRaw(routingKey: string, content: Buffer): Promise<void>;
  counts(): Promise<Record<string, number>>;
  dlqMessages(): Promise<amqp.GetMessage[]>;
  /** True once the work queue has no ready and no unacked messages. */
  drained(): Promise<boolean>;
  close(): Promise<void>;
}

export async function createHarness(overrides: Partial<AnalyticsConfig> = {}): Promise<Harness> {
  const url = process.env.AMQP_URL!;
  await resetBroker(url);
  const config: AnalyticsConfig = {
    ...loadConfig({ AMQP_URL: url, INTERNAL_SECRET: process.env.INTERNAL_SECRET! }),
    retryTtlMs: 200,
    reconnectDelayMs: 200,
    ...overrides,
  };

  const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(CONFIG)
    .useValue(config)
    .compile();
  const app = moduleRef.createNestApplication();
  const prisma = moduleRef.get(PrismaService);
  await app.init();
  await cleanDatabase(prisma);
  await app.listen(0, '127.0.0.1');
  const address = app.getHttpServer().address() as { port: number };

  if (config.amqpUrl === url) {
    await waitFor(() => moduleRef.get(BrokerService).isReady());
  }

  const queueCount = (name: string) => withChannel(url, async (ch) => (await ch.checkQueue(name)).messageCount);

  return {
    app,
    url: `http://127.0.0.1:${address.port}`,
    config,
    moduleRef,
    prisma,
    repository: moduleRef.get(AnalyticsRepository),
    publish: (event) => harnessPublish(url, event.type, Buffer.from(JSON.stringify(event))),
    publishRaw: (key, content) => harnessPublish(url, key, content),
    counts: async () => ({
      'analytics.work': await queueCount('analytics.work'),
      'analytics.retry': await queueCount('analytics.retry'),
      'analytics.dlq': await queueCount('analytics.dlq'),
    }),
    dlqMessages: () =>
      withChannel(url, async (ch) => {
        const out: amqp.GetMessage[] = [];
        for (;;) {
          const m = await ch.get('analytics.dlq', { noAck: true });
          if (!m) break;
          out.push(m);
        }
        return out;
      }),
    drained: async () => (await queueCount('analytics.work')) === 0,
    close: async () => {
      await app.close();
      await resetBroker(url);
    },
  };
}

async function harnessPublish(url: string, routingKey: string, content: Buffer): Promise<void> {
  await withChannel(url, async (ch) => {
    await ch.assertExchange('chat.events', 'topic', { durable: true });
    ch.publish('chat.events', routingKey, content, { persistent: true, contentType: 'application/json' });
    await ch.waitForConfirms();
  });
}
```

**Test consumer** (`analytics.consumer.spec.ts`), sáu kịch bản:

1. lưu `message.created` và con trỏ từ broker;
2. **30 event đọc publish theo thứ tự ngược** (mới nhất trước), `prefetch=10` ⇒ con trỏ vẫn kết thúc ở tin mới nhất — bản last-write-wins sẽ kết thúc ở tin cũ nhất;
3. mỗi event giao **3 lần** ⇒ không đếm đôi, giữ `readAt` lần đầu;
4. event hỏng schema ⇒ **DLQ ngay** (`x-reason`), không retry;
5. lỗi DB **tạm thời** (tiêm bằng `jest.spyOn(...).mockImplementation`) ⇒ qua retry queue rồi thành công;
6. lỗi DB **kéo dài** ⇒ DLQ sau `maxAttempts` (`x-reason = retries-exhausted`).

**Tạo file** `analytics-service/src/consumer/analytics.consumer.spec.ts`:

```typescript file=analytics-service/src/consumer/analytics.consumer.spec.ts
import { createdEvent, createHarness, Harness, readEvent, waitFor, at } from '../../test/harness';

describe('AnalyticsConsumer (real RabbitMQ + Postgres)', () => {
  let h: Harness;

  afterEach(async () => {
    jest.restoreAllMocks();
    await h?.close();
  });

  const pointer = async (userId = 'reader-1', roomId = 'room-1') =>
    (await h.prisma.readState.findUnique({ where: { roomId_userId: { roomId, userId } } }))?.lastReadMessageId;

  it('stores message.created and the read pointer from the broker', async () => {
    h = await createHarness();
    await h.publish(createdEvent({ messageId: 'm1', offsetMs: 1000 }));
    await h.publish(readEvent({ messageId: 'm1', offsetMs: 1000 }));

    await waitFor(async () => (await pointer()) === 'm1');
    expect(await h.prisma.analyticsMessage.count()).toBe(1);
  });

  it('ends at the newest read when reads arrive in reverse order and are processed concurrently', async () => {
    h = await createHarness({ prefetch: 10 });
    // Newest first, oldest last: a last-write-wins consumer would end at m00.
    const order = Array.from({ length: 30 }, (_, i) => 29 - i);
    await Promise.all(
      order.map((i) => h.publish(readEvent({ messageId: `m${String(i).padStart(2, '0')}`, offsetMs: i * 1000 }))),
    );

    await waitFor(() => h.drained());
    await waitFor(async () => (await pointer()) === 'm29');
    await new Promise((r) => setTimeout(r, 300)); // let any late, older write land
    expect(await pointer()).toBe('m29');
  });

  it('is unaffected when every event is delivered several times', async () => {
    h = await createHarness();
    const created = createdEvent({ messageId: 'm1', offsetMs: 1000, senderId: 'other' });
    const read = readEvent({ messageId: 'm1', offsetMs: 1000 });
    for (let i = 0; i < 3; i++) {
      await h.publish(created);
      await h.publish(read);
    }

    await waitFor(async () => (await pointer()) === 'm1');
    await waitFor(() => h.drained());
    await new Promise((r) => setTimeout(r, 300));
    expect(await h.prisma.analyticsMessage.count()).toBe(1);
    const state = await h.prisma.readState.findFirstOrThrow();
    expect(state.readAt.toISOString()).toBe(at(2000)); // first readAt kept
  });

  it('parks an event that fails the schema in the DLQ without retrying', async () => {
    h = await createHarness();
    await h.publishRaw('message.read', Buffer.from('{"type":"message.read","version":1}'));
    await h.publishRaw('message.created', Buffer.from('not json'));

    await waitFor(async () => (await h.counts())['analytics.dlq'] === 2);
    const reasons = (await h.dlqMessages()).map((m) => m.properties.headers?.['x-reason']).sort();
    expect(reasons).toEqual(['invalid-json', 'invalid-schema']);
    expect((await h.counts())['analytics.retry']).toBe(0);
  });

  it('retries a transient database failure through the retry queue and then succeeds', async () => {
    h = await createHarness({ maxAttempts: 3, retryTtlMs: 200 });
    const real = h.repository.recordRead.bind(h.repository);
    let calls = 0;
    jest.spyOn(h.repository, 'recordRead').mockImplementation(async (r) => {
      calls++;
      if (calls <= 2) throw new Error('db blip');
      return real(r);
    });

    await h.publish(readEvent({ messageId: 'm7', offsetMs: 7000 }));

    await waitFor(async () => (await pointer()) === 'm7');
    expect(calls).toBe(3);
    expect((await h.counts())['analytics.dlq']).toBe(0);
  });

  it('parks a persistently failing event in the DLQ after maxAttempts', async () => {
    h = await createHarness({ maxAttempts: 2, retryTtlMs: 150 });
    const spy = jest.spyOn(h.repository, 'recordMessageCreated').mockRejectedValue(new Error('db down'));

    await h.publish(createdEvent({ messageId: 'm1' }));

    await waitFor(async () => (await h.counts())['analytics.dlq'] === 1);
    expect(spy).toHaveBeenCalledTimes(2);
    const [dead] = await h.dlqMessages();
    expect(dead.properties.headers?.['x-reason']).toBe('retries-exhausted');
    expect(await h.prisma.analyticsMessage.count()).toBe(0);
  });
});
```

**Test vòng đời** (`analytics.lifecycle.spec.ts`): khởi động **khi chưa có broker** (cổng đóng) → service vẫn lên; khi broker "xuất hiện" (đổi `config.amqpUrl`) thì tự nối và tiêu thụ được; và **tắt sạch khi đang rảnh**.

**Tạo file** `analytics-service/src/consumer/analytics.lifecycle.spec.ts`:

```typescript file=analytics-service/src/consumer/analytics.lifecycle.spec.ts
import { Test } from '@nestjs/testing';
import { AppModule } from '../app.module';
import { AnalyticsConfig, CONFIG, loadConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
import { resetBroker } from '../../test/broker';
import { readEvent, waitFor } from '../../test/harness';
import * as amqp from 'amqplib';

describe('analytics-service lifecycle', () => {
  it('starts without a broker and connects, then consumes, once the broker is reachable', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
    // Point at a closed port first; switch the (mutable) config to the real broker afterwards.
    const config: AnalyticsConfig = {
      ...loadConfig({ AMQP_URL: 'amqp://chat:chat@127.0.0.1:5999/chat_test', INTERNAL_SECRET: 's' }),
      reconnectDelayMs: 200,
      retryTtlMs: 200,
    };
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(CONFIG)
      .useValue(config)
      .compile();
    const app = moduleRef.createNestApplication();
    await app.init(); // must not throw or hang although the broker is unreachable
    const broker = moduleRef.get(BrokerService);
    const prisma = moduleRef.get(PrismaService);
    await cleanDatabase(prisma);

    try {
      expect(broker.isReady()).toBe(false);

      config.amqpUrl = url; // the broker "comes back"
      await waitFor(() => broker.isReady(), 8000);

      const connection = await amqp.connect(url);
      const ch = await connection.createConfirmChannel();
      const event = readEvent({ messageId: 'late', offsetMs: 1000 });
      ch.publish('chat.events', 'message.read', Buffer.from(JSON.stringify(event)), { persistent: true });
      await ch.waitForConfirms();
      await connection.close();

      await waitFor(async () => (await prisma.readState.count()) === 1);
    } finally {
      await app.close();
      await resetBroker(url);
    }
  });

  it('shuts down cleanly while idle', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
    const config = loadConfig({ AMQP_URL: url, INTERNAL_SECRET: 's' });
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(CONFIG)
      .useValue(config)
      .compile();
    const app = moduleRef.createNestApplication();
    await app.init();
    await waitFor(() => moduleRef.get(BrokerService).isReady());

    await expect(app.close()).resolves.toBeUndefined();
    await resetBroker(url);
  });
});
```

```bash run cwd=analytics-service expect=fail match="Cannot find module '\.\./src/app\.module'|Cannot find module '\.\./app\.module'"
npx jest src/consumer
```

Đỏ vì chưa có `AppModule` (cả harness lẫn spec vòng đời đều import nó).

### Bước 2 — `BrokerService`

**Tạo file** `analytics-service/src/broker/broker.service.ts`:

```typescript file=analytics-service/src/broker/broker.service.ts
import { Inject, Injectable, Logger, OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { CONFIG, AnalyticsConfig } from '../config';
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

  constructor(@Inject(CONFIG) private readonly config: AnalyticsConfig) {}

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

1. *Nghĩa là gì:* sở hữu **một kết nối AMQP và một confirm channel**; mỗi lần (re)connect, nó khai báo lại topology rồi chạy mọi `ReadyHandler` đã đăng ký (consumer đăng ký việc "bắt đầu tiêu thụ" qua `onReady`).
2. *Vì sao cần:* broker có thể chết/khởi động chậm; dịch vụ không được chết theo, cũng không được "im lặng ngừng tiêu thụ".
3. *Vì sao chọn cách này:* lần kết nối đầu **được `await`** nhưng lỗi chỉ **lên lịch thử lại** thay vì ném — service vẫn khởi động được khi broker chưa có (test vòng đời chứng minh). Channel bị đóng bất ngờ (ví dụ `PRECONDITION_FAILED`) là **không phục hồi được** ⇒ đóng cả kết nối để dựng lại từ đầu, thay vì sửa chắp vá.
4. *Hoạt động thế nào:* `connect()` → `createConfirmChannel()` → `assertTopology` → gán `channel` → chạy handlers. `close`/`error` của kết nối ⇒ `scheduleReconnect()` sau `reconnectDelayMs`. `onApplicationShutdown` đặt `closing = true` rồi đóng channel/connection.

### Bước 3 — `AnalyticsConsumer`

**Tạo file** `analytics-service/src/consumer/analytics.consumer.ts`:

```typescript file=analytics-service/src/consumer/analytics.consumer.ts
import { BeforeApplicationShutdown, Inject, Injectable, Logger, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { AnalyticsConfig, CONFIG } from '../config';
import { BrokerService } from '../broker/broker.service';
import { DLQ, RETRY_QUEUE, WORK_QUEUE } from '../broker/topology';
import { AnalyticsEvent, parseEvent } from '../events/event.schema';
import { AnalyticsRepository } from '../analytics/analytics.repository';

@Injectable()
export class AnalyticsConsumer implements OnModuleInit, BeforeApplicationShutdown {
  private readonly logger = new Logger(AnalyticsConsumer.name);
  private current?: { channel: amqp.ConfirmChannel; tag: string };
  // A Set (not one slot): handlers run concurrently (prefetch > 1) and, after a reconnect, an
  // old handler may still be running next to a new one.
  private readonly inflight = new Set<Promise<void>>();

  constructor(
    private readonly broker: BrokerService,
    private readonly repository: AnalyticsRepository,
    @Inject(CONFIG) private readonly config: AnalyticsConfig,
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
    // Several messages in flight on purpose: every handler is idempotent and order-independent
    // (see AnalyticsRepository), so concurrency is safe and is what makes the service scale.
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
      // Could not even route the message onward (broker trouble): give it back, never lose it.
      this.logger.error(`could not settle message, requeueing: ${(err as Error).message}`);
      await new Promise((r) => setTimeout(r, this.config.reconnectDelayMs));
      try {
        channel.nack(msg, false, true);
      } catch {
        /* channel already gone: the broker redelivers on its own */
      }
    }
  }

  private async apply(event: AnalyticsEvent): Promise<void> {
    if (event.type === 'message.created') {
      await this.repository.recordMessageCreated(event.data);
    } else {
      await this.repository.recordRead(event.data);
    }
    this.logger.log(`[${event.correlationId}] applied ${event.type} ${event.eventId}`);
  }

  private async retryOrPark(
    channel: amqp.ConfirmChannel,
    msg: amqp.ConsumeMessage,
    event: AnalyticsEvent,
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
        { persistent: true, contentType: 'application/json', headers: { ...headers, ...extraHeaders } },
        (err) => (err ? reject(err) : resolve()),
      );
    });
  }
}
```

Phần lớn khuôn giống Phase 6 (parse ⇒ DLQ nếu hỏng; chỉ retry khi lỗi *xử lý*; **publish bản sao và chờ confirm rồi mới ack**; nack khi không thể chuyển tiếp; `beforeApplicationShutdown` huỷ consumer rồi chờ message đang làm). **Điểm khác** — đáng đọc kỹ:

**(a) `prefetch(10)` — song song có chủ đích.**

```typescript
await channel.prefetch(this.config.prefetch);   // mặc định 10
```

Phase 6 dùng `prefetch=1` vì webhook là side-effect ra ngoài, cần tuần tự. Ở đây `recordMessageCreated`/`recordRead` đã an toàn với song song và đảo thứ tự (Task 7), nên cho 10 message chạy cùng lúc để **tăng thông lượng**. Ledger P7-R6 nói thẳng lý do: `prefetch=1` sẽ **che giấu** vấn đề (thứ tự tuần tự khiến lỗi race không bao giờ lộ) thay vì **giải quyết** nó.

| Phương án | Ưu | Nhược |
|---|---|---|
| `prefetch=1` | Không cần nghĩ về race | Thông lượng thấp; **che giấu** lỗi — chỉ lộ khi scale ra nhiều instance |
| **`prefetch=10` + handler an toàn (đã chọn)** | Thông lượng cao; lỗi race bị **test bắt được** | Buộc handler thật sự idempotent + order-independent |

**(b) `inflight` là một `Set`, không phải một ô.**

```typescript
private readonly inflight = new Set<Promise<void>>();
```

Phase 6 chỉ có tối đa 1 message đang làm nên một biến là đủ. Ở đây nhiều handler chạy đồng thời — và sau reconnect, handler *cũ* có thể còn chạy cạnh handler *mới*. Shutdown chờ `Promise.allSettled([...this.inflight])`; nếu chỉ lưu một biến thì sẽ **bỏ sót** các handler còn lại và đóng kết nối giữa chừng.

**(c) Phân biệt hai tầng lỗi.**

```typescript
try {
  const parsed = parseEvent(...)            // hỏng schema → DLQ ngay + ack
  try { await this.apply(parsed.event); }   // lỗi xử lý (DB) → retryOrPark
  catch (err) { await this.retryOrPark(...); }
  channel.ack(msg);
} catch (err) {                             // không thể chuyển tiếp message (broker trục trặc) → nack(requeue)
  await sleep(reconnectDelayMs); channel.nack(msg, false, true);
}
```

| Loại lỗi | Xử lý | Vì sao |
|---|---|---|
| Event hỏng / sai version | DLQ ngay, không retry | Retry vô ích (poison message) |
| Lỗi khi `apply` (DB tạm lỗi) | Retry tối đa `MAX_ATTEMPTS` rồi DLQ | Có thể tự hết |
| Không chuyển tiếp nổi message | `nack(requeue)` sau một nhịp | **Tuyệt đối không để mất message** |

**(d) Đếm số lần xử lý.**

```typescript
const attempt = Number(msg.properties.headers?.['x-attempt'] ?? 0);
if (attempt + 1 < maxAttempts) → publish vào analytics.retry, x-attempt = attempt + 1
else                           → DLQ (x-reason = retries-exhausted)
```

Với `MAX_ATTEMPTS=3`: lần xử lý đầu (attempt 0) lỗi ⇒ retry (attempt 1) lỗi ⇒ retry (attempt 2) lỗi ⇒ DLQ. Tức **tổng cộng 3 lần xử lý** rồi bỏ cuộc. (Khác Phase 6: ở đó 1 lần đầu + 3 retry = 4 lần gọi.)

**(e) Copy rồi ack sau confirm.** `publishConfirmed` gửi bản sao (bỏ header `x-death` do RabbitMQ tự thêm khi dead-letter) và **chờ broker xác nhận** *trước khi* `ack` bản gốc. Nếu ack trước mà publish sau thất bại, message **mất**; làm theo thứ tự này thì tệ nhất là message bị xử lý lại (an toàn vì handler idempotent).

**(f) `msg === null`.** Broker huỷ consumer (ví dụ queue bị xoá) ⇒ callback nhận `null` ⇒ `broker.restart()` đóng kết nối để dựng lại và đăng ký lại consumer.

### Bước 4 — Ráp `AppModule` và `main.ts`

Ở bước này `AppModule` **chưa** có stats API (Task 10 thêm). Ta ghi bản đầy đủ tạm thời:

**Tạo file** `analytics-service/src/app.module.ts`:

```typescript file=analytics-service/src/app.module.ts
import { Module } from '@nestjs/common';
import { ConfigModule } from './config.module';
import { PrismaModule } from './prisma/prisma.module';
import { AnalyticsRepository } from './analytics/analytics.repository';
import { BrokerService } from './broker/broker.service';
import { AnalyticsConsumer } from './consumer/analytics.consumer';

@Module({
  imports: [ConfigModule, PrismaModule],
  providers: [AnalyticsRepository, BrokerService, AnalyticsConsumer],
})
export class AppModule {}
```

`main.ts` dùng `NestFactory.create` (có **HTTP**) chứ không phải `createApplicationContext` như notification-service, vì service này sẽ phục vụ stats API:

**Tạo file** `analytics-service/src/main.ts`:

```typescript file=analytics-service/src/main.ts
import 'reflect-metadata';
import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  // SIGTERM/SIGINT: finish the in-flight messages, then close the channel and Prisma.
  app.enableShutdownHooks();
  const port = Number(process.env.PORT ?? 3020);
  await app.listen(port);
  new Logger('Bootstrap').log(`analytics-service listening on ${port}`);
}

bootstrap().catch((err) => {
  new Logger('Bootstrap').error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
```

`app.enableShutdownHooks()` để `SIGTERM`/`SIGINT` chạy chuỗi shutdown: hoàn tất message đang dở, rồi đóng channel và Prisma. Cổng mặc định là `3020` qua biến `PORT`; trong smoke test (Task 11) ta đặt `PORT=3030` vì `3020` là cổng của gateway.

```bash run cwd=analytics-service timeout=300 match="Tests:\s+\d+ passed"
npx jest src/consumer && npx tsc --noEmit
```

### Bước 5 — Commit

```bash run
git add -A && git commit -qm "feat(analytics-service): add broker service and concurrent consumer with retry/DLQ"
```

### Ghi chú: vì sao test race có `setTimeout(300)` ở cuối

Test "ends at the newest read…" đợi `drained()` (queue không còn message sẵn sàng/chưa ack), rồi đợi con trỏ đạt giá trị mong đợi, rồi **ngủ thêm 300 ms** trước khi khẳng định lần cuối. Lý do: test này cần chứng minh một điều *không xảy ra* — "không có lần ghi lùi nào" — và điều đó chỉ kiểm được bằng cách cho các handler còn lại (nếu code sai, sẽ ghi một giá trị **cũ** đè lên) một khoảng thời gian hợp lý để kết thúc, rồi kiểm lại. Đây là ngưỡng thực tế (mỗi lần ghi chỉ mất vài ms trên Postgres cục bộ), không phải con số thần kỳ; trên máy chậm nếu thấy chập chờn, hãy tăng nó. (Mô tả này suy ra từ cấu trúc test; lịch sử git không ghi sự cố chập chờn nào.)

## Task 10: API thống kê nội bộ `GET /rooms/:roomId/stats`

**Mục tiêu.** Một endpoint HTTP **nội bộ** trả `messageCount`, `lastMessageAt` và danh sách người đọc kèm `unreadCount`, bảo vệ bằng secret dùng chung giữa các service. **Vì sao ở lúc này:** repository (`getRoomStats`) và `AppModule` đã có; chỉ còn lớp HTTP mỏng + xác thực.

**File:** Tạo `analytics-service/src/stats/stats.controller.spec.ts`, `src/stats/internal-secret.guard.ts`, `src/stats/stats.controller.ts`; sửa `src/app.module.ts`.

**Hợp đồng tạo ra:** `GET /rooms/:roomId/stats` với header `x-internal-secret` → `200 { roomId, messageCount, lastMessageAt, readers[] }` hoặc `401`.

> **Về thứ tự so với lịch sử git.** Spec ban đầu để API này ở một task riêng, nhưng trong git nó được gộp chung commit với consumer vì test của nó cần `AppModule` đầy đủ. Ở plan này `AppModule` đã có từ Task 9 nên tách thành task riêng cho rõ — kết quả cuối giống hệt.

**Vì sao KHÔNG qua gateway?** Nếu công khai qua gateway, phải kiểm tra "người này có là thành viên phòng không" — mà dữ liệu thành viên nằm ở chat-service, tức phải **gọi chéo service** cho mỗi request. API nội bộ bảo vệ bằng secret thì đơn giản và an toàn hơn; người dùng của nó là *service khác* (dashboard, backend), không phải người dùng cuối. (Còn `POST /rooms/:id/read` thì đã đi qua proxy `rooms/*` sẵn có.) — ledger P7-R10.

### Bước 1 — Viết test trước (RED)

Hai test: (1) thiếu / sai secret / secret **dài hơn** secret thật ⇒ `401`; (2) **đầu-cuối**: publish `message.created` + `message.read` lên broker thật, chờ stats phản ánh (`messageCount = 3`, `unreadCount = 2`), rồi đọc tiếp tới tin cuối và chờ `unreadCount = 0`.

**Tạo file** `analytics-service/src/stats/stats.controller.spec.ts`:

```typescript file=analytics-service/src/stats/stats.controller.spec.ts
import { createdEvent, createHarness, Harness, readEvent, waitFor } from '../../test/harness';

describe('GET /rooms/:roomId/stats (internal)', () => {
  let h: Harness;

  beforeAll(async () => {
    h = await createHarness();
  });
  afterAll(async () => {
    await h.close();
  });

  const get = (path: string, secret?: string) =>
    fetch(`${h.url}${path}`, { headers: secret ? { 'x-internal-secret': secret } : {} });

  it('rejects a request without or with a wrong internal secret', async () => {
    expect((await get('/rooms/r1/stats')).status).toBe(401);
    expect((await get('/rooms/r1/stats', 'wrong')).status).toBe(401);
    expect((await get('/rooms/r1/stats', 'test-internal-secret-but-longer')).status).toBe(401);
  });

  it('end to end: events from the broker show up in the stats with unread counts', async () => {
    const room = 'stats-room';
    await h.publish(createdEvent({ roomId: room, messageId: 'a', senderId: 'alice', offsetMs: 1000 }));
    await h.publish(createdEvent({ roomId: room, messageId: 'b', senderId: 'alice', offsetMs: 2000 }));
    await h.publish(createdEvent({ roomId: room, messageId: 'c', senderId: 'alice', offsetMs: 3000 }));
    await h.publish(readEvent({ roomId: room, userId: 'bob', messageId: 'a', offsetMs: 1000 }));

    await waitFor(async () => {
      const body = (await (await get(`/rooms/${room}/stats`, 'test-internal-secret')).json()) as {
        messageCount: number;
        readers: unknown[];
      };
      return body.messageCount === 3 && body.readers.length === 1;
    });

    const res = await get(`/rooms/${room}/stats`, 'test-internal-secret');
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({
      roomId: room,
      messageCount: 3,
      lastMessageAt: '2026-12-01T10:00:03.000Z',
      readers: [{ userId: 'bob', lastReadMessageId: 'a', unreadCount: 2 }],
    });

    await h.publish(readEvent({ roomId: room, userId: 'bob', messageId: 'c', offsetMs: 3000 }));
    await waitFor(async () => {
      const body = (await (await get(`/rooms/${room}/stats`, 'test-internal-secret')).json()) as {
        readers: Array<{ unreadCount: number }>;
      };
      return body.readers[0]?.unreadCount === 0;
    });
  });
});
```

```bash run cwd=analytics-service expect=fail match="Received: 404"
npx jest src/stats
```

Đỏ vì **route chưa tồn tại**: `GET /rooms/r1/stats` trả `404` thay vì `401` (Nest không biết route ⇒ không chạy guard).

### Bước 2 — Guard xác thực service-to-service

**Tạo file** `analytics-service/src/stats/internal-secret.guard.ts`:

```typescript file=analytics-service/src/stats/internal-secret.guard.ts
import { timingSafeEqual } from 'crypto';
import { CanActivate, ExecutionContext, Inject, Injectable, UnauthorizedException } from '@nestjs/common';
import { AnalyticsConfig, CONFIG } from '../config';

/** Service-to-service auth: this API is internal and is deliberately not routed by the gateway. */
@Injectable()
export class InternalSecretGuard implements CanActivate {
  constructor(@Inject(CONFIG) private readonly config: AnalyticsConfig) {}

  canActivate(context: ExecutionContext): boolean {
    const header = context.switchToHttp().getRequest().headers['x-internal-secret'];
    const given = Buffer.from(typeof header === 'string' ? header : '');
    const expected = Buffer.from(this.config.internalSecret);
    if (given.length !== expected.length || !timingSafeEqual(given, expected)) {
      throw new UnauthorizedException('Invalid internal secret');
    }
    return true;
  }
}
```

| Chi tiết | Vì sao |
|---|---|
| Header `x-internal-secret` | Secret dùng chung giữa các service nội bộ (cùng cơ chế chat-service đã dùng cho header nội bộ). |
| `timingSafeEqual` | So sánh **thời gian không đổi**: `===` dừng ở ký tự khác đầu tiên nên kẻ tấn công đo thời gian phản hồi mà đoán dần secret (*timing attack*). |
| Kiểm **độ dài trước** | `timingSafeEqual` **ném `RangeError`** nếu hai buffer khác độ dài ⇒ không kiểm trước thì secret sai-độ-dài gây `500` thay vì `401`. Độ dài secret không phải bí mật cần giấu. |
| `typeof header === 'string' ? header : ''` | Header có thể là mảng hoặc `undefined` — coi như rỗng thay vì crash. |

### Bước 3 — Controller và nối vào `AppModule`

**Tạo file** `analytics-service/src/stats/stats.controller.ts`:

```typescript file=analytics-service/src/stats/stats.controller.ts
import { Controller, Get, Param, UseGuards } from '@nestjs/common';
import { AnalyticsRepository, RoomStats } from '../analytics/analytics.repository';
import { InternalSecretGuard } from './internal-secret.guard';

@Controller('rooms')
@UseGuards(InternalSecretGuard)
export class StatsController {
  constructor(private readonly repository: AnalyticsRepository) {}

  @Get(':roomId/stats')
  stats(@Param('roomId') roomId: string): Promise<RoomStats> {
    return this.repository.getRoomStats(roomId);
  }
}
```

Controller chỉ gọi `repository.getRoomStats(roomId)` — logic nằm ở repository đã test (Task 7). Bản `AppModule` cuối cùng thêm controller và guard:

**Ghi đè file** `analytics-service/src/app.module.ts`:

```typescript file=analytics-service/src/app.module.ts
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
```

```bash run cwd=analytics-service timeout=300 match="Tests:\s+\d+ passed"
npx jest src/stats src/consumer && npx tsc --noEmit
```

### Bước 4 — Thử phá: bỏ kiểm độ dài

Chứng minh test "secret dài hơn" thật sự bảo vệ dòng kiểm độ dài (lệnh tự khôi phục file):

```bash run cwd=analytics-service expect=fail match="Expected: 401\s+Received: 500"
f=src/stats/internal-secret.guard.ts
bak="$(mktemp)"; cp "$f" "$bak"; trap 'cp "$bak" "$f"' EXIT
perl -0pi -e 's/given\.length !== expected\.length \|\| //' "$f"
npx jest src/stats
```

```bash run cwd=analytics-service
grep -q "given.length !== expected.length" src/stats/internal-secret.guard.ts && echo "restored"
```

### Bước 5 — Commit

```bash run
git add -A && git commit -qm "feat(analytics-service): add internal stats API guarded by x-internal-secret"
```

## Task 11: Smoke test đầu-cuối qua gateway thật

**Mục tiêu.** Một script `scripts/smoke-phase7.sh` khởi động **bốn tiến trình thật** (auth-service, chat-service, gateway, analytics-service) trên cổng 3010 / 3000 / 3020 / 3030, đi đúng đường người dùng thật (đăng ký → tạo phòng → gửi tin → đánh dấu đã đọc qua gateway) rồi kiểm số liệu ở analytics. **Vì sao ở lúc này:** các test đơn vị/tích hợp đã xanh; smoke chứng minh các mảnh nối với nhau qua mạng thật, không qua `Test.createTestingModule`.

**File:** Tạo `scripts/smoke-phase7.sh` (có quyền thực thi).

**Hợp đồng:** script thoát `0` khi mọi dòng kiểm đều `ok`, `1` nếu có dòng `FAIL`; luôn tắt các tiến trình nó bật (`trap cleanup EXIT`).

### Kịch bản script kiểm

| Bước | Kiểm tra |
|---|---|
| Gửi 3 tin (m1, m2, m3) | analytics đếm được `messageCount = 3` |
| B đọc tới m1 | `201`; `unreadCount` của B = **2** |
| B đọc tới m3 | `unreadCount` = **0** |
| B đọc **lại m1** (đọc cũ, như một tab chậm) | `201` nhưng con trỏ **vẫn ở m3**, `unreadCount` vẫn 0 |
| Người ngoài phòng đọc | **403** |
| `messageId` không tồn tại | **404** |
| Thiếu `messageId` | **400** |
| `GET /stats` không có secret | **401** |
| `X-Correlation-Id: smoke-read-corr` | xuất hiện trong log của analytics (đi hết gateway → chat → event → analytics) |

### Bước 1 — Build bốn project

Smoke chạy `node dist/main.js` nên phải có `dist/` của cả bốn:

```bash run timeout=900
npm run build
for p in auth-service gateway analytics-service; do (cd "$p" && npm run build); done
```

### Bước 2 — Viết script

**Tạo file** `scripts/smoke-phase7.sh`:

```bash file=scripts/smoke-phase7.sh exec
#!/usr/bin/env bash
# Boots auth-service(3010), chat-service(3000), gateway(3020) and analytics-service(3030) against
# the test infra; walks send -> read receipts (including a stale read) -> analytics stats.
# Requires: ./scripts/test-infra.sh and all projects built (npm run build in each).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
TMP="$(mktemp -d)"

set -a; . ./.env.test; set +a
CHAT_DB="$DATABASE_URL"; unset DATABASE_URL
AUTH_DB="$(grep '^DATABASE_URL=' auth-service/.env.test | cut -d'"' -f2)"
ANALYTICS_DB="$(grep '^DATABASE_URL=' analytics-service/.env.test | cut -d'"' -f2)"
KEY="$(./scripts/gen-jwt-keys.sh | cut -d'"' -f2)"
JWKS="http://localhost:3010/.well-known/jwks.json"
export INTERNAL_SECRET=smoke-internal-secret
FAIL=0; pids=()
cleanup() { for p in "${pids[@]:-}"; do kill -TERM "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

(cd auth-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >/dev/null)
(cd analytics-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >/dev/null)

PORT=3010 DATABASE_URL="$AUTH_DB" JWT_PRIVATE_KEY="$KEY" node auth-service/dist/main.js >"$TMP/auth.log" 2>&1 & pids+=($!)
PORT=3000 DATABASE_URL="$CHAT_DB" AUTH_JWKS_URL="$JWKS" AMQP_URL="$AMQP_URL" node dist/main.js >"$TMP/chat.log" 2>&1 & pids+=($!)
(cd gateway && PORT=3020 AUTH_JWKS_URL="$JWKS" AUTH_SERVICE_URL=http://localhost:3010 CHAT_SERVICE_URL=http://localhost:3000 exec node dist/main.js >"$TMP/gw.log" 2>&1) & pids+=($!)
(cd analytics-service && PORT=3030 DATABASE_URL="$ANALYTICS_DB" AMQP_URL="$AMQP_URL" exec node dist/main.js >"$TMP/analytics.log" 2>&1) & pids+=($!)

for _ in $(seq 1 30); do
  curl -sf localhost:3010/.well-known/jwks.json >/dev/null && curl -s -o /dev/null localhost:3020/rooms \
    && curl -s -o /dev/null localhost:3030/rooms/x/stats && break
  sleep 1
done
sleep 3

check() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1 (expected $2, got $3)"; FAIL=1; fi; }
json() { node -pe "JSON.parse(require('fs').readFileSync(0)).$1"; }
stats() { curl -s "localhost:3030/rooms/$ROOM/stats" -H "x-internal-secret: $INTERNAL_SECRET"; }
# wait_stat <js expression on the stats body> <expected>
wait_stat() { for _ in $(seq 1 40); do [ "$(stats | json "$1" 2>/dev/null || true)" = "$2" ] && return 0; sleep 0.5; done; return 1; }
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }

STAMP=$(date +%s)
reg() { curl -s -X POST localhost:3020/auth/register -H 'Content-Type: application/json' -d "{\"email\":\"$1$STAMP@x.com\",\"password\":\"password123\",\"displayName\":\"$1\"}"; }
A=$(reg a); B=$(reg b); C=$(reg c)
TA=$(printf '%s' "$A" | json accessToken); TB=$(printf '%s' "$B" | json accessToken); TC=$(printf '%s' "$C" | json accessToken)
B_ID=$(curl -s localhost:3020/auth/me -H "Authorization: Bearer $TB" | json id)
ROOM=$(curl -s -X POST localhost:3020/rooms -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -d '{"name":"smoke7"}' | json id)
curl -s -o /dev/null -X POST "localhost:3020/rooms/$ROOM/join" -H "Authorization: Bearer $TB"

send() { curl -s -X POST "localhost:3020/rooms/$ROOM/messages" -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -d "{\"content\":\"$1\"}" | json id; }
read_up_to() { code -X POST "localhost:3020/rooms/$ROOM/read" -H "Authorization: Bearer $2" -H 'Content-Type: application/json' ${3:+-H "X-Correlation-Id: $3"} -d "{\"messageId\":\"$1\"}"; }

M1=$(send one); sleep 0.1; M2=$(send two); sleep 0.1; M3=$(send three)
wait_stat messageCount 3 || true
check "analytics counted the 3 messages" 3 "$(stats | json messageCount)"

# 1. B reads up to m1 (via the gateway) -> 2 unread
check "read m1 accepted (201)" 201 "$(read_up_to "$M1" "$TB" smoke-read-corr)"
wait_stat 'readers[0].unreadCount' 2 || true
check "B has 2 unread after reading m1" 2 "$(stats | json 'readers[0].unreadCount')"
check "reader is B" "$B_ID" "$(stats | json 'readers[0].userId')"

# 2. B reads up to m3 -> 0 unread
check "read m3 accepted (201)" 201 "$(read_up_to "$M3" "$TB")"
wait_stat 'readers[0].unreadCount' 0 || true
check "B has 0 unread after reading m3" 0 "$(stats | json 'readers[0].unreadCount')"

# 3. A stale read (m1 again, e.g. a slow tab) must not move the pointer back
check "stale read of m1 accepted (201)" 201 "$(read_up_to "$M1" "$TB")"
sleep 2
check "pointer still at m3" "$M3" "$(stats | json 'readers[0].lastReadMessageId')"
check "still 0 unread" 0 "$(stats | json 'readers[0].unreadCount')"

# 4. Authorization and validation
check "non-member cannot mark read (403)" 403 "$(read_up_to "$M1" "$TC")"
check "unknown message (404)" 404 "$(read_up_to 00000000-0000-0000-0000-000000000000 "$TB")"
check "missing messageId (400)" 400 "$(code -X POST "localhost:3020/rooms/$ROOM/read" -H "Authorization: Bearer $TB" -H 'Content-Type: application/json' -d '{}')"
check "stats API needs the internal secret (401)" 401 "$(code "localhost:3030/rooms/$ROOM/stats")"

# 5. Correlation id travels gateway -> chat-service -> event -> analytics
check "correlation id reaches analytics" 1 "$(grep -c 'smoke-read-corr' "$TMP/analytics.log" | awk '{print ($1>=1)?1:0}')"

grep -ciE "error|exception" "$TMP"/*.log | grep -v ":0" || echo "ok   no errors in service logs (see $TMP)"
exit $FAIL
```

Vài điểm đáng chú ý trong script:

- **Bốn DB URL tách nhau.** `.env.test` gốc chỉ có DB của chat-service (`CHAT_DB`); DB của auth và analytics lấy từ `.env.test` của từng project. Các biến được `unset`/gán riêng để một service không vô tình dùng DB của service khác.
- **`INTERNAL_SECRET=smoke-internal-secret`** được export cho cả ba service (chat, gateway, analytics) vì chúng nói chuyện nội bộ với nhau bằng secret này.
- **`wait_stat`** thăm dò (`poll`) stats tối đa ~20 giây thay vì ngủ cố định — dữ liệu đến analytics **bất đồng bộ** qua broker.
- **Bước "đọc lại m1"** là kiểm tra đầu-cuối của tính chất *chỉ tiến*: gửi một yêu cầu đọc cũ qua toàn bộ hệ thống rồi chứng minh con trỏ không lùi.
- `trap cleanup EXIT` gửi `SIGTERM` cho từng tiến trình đã bật ⇒ **không để lại cổng/tiến trình thừa**.

### Bước 3 — Chạy smoke

```bash run timeout=600 match="ok   B has 0 unread after reading m3"
./scripts/smoke-phase7.sh
```

Kiểm tra các cổng đã được giải phóng và không còn connection AMQP thừa:

```bash run
for port in 3000 3010 3020 3030; do
  ! curl -s -o /dev/null --max-time 2 "http://localhost:$port/" || { echo "port $port still in use"; exit 1; }
done
echo "ports 3000/3010/3020/3030 are free"
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "chore: add Phase 7 smoke test"
```

> Trong git thật, commit này còn chứa phần hạ tầng (docker-compose, `test-infra.sh`); ở plan này chúng đã được làm ở Task 3.

---

## Task 12: Nghiệm thu

**Mục tiêu.** Xác nhận cả phase hoạt động cùng nhau và không làm vỡ phần cũ. Không có commit mới.

### Bước 1 — Typecheck và build

```bash run timeout=900
npx tsc --noEmit
(cd analytics-service && npx tsc --noEmit && npm run build)
(cd notification-service && npx tsc --noEmit)
echo "typecheck ok"
```

### Bước 2 — Toàn bộ test

**chat-service (gốc)** — gồm các test `markRead` mới và test publisher tổng quát:

```bash run timeout=900 match="Tests:\s+\d+ passed"
npx jest
```

**analytics-service** — repository (kể cả 40 lần đọc đồng thời), parseEvent, topology, consumer, vòng đời, stats:

```bash run cwd=analytics-service timeout=900 match="Tests:\s+\d+ passed"
npx jest
```

**notification-service** — chứng minh việc thêm `data.createdAt` vào `message.created` (additive) **không** làm vỡ consumer cũ:

```bash run cwd=notification-service timeout=1200 match="Tests:\s+.*passed"
npx jest
```

### Bước 3 — Tái hiện lỗi `tsconfig` (hộp ⚠ ở Task 3)

Tạm bỏ `analytics-service` khỏi `exclude` của `tsconfig.json` gốc rồi chạy `tsc` — kỳ vọng **đỏ** với lỗi hai bản `@nestjs/common` (lệnh tự khôi phục file):

```bash run expect=fail match="TS2322"
bak="$(mktemp)"; cp tsconfig.json "$bak"; trap 'cp "$bak" tsconfig.json' EXIT
sed -i 's/, "analytics-service"//' tsconfig.json
! grep -q analytics-service tsconfig.json
npx tsc --noEmit
```

```bash run
grep -q '"analytics-service"' tsconfig.json && npx tsc --noEmit && echo "restored and green"
```

### Bước 4 — Không để lại tài nguyên thừa

```bash run
for port in 3000 3010 3020 3030; do
  ! curl -s -o /dev/null --max-time 2 "http://localhost:$port/" || { echo "port $port in use"; exit 1; }
done
echo "no listeners on 3000/3010/3020/3030"
rabbitmqctl list_connections -q -p chat_test | wc -l
```

### Checklist tiêu chí hoàn thành (từ spec)

- [x] **1.** `POST /rooms/:id/read` đúng phân quyền (không phải thành viên `403`, tin lạ `404`, thiếu `messageId` `400`) và publish `message.read` — `rooms.service.spec`, `rooms.controller.spec`, smoke (Task 2, 11).
- [x] **2.** Hai `message.read` tới ngược thứ tự, xử lý song song ⇒ con trỏ vẫn ở vị trí lớn nhất — `analytics.repository.spec` (40 lần đọc đảo thứ tự, đồng thời), `analytics.consumer.spec` (30 event, `prefetch=10`); kiểm bằng mutation (Task 7, Bước 3).
- [x] **3.** Replay cùng event nhiều lần ⇒ trạng thái không đổi; `message.created` trùng không đếm đôi — `analytics.repository.spec`, `analytics.consumer.spec`.
- [x] **4.** Lỗi DB tạm thời ⇒ retry rồi thành công; event hỏng ⇒ DLQ; lỗi kéo dài ⇒ DLQ sau `MAX_ATTEMPTS` — `analytics.consumer.spec`.
- [x] **5.** analytics-service khởi động khi chưa có broker và tự kết nối lại — `analytics.lifecycle.spec`.
- [x] **6.** Smoke đầu-cuối qua gateway thật: đọc tới m1 ⇒ unread 2; đọc tới m3 ⇒ 0; đọc lại m1 ⇒ con trỏ vẫn ở m3 — `scripts/smoke-phase7.sh`.
- [x] **7.** Retry của analytics không làm consumer khác của `chat.events` nhận bản trùng — `topology.spec` (và "thử phá" ở Task 8).

---

## Bảng so sánh notification-service (Phase 6) và analytics-service (Phase 7)

| Khía cạnh | notification-service | analytics-service |
|---|---|---|
| Bản chất side-effect | Gọi webhook ra ngoài (không thể "hoàn tác") | Ghi DB nội bộ (idempotent + chỉ tiến) |
| Nơi lưu trạng thái | Redis (khoá idempotency) | Postgres (khoá chính + upsert có điều kiện) |
| Chống trùng | Claim → gọi → `done` (cần cơ chế riêng) | **Tự idempotent**, không cần cơ chế riêng |
| Concurrency | `prefetch=1` (tuần tự) | `prefetch=10` (song song) |
| Retry | 3 bậc TTL (5s/30s/5m) + DLQ | 1 queue TTL (10s) + DLQ, `MAX_ATTEMPTS=3` |
| Phân loại lỗi | 4xx ⇒ từ chối, 429/5xx ⇒ retry | Schema hỏng ⇒ DLQ; lỗi DB ⇒ retry |
| Dead-letter | Default exchange | Default exchange (cùng lý do) |
| `inflight` | Một ô | `Set` |
| Giao diện | Không HTTP (application context) | HTTP nội bộ (`GET /rooms/:id/stats`) |
| Event lắng nghe | `message.created` | `message.created` + `message.read` |

**Bài học tổng quát.** *Khi side-effect không thể tự an toàn* (gửi webhook), phải dựng cơ chế bảo vệ bên ngoài (Redis claim, xử lý tuần tự). *Khi có thể làm side-effect tự an toàn* (upsert có điều kiện), bỏ được cơ chế bên ngoài và còn được lợi song song. **Ưu tiên thiết kế side-effect tự idempotent.**

---

## Bảng quyết định thiết kế

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| Ngữ nghĩa "đã đọc tới tin X" (1 con trỏ / người / phòng) | Gọn, ít event, ít dữ liệu | Đánh dấu từng tin (nhiều event, bảng lớn) |
| Khoá so sánh `(messageCreatedAt, messageId)` | Là vị trí thật; không phụ thuộc đồng hồ | So `readAt` (lệch đồng hồ; đọc tin cũ sau vẫn lùi) |
| Trạng thái đọc ở analytics-service (DB riêng) | Có chỗ để dạy bài non-commutative; tách trách nhiệm | Lưu ở chat-service |
| Ghi có điều kiện bằng **một câu SQL** | Atomic ở DB, không race, không khoá ở app | Đọc–so sánh–ghi trong app (race); `SERIALIZABLE`/lock |
| `prefetch=10` | Handler đã an toàn nên song song để tăng thông lượng | `prefetch=1` (che giấu thay vì giải quyết) |
| Không có bảng dedupe | Side-effect tự idempotent; bảng dedupe có thể lệch | Bảng `processed_events` |
| 1 retry queue + `MAX_ATTEMPTS=3` | Side-effect idempotent không cần backoff dài | 3 bậc như notification (thừa) |
| Dead-letter qua default exchange | Hai consumer cùng bind `message.created`, tránh bản trùng | Dead-letter qua `chat.events` |
| `messageCreatedAt` đi kèm trong event | Consumer không phụ thuộc đã thấy `message.created` chưa | Chỉ mang `messageId` rồi tra bảng |
| Chỉ chấp nhận ISO-UTC chặt | Tránh JS/Postgres hiểu ngày khác nhau ⇒ sai thứ tự | Chấp nhận mọi định dạng ngày |
| Stats API nội bộ + `x-internal-secret` + `timingSafeEqual` | Tránh kiểm tra thành viên chéo service; chống timing attack | Public qua gateway |
| `message.created` thêm `createdAt` (additive, vẫn v1) | Không phá consumer cũ | Tăng lên v2 |
| `POST /read` chỉ chấp nhận JWT (không header nội bộ) | Đánh dấu đọc là hành động của người dùng thật | `JwtOrInternalAuthGuard` như `sendMessage` |
| `markRead` không `await` publish | Broker lỗi/chậm không làm hỏng request | Chờ publish xong mới trả lời |
| Loại `analytics-service` khỏi `tsconfig` gốc | Tránh hai bản `@nestjs/common` | `include` cho chat-service; workspaces |
| Mutation check (Task 7–8, 10) | Chứng minh test thật sự bảo vệ hành vi | Chỉ tin test xanh |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Tình huống | Hệ thống phản ứng |
|---|---|
| Hai `message.read` đến **ngược thứ tự** | Cái cũ hơn không thoả `WHERE` ⇒ bị bỏ qua; con trỏ ở vị trí lớn nhất |
| Hai `message.read` xử lý **đồng thời** | Câu thứ hai chờ khoá dòng, đánh giá lại `WHERE` trên bản mới nhất ⇒ không ghi đè bằng cái cũ |
| Cùng `message.read` bị giao 3 lần | Lần 2, 3 bằng vị trí ⇒ no-op; **giữ `readAt` của lần đầu** |
| `message.created` bị giao trùng | `ON CONFLICT DO NOTHING` ⇒ không đếm đôi |
| `message.read` đến **trước** `message.created` của tin đó | Không sao: event tự mang `messageCreatedAt` |
| `message.created` bị mất | Chỉ làm `messageCount`/`unreadCount` thiếu tin đó; con trỏ vẫn đúng |
| DB lỗi thoáng qua | `apply` ném lỗi ⇒ vào `analytics.retry` ⇒ quay về `analytics.work` ⇒ thành công |
| DB lỗi kéo dài | Sau `MAX_ATTEMPTS` lần xử lý ⇒ DLQ, `x-reason=retries-exhausted` |
| Event JSON hỏng / sai schema / ngày không đúng ISO-UTC | DLQ ngay với `x-reason`, không retry |
| Không chuyển tiếp nổi message (broker trục trặc) | Chờ `reconnectDelayMs` rồi `nack(requeue)` — không mất |
| Khởi động khi broker chưa có | Lên bình thường, thử nối lại; khi broker xuất hiện thì tiêu thụ |
| `SIGTERM` khi đang xử lý | Huỷ consumer, chờ mọi handler đang chạy xong, rồi đóng channel và Prisma |
| analytics retry | Message về `analytics.work` **qua default exchange** ⇒ notification-service **không** nhận bản trùng |
| `POST /read` với tin của phòng khác | `404`, **không publish** |
| `POST /read` bởi người không phải thành viên | `403` |
| `POST /read` khi broker down | Vẫn `201` (publish nền, lỗi được log và đếm) |
| `POST /read` chỉ với header nội bộ (không JWT) | `401` |
| `GET /stats` không có / sai secret (kể cả khác độ dài) | `401` |

---

## Giới hạn đã biết

1. **Thành viên chưa đọc lần nào không có trong `readers`** (và không có `unreadCount`) vì chỉ có dòng `ReadState` cho người đã đọc. Đủ cho phase này.
2. **Phòng chỉ có 1 thành viên:** `message.created` không được publish (Phase 6 không publish khi không có người nhận) nên analytics **không đếm** các tin đó.
3. **Chưa có UI web** để đánh dấu đã đọc / hiển thị unread.
4. **Chưa có health/readiness và metrics cho DLQ.**
5. **Chưa có outbox:** chat-service crash giữa lưu DB và publish thì mất event (giống Phase 6) — `message.read` mất ⇒ con trỏ đứng yên cho tới lần đọc kế tiếp (tự lành).
6. **Phá hoà theo `messageId`** là so sánh chuỗi do **collation của Postgres** quyết định — nhất quán giữa `recordRead` và `unreadCount` (cùng chạy trong DB) và đủ để thứ tự là toàn phần, nhưng **không** phản ánh "tin nào gửi trước" khi hai tin trùng mili-giây.
7. **Cổng mặc định của analytics-service là `3020`** (đặt trong `main.ts`) trùng cổng gateway; khi chạy chung phải đặt `PORT` khác (smoke dùng `PORT=3030`). Đây là hành vi của commit cuối phase.
8. **`scripts/test-infra.sh` giả định thư mục `analytics-service/` đã có** khi sinh `.env.test` (nó `cat >` thẳng vào `analytics-service/.env.test`): với repo đầy đủ không vấn đề, nhưng chạy script ở một cây chưa có thư mục đó sẽ lỗi.
9. **Thời gian trong test:** các test consumer dùng `setTimeout`/`waitFor` thật (ngưỡng 200–300 ms, timeout 8 s); trên máy rất chậm có thể cần tăng.

---

## Tự kiểm tra

1. Vì sao con trỏ đọc **không giao hoán** còn "đếm tin" thì có? Cho ví dụ hai event đảo thứ tự gây sai.
2. Vì sao so sánh theo `(messageCreatedAt, messageId)` mà không theo `readAt`? Cho một tình huống mà `readAt` vẫn làm con trỏ lùi.
3. Vì sao một câu `INSERT … ON CONFLICT DO UPDATE … WHERE` an toàn hơn "SELECT rồi UPDATE" trong code? Hai worker cùng chạy sẽ xảy ra gì ở mỗi cách?
4. Vì sao event `message.read` mang `messageCreatedAt` thay vì để consumer tra từ bảng?
5. Vì sao analytics không cần bảng dedupe còn notification cần Redis claim? Điều gì khác nhau ở bản chất side-effect?
6. Vì sao analytics dùng `prefetch=10` mà notification dùng `prefetch=1`? "Che giấu thay vì giải quyết" nghĩa là gì?
7. Vì sao `inflight` là `Set`? Chuyện gì có thể xảy ra nếu chỉ dùng một biến?
8. Vì sao analytics chỉ cần **một** retry queue? Với `MAX_ATTEMPTS=3`, một message được xử lý tối đa mấy lần?
9. Vì sao `parseEvent` chỉ chấp nhận định dạng ngày ISO-UTC đúng chuẩn? Phép ép `::timestamp(3)` làm gì với chữ `Z`?
10. Vì sao `InternalSecretGuard` dùng `timingSafeEqual` và phải kiểm độ dài trước?
11. Vì sao stats API không đi qua gateway?
12. Mutation check là gì và nó chứng minh điều gì mà "test xanh" không chứng minh được?
13. Vì sao analytics phải dead-letter qua default exchange? Test nào chứng minh, và "thử phá" làm test đỏ thế nào?
14. Vì sao `POST /read` chỉ nhận JWT mà không nhận header nội bộ như `sendMessage`?
