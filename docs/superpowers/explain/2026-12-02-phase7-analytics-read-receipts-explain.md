# Phase 7 — Giải thích chi tiết: analytics-service + read receipt

> Bản đọc hiểu của plan
> [`2026-12-02-phase7-analytics-read-receipts-plan.md`](../plans/2026-12-02-phase7-analytics-read-receipts-plan.md)
> (spec: [`design`](../specs/2026-12-02-phase7-analytics-read-receipts-design.md),
> ledger: [`ledger`](../plans/2026-12-02-phase7-analytics-read-receipts-ledger.md)).
>
> **Lưu ý về plan này:** plan Phase 7 được viết *sau khi code đã xong* nên chỉ là danh sách việc đã làm,
> không có code. Vì vậy tài liệu này giải thích dựa trên **code thật** trong `analytics-service/` và `src/`.
>
> Phase 7 xây trên Phase 6 — nếu chưa đọc, nên xem
> [`phase6-explain`](./2026-11-08-phase6-rabbitmq-notification-explain.md) trước
> (đặc biệt phần dead-letter qua default exchange, retry, prefetch, ack sau confirm).
> Ở đây chỉ giải thích kỹ **phần mới**, phần giống Phase 6 sẽ chỉ chỉ ra điểm khác.

---

## Mục lục

0. [Bài toán Phase 7 giải quyết](#0-bài-toán-phase-7-giải-quyết)
1. [Khái niệm cần nắm](#1-khái-niệm-cần-nắm)
2. [Bức tranh tổng thể](#2-bức-tranh-tổng-thể)
3. [Task 1 — Hợp đồng event và publisher tổng quát](#task-1--hợp-đồng-event-và-publisher-tổng-quát)
4. [Task 2 — `POST /rooms/:roomId/read`](#task-2--post-roomsroomidread)
5. [Task 3 — Scaffold, config, schema Prisma](#task-3--scaffold-config-schema-prisma)
6. [Task 4 — Validate event](#task-4--validate-event)
7. [Task 5 — AnalyticsRepository: con trỏ chỉ tiến](#task-5--analyticsrepository-con-trỏ-chỉ-tiến)
8. [Task 6 — Topology, consumer, stats API](#task-6--topology-consumer-stats-api)
9. [Task 7 — Hạ tầng, smoke test](#task-7--hạ-tầng-smoke-test)
10. [Bảng so sánh notification vs analytics](#bảng-so-sánh-notification-vs-analytics)
11. [Bảng quyết định thiết kế](#bảng-quyết-định-thiết-kế)
12. [Chuyện gì xảy ra khi… (kịch bản lỗi)](#chuyện-gì-xảy-ra-khi-kịch-bản-lỗi)
13. [Giới hạn đã biết](#giới-hạn-đã-biết)
14. [Tự kiểm tra](#tự-kiểm-tra)

---

## 0. Bài toán Phase 7 giải quyết

**Tính năng:** "đã đọc tới tin nhắn X" — mỗi thành viên trong mỗi phòng có **một con trỏ** cho biết họ đã
đọc đến đâu. Từ đó tính được số tin chưa đọc.

**Vì sao phase này đáng làm (bài học thật sự):** ở Phase 6, việc "gửi thông báo" là *giao hoán* về mặt
thứ tự — gửi cho u1 trước hay u2 trước đều được. Còn **con trỏ đọc thì không giao hoán**:

```
Người dùng đọc tới tin #50 (lúc 10:00:00.100), rồi đọc tới tin #80 (lúc 10:00:00.200)
Hai event bị đảo thứ tự khi tới consumer:  [đọc #80] rồi [đọc #50]

Nếu "ai tới sau ghi đè":  con trỏ cuối cùng = #50   ← SAI, người này đã đọc tới #80
```

Đây là loại lỗi **last-write-wins** — rất phổ biến trong hệ thống bất đồng bộ.

| Lỗi bản gốc | Cách làm đúng ở Phase 7 |
|---|---|
| Event đọc xử lý song song / sai thứ tự, "ghi sau thắng" → con trỏ **lùi** | Ghi **có điều kiện, atomic ngay ở DB**: chỉ tiến, không bao giờ lùi |
| Dedupe event bằng bảng/khóa riêng, dễ lệch với side-effect | Side-effect **tự idempotent** (khóa chính + upsert có điều kiện), không cần dedupe |

Phase 7 cũng thêm **consumer thứ hai** trên `chat.events` — kiểm chứng luôn rằng thiết kế dead-letter
của Phase 6 thật sự không làm consumer này nhận bản trùng.

---

## 1. Khái niệm cần nắm

| Thuật ngữ | Giải thích |
|---|---|
| **Giao hoán (commutative)** | Thứ tự xử lý không ảnh hưởng kết quả cuối. Đếm tin nhắn: giao hoán. Ghi con trỏ: **không** (nếu làm ngây thơ) |
| **Monotonic (đơn điệu)** | Giá trị chỉ tiến, không lùi. "Con trỏ đọc monotonic" = không bao giờ nhảy về tin cũ hơn |
| **Last-write-wins** | Ai ghi sau thì thắng — nguồn gốc bug ở trên |
| **Read–compare–write trong app** | Đọc giá trị cũ, so sánh trong code, rồi ghi. **Có race**: giữa lúc đọc và ghi, người khác có thể ghi chen vào |
| **Upsert** | `INSERT` nếu chưa có, `UPDATE` nếu đã có (`ON CONFLICT DO UPDATE`) |
| **Conditional upsert** | Upsert chỉ cập nhật **khi thỏa điều kiện** (`... DO UPDATE ... WHERE ...`) |
| **Row-value comparison** | So sánh bộ giá trị theo thứ tự từ điển: `(a, b) < (c, d)` ⇔ `a < c` hoặc (`a = c` và `b < d`) |
| **Order-independent + idempotent** | Chạy theo thứ tự nào, chạy bao nhiêu lần, kết quả cuối vẫn vậy → consumer chạy song song/nhận trùng đều an toàn |
| **Mutation check** | Cố ý phá code (bỏ một điều kiện) để xem test có thật sự đỏ không — chứng minh test *bảo vệ* hành vi đó |
| **Additive change** | Thêm field mới vào event mà không đổi version: consumer cũ bỏ qua field lạ nên không hỏng |

---

## 2. Bức tranh tổng thể

```
 Client ──POST /rooms/:id/read {messageId}──► gateway (proxy rooms/*, có sẵn)
                                                  │
                                                  ▼
                                            chat-service
                                  1. là thành viên? (403 nếu không)
                                  2. message thuộc phòng này? (404 nếu không)
                                  3. publish message.read (best-effort, không chờ)
                                                  │
                                                  ▼
                                      ┌──────────────────────┐
   message.created (từ Phase 6) ────► │  exchange chat.events │ ◄──── message.read
                                      └───┬──────────────┬────┘
                          bind message.created        bind message.created + message.read
                                          │                           │
                                          ▼                           ▼
                              notifications.work              analytics.work
                              (Phase 6, prefetch=1)           (prefetch=10, SONG SONG)
                                                                      │
                                                                      ▼
                                                           analytics-service
                                                   message.created → INSERT ... DO NOTHING
                                                   message.read    → upsert CÓ ĐIỀU KIỆN (chỉ tiến)
                                                                      │
                                                                      ▼
                                                   Postgres analytics_db (AnalyticsMessage, ReadState)
                                                                      ▲
                                  GET /rooms/:id/stats (nội bộ, x-internal-secret)
```

Hai điểm khác biệt lớn so với Phase 6:

1. analytics-service có **DB riêng** (`analytics_db`) và **API HTTP nội bộ** — không chỉ là consumer thuần.
2. Consumer chạy **`prefetch=10` (song song có chủ đích)** thay vì `prefetch=1`. Đây là hệ quả trực tiếp của việc làm cho side-effect an toàn với song song (Task 5).

---

## Task 1 — Hợp đồng event và publisher tổng quát

**Mục tiêu:** định nghĩa event `message.read`, bổ sung field cho `message.created`, và cho `EventPublisher` publish được **nhiều loại event**.

### 1.1 Event `message.read` v1

```json
{
  "eventId": "uuid", "type": "message.read", "version": 1,
  "occurredAt": "ISO", "correlationId": "...",
  "data": { "roomId": "...", "userId": "...",
            "messageId": "...", "messageCreatedAt": "ISO", "readAt": "ISO" }
}
```

Cùng "phong bì" (envelope) với `message.created` — `eventId/type/version/occurredAt/correlationId` — chỉ khác phần `data`.

**Vì sao có `messageCreatedAt` trong event?** Con trỏ được so sánh theo **vị trí tin nhắn**
(`createdAt`, `id`). Nếu event chỉ mang `messageId`, analytics-service phải tra thời điểm tạo từ bảng
`AnalyticsMessage` — nhưng event `message.created` của tin đó **có thể chưa tới, tới sau, hoặc đã mất**
(không đảm bảo thứ tự giữa hai loại event). Mang sẵn `messageCreatedAt` thì consumer **tự đủ thông tin**, không phụ thuộc event khác. Đây là nguyên tắc thiết kế event: *consumer không nên phụ thuộc vào việc đã thấy event khác trước đó.*

### 1.2 Khóa so sánh: vị trí message, **không phải `readAt`**

| Cách so sánh | Vì sao sai/đúng |
|---|---|
| ❌ Theo `readAt` (thời điểm đọc) | Đồng hồ của nhiều instance chat-service lệch nhau; và quan trọng hơn: **đọc tin cũ sau tin mới vẫn có `readAt` mới hơn** → con trỏ vẫn bị kéo lùi |
| ✅ Theo `(messageCreatedAt, messageId)` | Là *vị trí thật* của tin trong phòng; đọc tin cũ sau tin mới có vị trí nhỏ hơn → bị từ chối |

`readAt` vẫn được lưu nhưng **chỉ để hiển thị**; nó là *thời điểm server nhận yêu cầu* (client không tự gửi, tránh bị giả mạo).

**Vì sao kèm `messageId` trong khóa?** Hai tin có thể có cùng `createdAt` (độ phân giải mili-giây). `messageId` là **tiêu chí phá hòa** để thứ tự là *toàn phần* (không bao giờ hai vị trí khác nhau mà "bằng nhau").

### 1.3 `message.created` thêm `data.createdAt`

Thêm field là thay đổi **additive**: vẫn `version: 1`. notification-service bỏ qua field lạ (`parseEvent` của nó không từ chối field thừa; 75 test của nó vẫn xanh — xem ledger P7-R8). Nếu đổi cấu trúc *không* tương thích mới phải lên `version: 2`.

### 1.4 `EventPublisher` tổng quát

Trước đây: chỉ có `publishMessageCreated`, routing key cố định `message.created`.
Bây giờ:

```ts
publishMessageCreated(event) { return this.publish(event); }
publishMessageRead(event)    { return this.publish(event); }
private publish(event: ChatEvent) { ... channel.publish(EXCHANGE, event.type, ...) }   // routing key = event.type
```

**Routing key = `event.type`** → thêm loại event mới không cần sửa logic định tuyến; consumer chỉ cần bind đúng key. Mọi tính chất cũ (best-effort, không bao giờ reject, chờ confirm, đếm `stats`) giữ nguyên.
`test/amqp.ts#listenForEvents` nay nhận danh sách routing key để test lắng nghe được cả hai loại.

---

## Task 2 — `POST /rooms/:roomId/read`

**Mục tiêu:** endpoint cho client báo "tôi đã đọc tới tin X".

### 2.1 `RoomsService.markRead`

```ts
await this.assertMember(userId, roomId);                                  // (1)
const message = await prisma.message.findFirst({ where: { id: messageId, roomId } });   // (2)
if (!message) throw new NotFoundException('Message not found in this room');
const readAt = new Date();
const event = buildMessageReadEvent({ roomId, userId, message, readAt, correlationId: correlationId ?? randomUUID() });
void this.events.publishMessageRead(event);                              // (3) không await
return { roomId, messageId, readAt: readAt.toISOString() };
```

| Bước | Vì sao |
|---|---|
| (1) `assertMember` | Chỉ thành viên mới đánh dấu đọc được → **403** nếu không |
| (2) `findFirst({ id, roomId })` | Điều kiện kép: tin phải **thuộc phòng này**. Nếu tin tồn tại nhưng ở phòng khác → **404** (và *không publish gì*). Chặn việc dùng `messageId` của phòng khác để làm bẩn dữ liệu |
| `readAt = new Date()` | Do **server** quyết định, client không gửi |
| (3) `void publish...` | Cùng nguyên tắc Task 9 Phase 6: broker lỗi không làm hỏng/ chậm request. Lỗi broker → người dùng vẫn nhận 201 |

Lấy `message.createdAt` từ DB (nguồn sự thật) chứ không tin client — client chỉ gửi `messageId`.

### 2.2 Controller và DTO

```ts
@Post(':roomId/read')
@UseGuards(JwtAuthGuard)          // CHỈ JWT — không chấp nhận x-internal-secret
markRead(@Req() req, @Param('roomId') roomId, @Body() dto: MarkReadDto, @Headers('x-correlation-id') cid?) { ... }
```

```ts
export class MarkReadDto { @IsString() @MinLength(1) messageId!: string; }
```

- `JwtAuthGuard` *riêng* (khác `sendMessage` dùng `JwtOrInternalAuthGuard`): "đọc" là hành động **của một người dùng thật**; không có lý do cho đường nội bộ gọi thay. Test xác nhận: có JWT → 201; thiếu `messageId` → 400; chỉ có header nội bộ → 401.
- `class-validator` kiểm tra `messageId` là chuỗi không rỗng → thiếu thì 400.
- Correlation id đi qua `sanitizeCorrelationId` như `sendMessage`.
- Gateway **không cần sửa**: route `rooms/*` đã proxy sẵn (và Phase 6 đã làm proxy forward `X-Correlation-Id`).

### 2.3 Sửa lỗi test dùng chung trạng thái

Một test cũ giả lập "broker down" bằng cách gán `publisher.channel = undefined` mà **không khôi phục**. Nó chỉ không gây hại vì là test cuối cùng. Thêm test mới phía sau thì sẽ bị ảnh hưởng ("shared-state test bug"). Sửa bằng helper `simulateBrokerDown` có **hoàn tác**. Bài học: test dùng chung trạng thái phải tự dọn, nếu không bug chỉ lộ khi thêm test sau.

### 2.4 Kiểm chứng

`npx jest` ở gốc: 105 test xanh; `tsc --noEmit` sạch. tsconfig gốc `exclude` thêm `analytics-service` (cùng lý do với các service con khác — nếu không TypeScript nạp **hai bản** `@nestjs/common` làm các spec chat-service không biên dịch được, xem ledger P7-R12).

---

## Task 3 — Scaffold, config, schema Prisma

### 3.1 Config

Cùng khuôn `loadConfig(env)` như notification-service. Khác biệt:

| Giá trị | Mặc định | Ý nghĩa |
|---|---|---|
| `AMQP_URL`, `INTERNAL_SECRET` | **bắt buộc** | thiếu thì dừng ngay |
| `RETRY_TTL_MS` | `10000` | **một** retry queue → chỉ một số (không phải mảng 3 như Phase 6) |
| `PREFETCH` | `10` | số message chưa ack được xử lý cùng lúc |
| `MAX_ATTEMPTS` | `3` | số lần xử lý tối đa trước khi vào DLQ |
| `RECONNECT_DELAY_MS` | `1000` | |

Không có `REDIS_URL`/`PUSH_WEBHOOK_URL`: service này dùng Postgres chứ không dùng Redis/webhook.

### 3.2 Schema Prisma — hai bảng

```prisma
model AnalyticsMessage {            // mỗi dòng = một message.created
  messageId String   @id            // khóa chính → INSERT idempotent
  roomId, senderId  String
  createdAt DateTime
  @@index([roomId, createdAt, messageId])   // phục vụ truy vấn đếm/unread theo phòng
}

model ReadState {                   // mỗi dòng = con trỏ của 1 thành viên trong 1 phòng
  roomId, userId  String
  lastReadMessageId        String
  lastReadMessageCreatedAt DateTime
  readAt                   DateTime
  @@id([roomId, userId])            // khóa chính kép → mỗi (phòng, người) đúng một dòng
}
```

- **Khóa chính chính là cơ chế chống trùng:** `messageId` unique ⇒ cùng một `message.created` tới hai lần chỉ tạo một dòng. `(roomId, userId)` ⇒ chỉ có một con trỏ.
- **Index `(roomId, createdAt, messageId)`** khớp đúng thứ tự so sánh dùng trong `unreadCount` và `lastMessageAt`.
- Migration được **viết tay** rồi kiểm bằng `prisma migrate diff` (không có sai khác giữa schema và migration) — vì Prisma không sinh ra được câu upsert có điều kiện, và để bảo đảm migration khớp schema.
- DB riêng `analytics_db` (microservice sở hữu dữ liệu của mình, không chọc vào DB của chat-service).

---

## Task 4 — Validate event

`parseEvent(Buffer)` giống Phase 6 (cùng kiểu `{ ok, ... } | { ok: false, reason }`), nhưng xử lý **hai loại event** và **chặt hơn** ở ngày giờ.

### 4.1 Hai loại event

```ts
if (e.type !== 'message.created' && e.type !== 'message.read') → invalid-schema
...
const dataOk = e.type === 'message.created' ? (kiểm data của created) : (kiểm data của read);
```

Phong bì (`eventId`, `occurredAt`, `correlationId`, `data` là object) kiểm chung; phần `data` kiểm theo loại. Vẫn tách `unsupported-version` khỏi `invalid-schema`.

### 4.2 Ngày giờ phải đúng một định dạng — vì sao nghiêm vậy?

```ts
const ISO_UTC = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;   // đúng kiểu Date#toISOString()
const isIsoDate = (v) => typeof v === 'string' && ISO_UTC.test(v) && !Number.isNaN(Date.parse(v));
```

Chỉ chấp nhận `2026-12-02T10:00:00.123Z` (UTC, có mili-giây, có `Z`). Lý do: ngày giờ này được **đưa thẳng vào SQL để so sánh thứ tự**. Nếu cho phép định dạng khác (múi giờ `+07:00`, không có mili-giây, ngày kiểu `12/02/2026`), JavaScript và Postgres có thể **hiểu khác nhau** → thứ tự bị sai → con trỏ hỏng *một cách âm thầm*. Nghiêm ở cửa vào để khỏi phải đoán ở phía sau (ledger P7-R7).

- Chuỗi đúng định dạng *nhưng không phải ngày thật* (như `2026-13-45T...`) bị loại bởi `Date.parse` → `NaN`.
- `correlationId` cũng được kiểm bằng cùng regex an toàn `[A-Za-z0-9._-]{1,128}` ngay ở schema (analytics-service không tin ai).
- **Field thừa được bỏ qua** (không từ chối) → `message.created` có thêm `preview`, `recipientIds` (dành cho notification) mà analytics không dùng vẫn hợp lệ. Đây là điều kiện để thay đổi additive an toàn.

---

## Task 5 — AnalyticsRepository: con trỏ chỉ tiến

**Đây là trái tim của Phase 7.** Ba hàm: `recordMessageCreated`, `recordRead`, `getRoomStats`.

### 5.1 `recordMessageCreated` — idempotent

```sql
INSERT INTO "AnalyticsMessage" ("messageId","roomId","senderId","createdAt")
VALUES (...)
ON CONFLICT ("messageId") DO NOTHING
```

Đã có `messageId` đó rồi thì **không làm gì**. Nhận event hai lần, ba lần → vẫn một dòng; thứ tự tới không ảnh hưởng. Test: replay không đếm đôi.

### 5.2 `recordRead` — một câu SQL, atomic, chỉ tiến

```sql
INSERT INTO "ReadState" (roomId, userId, lastReadMessageId, lastReadMessageCreatedAt, readAt)
VALUES (...)
ON CONFLICT ("roomId","userId") DO UPDATE SET
  "lastReadMessageId" = EXCLUDED."lastReadMessageId",
  "lastReadMessageCreatedAt" = EXCLUDED."lastReadMessageCreatedAt",
  "readAt" = EXCLUDED."readAt"
WHERE ("ReadState"."lastReadMessageCreatedAt","ReadState"."lastReadMessageId")
    < (EXCLUDED."lastReadMessageCreatedAt", EXCLUDED."lastReadMessageId")
```

Đọc từng phần:

| Phần | Nghĩa |
|---|---|
| `INSERT ... VALUES` | Chưa có con trỏ → tạo mới |
| `ON CONFLICT (roomId, userId) DO UPDATE` | Đã có con trỏ → thử cập nhật |
| `EXCLUDED.x` | Giá trị *mới* mà ta đang cố ghi |
| `ReadState.x` | Giá trị *cũ* đang nằm trong bảng |
| `WHERE (cũ) < (mới)` | **Chỉ cập nhật nếu vị trí cũ nhỏ hơn vị trí mới** — so sánh bộ `(createdAt, id)` theo thứ tự từ điển |

Điều gì xảy ra theo từng tình huống:

| Tình huống | Kết quả |
|---|---|
| Chưa có con trỏ | Tạo mới |
| Đọc tới tin **mới hơn** con trỏ | `cũ < mới` đúng → cập nhật |
| Đọc tới tin **cũ hơn** con trỏ (event đến muộn) | `cũ < mới` sai → **bỏ qua** (con trỏ không lùi) |
| Replay đúng vị trí đã có | `cũ < mới` sai (bằng nhau) → bỏ qua; **giữ `readAt` của lần đầu** |
| Tin cũ hơn nhưng `readAt` mới hơn | Vẫn bị bỏ qua (vì so vị trí, không so `readAt`) |
| Hai tin cùng `createdAt` | `messageId` phá hòa |

### 5.3 Vì sao *một câu SQL* chứ không "đọc – so sánh – ghi" trong code?

```
Cách SAI (race):
   Worker A: SELECT con trỏ → #50
   Worker B: SELECT con trỏ → #50
   Worker A: #80 > #50 → UPDATE ghi #80
   Worker B: #60 > #50 → UPDATE ghi #60     ← ghi đè #80 bằng #60!  (A và B đọc cùng giá trị cũ)
```

Cách đúng: điều kiện `WHERE` được kiểm **bên trong cùng một câu lệnh**, ngay lúc Postgres giữ khóa dòng. Khi hai câu chạy đồng thời trên cùng dòng, câu thứ hai **chờ** câu thứ nhất xong, rồi đánh giá `WHERE` trên *phiên bản dòng mới nhất* → thấy #80 → từ chối #60. Không cần khóa ở tầng ứng dụng, không cần transaction `SERIALIZABLE`, không cần bảng dedupe (so với các phương án đã loại ở bảng quyết định).

Dùng `$executeRaw` vì `upsert` của Prisma **không biểu diễn được** phần `WHERE` có điều kiện này. Tham số được truyền qua template tag nên Prisma tự **tham số hóa** (chống SQL injection).

### 5.4 Vì sao ép kiểu `::timestamp(3)`?

Ngày giờ đi vào SQL dưới dạng chuỗi ISO rồi ép bằng `${...}::timestamp(3)`. Cột là `TIMESTAMP(3)` (không có múi giờ — Prisma lưu giờ UTC "trần"). Ép từ chuỗi có `Z`: phép ép `::timestamp` **bỏ phần `Z`** mà không áp dụng múi giờ của session Postgres, nên giờ UTC được lưu nguyên. Nếu để Postgres tự suy luận có thể bị lệch theo múi giờ session. Kết hợp với Task 4 (chỉ nhận đúng ISO-UTC) là đủ chặt.

### 5.5 Hệ quả: không cần bảng dedupe, consumer chạy song song được

Cả hai thao tác ghi đều:
- **idempotent** (làm N lần = 1 lần), và
- **order-independent** (thứ tự không ảnh hưởng kết quả cuối).

Hai tính chất này là lý do ở Task 6 có thể đặt `prefetch=10` và không cần bảng `processed_events`. Một bảng dedupe còn có thể **lệch** với side-effect (ghi dedupe xong mà side-effect chưa ghi, hoặc ngược lại) — khi side-effect đã tự an toàn thì bảng đó chẳng thêm gì (ledger P7-R5).

### 5.6 `getRoomStats`

```ts
{ roomId, messageCount, lastMessageAt, readers: [{ userId, lastReadMessageId, readAt, unreadCount }] }
```

Ba truy vấn chạy song song (`Promise.all`): đếm tin, lấy `createdAt` lớn nhất, lấy các `ReadState` của phòng. Sau đó với mỗi người đọc, đếm `unreadCount`:

```ts
where: {
  roomId,
  senderId: { not: s.userId },                       // tin của chính mình không tính là chưa đọc
  OR: [
    { createdAt: { gt: s.lastReadMessageCreatedAt } },                                  // sau con trỏ theo thời gian
    { createdAt: s.lastReadMessageCreatedAt, messageId: { gt: s.lastReadMessageId } },  // cùng thời điểm: theo id
  ],
}
```

Biểu thức `OR` chính là **cùng quy tắc so sánh** `(createdAt, messageId) > con trỏ` của `recordRead`, viết lại dưới dạng điều kiện Prisma — đảm bảo "chưa đọc" và "con trỏ" dùng một thứ tự nhất quán.

Lưu ý: chỉ những thành viên **đã từng đọc** mới có dòng `ReadState`, nên người chưa đọc lần nào **không xuất hiện** trong `readers` (và không có `unreadCount`). Đủ cho phase này; Phase 10 sẽ làm unread cho mọi thành viên.

### 5.7 Kiểm chứng bằng *mutation*

Test chạy trên **Postgres thật** (không mock). Điểm đặc biệt: bộ test có kịch bản **40 event đọc xáo trộn thứ tự, chạy đồng thời → con trỏ cuối cùng phải là tin mới nhất**. Rồi làm *mutation check*: tạm xóa mệnh đề `WHERE` của upsert → **6 test chuyển đỏ** → khôi phục. Điều này chứng minh test thật sự bảo vệ hành vi "chỉ tiến" chứ không pass nhầm.

---

## Task 6 — Topology, consumer, stats API

### 6.1 Topology

```ts
queue analytics.work  ← bind message.created  VÀ  message.read        (durable)
queue analytics.retry   x-message-ttl = retryTtlMs
                        x-dead-letter-exchange = ''  (default exchange)
                        x-dead-letter-routing-key = 'analytics.work'
queue analytics.dlq                                                    (durable)
```

So với Phase 6:

| | notification | analytics |
|---|---|---|
| Queue làm việc | `notifications.work` (bind `message.created`) | `analytics.work` (bind **cả hai** key) |
| Retry | **3 bậc** (5s/30s/5m) | **1 queue** (TTL cố định) |
| Dead-letter | default exchange | default exchange (**giữ nguyên trick**) |

**Vì sao 1 retry queue là đủ?** Ở Phase 6, 3 bậc backoff dài ra (5 phút!) là để *chờ provider hồi phục* — gọi liên tục sẽ làm provider quá tải. Ở analytics, side-effect là **ghi DB idempotent**; lỗi thường chỉ là DB chập chờn thoáng qua, không cần chờ lâu và tăng dần (ledger P7-R9).

**Vì sao vẫn dead-letter qua default exchange?** Y hệt lý do Phase 6, giờ trở thành **vấn đề thật**: hai consumer cùng bind `message.created`. Nếu analytics dead-letter qua `chat.events`, **notification-service sẽ nhận bản trùng** (và ngược lại). Test `topology.spec` chứng minh bằng cách dựng consumer thứ hai trên `chat.events` rồi khẳng định nó *không* nhận gì khi analytics retry — đây chính là tiêu chí #7 của spec.

### 6.2 `AnalyticsConsumer` — khác `NotificationConsumer` ở đâu

Phần lớn khuôn giống Phase 6 (parse → DLQ nếu hỏng; chỉ retry khi lỗi *xử lý*; publish bản sao rồi mới ack; nack khi không thể chuyển tiếp; `beforeApplicationShutdown` hủy consumer rồi chờ message đang làm). Điểm khác:

**(a) `prefetch(10)` — song song có chủ đích**

```ts
await channel.prefetch(this.config.prefetch);   // 10
```

Phase 6 dùng `prefetch=1` vì webhook là side-effect ra ngoài, cần tuần tự. Ở đây `recordMessageCreated`/`recordRead` đã an toàn với song song và đảo thứ tự (Task 5), nên cho 10 message chạy cùng lúc để **tăng thông lượng**. Ledger P7-R6 nói thẳng lý do: `prefetch=1` sẽ **che giấu** vấn đề (thứ tự tuần tự khiến lỗi race không bao giờ lộ) thay vì **giải quyết** nó. Test: 30 event đọc **publish theo thứ tự ngược**, `prefetch=10` → con trỏ vẫn kết thúc ở tin mới nhất.

**(b) `inflight` là một `Set`, không phải một ô**

```ts
private readonly inflight = new Set<Promise<void>>();
```

Phase 6 chỉ có tối đa 1 message đang làm nên một biến là đủ. Ở đây có thể có nhiều handler chạy đồng thời — và sau reconnect, handler *cũ* có thể còn chạy cạnh handler *mới*. Shutdown chờ `Promise.allSettled([...this.inflight])`.

**(c) Phân biệt hai tầng lỗi**

```ts
try {
  const parsed = parseEvent(...)           // hỏng schema → DLQ ngay + ack
  try { await this.apply(parsed.event); }  // lỗi xử lý (DB) → retryOrPark
  catch (err) { await this.retryOrPark(...); }
  channel.ack(msg);
} catch (err) {                            // không thể chuyển tiếp message (broker trục trặc) → nack(requeue)
  ...
}
```

| Loại lỗi | Xử lý | Vì sao |
|---|---|---|
| Event hỏng/sai version | DLQ ngay, không retry | Retry vô ích (poison message) |
| Lỗi khi `apply` (DB tạm lỗi) | Retry tối đa `MAX_ATTEMPTS` rồi DLQ | Có thể tự hết |
| Không chuyển tiếp nổi message | `nack(requeue)` sau một nhịp | Tuyệt đối không để mất message |

**(d) Đếm số lần thử**

```ts
const attempt = Number(headers['x-attempt'] ?? 0);
if (attempt + 1 < maxAttempts) → publish vào analytics.retry, x-attempt = attempt + 1
else                           → DLQ (x-reason = retries-exhausted)
```

Với `MAX_ATTEMPTS=3`: lần xử lý đầu (attempt 0) lỗi → retry (attempt 1) lỗi → retry (attempt 2) lỗi → DLQ. Tức **tổng cộng 3 lần xử lý** rồi mới bỏ cuộc. (Khác Phase 6: ở đó 1 lần đầu + 3 retry = 4 lần gọi.)

**(e) Mọi thứ khác không đổi:** copy rồi ack sau confirm, bỏ header `x-death`, `msg === null` → `restart()`.

### 6.3 `BrokerService`

Cùng thiết kế với notification-service (tự reconnect, assert lại topology mỗi lần kết nối, `onReady` chạy handler cho channel hiện tại và tương lai). Điểm cần nhớ: test `analytics.lifecycle.spec` chứng minh **khởi động khi broker chưa có → tự nối khi broker xuất hiện → tiêu thụ được**, và **tắt sạch khi đang rảnh**.

### 6.4 Stats API nội bộ

```ts
@Controller('rooms') @UseGuards(InternalSecretGuard)
@Get(':roomId/stats') stats(roomId) → repository.getRoomStats(roomId)
```

**`InternalSecretGuard` — xác thực service-to-service:**

```ts
const given = Buffer.from(typeof header === 'string' ? header : '');
const expected = Buffer.from(this.config.internalSecret);
if (given.length !== expected.length || !timingSafeEqual(given, expected)) throw new UnauthorizedException(...)
```

| Chi tiết | Vì sao |
|---|---|
| Header `x-internal-secret` | Secret dùng chung giữa các service nội bộ |
| `timingSafeEqual` | So sánh **thời gian không đổi**: `===` dừng ở ký tự khác đầu tiên nên kẻ tấn công đo thời gian phản hồi mà đoán dần secret (timing attack) |
| Kiểm độ dài trước | `timingSafeEqual` **ném lỗi** nếu hai buffer khác độ dài, nên phải so độ dài trước (và độ dài secret không phải bí mật cần giấu) |
| `typeof header === 'string' ? header : ''` | Header có thể là mảng/undefined — coi như rỗng thay vì crash |

**Vì sao KHÔNG qua gateway (ledger P7-R10)?** Nếu public qua gateway, phải kiểm tra "người này có phải thành viên phòng không" — mà dữ liệu thành viên nằm ở chat-service, tức phải gọi chéo service. Dùng API nội bộ bảo vệ bằng secret thì đơn giản và an toàn hơn; consumer của nó (dashboard, service khác) là *service*, không phải người dùng cuối. Còn `POST /rooms/:id/read` thì đã đi qua proxy `rooms/*` sẵn có.

### 6.5 Ráp `AppModule` và `main.ts`

```ts
@Module({ imports: [ConfigModule, PrismaModule],
          controllers: [StatsController],
          providers: [AnalyticsRepository, BrokerService, AnalyticsConsumer, InternalSecretGuard] })
```

Khác Phase 6: `main.ts` dùng `NestFactory.create` (có **HTTP**, cổng mặc định 3020 qua `PORT` — Phase 9: sửa thành **3030**, vì 3020 trùng gateway; `AppModule` nay import `ConsumerModule` + `HealthModule`) chứ không phải `createApplicationContext`, vì service này phục vụ stats API. `enableShutdownHooks()` để SIGTERM chạy chuỗi shutdown (hoàn tất message đang dở, rồi đóng channel và Prisma).

Ledger ghi: **Task 7 cũ (stats API) được gộp vào Task 6** vì spec của consumer cần dựng `AppModule` đầy đủ.

---

## Task 7 — Hạ tầng, smoke test

### 7.1 Hạ tầng

- `scripts/test-infra.sh`: tạo DB `analytics_dev`, `analytics_test` và `analytics-service/.env.test`.
- `docker-compose.yml`: thêm hai service Postgres cho analytics.
- **Ghi chú trung thực (ledger P7-R11):** phiên làm việc này chạy hạ tầng test bằng **Docker** (Postgres 16, Redis 7, RabbitMQ 3.12 ở cổng mặc định) vì máy không có bản native; script `test-infra.sh` được mở rộng nhưng **chưa chạy** thực tế. Vẫn là dịch vụ thật, không mock.

### 7.2 Smoke test `scripts/smoke-phase7.sh`

Khởi động auth, chat, gateway, analytics và chạy kịch bản qua gateway thật:

| Bước | Kiểm tra |
|---|---|
| Gửi 3 tin, đọc tới m1 | `unreadCount` = **2** |
| Đọc tới m3 | `unreadCount` = **0** |
| Đọc lại m1 (đọc cũ) | Con trỏ **vẫn ở m3** (không lùi) |
| 403 / 404 / 400 / 401 | Đúng phân quyền và validate |
| Correlation id | Đi tới tận analytics |

### 7.3 Kết quả xác nhận

root **105** test, analytics-service **51**, notification-service **75** (2 skipped, do cần `rabbitmqctl`) — tất cả xanh; smoke test toàn `ok`. Cả 7 tiêu chí hoàn thành trong spec được tick, kèm tên test chứng minh từng tiêu chí.

---

## Bảng so sánh notification vs analytics

| Khía cạnh | notification-service (Phase 6) | analytics-service (Phase 7) |
|---|---|---|
| Bản chất side-effect | Gọi webhook ra ngoài (không thể "hoàn tác") | Ghi DB nội bộ (idempotent + chỉ tiến) |
| Nơi lưu trạng thái | Redis (khóa idempotency) | Postgres (khóa chính + upsert có điều kiện) |
| Chống trùng | Claim → gọi → `done` (cần cơ chế riêng) | **Tự idempotent**, không cần cơ chế riêng |
| Concurrency | `prefetch=1` (tuần tự) | `prefetch=10` (song song) |
| Retry | 3 bậc TTL (5s/30s/5m) + DLQ | 1 queue TTL (10s) + DLQ, `MAX_ATTEMPTS=3` |
| Phân loại lỗi | 4xx → `rejected`, 429/5xx → retry | Schema hỏng → DLQ; lỗi DB → retry |
| Dead-letter | Default exchange | Default exchange (cùng lý do) |
| `inflight` | Một ô | `Set` |
| Giao diện | Không HTTP (application context) | HTTP nội bộ (`GET /rooms/:id/stats`) |
| Event lắng nghe | `message.created` | `message.created` + `message.read` |

**Bài học tổng quát:** *khi side-effect không thể tự an toàn* (gửi webhook), phải dựng cơ chế bảo vệ bên ngoài (Redis claim, tuần tự). *Khi có thể làm side-effect tự an toàn* (upsert có điều kiện), thì bỏ được cơ chế bên ngoài và còn được lợi song song. Ưu tiên thiết kế side-effect tự idempotent.

---

## Bảng quyết định thiết kế

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| Ngữ nghĩa "đã đọc tới tin X" (1 con trỏ / người / phòng) | Gọn, ít event, ít dữ liệu | Đánh dấu từng tin (nhiều event, bảng lớn) |
| Khóa so sánh `(messageCreatedAt, messageId)` | Là vị trí thật; không phụ thuộc đồng hồ | So `readAt` (lệch đồng hồ; đọc tin cũ sau vẫn lùi) |
| Trạng thái đọc ở analytics-service (DB riêng) | Có chỗ để dạy bài non-commutative; tách trách nhiệm | Lưu ở chat-service |
| Ghi có điều kiện bằng **một câu SQL** | Atomic ở DB, không race, không khóa app | Đọc–so sánh–ghi trong app (race); `SERIALIZABLE`/lock |
| `prefetch=10` | Handler đã an toàn nên song song để tăng thông lượng | `prefetch=1` (che giấu thay vì giải quyết) |
| Không có bảng dedupe | Side-effect tự idempotent; bảng dedupe có thể lệch | Bảng `processed_events` |
| 1 retry queue + `MAX_ATTEMPTS=3` | Side-effect idempotent không cần backoff dài | 3 bậc như notification (thừa) |
| Dead-letter qua default exchange | Hai consumer cùng bind `message.created`, tránh bản trùng | Dead-letter qua `chat.events` |
| `messageCreatedAt` đi kèm trong event | Consumer không phụ thuộc đã thấy `message.created` chưa | Chỉ mang `messageId` rồi tra bảng |
| Chỉ chấp nhận ISO-UTC chặt | Tránh JS/Postgres hiểu ngày khác nhau → sai thứ tự | Chấp nhận mọi định dạng ngày |
| Stats API nội bộ + `x-internal-secret`, `timingSafeEqual` | Tránh kiểm tra thành viên chéo service; chống timing attack | Public qua gateway |
| `message.created` thêm `createdAt` (additive, vẫn v1) | Không phá consumer cũ | Tăng lên v2 |
| Dùng mutation check | Chứng minh test thật sự bảo vệ hành vi | Chỉ tin test xanh |

---

## Chuyện gì xảy ra khi… (kịch bản lỗi)

| Tình huống | Hệ thống phản ứng |
|---|---|
| Hai `message.read` đến **ngược thứ tự** | Cái cũ hơn không thỏa `WHERE` → bị bỏ qua; con trỏ ở vị trí lớn nhất |
| Hai `message.read` xử lý **đồng thời** | Câu thứ hai chờ khóa dòng, đánh giá lại `WHERE` trên bản mới nhất → không ghi đè bằng cái cũ |
| Cùng `message.read` bị giao 3 lần | Lần 2, 3 bằng vị trí → no-op; **giữ `readAt` của lần đầu** |
| `message.created` bị giao trùng | `ON CONFLICT DO NOTHING` → không đếm đôi |
| `message.read` đến **trước** `message.created` của tin đó | Không sao: event tự mang `messageCreatedAt` |
| `message.created` bị mất | Chỉ làm `messageCount`/`unreadCount` thiếu tin đó; con trỏ vẫn đúng |
| DB lỗi thoáng qua | `apply` ném lỗi → vào `analytics.retry` → quay về `analytics.work` → thành công |
| DB lỗi kéo dài | Sau `MAX_ATTEMPTS` lần xử lý → DLQ, `x-reason=retries-exhausted` |
| Event JSON hỏng / sai schema / ngày không đúng ISO-UTC | DLQ ngay với `x-reason`, không retry |
| Không chuyển tiếp nổi message (broker trục trặc) | Chờ `reconnectDelayMs` rồi `nack(requeue)` — không mất |
| Khởi động khi broker chưa có | Lên bình thường, thử nối lại; khi broker xuất hiện thì tiêu thụ |
| SIGTERM khi đang xử lý | Hủy consumer, chờ mọi handler đang chạy xong, rồi đóng channel và Prisma |
| analytics retry | Message về `analytics.work` **qua default exchange** → notification-service **không** nhận bản trùng |
| `POST /read` với message của phòng khác | 404, **không publish** event |
| `POST /read` bởi người không phải thành viên | 403 |
| `POST /read` khi broker down | Vẫn 201 (publish nền, lỗi được log và đếm) |
| `GET /stats` không có / sai secret | 401 |

---

## Giới hạn đã biết

1. **Thành viên chưa đọc lần nào không có trong `readers`** (và không có `unreadCount`). Unread cho mọi thành viên → Phase 10.
2. **Phòng chỉ có 1 thành viên:** `message.created` không được publish (Phase 6 không publish khi không có người nhận) nên analytics **không đếm** các tin đó.
3. **Chưa có UI web** để đánh dấu đã đọc / hiển thị unread → Phase 10.
4. **Chưa có health/readiness và metrics cho DLQ** → Phase 9. (Phase 9: health/readiness đã làm — xem [`phase9-explain`](./2026-12-07-phase9-health-readiness-explain.md); metrics DLQ vẫn mở.)
5. **Chưa có outbox:** chat-service crash giữa lưu DB và publish thì mất event (giống Phase 6).
6. **Hạ tầng test chạy qua Docker** trong phiên này; script `test-infra.sh` native chưa được chạy thật.
7. **Thứ tự phá hòa theo `messageId`** là tuần tự theo giá trị chuỗi — nhất quán và đủ để cho thứ tự toàn phần, nhưng không phản ánh "tin nào gửi trước" khi hai tin trùng mili-giây.

---

## Tự kiểm tra

1. Vì sao con trỏ đọc **không giao hoán** còn "đếm tin" thì có? Cho ví dụ hai event đảo thứ tự gây sai.
2. Vì sao so sánh theo `(messageCreatedAt, messageId)` mà không theo `readAt`? Cho một tình huống mà `readAt` vẫn làm con trỏ lùi.
3. Vì sao một câu SQL `ON CONFLICT DO UPDATE ... WHERE` an toàn hơn "SELECT rồi UPDATE" trong code? Hai worker cùng chạy sẽ xảy ra gì ở mỗi cách?
4. Vì sao event `message.read` mang `messageCreatedAt` thay vì để consumer tra từ bảng?
5. Vì sao analytics không cần bảng dedupe còn notification cần Redis claim? Điều gì khác nhau ở bản chất side-effect?
6. Vì sao analytics dùng `prefetch=10` mà notification dùng `prefetch=1`? "Che giấu thay vì giải quyết" nghĩa là gì?
7. Vì sao `inflight` là `Set`? Chuyện gì có thể xảy ra nếu chỉ dùng một biến?
8. Vì sao analytics chỉ cần **một** retry queue? Với `MAX_ATTEMPTS=3`, message được xử lý tối đa mấy lần?
9. Vì sao `parseEvent` chỉ chấp nhận định dạng ngày ISO-UTC đúng chuẩn?
10. Vì sao `InternalSecretGuard` dùng `timingSafeEqual` và phải kiểm độ dài trước?
11. Vì sao stats API không đi qua gateway?
12. Mutation check là gì và nó chứng minh điều gì mà "test xanh" không chứng minh được?
13. Vì sao analytics phải dead-letter qua default exchange? Test nào chứng minh điều đó?
