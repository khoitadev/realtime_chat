# Phase 7 — analytics-service + read receipt "đã đọc tới message X"

Sub-project của roadmap tổng (`2026-10-10-realtime-chat-v2-roadmap-design.md`),
tiếp theo Phase 6 (`2026-11-08-phase6-rabbitmq-notification-design.md`).

## Mục tiêu

Tách **analytics-service** — consumer thứ hai trên `chat.events` — và đưa vào
hệ thống một side-effect **non-commutative** thật: con trỏ "đã đọc tới message X"
của từng thành viên trong từng phòng.

Roadmap nêu Phase 7 xử lý đúng việc "so sánh timestamp trước khi ghi đè
`readAt`". Hệ thống chưa có read receipt nên Phase này thêm luôn phía chat-service.

| Lỗi bản gốc | Cách làm đúng ở Phase 7 |
|---|---|
| Event đọc được xử lý concurrent / đến sai thứ tự, last-write-wins ghi đè con trỏ mới bằng con trỏ cũ | Ghi **có điều kiện, atomic ở DB**: chỉ tiến, không bao giờ lùi |
| Dedupe event bằng bảng/khóa riêng, dễ lệch với side-effect | Side-effect **tự idempotent** (PK + upsert có điều kiện), không cần dedupe |

## Quyết định đã chốt

| Chủ đề | Quyết định | Phương án đã loại |
|---|---|---|
| Ngữ nghĩa đọc | "Đã đọc tới message X" trong phòng (1 con trỏ / thành viên / phòng) | Đánh dấu đọc từng message (nhiều event, bảng lớn) |
| Khóa so sánh | Vị trí message `(messageCreatedAt, messageId)` | So `readAt`: phụ thuộc đồng hồ nhiều instance, đọc message cũ sau message mới vẫn lùi |
| Trạng thái đọc nằm ở | analytics-service (DB riêng `analytics_db`) | Lưu ở chat-service (không có chỗ cho bài học non-commutative) |
| Ghi có điều kiện | `INSERT ... ON CONFLICT DO UPDATE ... WHERE (cũ) < (mới)` một câu SQL | Đọc–so sánh–ghi trong app (race); lock/transaction SERIALIZABLE |
| Concurrency consumer | `prefetch=10`, xử lý song song có chủ đích | `prefetch=1` (che giấu vấn đề thay vì giải quyết) |
| Retry | 1 retry queue (TTL cố định) + DLQ, tối đa 3 lần | 3 bậc như notification (thừa cho side-effect idempotent) |
| API đọc thống kê | HTTP nội bộ, header `x-internal-secret`, **không** qua gateway | Public qua gateway (cần check membership chéo service) |

`readAt` là thời điểm **server** nhận yêu cầu đọc (client không tự gửi), lưu kèm
con trỏ để hiển thị; nó **không** dùng để so sánh.

## Phạm vi

**Có:**
- chat-service: `POST /rooms/:roomId/read` `{ messageId }` (JWT, phải là thành
  viên, message phải thuộc phòng) → publish `message.read` (best-effort như
  `message.created`). `message.created` thêm `data.createdAt` (additive, vẫn v1).
- `EventPublisher` tổng quát theo `event.type` (routing key = type).
- `analytics-service/`: NestJS (HTTP nội bộ + consumer + Prisma `analytics_db`).
- Hạ tầng: DB `analytics_dev/analytics_test`, `.env.test`, docker-compose.

**Không có:**
- UI web đánh dấu đã đọc, hiển thị unread (Phase 10).
- Gateway route riêng cho analytics (`/rooms/:id/read` đã đi qua proxy `rooms/*`).
- `message.created` cho phòng chỉ có 1 người (Phase 6 không publish khi không có
  người nhận → analytics không đếm các message đó; known limitation).
- Health/readiness, metrics DLQ (Phase 9). Outbox. (Phase 9, 2026-12-07: health/readiness đã làm;
  metrics DLQ và outbox vẫn mở.)

## Event

`message.read` v1 (cùng envelope với `message.created`):

```json
{
  "eventId": "uuid", "type": "message.read", "version": 1,
  "occurredAt": "ISO", "correlationId": "...",
  "data": {
    "roomId": "...", "userId": "...",
    "messageId": "...", "messageCreatedAt": "ISO",
    "readAt": "ISO"
  }
}
```

`messageCreatedAt` đi kèm để analytics không phụ thuộc việc đã nhận
`message.created` của message đó hay chưa (event có thể đến sai thứ tự hoặc mất).

## analytics-service

Bảng (Prisma, `analytics_db`):

- `AnalyticsMessage(messageId PK, roomId, senderId, createdAt)`, index `(roomId, createdAt, messageId)`.
  Insert `ON CONFLICT DO NOTHING` ⇒ `message.created` idempotent và giao hoán.
- `ReadState(roomId, userId PK, lastReadMessageId, lastReadMessageCreatedAt, readAt)`.

Ghi con trỏ (một câu SQL, atomic):

```sql
INSERT INTO "ReadState" (...) VALUES (...)
ON CONFLICT ("roomId","userId") DO UPDATE SET ...
WHERE ("ReadState"."lastReadMessageCreatedAt","ReadState"."lastReadMessageId")
    < (EXCLUDED."lastReadMessageCreatedAt", EXCLUDED."lastReadMessageId")
```

Replay cùng vị trí = no-op (giữ `readAt` của lần đọc đầu). Event cũ hơn = no-op.

`GET /rooms/:roomId/stats` → `{ roomId, messageCount, lastMessageAt, readers:[{userId, lastReadMessageId, readAt, unreadCount}] }`.
`unreadCount` = số message của người khác có vị trí > con trỏ.

Broker: `chat.events` (topic) → queue `analytics.work` bind `message.created` và
`message.read`; `analytics.retry` (TTL, dead-letter qua default exchange về
`analytics.work` — không đi lại `chat.events` nên notification không nhận bản trùng);
`analytics.dlq`. Event hỏng schema → DLQ ngay. Lỗi xử lý (DB) → retry tối đa 3 lần
(header `x-attempt`) rồi DLQ.

## Tiêu chí hoàn thành

- [x] 1. `POST /rooms/:id/read` đúng phân quyền (không thành viên 403, message lạ 404, thiếu `messageId` 400) và publish `message.read` — `rooms.service.spec`, `rooms.controller.spec`, smoke.
- [x] 2. Hai `message.read` tới ngược thứ tự, xử lý song song → con trỏ vẫn ở vị trí lớn nhất — `analytics.repository.spec` (40 read đảo thứ tự, song song), `analytics.consumer.spec` (30 event, prefetch 10). Kiểm chứng bằng mutation: bỏ `WHERE` của upsert thì 6 test đỏ.
- [x] 3. Replay cùng event nhiều lần → trạng thái không đổi; `message.created` trùng không đếm đôi — `analytics.repository.spec`, `analytics.consumer.spec`.
- [x] 4. DB lỗi tạm thời → retry rồi thành công; event hỏng → DLQ; lỗi kéo dài → DLQ sau `MAX_ATTEMPTS` — `analytics.consumer.spec`.
- [x] 5. analytics-service khởi động khi chưa có broker và tự kết nối lại — `analytics.lifecycle.spec`.
- [x] 6. Smoke test end-to-end qua gateway thật: `scripts/smoke-phase7.sh` (gửi 3 message, đọc tới m1 → unread 2, đọc tới m3 → 0, đọc lại m1 → con trỏ vẫn ở m3).
- [x] 7. Retry của analytics không làm consumer khác của `chat.events` nhận bản trùng — `topology.spec`.

## Ghi chú sau khi làm

- `ReadState` chỉ có dòng cho thành viên **đã từng đọc**; thành viên chưa đọc lần nào
  không có trong `readers` (và không có `unreadCount`). Đủ cho Phase 7; unread count
  cho mọi thành viên thuộc Phase 10.
- `tsconfig.json`/`tsconfig.build.json` của chat-service thêm `analytics-service` vào
  `exclude` (cùng lý do với các service con khác: tránh nạp hai bản `@nestjs/common`).
- Test cũ của `rooms.service.spec` giả lập "broker down" bằng cách gán `channel = undefined`
  mà không khôi phục; nay dùng helper `simulateBrokerDown` có hoàn tác để các test sau
  không bị ảnh hưởng.
