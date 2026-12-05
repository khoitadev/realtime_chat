# Phase 8 — search-service (Elasticsearch) + cache-aside thật cho trang đầu message

Sub-project của roadmap tổng (`2026-10-10-realtime-chat-v2-roadmap-design.md`),
tiếp theo Phase 7 (`2026-12-02-phase7-analytics-read-receipts-design.md`).

## Mục tiêu

Tách **search-service** (Elasticsearch) — consumer thứ ba trên `chat.events` —
và sửa đúng bug "cache write-only" của bản gốc: cache được **ghi** nhưng
đường đọc không bao giờ thực sự **tra cache trước**, khiến cache tồn tại mà
vô dụng.

| Lỗi bản gốc (Fix #6) | Cách làm đúng ở Phase 8 |
|---|---|
| `getMessages()` ghi kết quả vào Redis nhưng lần gọi sau vẫn luôn query thẳng Postgres — cache không bao giờ được đọc | `getMessages()` khi gọi không cursor (trang đầu) tra cache **trước**, chỉ query Postgres khi miss, rồi mới ghi cache |
| Không xoá cache khi có dữ liệu mới → trang đầu "cũ" sống mãi tới khi hết hạn | Xoá cache chủ động ngay sau khi `sendMessage()` ghi Postgres thành công |

## Quyết định đã chốt

| Chủ đề | Quyết định | Phương án đã loại |
|---|---|---|
| Nội dung cho search | Thêm field `data.content` đầy đủ vào `message.created` (additive, vẫn version 1 — cùng cách Phase 7 thêm `createdAt`) | search-service tự gọi ngược về chat-service lấy content theo từng message (thêm 1 round-trip/message, thêm phụ thuộc lúc index) |
| Phạm vi search | `GET /rooms/:roomId/search?q=...` — trong 1 room | Search xuyên mọi room của user (cần tổng hợp danh sách room, phạm vi rộng hơn cần thiết cho phase này) |
| Membership check cho search | search-service gọi `GET /internal/rooms/:roomId/members/:userId` (đã có sẵn từ Phase 7, `InternalAuthGuard` + `x-internal-secret`) | Thêm field quyền hạn duplicate dữ liệu vào Elasticsearch (lệch dữ liệu khi member rời room) |
| Idempotency khi index | Elasticsearch document `_id = messageId` — `index()` ghi đè tự nhiên, không cần bảng dedupe | Bảng dedupe riêng (lặp lại đúng pattern đã bị loại ở Phase 7, P7-R5) |
| Invalidate cache trang đầu | Xoá (`DEL`) ngay sau khi `sendMessage()` ghi Postgres thành công | Chỉ dùng TTL ngắn, không xoá chủ động (không sửa đúng bug "write-only", chỉ giảm nhẹ triệu chứng) |
| Khi Redis/Elasticsearch lỗi | Graceful: cache lỗi → coi như miss, query Postgres bình thường; search lỗi ES → `503` rõ ràng, có timeout | Để lỗi hạ tầng chặn luôn đường đọc tin nhắn/API search |
| Gateway routing cho search | Route `rooms/:roomId/search` đăng ký **trước** route `rooms/*` hiện có, forward sang `SEARCH_SERVICE_URL` | Mở rộng route `rooms/*` hiện tại để tự rẽ nhánh (phá vỡ nguyên tắc 1 route = 1 đích rõ ràng của `ProxyController`) |
| Message cũ (trước khi search-service tồn tại) | Có script backfill 1 lần (giống `migrate-users.ts` Phase 4), đọc Postgres (chỉ đọc), index vào ES theo batch, an toàn chạy lại nhiều lần | Bỏ qua, chỉ index message mới từ lúc triển khai |

## Phạm vi

**Có trong Phase 8:**
- `src/messaging/events.ts` (chat-service): `MessageCreatedEvent.data` thêm
  field `content: string` (full, không cắt như `preview`).
- `search-service` (project mới, scaffold như `analytics-service`, không
  Prisma): `ElasticsearchModule`/`ElasticsearchService`, consumer RabbitMQ
  bind vào exchange `message.created` có sẵn (retry TTL queue + DLQ, cùng
  topology pattern Phase 6/7), `GET /rooms/:roomId/search?q=&limit=`
  (JWT qua JWKS + membership check nội bộ).
- Script backfill `search-service/src/backfill/backfill-messages.ts`
  (hoặc tương đương), chạy thủ công 1 lần.
- `gateway`: route mới `rooms/:roomId/search` → `SEARCH_SERVICE_URL`,
  đăng ký trước route `rooms/*` hiện có.
- `chat-service` (`RoomsService`): cache-aside thật cho `getMessages()`
  khi gọi không cursor — key `messages:firstpage:{roomId}:{limit}`, TTL
  ngắn (30s) là lớp phòng hờ, xoá chủ động trong `sendMessage()`.
- `docker-compose.yml` + `scripts/test-infra.sh`: thêm Elasticsearch
  (single-node, security tắt cho dev/test).
- `scripts/smoke-phase8.sh`: boot `auth-service + gateway + chat-service
  + search-service`, verify luồng gửi → search → membership chặn đúng.

**Không có trong Phase 8** (để phase sau hoặc ngoài phạm vi):
- Search nâng cao (fuzzy matching phức tạp, highlight kết quả, phân trang
  kết quả search).
- Search xuyên nhiều room cùng lúc.
- UI web cho tính năng search.
- `/health` readiness check thật cho `search-service` — Phase 9.

## Kiến trúc & luồng dữ liệu

```
chat-service (sendMessage)
  → Postgres insert
  → DEL messages:firstpage:{roomId}:{limit}   (xoá cache trang đầu)
  → publish "message.created" (RabbitMQ, có thêm data.content)
                                    │
                                    ▼
                         search-service (consumer)
                         index vào Elasticsearch, _id = messageId

Client → gateway: GET /rooms/:roomId/search?q=...
  → route mới (ưu tiên trước rooms/*) → forward sang search-service
  → search-service verify JWT (JWKS) → gọi chat-service
    GET /internal/rooms/:roomId/members/:userId (x-internal-secret)
  → không phải member: 403. Là member: query Elasticsearch, trả kết quả.

Client → gateway: GET /rooms/:roomId/messages (không cursor, trang đầu)
  → chat-service: GET messages:firstpage:{roomId}:{limit} từ Redis
    → hit: trả thẳng, không chạm Postgres
    → miss: query Postgres (logic cursor pagination giữ nguyên), ghi cache, trả kết quả
```

## `message.created` — thay đổi event (additive, vẫn version 1)

```typescript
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
    preview: string;      // giữ nguyên — notification-service vẫn dùng
    content: string;      // MỚI — full content, search-service dùng field này
    recipientIds: string[];
    createdAt: string;
  };
}
```

`notification-service`/`analytics-service` hiện có **bỏ qua** field lạ trong
`data` (đã verify ở Phase 7, P7-R8 — "notification-service ignores the extra
field, its 75 tests pass") — thêm `content` không cần sửa 2 service đó.

## API `search-service`

```
GET /rooms/:roomId/search?q=<query>&limit=20   (JWT qua JWKS)
  → 200 { items: [{ messageId, roomId, senderId, content, createdAt }] }
  → 403 không phải member của room
  → 400 thiếu/rỗng query `q`
  → 503 Elasticsearch không phản hồi (có timeout, ví dụ 5s)

GET /internal/... — KHÔNG có; search-service là caller, không expose API nội bộ nào ở phase này.
```

## Cache-aside trong `chat-service` (`RoomsService`)

```typescript
async getMessages(userId: string, roomId: string, cursor?: string, limit = 20) {
  await this.assertMember(userId, roomId);

  if (!cursor) {
    const cacheKey = `messages:firstpage:${roomId}:${limit}`;
    try {
      const cached = await this.redis.get(cacheKey);
      if (cached) return JSON.parse(cached);
    } catch (err) {
      this.logger.warn(`cache read failed for ${cacheKey}: ${(err as Error).message}`);
      // rơi xuống query Postgres bình thường — cache lỗi không chặn đọc tin nhắn
    }
  }

  // ... logic query Postgres + cursor pagination GIỮ NGUYÊN như hiện tại ...

  if (!cursor) {
    try {
      await this.redis.set(cacheKey, JSON.stringify(result), 'EX', 30);
    } catch (err) {
      this.logger.warn(`cache write failed for ${cacheKey}: ${(err as Error).message}`);
    }
  }

  return result;
}
```

`sendMessage()` thêm đúng 1 dòng sau khi insert Postgres thành công (bọc
try/catch, best-effort, không làm fail việc gửi tin nhắn nếu Redis lỗi):
```typescript
await this.redis.del(`messages:firstpage:${roomId}:20`).catch((err) => {
  this.logger.warn(`cache invalidate failed for room ${roomId}: ${err.message}`);
});
```
(Chỉ xoá key với `limit=20` — giá trị mặc định thực tế client luôn dùng,
xem "Giới hạn đã biết" bên dưới.)

## Idempotency khi index vào Elasticsearch

```typescript
await es.index({
  index: 'messages',
  id: event.data.messageId,   // _id = messageId → ghi đè, không trùng
  document: {
    roomId: event.data.roomId,
    senderId: event.data.senderId,
    content: event.data.content,
    createdAt: event.data.createdAt,
  },
});
```
Xử lý lại cùng 1 event (duplicate delivery từ RabbitMQ, hoặc chạy lại
script backfill) chỉ ghi đè đúng document đó — không cần bảng dedupe
riêng, cùng lý do Phase 7 đã áp dụng cho Postgres (P7-R5).

## Testing (TDD lai — test thật, không mock, giữ đúng truyền thống dự án)

- `search-service`: Elasticsearch thật (container/test instance riêng),
  RabbitMQ thật — test: index đúng field, idempotent khi xử lý lại cùng
  event, membership check gọi thật sang 1 `chat-service` test instance
  (403 đúng khi không phải member), lỗi ES trả `503` đúng với timeout.
- `chat-service`: Redis thật — cache hit/miss đúng, `DEL` đúng sau
  `sendMessage()`, graceful khi giả lập Redis lỗi (dùng lại pattern
  `simulateBrokerDown` kiểu Phase 7).
- `scripts/smoke-phase8.sh`: boot `auth-service + gateway + chat-service
  + search-service` thật, gửi message → search thấy đúng nội dung →
  user không phải member bị `403` → gửi message mới → trang đầu
  `GET .../messages` thấy ngay (không bị cache cũ che mất).

## Giới hạn đã biết (chấp nhận, không sửa trong Phase 8)

- Cache invalidate chỉ xoá đúng key `limit=20` (giá trị mặc định thực tế
  client luôn gọi) — nếu client gọi `getMessages` với `limit` khác,
  cache key đó có thể sống tới hết TTL (30s) thay vì bị xoá ngay. Chấp
  nhận được vì web client hiện tại không bao giờ truyền `limit` tuỳ ý.
- Search chỉ match nội dung text cơ bản (Elasticsearch `match` query
  mặc định), không xử lý từ đồng nghĩa/dấu tiếng Việt nâng cao.
- Không có cơ chế xoá document khỏi Elasticsearch khi message bị xoá
  (chưa có tính năng xoá message trong hệ thống — ngoài phạm vi).

## Tiêu chí hoàn thành Phase 8

- [ ] Gửi message mới → search thấy được nội dung đầy đủ trong vài giây
      (qua consumer RabbitMQ thật).
- [ ] User không phải member của room nhận `403` khi gọi search room đó.
- [ ] `GET .../messages` (trang đầu) lần 2 trở đi không query Postgres
      khi cache còn hợp lệ (verify bằng log/test, không chỉ đoán).
- [ ] Gửi message mới → cache trang đầu bị xoá ngay, lần gọi tiếp theo
      thấy message mới (không cần chờ hết TTL).
- [ ] Script backfill chạy xong, message cũ (gửi trước Phase 8) search
      được; chạy lại script không tạo document trùng.
- [ ] `npx tsc --noEmit` sạch ở cả `chat-service`, `gateway`, mới
      `search-service`; toàn bộ test TDD đã viết đều pass;
      `scripts/smoke-phase8.sh` chạy xanh.
