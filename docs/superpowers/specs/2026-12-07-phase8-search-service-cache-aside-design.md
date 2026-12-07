# Phase 8 — search-service (Elasticsearch) + cache-aside cho trang đầu message

Sub-project của roadmap tổng (`2026-10-10-realtime-chat-v2-roadmap-design.md`),
tiếp theo Phase 7 (`2026-12-02-phase7-analytics-read-receipts-design.md`).

## Mục tiêu

Hai việc, độc lập về code nhưng cùng chạm `message.created` / luồng gửi message:

1. Tách **search-service**: consumer thứ ba trên exchange `chat.events`, index
   message vào Elasticsearch, trả kết quả tìm kiếm **trong một phòng** cho
   thành viên của phòng đó.
2. **Cache-aside thật** cho trang đầu của `getMessages()` (không có `cursor`):
   đọc cache trước, miss mới xuống DB rồi ghi cache, và `sendMessage` làm cache
   mất hiệu lực. Bản gốc chỉ *ghi* cache mà không bao giờ *đọc* (cache write-only).

| Lỗi bản gốc (Fix #6) | Cách làm đúng ở Phase 8 |
|---|---|
| Cache chỉ ghi, `getMessages()` không-cursor luôn xuống DB | Đọc cache trước; miss mới query DB và ghi cache |
| (nguy cơ khi làm cache) invalidate bằng `DEL` bị race: reader cũ ghi lại trang cũ sau khi writer xoá | Khóa cache có **version theo phòng**; writer `INCR` version, trang cũ ghi vào khóa version cũ và không bao giờ được đọc nữa |

## Phạm vi

**Có:**
- `search-service/` (NestJS): consumer + index Elasticsearch + HTTP API tìm kiếm.
- chat-service: `message.created` thêm `data.content`; **luôn publish** kể cả
  phòng chỉ có 1 người; cache-aside trong `getMessages()`.
- notification-service: bỏ qua event có `recipientIds` rỗng (xác nhận trong plan
  rằng consumer hiện tại đã là no-op với mảng rỗng, thêm test khoá hành vi).
- gateway: route `rooms/:roomId/search` → search-service (khai báo **trước**
  `rooms/*`).
- Hạ tầng: Elasticsearch trong docker-compose và trong hạ tầng test,
  `scripts/smoke-phase8.sh`.

**Không có (non-goals):**
- Tìm xuyên nhiều phòng (đã chốt phạm vi: một phòng).
- Backfill message tạo trước Phase 8: chúng không được index. Known limitation.
- Đồng bộ sửa/xoá message (hệ thống chưa có edit/delete; Phase 10).
- Outbox: publish vẫn best-effort nên event mất thì message thiếu trong index.
  Known limitation, cùng loại với Phase 6-7.
- Health/readiness (Phase 9), UI web cho ô tìm kiếm, cache cho `isMember`. (Phase 9, 2026-12-07:
  health/readiness đã làm.)
- Analyzer tiếng Việt chuyên dụng (tách từ). Chỉ làm khớp không dấu (xem dưới).

**Anti-goals** (thất bại dù test xanh):
- Kết quả chứa message của phòng mà người gọi **không** là thành viên.
- Người dùng chèn được toán tử truy vấn Elasticsearch qua `q`.
- Cache làm người gửi không thấy message vừa gửi ở lần tải trang đầu kế tiếp.
- Cache/Elasticsearch/RabbitMQ/chat-service lỗi làm gửi message thất bại (gửi là
  đường quan trọng; chỉ search và cache được phép suy giảm).

## Quyết định đã chốt

| Chủ đề | Quyết định | Phương án đã loại |
|---|---|---|
| Phạm vi tìm | Một phòng: `GET /rooms/:roomId/search` | Xuyên phòng (cần membership nằm ở search-service hoặc gọi chéo nhiều phòng) |
| Đường truy vấn | client → gateway → **search-service** trực tiếp; search-service tự verify JWT (JWKS) rồi hỏi chat-service nội bộ `isMember` | Đi qua chat-service làm trung gian (gateway không có thêm backend, chat-service gánh thêm trách nhiệm) |
| Công nghệ search | Elasticsearch (đúng stack roadmap) | Postgres full-text (gọn hơn nhưng không học được ES) |
| Dữ liệu vào index | `message.created` mang `content` đầy đủ | Search-service gọi ngược chat-service lấy nội dung (coupling đồng bộ trên đường consumer) |
| Idempotency index | `_id = messageId`; message bất biến nên index lại cùng nội dung là no-op về ngữ nghĩa | Bảng/khóa dedupe riêng |
| Cache trang đầu | Khóa có version theo phòng + TTL ngắn | `DEL` thuần (race ghi lại trang cũ); write-through (phức tạp, dễ lệch) |
| Membership | Kiểm tra mỗi request, **không cache**, fail closed | Cache `isMember` (rủi ro rò quyền, chưa cần) |

## Event: `message.created` (vẫn v1, additive)

Thêm `data.content: string` — nội dung đầy đủ, cắt tối đa **4000 code points**
(đếm bằng `Array.from`, như `preview`, không cắt đôi surrogate pair). Cắt ở
`buildMessageCreatedEvent`; không đổi validation của `SendMessageDto`
(*quyết định của tôi*, tránh đổi hành vi API hiện có).

`announceMessageCreated` bỏ nhánh `if (recipientIds.length === 0) return`: event
luôn được publish. Consumer cũ (notification) đã bỏ qua trường lạ; schema của nó
vẫn phải chấp nhận `recipientIds: []`.

## search-service

**Topology** (mirror analytics): exchange `chat.events`, queue `search.work`
bind `message.created`, `search.retry` (TTL cố định, dead-letter qua default
exchange về `search.work`), `search.dlq`. `prefetch=10`, tối đa 3 lần retry.
Phân loại lỗi: ES không với tới / 5xx / 429 → retry; event sai schema hoặc ES
trả 4xx (mapping) → DLQ ngay.

**Index** `messages` (tên cấu hình được, test dùng index riêng):

| Field | Kiểu | Ghi chú |
|---|---|---|
| `roomId`, `senderId` | `keyword` | `roomId` là filter bắt buộc của mọi truy vấn |
| `content` | `text` | analyzer tuỳ biến: `standard` + `lowercase` + `asciifolding` để "hom nay" khớp "hôm nay" (*quyết định của tôi*) |
| `createdAt` | `date` | |

Index tạo lúc khởi động nếu chưa có (idempotent). Ghi bằng `index` với
`_id=messageId`, không ép `refresh` (eventual, ~1s).

**API** `GET /rooms/:roomId/search?q=&limit=&cursor=`:
- Guard 1: JWT RS256 qua JWKS của auth-service (copy pattern `gateway/src/auth`,
  gồm chống alg-confusion/`alg:none`).
- Guard 2: gọi chat-service `GET /internal/rooms/:roomId/members/:userId` với
  `x-internal-secret`. `isMember=false` → `403`. chat-service không trả lời /
  timeout / 5xx → `503` (fail closed, không bao giờ trả kết quả khi không chắc).
  Client HTTP: timeout, không follow redirect, `encodeURIComponent` cho path
  (bài học Phase 5).
- `q`: bắt buộc, 1–200 ký tự sau trim, dùng truy vấn `match` (không dùng
  `query_string`), kèm `filter: term roomId`. `limit` mặc định 20, tối đa 50.
- Sắp xếp `_score desc, createdAt desc, messageId desc`; `cursor` là chuỗi opaque
  (base64 của sort values) dùng `search_after`. Không dùng PIT: index đổi giữa
  hai trang có thể lệch nhẹ, chấp nhận.
- Trả `{ items: [{ messageId, roomId, senderId, content, createdAt, highlight }], nextCursor }`;
  `highlight` là các đoạn khớp của `content` (*quyết định của tôi*, nhỏ).

## Cache-aside trang đầu (chat-service)

- Chỉ áp dụng khi **không có `cursor`** và `limit ≤ 50`. `assertMember` luôn chạy
  **trước** khi chạm cache (không bao giờ cache quyết định phân quyền).
- Khóa: version `chat:msgs:ver:{roomId}` (thiếu = 0) và dữ liệu
  `chat:msgs:{roomId}:v{ver}:first:{limit}` = JSON `{items, nextCursor}`, TTL 60s.
- Đọc: `GET ver` → `GET data`; miss → query DB như hiện tại → `SET ... EX 60`
  dưới khóa version đã đọc.
- Ghi: `sendMessage` sau khi `message.create` xong thì `INCR` version, **trước**
  khi trả response, nên người gửi luôn thấy message của mình ở lần tải kế tiếp.
- Lỗi Redis (đọc hoặc ghi cache) → log warn, fallback DB / bỏ qua; không làm
  fail request. TTL 60s là chặn trên của sai lệch nếu `INCR` lỗi.
- Response phải giống hệt byte-for-byte về nội dung JSON dù hit hay miss
  (test so sánh body HTTP).

## Hạ tầng và test

- Elasticsearch 8.x single-node, tắt security, heap nhỏ; thêm vào
  `docker-compose.yml`. `scripts/test-infra.sh` hiện chạy native (không Docker):
  builder tự chọn cách có ES trong môi trường test (tarball cục bộ hoặc docker)
  và ghi rõ trong plan.
- Cùng nếp các phase trước: TDD, ES/Redis/RabbitMQ/HTTP thật, không mock. Test
  ES dùng index riêng và dọn sau mỗi test; kiểm tra tìm thấy dùng
  `refresh` tường minh hoặc poll có timeout, không `sleep` cố định.
- `scripts/smoke-phase8.sh`: gửi message qua gateway → chờ index → search qua
  gateway thấy; user ngoài phòng nhận `403`; trang đầu `getMessages` hit cache
  (quan sát được bằng khóa Redis) và thấy message mới sau khi gửi.

## Approaches đã cân nhắc

Đã bàn trong hội thoại; người dùng chọn như bảng "Quyết định đã chốt": phạm vi
một phòng, đường truy vấn qua gateway tới thẳng search-service (khuyến nghị),
ES thay vì Postgres FTS. Cache chọn khóa có version vì `DEL` thuần có race ghi
lại trang cũ còn write-through làm hai nguồn sự thật dễ lệch.

## Điểm đã làm rõ (từ review thiết kế)

Đã có sẵn trong code:
- `GET /internal/rooms/:roomId/members/:userId` **đã tồn tại** ở chat-service
  (`src/rooms/internal.controller.ts`, guard `InternalAuthGuard`). Trả `200
  { isMember: boolean }` cho cả thành viên lẫn người ngoài (không phải 404). Không
  cần endpoint mới; search-service map `isMember:false` → 403, mọi lỗi/timeout/non-2xx → 503.
- Gateway `forward()` chỉ chuyển `authorization` và `x-correlation-id`, không có
  header danh tính nào khác; route search cũng làm y vậy. Search-service lấy
  `userId` từ claim `sub` của JWT đã verify, không tin header nào khác.
- `announceMessageCreated` hiện là best-effort: chuẩn bị event thì `await`, còn
  publish là `void` và tự nuốt lỗi. **Giữ nguyên**: lỗi RabbitMQ không bao giờ làm
  fail `sendMessage` (đưa vào anti-goal ở trên). Thứ tự `INCR` so với publish
  không quan trọng; `INCR` xong trước khi trả response là đủ.
- `getMessages()` trả entity Prisma (có `Date`); Nest serialize qua JSON. Để hit
  và miss giống hệt nhau, đường **miss** cũng phải đi qua cùng phép
  `JSON.parse(JSON.stringify(...))` mà cache lưu, hoặc cả hai trả về dạng đã
  serialize. Khóa cache chỉ gồm `roomId`, version và `limit` **sau khi** áp
  `limit` mặc định (20).

Tôi tự chốt (builder có thể đổi nếu có lý do, ghi vào plan):
- Search-service **copy** `JwksService`/strategy từ `gateway/src/auth` và copy
  topology/consumer retry-DLQ từ analytics-service, không tách package dùng chung
  (nếp hiện tại của repo: mỗi service độc lập).
- Nếu môi trường test không có Docker lẫn mạng để lấy ES thì plan phải nêu
  phương án dự phòng ngay từ task đầu; test cần ES không được lặng lẽ bị bỏ qua.

## Tác động lên analytics-service

Từ Phase 8, `message.created` cũng được publish cho phòng chỉ có một thành
viên, nên analytics-service giờ đếm cả những tin nhắn này (`messageCount`,
unread) cho tin nhắn **mới**. Điều này gỡ giới hạn đã biết của Phase 7
(`docs/superpowers/specs/2026-12-02-phase7-analytics-read-receipts-design.md`)
kể từ nay trở đi; tuy nhiên tin nhắn gửi trước Phase 8 trong các phòng đó vẫn
không được đếm, nên số liệu lịch sử là hỗn hợp (có phòng đếm, có phòng thiếu).

## Để builder quyết

Cổng của search-service, tên biến môi trường, cấu trúc module/file (theo
analytics-service), tên chính xác của retry TTL, cách có ES trong môi trường
test, chi tiết mapping/analyzer, thứ tự các task trong plan.
