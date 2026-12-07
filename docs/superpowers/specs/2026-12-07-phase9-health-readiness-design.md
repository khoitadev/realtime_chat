# Phase 9 — Health/readiness cho cả 6 service, chốt shutdown và correlation-id

Sub-project của roadmap tổng (`2026-10-10-realtime-chat-v2-roadmap-design.md`),
tiếp theo Phase 8 (`2026-12-07-phase8-search-service-cache-aside-design.md`).
Roadmap ghi Phase 9 gồm bốn mục; người dùng chọn làm ba mục đầu, **bỏ deploy có
rollback** (repo chưa có Dockerfile/CI để deploy).

## Mục tiêu

1. `/health` thành **readiness check thật** ở mọi service: ping dependency mà
   service đó thật sự dùng, trả `503` khi dependency chết, `200` khi về lại.
2. **Graceful shutdown** dùng một cách nhất quán: xác nhận bằng test (không còn
   abstraction chết kiểu `ShutdownService`).
3. **Correlation-id** đi xuyên suốt: khoá bằng test đầu-cuối.

| Lỗi bản gốc (Fix #7, #8) | Cách làm đúng ở Phase 9 |
|---|---|
| `/health` luôn trả 200 dù Postgres/Redis/RabbitMQ chết | `/health/ready` ping thật, có timeout, trả 503 kèm trạng thái từng dependency |
| Liveness và readiness lẫn nhau: dependency chết làm orchestrator restart cả service | `/health/live` không ping gì; chỉ `/health/ready` phụ thuộc dependency |

## Hiện trạng (đã xác minh trong code)

- Chưa service nào có endpoint health. `health` chỉ có trong `docker-compose.yml`
  (healthcheck container hạ tầng).
- Shutdown **đã nhất quán**: cả 6 `main.ts` gọi `enableShutdownHooks()`; cleanup
  nằm trong hook của Nest (`OnApplicationShutdown`, `beforeApplicationShutdown`,
  `OnModuleDestroy`). Không còn `ShutdownService`.
- Correlation-id đã forward từ Phase 6 (`gateway/src/common/correlation.ts`,
  `src/messaging/correlation.ts`, `proxy.correlation.spec.ts`).
- `SearchConsumer.current` (và `current` ở analytics, notification) **không bị
  xoá khi mất kết nối**: `isConsuming()` của search có thể báo `true` sai sau
  reconnect. Analytics và notification chưa có `isConsuming()`. Readiness cần
  thông tin này nên phải sửa.
- notification-service chạy bằng `createApplicationContext` (không HTTP).
- Cổng: chat 3000, auth 3010, gateway 3020, analytics 3030, search 3040.

## Phạm vi

**Có:**
- `GET /health/live` và `GET /health/ready` ở cả 6 service.
- notification-service thêm HTTP listener nhỏ **chỉ cho health**, cổng
  `HEALTH_PORT` (mặc định **3050**), không có API nghiệp vụ.
- Sửa `isConsuming()`/trạng thái consume cho cả ba consumer (search, analytics,
  notification) để reset khi mất kết nối.
- Test shutdown và test correlation-id đầu-cuối.
- `scripts/smoke-phase9.sh`.

**Không có (non-goals):**
- Metrics, dashboard, đếm DLQ (Prometheus…).
- Dockerfile, compose toàn hệ thống, deploy và rollback.
- Health cho `web/` (Next.js).
- `@nestjs/terminus` hay package health dùng chung (mỗi service độc lập, copy).

**Anti-goals** (thất bại dù test xanh):
- `/ready` báo 200 trong khi một dependency bắt buộc đã chết.
- Một dependency treo làm `/ready` treo theo (mọi ping phải có timeout).
- `/live` phụ thuộc dependency (dependency chết làm service bị coi là "chết").
- Endpoint health làm lộ chi tiết nhạy cảm (chuỗi kết nối, mật khẩu, nội dung lỗi thô).
- Mất message vì shutdown trong lúc đang xử lý.

## Hợp đồng endpoint

`GET /health/live` → `200 { "status": "ok" }`, không kiểm gì ngoài việc process
trả lời.

`GET /health/ready`:
- Tất cả check pass → `200`.
- Có check fail hoặc quá timeout → `503`.
- Body cả hai trường hợp: `{ "status": "ok" | "unavailable", "checks": { "<tên>": "up" | "down" } }`.
  Chỉ `up`/`down`; **không** kèm message lỗi (chi tiết chỉ vào log).
- Các check chạy song song, mỗi check có timeout riêng (mặc định 2000 ms,
  cấu hình được qua env). Check quá timeout tính là `down`.
- Không cần xác thực (orchestrator gọi); không phụ thuộc JWT hay secret.
- Ở gateway, `/health/*` **không** bị proxy catch-all nuốt: khai báo trước `rooms/*`
  và route proxy khác (bài học thứ tự route ở Phase 8).

## Dependency mỗi service kiểm tra

| Service | Check (tên) | Cách kiểm |
|---|---|---|
| chat-service | `postgres`, `redis`, `rabbitmq` | `SELECT 1`; `PING`; `EventPublisher` có channel |
| auth-service | `postgres` | `SELECT 1` |
| gateway | `redis` | `PING` |
| analytics-service | `postgres`, `rabbitmq` | `SELECT 1`; broker ready **và** consumer đang consume |
| search-service | `elasticsearch`, `rabbitmq` | ES cluster ping (`client.ping()`); broker ready và đang consume |
| notification-service | `redis`, `rabbitmq` | `PING`; broker ready và đang consume |

Quyết định (của tôi, ghi để người dùng kiểm):
- **Gateway không check JWKS/auth-service.** Gateway vẫn verify được token khi
  auth-service tạm chết nhờ khóa đã cache; đưa JWKS vào readiness sẽ làm gateway
  "chết" oan. Cost nếu sai: lúc khởi động lạnh, trước khi tải được JWKS lần đầu,
  gateway báo ready nhưng từ chối token cho đến khi tải xong.
- **chat-service `rabbitmq` có trong readiness dù publish là best-effort.**
  Chat vẫn gửi được khi RabbitMQ chết (anti-goal Phase 8), nên dependency này
  *không làm chặn gửi tin*; tuy vậy readiness báo `down` để vận hành thấy
  event đang mất. Cost nếu sai: orchestrator rút chat-service khỏi cân bằng tải
  khi chỉ RabbitMQ chết, làm gián đoạn gửi tin không cần thiết. **Người dùng nên
  xem điểm này** (xem "Điểm cần xác nhận").
- Consumer "ready" = broker có channel **và** `channel.consume` đã trả về cho
  channel hiện tại. Mất kết nối → `false` ngay, nối lại và consume xong → `true`.

## Sửa trạng thái consume

Ba consumer cùng có `current = { channel, tag }` không bị xoá khi channel/kết nối
đóng. Yêu cầu hành vi:
- `isConsuming()` (thêm vào analytics và notification, sửa ở search) trả `false`
  ngay khi kết nối/channel hiện tại đóng, và chỉ `true` lại sau khi consume mới
  thành công trên channel mới.
- Test với RabbitMQ thật: kết nối bị đóng (ví dụ qua `rabbitmqctl close_connection`
  hoặc đóng phía client) → `isConsuming()` false → tự nối lại → true.
- Shutdown hiện tại giữ nguyên hành vi (hủy consumer, chờ handler đang chạy).

## Shutdown

Không đổi kiến trúc. Thêm test cho mỗi loại service khẳng định hành vi hiện có:
SIGTERM khi đang xử lý message thì xử lý xong, ack, rồi mới thoát; không còn tiến
trình treo. Nếu rà soát tìm thấy nơi lệch nếp (ví dụ cleanup nằm ngoài hook của
Nest), sửa cho đồng nhất và ghi vào plan.

## Correlation-id

Test đầu-cuối với dịch vụ thật: một request qua gateway mang
`x-correlation-id` thì cùng giá trị xuất hiện trong log/event ở chat-service và ở
cả ba consumer (đọc từ `correlationId` của event). Không có header thì gateway/chat
sinh một giá trị và giá trị đó nhất quán xuyên suốt. Giá trị không hợp lệ (quá dài,
ký tự lạ) bị thay bằng giá trị sinh ra, như `sanitizeCorrelationId` hiện có.

## Hạ tầng và test

- Cùng nếp các phase trước: TDD, Postgres/Redis/RabbitMQ/ES thật, không mock
  ngoài việc gây lỗi có chủ đích.
- Test readiness: với dependency thật, **dừng dependency** (hoặc đóng kết nối
  phía service) → `/ready` 503 với đúng check `down` → khởi động lại → 200. Không
  `sleep` cố định, poll có timeout.
- Test timeout: một check treo (ví dụ socket nhận kết nối nhưng không trả lời)
  khiến `/ready` trả 503 trong khoảng timeout, không treo.
- Test `/live` vẫn 200 khi mọi dependency chết.
- Test body không chứa chuỗi kết nối hay message lỗi thô.
- `scripts/smoke-phase9.sh`: khởi động cả 6 service, kiểm `live` và `ready` đều
  200; dừng một dependency (Redis hoặc RabbitMQ) và kiểm service tương ứng 503
  còn `live` vẫn 200; bật lại thì về 200.
- Máy dev không có Postgres native: hạ tầng test chạy qua Docker như các phase trước.

## Approaches đã cân nhắc

Người dùng chọn: phạm vi bỏ deploy (phương án 1); cách làm **A** (tự viết, mỗi
service một module nhỏ, copy theo nếp repo); notification-service **thêm HTTP
listener** chỉ cho health. Đã loại: `@nestjs/terminus` (thêm dependency vào 6
package mà indicator RabbitMQ/ES vẫn phải tự viết), package dùng chung (phá nếp
repo), bỏ notification khỏi health (thiếu đúng service dễ chết âm thầm nhất).

## Điểm cần xác nhận

1. chat-service `rabbitmq` nằm trong readiness (xem trên). Nếu người dùng muốn
   chat-service chỉ phụ thuộc Postgres và Redis cho readiness, bỏ check này.
   Tôi đang đặt là **có**.
2. Gateway không check JWKS.

## Để builder quyết

Tên module/file, cách tái dùng ping ES/Redis/Prisma, giá trị timeout mặc định và
tên biến môi trường, cách đóng kết nối RabbitMQ trong test, cấu trúc plan.
