# Phase 8 — search-service (Elasticsearch) + cache-aside cho trang tin nhắn đầu
<!-- replay: base=47df049 end=21314c6 -->

> **Phase này làm gì.** Hai việc độc lập về code nhưng cùng chạm vào luồng gửi tin nhắn:
>
> 1. **Tìm kiếm tin nhắn trong một phòng.** Một service mới `search-service` (NestJS, cổng **3040**) là *consumer thứ ba* của exchange `chat.events`: nghe `message.created`, đưa nội dung vào **Elasticsearch**, và có API `GET /rooms/:roomId/search`. Gateway chuyển tiếp route này.
> 2. **Cache-aside thật** cho trang đầu của `getMessages()` ở chat-service: đọc Redis trước, miss mới xuống Postgres rồi ghi lại; `sendMessage` làm cache mất hiệu lực bằng **khoá có version** (không dùng `DEL`).
>
> - **Spec:** [`2026-12-07-phase8-search-service-cache-aside-design.md`](../specs/2026-12-07-phase8-search-service-cache-aside-design.md)
> - **Điều kiện đọc trước:** Phase 6 (RabbitMQ, retry/DLQ, dead-letter qua *default exchange*) và Phase 7 (consumer chạy song song, side-effect idempotent) — phase này **sao chép khung** của analytics-service nên chỉ giải thích kỹ phần mới. Cũng cần Phase 4–5 (JWKS, gateway) vì search-service tự verify JWT.
> - **Trạng thái xác minh:** plan được kiểm chứng bằng công cụ replay (`scripts/plan-replay`): áp dụng từng bước lên commit nền `47df049` (cuối Phase 7), chạy lệnh thật trên Postgres, Redis, RabbitMQ và Elasticsearch thật, rồi so cây file với commit cuối phase `21314c6`. Lần replay xanh gần nhất: **(đang kiểm chứng)**.
> - **Cách đọc:** làm lần lượt từ Task 1 đến hết. Mỗi task kết thúc bằng một commit và ở trạng thái xanh. Các task tên **"Củng cố …"** là những bước sửa lỗi/hardening có thật phát sinh sau review hoặc khi chạy thử — chúng có đủ RED → GREEN và hộp **⚠ Lỗi hay gặp** (triệu chứng, nguyên nhân gốc, các phương án, vì sao chọn, cách sửa, cách kiểm chứng). Đừng bỏ qua.

---

## 0. Bài toán

Trước Phase 8, người dùng chỉ đọc được tin nhắn bằng cách cuộn từng trang; không có cách nào *tìm* một câu đã nói. Và trang đầu của mỗi phòng (trang được tải **nhiều nhất**) luôn đập thẳng vào Postgres. Phase 8 giải quyết cả hai, nhưng điều khó không phải là *làm cho chạy* mà là **làm đúng người, đúng phòng, không làm hỏng việc gửi tin**.

| # | Vấn đề | Hậu quả nếu làm sai | Cách giải ở Phase 8 | Task |
|---|---|---|---|---|
| 1 | Cần full-text search (khớp không dấu, xếp hạng) | `LIKE '%…%'` trên Postgres chậm và không xếp hạng được | Elasticsearch với analyzer `lowercase + asciifolding` | 4, 7 |
| 2 | Kết quả tìm kiếm **rò tin của phòng khác** | Lộ dữ liệu giữa các phòng | JWT verify + hỏi chat-service membership **mỗi request**, `term roomId` nằm trong `filter`, `match` thay vì `query_string` | 4, 10 |
| 3 | Người dùng chèn toán tử truy vấn qua `q` (`roomId:khac OR *`) | Đọc tin phòng khác | `q` luôn là văn bản thuần (`match`) | 4, 10 |
| 4 | Nội dung tin chứa HTML (`<img onerror=…>`) đi qua ES rồi quay lại client trong `highlight` | **XSS** | `highlight.encoder: 'html'` | 15 |
| 5 | Phòng chỉ có một người không phát event → tin không bao giờ được index | Tìm không ra tin của mình | Luôn publish `message.created`, kể cả `recipientIds: []` | 3 |
| 6 | Cache chỉ ghi, không đọc (bản hệ thống gốc) / invalidate bằng `DEL` bị race | Cache vô dụng, hoặc trả trang **cũ** cho người vừa gửi tin | Cache-aside + khoá có version theo phòng | 13 |
| 7 | Redis / ES / RabbitMQ chậm hoặc chết | **Gửi tin thất bại** (đường quan trọng nhất) | Timeout 250 ms cho mỗi lệnh Redis của cache, mọi lỗi → log + đi tiếp; ES `requestTimeout`; publish nền, nuốt lỗi | 14, 15 |
| 8 | Thêm thư mục mới vào repo làm build gốc biên dịch nhầm nó | `dist/` lệch, chat-service chạy bản cũ → **mọi event vào DLQ** | Loại `search-service` khỏi `tsconfig` gốc | 1 |

**Các "anti-goal"** (thất bại dù test xanh): kết quả chứa tin của phòng người gọi không thuộc; người dùng chèn được toán tử ES; cache làm người gửi **không thấy tin vừa gửi**; cache/ES/RabbitMQ làm **việc gửi tin** thất bại. Mỗi anti-goal đều có một test khoá ở task tương ứng.

**Phạm vi — không làm ở phase này:** tìm xuyên nhiều phòng; backfill tin nhắn cũ; đồng bộ sửa/xoá tin (hệ thống chưa có); outbox (publish vẫn best-effort); health/readiness (Phase 9); UI; cache kết quả membership.

---

## 1. Khái niệm cần nắm

| Thuật ngữ | Giải thích đơn giản | Liên hệ với code |
|---|---|---|
| **Cache-aside** | App tự quản cache: đọc cache → miss thì đọc DB rồi ghi cache. Cache không biết gì về DB. | `RoomsService.getMessages` + `MessagePageCache` |
| **Cache invalidation** | Làm cache hết hiệu lực khi dữ liệu gốc đổi. Khó vì có *race* giữa người đọc và người ghi. | `invalidate()` gọi `INCR` |
| **Versioned key** | Nhúng số version vào tên khoá; muốn "xoá" cả nhóm khoá cũ thì chỉ cần **tăng version** — khoá cũ bị bỏ rơi và tự hết TTL. | `chat:msgs:{roomId}:v{ver}:first:{limit}` |
| **Elasticsearch (ES)** | Search engine dựa trên *inverted index* (từ → danh sách tài liệu chứa từ đó); giỏi full-text và xếp hạng theo độ liên quan. | `MessageIndex` |
| **Index / mapping** | "Bảng" và schema của ES; mapping khai báo kiểu từng field. | `ensureIndex()` |
| **`keyword` vs `text`** | `keyword`: khớp **nguyên chuỗi**, dùng để lọc (`roomId`). `text`: được **phân tích** (tách từ, hạ chữ thường…) để tìm full-text (`content`). | mapping |
| **Analyzer** | Chuỗi xử lý biến văn bản thành token: tokenizer (tách) + filter (chuẩn hoá). | `chat_text` |
| **`asciifolding`** | Đổi ký tự có dấu thành không dấu: "hôm nay" → "hom nay". Nhờ đó gõ "hom nay" vẫn khớp. | analyzer |
| **`match` vs `query_string`** | `match`: coi `q` là **văn bản thuần**. `query_string`: `q` có cú pháp (`AND`, `field:`, `*`) → người dùng chèn được toán tử. Ta chỉ dùng `match`. | `search()` |
| **`filter` vs `must`** | `must` tham gia chấm điểm; `filter` chỉ lọc (nhanh, cache được). `roomId` đi vào `filter`. | `search()` |
| **`search_after`** | Phân trang bằng "tiếp theo sau giá trị sort này" — không dùng offset; ổn định khi dữ liệu thay đổi. | cursor |
| **Cursor opaque** | Chuỗi client không cần hiểu, chỉ gửi lại. Ở đây là base64url của `[điểm, createdAt, messageId]`. | `cursor.ts` |
| **JWKS** | Tập khoá **công khai** của auth-service để service khác tự verify JWT RS256 mà không gọi auth mỗi request. | `JwksService` |
| **Fail closed** | Khi **không chắc** thì **từ chối**. Không xác minh được membership → 503, **không bao giờ** trả kết quả. | `MembershipGuard` |
| **Dead-letter qua default exchange** | Như Phase 6–7: retry không quay lại `chat.events`, nên các consumer khác không nhận bản trùng. | `topology.ts` |
| **Poison message** | Message mà thử lại bao nhiêu lần cũng hỏng → đừng retry, đẩy thẳng DLQ. | `classifyError` |
| **Idempotent write** | Ghi cùng một thứ nhiều lần = ghi một lần. Ở đây dùng `_id = messageId`. | `indexMessage` |
| **XSS** | Chèn mã HTML/JS vào nội dung rồi trình duyệt chạy nó. | `highlight` (Task 15) |
| **Code point vs code unit** | JS đếm chuỗi theo *UTF-16 code unit*; emoji `😀` chiếm **2** đơn vị (surrogate pair). `Array.from` đếm theo code point. | `cutCodePoints` |

---

## 2. Bức tranh tổng thể

```
 Gửi tin:
 Client ─POST /rooms/:id/messages─► gateway ─► chat-service
                                        1. là thành viên?   2. ghi Postgres
                                        3. INCR version cache của phòng          (Task 13/14)
                                        4. redis.publish (realtime, best-effort, bọc try/catch)
                                        5. publish message.created {…, content}  (Task 3: LUÔN publish)
                                                          │
                                                          ▼
                                             exchange chat.events (topic)
                              ┌───────────────────┼─────────────────────┐
                              ▼                   ▼                     ▼
                     notifications.work     analytics.work         search.work   ◄── MỚI
                      (Phase 6)             (Phase 7)              prefetch=10
                                                                      │
                                                                      ▼
                                                              search-service
                                                       index vào Elasticsearch (_id = messageId)

 Tìm kiếm:
 Client ─GET /rooms/:id/search?q=…─► gateway ─(chuyển Authorization)─► search-service
                                                       1. verify JWT bằng JWKS (RS256)
                                                       2. hỏi chat-service: user có trong phòng không?
                                                          GET /internal/rooms/:id/members/:userId
                                                       3. query ES: match(content) + filter(roomId)

 Đọc trang đầu:
 Client ─GET /rooms/:id/messages─► chat-service
                                        1. assertMember (luôn chạy TRƯỚC cache)
                                        2. GET chat:msgs:ver:{room} → GET chat:msgs:{room}:v{ver}:first:{limit}
                                        3. miss → Postgres → SET … EX 60
```

Ba điểm đáng chú ý:

1. **search-service là consumer thứ ba** trên cùng exchange — kiểm chứng thêm một lần rằng thiết kế dead-letter của Phase 6 không làm consumer nào nhận bản trùng.
2. **Đường tìm kiếm không đi qua chat-service**: gateway → search-service trực tiếp. Đổi lại, search-service phải tự lo xác thực (JWKS) và tự hỏi chat-service về membership.
3. **Phân quyền không bao giờ nằm trong cache** — `assertMember` chạy trước khi chạm Redis; search kiểm membership **mỗi request**, không cache.

**Cây thư mục thêm/đổi sau Phase 8** (chỉ liệt kê phần mới hoặc bị sửa):

```
docker-compose.yml  scripts/test-infra.sh  scripts/smoke-phase8.sh      # hạ tầng (Elasticsearch) + smoke
tsconfig.json  tsconfig.build.json                                       # loại search-service khỏi build gốc
src/messaging/events.ts (+spec)                                          # message.created mang content
src/rooms/message-page-cache.ts (+spec)                                  # MỚI: cache-aside
src/rooms/{rooms.service.ts, rooms.service.spec.ts, rooms.module.ts}     # dùng cache
src/rooms/internal.controller.spec.ts  src/realtime/presence.controller.spec.ts   # khai báo thêm provider
notification-service/src/consumer/notification.consumer.spec.ts          # đổi tên một test
gateway/src/proxy/{proxy.controller.ts, proxy.controller.spec.ts}        # route GET rooms/:roomId/search
search-service/                                                          # MỚI
├── package.json  tsconfig.json  tsconfig.build.json  nest-cli.json  jest.config.js  .env.test
├── test/{jest.env.ts, es.ts, broker.ts, harness.ts, jwt.ts, chat-stub.ts}
└── src/
    ├── main.ts  app.module.ts  config.ts(+spec)  config.module.ts
    ├── search/{message-index.ts, cursor.ts, es-client.ts, search.controller.ts, search.dto.ts} (+specs)
    ├── events/event.schema.ts (+spec)
    ├── broker/{topology.ts, broker.service.ts} (+spec)
    ├── consumer/{search.consumer.ts, classify-error.ts} (+specs)
    ├── auth/{jwks.service.ts, jwt.strategy.ts, jwt-auth.guard.ts, auth.module.ts}
    └── chat/{internal-chat.client.ts, membership.guard.ts} (+specs)
```

**Thứ tự task** (mỗi task xanh): 1 scaffold search-service + loại khỏi build gốc · 2 hạ tầng Elasticsearch · 3 event mang `content` · 4 `MessageIndex` + cursor · 5 củng cố cursor · 6 schema event + topology + phân loại lỗi · 7 consumer · 8 củng cố consumer · 9 `InternalChatClient` · 10 API tìm kiếm (JWT + membership) · 11 củng cố 503 · 12 route gateway · 13 cache-aside · 14 củng cố cache · 15 củng cố sau review cuối (XSS…) · 16 smoke test · 17 nghiệm thu.

---

## 3. Quy ước & ràng buộc (không được phá)

- **TDD với I/O thật:** Elasticsearch, Redis, RabbitMQ, Postgres, HTTP đều thật. Không mock Prisma/Redis/ES/broker. Ngoại lệ hợp lệ: *server giả ở tầng mạng* (JWKS giả, chat-service giả `chat-stub`) vì đó là phụ thuộc bên ngoài service, và *tiêm lỗi có chủ đích* (làm một lệnh Redis/ES lỗi để chứng minh đường lỗi) — ghi rõ ở từng chỗ dùng.
- Test chạy **tuần tự** (`maxWorkers: 1`); RabbitMQ vhost `chat_test`; Redis db 1 cho chat-service; test search dùng index riêng `messages_test` (bị ép trong `test/jest.env.ts`), dọn giữa các test. **Không `sleep` cố định để chờ ES**: dùng `refresh` tường minh hoặc `waitFor` (thăm dò có hạn).
- `message.created` vẫn `version: 1`; `data.content` là **bổ sung** (additive), cắt tối đa **4000 code point** bằng `Array.from(...).slice(0, 4000).join('')`. `SendMessageDto` **không đổi**. Event được publish **kể cả khi `recipientIds` rỗng**.
- Gửi tin **không bao giờ** thất bại vì cache, ES, RabbitMQ hay chat-service (publish nền, `void`).
- Topology search-service: queue `search.work` bind `message.created`; `search.retry` (TTL cố định, dead-letter qua default exchange `''` về `search.work`); `search.dlq`. `prefetch=10`, `MAX_ATTEMPTS=3`. Event sai schema hoặc ES 4xx (trừ 429) → DLQ ngay; ES không với tới / 5xx / 429 → retry rồi DLQ.
- Index: `roomId`, `senderId` = `keyword`; `content` = `text` với analyzer `lowercase + asciifolding` (tokenizer `standard`); `createdAt` = `date`. Ghi với `_id = messageId`.
- API: `q` bắt buộc, sau `trim` dài 1–200; `limit` mặc định 20, **>50 → 400**; sort `_score desc, createdAt desc, messageId desc`; `cursor` là base64url của giá trị sort; query kiểu `match` (**không bao giờ** `query_string`) bên trong `bool.filter: term roomId`. Response `{ items: [{ messageId, roomId, senderId, content, createdAt, highlight: string[] }], nextCursor: string | null }`.
- Xác thực: JWT RS256 qua JWKS (issuer `auth-service`, audience `realtime-chat`; từ chối `alg: none` và alg-confusion); `userId` = claim `sub`. Membership: `GET {CHAT_SERVICE_URL}/internal/rooms/:roomId/members/:userId` kèm `x-internal-secret`; `isMember:false` → 403; timeout / lỗi mạng / non-2xx → **503**; `encodeURIComponent` cho path, timeout 5 s, không theo redirect. **Không cache membership.**
- Cache: `chat:msgs:ver:{roomId}` (thiếu = 0) và `chat:msgs:{roomId}:v{ver}:first:{limit}` (JSON `{items,nextCursor}`, TTL 60 s). Chỉ khi **không có `cursor`** và `limit ≤ 50`; `limit` được đưa vào khoá **sau khi** áp mặc định 20; `assertMember` chạy **trước** khi chạm cache; lỗi Redis chỉ log rồi quay về DB; `sendMessage` gọi `INCR` sau `message.create` và trước khi trả.
- Cổng mặc định: chat 3000, auth 3010, gateway 3020, analytics 3030, **search 3040**.
- Code, tên file, lệnh, comment trong code: tiếng Anh ngắn gọn; giải thích bằng tiếng Việt. **Không** thêm dòng `Co-Authored-By` vào commit khi làm theo plan.

---

## 4. Chuẩn bị môi trường

### 4.1 Công cụ

| Công cụ | Phiên bản | Ghi chú |
|---|---|---|
| Node.js | **20 LTS trở lên** (plan được replay trên Node 22) | `fetch`/`AbortSignal.timeout` có sẵn từ Node 18+. |
| npm | 10.x | |
| PostgreSQL | 16 | Các database `chat_test`, `auth_test` (và `*_dev`) do `scripts/test-infra.sh` tạo. |
| Redis | 7 | db 1 cho test của chat-service. |
| RabbitMQ | 3.x | vhost `chat_test`, user/mật khẩu `chat`/`chat`. |
| **Elasticsearch** | **8.15.0**, một node, **tắt security** | Cổng 9200. **Cần từ Task 2 trở đi.** Image Docker `elasticsearch:8.15.0`. |

Bạn đang ở **thư mục gốc repo, tại commit nền `47df049`** (kết quả của Phase 7, đã có chat-service, auth-service, gateway, notification-service, analytics-service). Mọi lệnh dưới đây chạy từ thư mục gốc, trừ khi ghi `cwd=`.

```bash run
node -e 'const [major] = process.versions.node.split(".").map(Number); if (major < 20) { console.error("need Node >= 20, got " + process.version); process.exit(1); }'
npm --version
```

### 4.2 Hạ tầng — hai đường

**Đường A — Docker (minh hoạ, máy của bạn nếu có Docker).** Compose của repo đã có Postgres, Redis, RabbitMQ; Task 2 sẽ thêm service `elasticsearch`.

```bash
docker compose up -d postgres-dev postgres-test postgres-auth-test redis rabbitmq   # nền từ các phase trước
docker compose up -d elasticsearch        # sau Task 2: http://localhost:9200
```

**Đường B — Linux native (đường replay chạy thật).** `scripts/test-infra.sh` (đã có từ Phase 3, mở rộng dần) khởi động Postgres, Redis, RabbitMQ bản native, tạo các database test, tạo vhost/user RabbitMQ và ghi các file `.env.test` (đã bị git bỏ qua). Nó idempotent:

```bash run match="rabbitmq:5672 ready"
./scripts/test-infra.sh
```

**Elasticsearch trên đường native:** tải bản `elasticsearch-8.15.0` (tar.gz) từ elastic.co, giải nén, rồi chạy bằng **user không phải root** (ES từ chối chạy bằng root):

```bash
ES_JAVA_OPTS="-Xms512m -Xmx512m" ./bin/elasticsearch -d \
  -E discovery.type=single-node -E xpack.security.enabled=false -E http.port=9200
curl -s localhost:9200/_cluster/health        # status green/yellow = sẵn sàng
```

`discovery.type=single-node` bỏ qua bước bầu master và các bootstrap check dành cho cụm; `xpack.security.enabled=false` tắt TLS/mật khẩu (chỉ dùng cho dev/test — mọi `fetch`/client trong plan này nói chuyện `http://` thẳng). Heap 512 MB đủ cho test. Từ **Task 2**, `./scripts/test-infra.sh` sẽ **kiểm tra** ES đang trả lời trên 9200 và dừng với thông báo rõ nếu không.

### 4.3 Dependency của các project đã có

Phase này sửa chat-service (gốc repo) và gateway, và smoke test (Task 16) khởi động thêm auth-service; ba project này cần `node_modules` và Prisma client. `search-service` là project mới, `npm install` ở Task 1.

```bash run timeout=900
npm ci
(cd gateway && npm ci)
(cd auth-service && npm ci)
npx prisma generate
(cd auth-service && npx prisma generate)
```

Áp migration cho DB test của chat-service (các test của `src/rooms` dùng Postgres thật):

```bash run
npm run prisma:migrate:test
```

Kiểm tra nền xanh trước khi sửa gì — nếu bước này đỏ thì lỗi nằm ở môi trường của bạn, không phải ở Phase 8:

```bash run match="Tests:"
npx jest src/messaging src/rooms/rooms.service
```

---
## Task 1: Dựng khung `search-service` và loại nó khỏi build gốc

**Mục tiêu.** Một project NestJS mới `search-service/` (độc lập, có `package.json`, `tsconfig`, Jest riêng) với phần cấu hình `loadConfig` được test; đồng thời đảm bảo **build của chat-service ở gốc repo không biên dịch nhầm thư mục này**. **Vì sao ở lúc này:** mọi task sau cần chỗ để đặt code của search-service; còn việc loại khỏi build gốc phải làm *ngay khi thư mục xuất hiện* — chờ đến khi có smoke test mới phát hiện thì mất rất nhiều thời gian dò lỗi (xem hộp lỗi ở cuối task).

**File:** Tạo `search-service/{package.json, tsconfig.json, tsconfig.build.json, nest-cli.json, jest.config.js}`, `search-service/test/jest.env.ts`, `search-service/src/{config.ts, config.spec.ts, config.module.ts, app.module.ts, main.ts}`; Sửa `tsconfig.json`, `tsconfig.build.json` (gốc).

**Hợp đồng tạo ra:** `loadConfig(env)` trả `SearchConfig` (cổng, URL ES, tên index, URL chat-service, `INTERNAL_SECRET`, `prefetch`, `maxAttempts`, TTL retry…) hoặc ném `"<TÊN> is required"` / `"<TÊN> must be a positive integer"`; token DI `CONFIG`; app Nest nghe `PORT ?? 3040`.

### Bước 1 — Khung project

Quy ước của repo: **mỗi service độc lập**, không có package dùng chung — nên `search-service` có `package.json`, `tsconfig`, Jest riêng, và *sao chép* (thay vì import) code giống analytics-service/gateway khi cần.

`package.json` — mọi phiên bản **ghim chính xác** (không `^`/`~`), lấy từ lockfile của commit cuối phase. Lý do: `amqplib` đã có bản 2.x phá API trong khi code viết cho 0.10; dùng khoảng `^` thì người làm sau nhận bản khác. `@elastic/elasticsearch` **8.x** cùng major với server Elasticsearch 8.15.

**Tạo file** `search-service/package.json`:

```json file=search-service/package.json
{
  "name": "realtime-chat-search-service",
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
    "@elastic/elasticsearch": "8.19.2",
    "@nestjs/common": "10.4.22",
    "@nestjs/core": "10.4.22",
    "@nestjs/passport": "10.0.3",
    "@nestjs/platform-express": "10.4.22",
    "amqplib": "0.10.9",
    "passport": "0.7.0",
    "passport-jwt": "4.0.1",
    "reflect-metadata": "0.2.2",
    "rxjs": "7.8.2"
  },
  "devDependencies": {
    "@nestjs/cli": "10.4.9",
    "@nestjs/jwt": "10.2.0",
    "@nestjs/testing": "10.4.22",
    "@types/amqplib": "0.10.8",
    "@types/express": "4.17.25",
    "@types/jest": "29.5.14",
    "@types/node": "20.19.43",
    "@types/passport-jwt": "4.0.2",
    "dotenv": "16.6.1",
    "jest": "29.7.0",
    "ts-jest": "29.4.15",
    "ts-node": "10.9.2",
    "typescript": "5.9.3"
  }
}
```

`tsconfig.json` và `tsconfig.build.json` giống các service khác (CommonJS, decorator metadata cho Nest). `tsconfig.build.json` loại `test` và `**/*spec.ts` để bản build sản phẩm không chứa test.

**Tạo file** `search-service/tsconfig.json`:

```json file=search-service/tsconfig.json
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
**Tạo file** `search-service/tsconfig.build.json`:

```json file=search-service/tsconfig.build.json
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "**/*spec.ts", "test", "scripts"]
}
```
**Tạo file** `search-service/nest-cli.json`:

```json file=search-service/nest-cli.json
{
  "$schema": "https://json.schemastore.org/nest-cli",
  "collection": "@nestjs/schematics",
  "sourceRoot": "src"
}
```

`jest.config.js`: `maxWorkers: 1` vì **mọi file spec dùng chung một index ES và một vhost RabbitMQ** — chạy song song thì chúng xoá dữ liệu của nhau (cùng bài học "test ngẫu nhiên đỏ" của Phase 1, Task 20, chỉ khác tài nguyên dùng chung).

**Tạo file** `search-service/jest.config.js`:

```javascript file=search-service/jest.config.js
module.exports = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  rootDir: '.',
  roots: ['<rootDir>/src'],
  testRegex: '.*\\.spec\\.ts$',
  setupFiles: ['<rootDir>/test/jest.env.ts'],
  testTimeout: 20000,
  // Specs share one Elasticsearch index and one RabbitMQ vhost; run files serially.
  maxWorkers: 1,
};
```

`test/jest.env.ts` nạp `.env.test` và đặt giá trị mặc định cho test. Chú ý dòng `process.env.ES_INDEX = 'messages_test'` dùng phép gán **ép** (không phải `??=`): hàm dọn dẹp `resetIndex()` (Task 2) **xoá cả index**; ép tên index trong test để dù ai đó chạy test với biến môi trường production, test cũng **không thể xoá một index thật**.

**Tạo file** `search-service/test/jest.env.ts`:

```typescript file=search-service/test/jest.env.ts
import { config } from 'dotenv';
import { resolve } from 'path';

config({ path: resolve(__dirname, '../.env.test') });

process.env.AMQP_URL ??= 'amqp://chat:chat@localhost:5672/chat_test';
process.env.ES_URL ??= 'http://localhost:9200';
process.env.ES_INDEX = 'messages_test'; // forced: resetIndex deletes this index
process.env.INTERNAL_SECRET ??= 'test-internal-secret';
process.env.CHAT_SERVICE_URL ??= 'http://localhost:3000';
process.env.AUTH_JWKS_URL ??= 'http://localhost:3010/.well-known/jwks.json';
```

Cài dependency của project mới:

```bash run cwd=search-service timeout=900
npm install --no-audit --no-fund
```

### Bước 2 — Viết test trước (RED)

`loadConfig` là một hàm thuần có nhiều nhánh (biến bắt buộc, số nguyên dương, mặc định), nên đáng TDD. Test kiểm: giá trị mặc định, ghi đè bằng env, từng biến bắt buộc thiếu thì lỗi đúng thông báo, và số `0`/`abc` bị từ chối. Truyền `env` làm tham số (thay vì đọc `process.env` trực tiếp) để test không phải chạm biến môi trường toàn cục.

**Tạo file** `search-service/src/config.spec.ts`:

```typescript file=search-service/src/config.spec.ts
import { loadConfig } from './config';

const base = {
  AMQP_URL: 'amqp://x',
  ES_URL: 'http://es:9200',
  INTERNAL_SECRET: 's',
  CHAT_SERVICE_URL: 'http://chat:3000',
  AUTH_JWKS_URL: 'http://auth:3010/.well-known/jwks.json',
};

describe('loadConfig', () => {
  it('applies defaults', () => {
    expect(loadConfig(base)).toEqual({
      amqpUrl: 'amqp://x',
      esUrl: 'http://es:9200',
      esIndex: 'messages',
      internalSecret: 's',
      chatServiceUrl: 'http://chat:3000',
      jwksUrl: 'http://auth:3010/.well-known/jwks.json',
      jwtIssuer: 'auth-service',
      jwtAudience: 'realtime-chat',
      retryTtlMs: 10000,
      prefetch: 10,
      maxAttempts: 3,
      reconnectDelayMs: 1000,
    });
  });

  it('reads overrides', () => {
    expect(loadConfig({ ...base, ES_INDEX: 'm2', RETRY_TTL_MS: '200', PREFETCH: '4', MAX_ATTEMPTS: '2' })).toMatchObject({
      esIndex: 'm2',
      retryTtlMs: 200,
      prefetch: 4,
      maxAttempts: 2,
    });
  });

  it.each(['AMQP_URL', 'ES_URL', 'INTERNAL_SECRET', 'CHAT_SERVICE_URL', 'AUTH_JWKS_URL'])('requires %s', (name) => {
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

```bash run cwd=search-service expect=fail match="Cannot find module './config'"
npx jest src/config
```

Đỏ vì file `src/config.ts` chưa tồn tại — đúng lý do ta muốn.

### Bước 3 — Viết code (GREEN)

`config.ts`:

1. *Nghĩa là gì:* gom mọi tham số của service vào một object kiểu `SearchConfig`, đọc từ biến môi trường.
2. *Vì sao cần:* các task sau (broker, consumer, auth, membership) đều cần URL/tham số; tập trung một chỗ giúp test chúng bằng cách tiêm cấu hình khác.
3. *Vì sao chọn cách này:* hai hàm nhỏ `required` (ném lỗi nếu thiếu) và `positiveInt` (từ chối `0`, số âm, `abc`) làm lỗi cấu hình hiện **ngay lúc khởi động** với tên biến cụ thể, thay vì một lỗi khó hiểu về sau. Các tham số dành riêng cho test (`RETRY_TTL_MS`, `PREFETCH`, `MAX_ATTEMPTS`, `RECONNECT_DELAY_MS`) có mặc định sản phẩm và cho phép ghi đè để test chạy nhanh.
4. *Hoạt động thế nào:* `loadConfig()` mặc định đọc `process.env`; `ConfigModule` (`@Global`) cung cấp kết quả qua token `CONFIG`.

**Tạo file** `search-service/src/config.ts`:

```typescript file=search-service/src/config.ts
export const CONFIG = Symbol('SEARCH_CONFIG');

export interface SearchConfig {
  amqpUrl: string;
  esUrl: string;
  esIndex: string;
  internalSecret: string;
  chatServiceUrl: string;
  jwksUrl: string;
  jwtIssuer: string;
  jwtAudience: string;
  /** Fixed TTL of the single retry queue (ms). */
  retryTtlMs: number;
  /** Unacked messages in flight. */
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

export function loadConfig(env: NodeJS.ProcessEnv = process.env): SearchConfig {
  return {
    amqpUrl: required(env, 'AMQP_URL'),
    esUrl: required(env, 'ES_URL'),
    esIndex: env.ES_INDEX || 'messages',
    internalSecret: required(env, 'INTERNAL_SECRET'),
    chatServiceUrl: required(env, 'CHAT_SERVICE_URL'),
    jwksUrl: required(env, 'AUTH_JWKS_URL'),
    jwtIssuer: env.JWT_ISSUER || 'auth-service',
    jwtAudience: env.JWT_AUDIENCE || 'realtime-chat',
    retryTtlMs: positiveInt(env, 'RETRY_TTL_MS', 10000),
    prefetch: positiveInt(env, 'PREFETCH', 10),
    maxAttempts: positiveInt(env, 'MAX_ATTEMPTS', 3),
    reconnectDelayMs: positiveInt(env, 'RECONNECT_DELAY_MS', 1000),
  };
}
```
**Tạo file** `search-service/src/config.module.ts`:

```typescript file=search-service/src/config.module.ts
import { Global, Module } from '@nestjs/common';
import { CONFIG, loadConfig } from './config';

@Global()
@Module({
  providers: [{ provide: CONFIG, useFactory: () => loadConfig() }],
  exports: [CONFIG],
})
export class ConfigModule {}
```
**Tạo file** `search-service/src/app.module.ts`:

```typescript file=search-service/src/app.module.ts
import { Module } from '@nestjs/common';
import { ConfigModule } from './config.module';

@Module({ imports: [ConfigModule] })
export class AppModule {}
```

`main.ts`: `enableShutdownHooks()` để khi nhận SIGTERM/SIGINT, Nest gọi các hook tắt (consumer sẽ hoàn tất message đang xử lý rồi mới đóng channel — Task 7/8). Cổng mặc định **3040** (chat 3000, auth 3010, gateway 3020, analytics 3030).

**Tạo file** `search-service/src/main.ts`:

```typescript file=search-service/src/main.ts
import 'reflect-metadata';
import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  // SIGTERM/SIGINT: finish the in-flight messages, then close the channel.
  app.enableShutdownHooks();
  const port = Number(process.env.PORT ?? 3040);
  await app.listen(port);
  new Logger('Bootstrap').log(`search-service listening on ${port}`);
}

bootstrap().catch((err) => {
  new Logger('Bootstrap').error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
```

```bash run cwd=search-service match="Tests:\s+\d+ passed"
npx jest src/config && npx tsc --noEmit && npm run build
```

### Bước 4 — Loại `search-service` khỏi build gốc

Build của chat-service ở gốc repo (`nest build` dùng `tsconfig.build.json`) **liệt kê loại trừ** từng service anh em (`web`, `auth-service`, `gateway`, …). Thư mục mới chưa nằm trong danh sách đó. Kiểm tra: xoá `dist/`, build gốc, rồi hỏi "entry point của chat-service còn ở `dist/main.js` không?".

```bash run expect=fail match="dist/main.js is missing"
rm -rf dist
npm run build >/dev/null 2>&1 || true
test -f dist/main.js || { echo "dist/main.js is missing; the build layout changed:"; ls dist; exit 1; }
```

Đỏ: `dist/main.js` **không còn** (hoặc build gốc báo lỗi biên dịch vì kéo cả file của search-service vào). Sửa bằng cách thêm `search-service` vào hai danh sách `exclude` ở gốc:

**Sửa file** `tsconfig.json`:

```edit file=tsconfig.json
<<<<<<< SEARCH
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true
  },
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service", "analytics-service"]
}
=======
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true
  },
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service", "analytics-service", "search-service"]
}
>>>>>>> REPLACE
```
**Sửa file** `tsconfig.build.json`:

```edit file=tsconfig.build.json
<<<<<<< SEARCH
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service", "analytics-service", "**/*spec.ts", "test"]
}
=======
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "notification-service", "analytics-service", "search-service", "**/*spec.ts", "test"]
}
>>>>>>> REPLACE
```

```bash run
rm -rf dist
npm run build
test -f dist/main.js
test ! -e dist/search-service
npx tsc --noEmit
```

### Bước 5 — Commit

```bash run
git add -A && git commit -qm "chore(search-service): scaffold service and exclude it from the root build"
```

### ⚠ Lỗi hay gặp: build gốc biên dịch cả `search-service` → chat-service chạy bản cũ → mọi event vào DLQ

- **Triệu chứng.** Không có lỗi nào lúc build. Mãi đến smoke test (Task 16) mới đỏ: tìm kiếm không bao giờ thấy tin vừa gửi, và queue `search.dlq` đầy event. Log của search-service ghi `dropping unprocessable event to DLQ: invalid-schema`. Khi dò: `ls dist` cho thấy cả `dist/main.js` (**cũ**) lẫn `dist/src/main.js` (mới); `node dist/main.js` chạy bản chat-service *trước* Phase 8.
- **Nguyên nhân gốc.** `tsc` tính **thư mục gốc chung** (`rootDir`) của mọi file nó biên dịch. Khi thêm `search-service/src/*.ts` vào tập file, thư mục gốc chung lùi từ `src/` về thư mục repo, nên **cấu trúc output đổi**: `src/main.ts` giờ ra `dist/src/main.js`. `nest build` không xoá `dist/` cũ, nên `dist/main.js` của lần build trước vẫn còn và `npm start` (`node dist/main.js`) lặng lẽ chạy code cũ — bản chưa đưa `content` vào `message.created`. search-service nhận event thiếu `content`, schema không hợp lệ → DLQ. (Chuỗi hệ quả này lấy từ ghi chép của commit sửa `5a33e8d`; phần cơ chế `rootDir` được kiểm lại bằng bước RED ở trên.)
- **Các phương án.**
  - **A. Thêm `search-service` vào `exclude` của hai tsconfig gốc** (cách repo đang dùng cho mọi service anh em). Một dòng, nhất quán, người đọc quen mắt. Nhược: mỗi service mới phải nhớ thêm vào — chính là điều đã bị quên.
  - **B. Chuyển sang cấu hình `include: ["src"]`** (liệt kê cái được build thay vì cái bị loại). Không bao giờ quên service mới. Nhược: đổi mô hình ở gốc repo, ảnh hưởng `tsc --noEmit` kiểm cả `test/` của chat-service — cần xem lại từng cấu hình, vượt phạm vi Phase 8.
  - **C. Thêm `deleteOutDir: true` vào `nest-cli.json`** để mỗi lần build xoá `dist/`. Che được bản cũ (khi đó `node dist/main.js` báo *không tìm thấy file* thay vì chạy sai), nhưng **không** sửa nguyên nhân: build vẫn sai cấu trúc và vẫn biên dịch cả service lạ.
- **Chọn gì & vì sao.** **A**: đúng nếp của repo, tác động nhỏ nhất, và sửa đúng nguyên nhân (build gốc không được đụng thư mục khác). Đánh đổi chấp nhận: ai thêm service mới phải thêm vào hai danh sách — plan này đặt bước đó **ngay trong task dựng khung** để không quên. B đáng cân nhắc nếu số service tiếp tục tăng.
- **Cách sửa.** Hai khối `edit` ở Bước 4 (thêm `"search-service"` vào `exclude` của `tsconfig.json` và `tsconfig.build.json`).
- **Cách kiểm chứng.** Bước RED ở trên (`dist/main.js` có mặt sau khi `rm -rf dist && npm run build`) chuyển từ đỏ sang xanh, kèm `test ! -e dist/search-service`; ngoài ra `npx tsc --noEmit` ở gốc vẫn sạch.

---

## Task 2: Hạ tầng Elasticsearch cho dev và test

**Mục tiêu.** Có một Elasticsearch 8 single-node chạy ở `localhost:9200` cho test, một hàm dọn index an toàn, và `scripts/test-infra.sh` biết **kiểm tra** ES và tạo `search-service/.env.test`. **Vì sao ở lúc này:** từ Task 4 trở đi mọi test của search-service chạy trên ES thật; cần hạ tầng đứng vững *trước* khi viết test đầu tiên dùng nó.

**File:** Sửa `docker-compose.yml`, `scripts/test-infra.sh`; Tạo `search-service/test/es.ts`, `search-service/src/search/es.connection.spec.ts`.

**Hợp đồng tạo ra:** service compose `elasticsearch` (cổng 9200); `search-service/.env.test`; helper test `esClient()`, `resetIndex(client, index)`, `refresh(client, index)`.

### Bước 1 — Thêm Elasticsearch vào `docker-compose.yml` và `test-infra.sh`

Thêm service `elasticsearch` vào compose (đường Docker). Giải thích từng dòng quan trọng:

- `image: elasticsearch:8.15.0` — ghim phiên bản, cùng major với client `@elastic/elasticsearch` 8.x.
- `discovery.type: single-node` — chạy một node, không tìm/bầu master (và bỏ qua các bootstrap check dành cho cụm).
- `xpack.security.enabled: "false"` — tắt xác thực/TLS; chỉ dùng cho dev/test. Nhờ vậy client chỉ cần `node: 'http://localhost:9200'`.
- `ES_JAVA_OPTS: "-Xms512m -Xmx512m"` — heap nhỏ để chạy được trên máy dev; mặc định ES chiếm một nửa RAM.
- `healthcheck` gọi `_cluster/health`; `retries: 12` vì ES khởi động chậm (~20–40 giây).

**Sửa file** `docker-compose.yml`:

```edit file=docker-compose.yml
<<<<<<< SEARCH
      interval: 10s
      timeout: 5s
      retries: 10
volumes:
  pgdata_dev:
  pgdata_test:
=======
      interval: 10s
      timeout: 5s
      retries: 10
  elasticsearch:
    image: elasticsearch:8.15.0
    environment:
      discovery.type: single-node
      xpack.security.enabled: "false"
      ES_JAVA_OPTS: "-Xms512m -Xmx512m"
    ports:
      - "9200:9200"
    healthcheck:
      test: ["CMD-SHELL", "curl -fs http://localhost:9200/_cluster/health || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 12
volumes:
  pgdata_dev:
  pgdata_test:
>>>>>>> REPLACE
```

`scripts/test-infra.sh` làm hai việc mới: (1) ghi `search-service/.env.test` nếu chưa có (giá trị trỏ vào RabbitMQ vhost `chat_test`, ES local, chat-service 3000, JWKS của auth-service); (2) **kiểm tra** ES. Nếu ES chưa trả lời mà Docker không có, script **dừng với lỗi rõ ràng** thay vì bỏ qua. Lý do (ghi trong comment của script): *nếu bỏ qua im lặng, test của search-service sẽ đỏ với những lỗi kết nối khó hiểu — hoặc tệ hơn, ai đó coi "không chạy được" là "không cần chạy"*. Chạy ES trên đường native là việc của bạn (mục 4.2); script chỉ bảo đảm ES **đang** trả lời.

**Sửa file** `scripts/test-infra.sh`:

```edit file=scripts/test-infra.sh
<<<<<<< SEARCH
  } > "$ROOT/auth-service/.env"
fi

echo "postgres:${PG_PORT} redis:${REDIS_PORT} rabbitmq:5672 ready"
=======
  } > "$ROOT/auth-service/.env"
fi

mkdir -p "$ROOT/search-service"
if [ ! -f "$ROOT/search-service/.env.test" ]; then
  cat > "$ROOT/search-service/.env.test" <<ENV
AMQP_URL="amqp://chat:chat@localhost:5672/chat_test"
ES_URL="http://localhost:9200"
ES_INDEX="messages_test"
INTERNAL_SECRET="test-internal-secret"
CHAT_SERVICE_URL="http://localhost:3000"
AUTH_JWKS_URL="http://localhost:3010/.well-known/jwks.json"
ENV
fi

# Elasticsearch: Docker only. Specs must fail loudly when it is unavailable.
ES_URL_CHECK="http://localhost:${ES_PORT:-9200}/_cluster/health"
if ! curl -fs "$ES_URL_CHECK" >/dev/null 2>&1; then
  if ! docker info >/dev/null 2>&1; then
    echo "ERROR: Elasticsearch is not answering on ${ES_URL_CHECK} and Docker is unavailable to start it." >&2
    exit 1
  fi
  docker compose -f "$ROOT/docker-compose.yml" up -d elasticsearch
  for _ in $(seq 1 60); do curl -fs "$ES_URL_CHECK" >/dev/null 2>&1 && break; sleep 2; done
  if ! curl -fs "$ES_URL_CHECK" >/dev/null 2>&1; then
    echo "ERROR: Elasticsearch did not become healthy within 120s." >&2
    exit 1
  fi
fi

echo "elasticsearch:${ES_PORT:-9200} ready"
echo "postgres:${PG_PORT} redis:${REDIS_PORT} rabbitmq:5672 ready"
>>>>>>> REPLACE
```

```bash run match="elasticsearch:9200 ready"
./scripts/test-infra.sh
```

Lệnh này idempotent, tạo `search-service/.env.test` (đã bị git bỏ qua nên không vào commit) và in `elasticsearch:9200 ready` khi ES đã sẵn sàng.

### Bước 2 — Test kết nối trước (RED)

Test đầu tiên của search-service không kiểm logic mà kiểm **hạ tầng**: ping được cluster, và `resetIndex` thật sự xoá index. Đây là test "đèn báo" — nếu nó đỏ thì mọi test sau cũng sẽ đỏ vì lý do môi trường, nên biết ngay từ đầu.

**Tạo file** `search-service/src/search/es.connection.spec.ts`:

```typescript file=search-service/src/search/es.connection.spec.ts
import { Client } from '@elastic/elasticsearch';
import { esClient, resetIndex } from '../../test/es';

describe('Elasticsearch connection', () => {
  let client: Client;

  beforeAll(() => {
    client = esClient();
  });

  afterAll(async () => {
    await client.close();
  });

  it('pings the cluster', async () => {
    await expect(client.ping()).resolves.toBe(true);
  });

  it('resetIndex leaves no index behind', async () => {
    const index = process.env.ES_INDEX as string;
    await client.indices.create({ index }, { ignore: [400] });
    await resetIndex(client, index);
    await expect(client.indices.exists({ index })).resolves.toBe(false);
  });
});
```

```bash run cwd=search-service expect=fail match="Cannot find module '../../test/es'"
npx jest src/search/es.connection
```

Đỏ vì helper `test/es.ts` chưa tồn tại.

### Bước 3 — Helper test (GREEN)

`test/es.ts`:

1. *Nghĩa là gì:* ba hàm trợ giúp cho test: tạo client ES, xoá index, ép làm mới index.
2. *Vì sao cần:* ES là **gần-thời-gian-thực** — tài liệu vừa ghi chỉ tìm được sau một lần *refresh* (mặc định mỗi ~1 giây). Test không được `sleep` cố định để chờ; chúng gọi `refresh()` để dữ liệu thấy được ngay, tất định.
3. *Vì sao chọn cách này:* `resetIndex` xoá cả index (không chỉ tài liệu) để mỗi test bắt đầu từ mapping sạch — kể cả test kiểm "index được tạo với mapping tường minh". An toàn vì `jest.env.ts` ép `ES_INDEX = 'messages_test'` (Task 1).
4. *Hoạt động thế nào:* `esClient()` đọc `ES_URL`; `resetIndex` kiểm `exists` rồi `delete`; `refresh` gọi `indices.refresh`.

**Tạo file** `search-service/test/es.ts`:

```typescript file=search-service/test/es.ts
import { Client } from '@elastic/elasticsearch';

export function esClient(): Client {
  return new Client({ node: process.env.ES_URL ?? 'http://localhost:9200' });
}

export async function resetIndex(client: Client, index: string): Promise<void> {
  if (await client.indices.exists({ index })) {
    await client.indices.delete({ index });
  }
}

export async function refresh(client: Client, index: string): Promise<void> {
  await client.indices.refresh({ index });
}
```

```bash run cwd=search-service match="Tests:\s+2 passed"
npx jest src/search/es.connection && npx tsc --noEmit
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "chore(search-service): add Elasticsearch to compose and test infra"
```

> **Lưu ý vận hành — ES chậm khởi động.** Ngay sau `docker compose up -d elasticsearch`, cổng 9200 có thể từ chối kết nối 20–40 giây. Đừng chạy Jest ngay; chạy `curl -s localhost:9200/_cluster/health` đến khi trả JSON. Trạng thái `yellow` là bình thường với một node (replica không có chỗ để đặt) — test chạy bình thường.

---

## Task 3: `message.created` mang `content` và luôn được publish

**Mục tiêu.** chat-service đưa **toàn bộ nội dung tin nhắn** (cắt tối đa 4000 code point) vào event `message.created`, và publish event **ngay cả khi phòng chỉ có một người**. **Vì sao ở lúc này:** consumer của search-service (Task 7) cần `content` để index mà *không phải gọi ngược chat-service*, và cần *mọi* tin — nên phải sửa nguồn event trước khi viết consumer.

**File:** Sửa `src/messaging/events.ts`, `src/messaging/events.spec.ts`, `src/rooms/rooms.service.ts`, `src/rooms/rooms.service.spec.ts`, `notification-service/src/consumer/notification.consumer.spec.ts`.

**Hợp đồng:** `MessageCreatedEvent.data.content: string` (≤ 4000 code point); `sendMessage` luôn gọi `publishMessageCreated`, `recipientIds` có thể là `[]`. Event vẫn `version: 1` (thay đổi **bổ sung**: consumer cũ bỏ qua field lạ).

### 3.1 Vì sao mang cả nội dung, và vì sao luôn publish

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| Event mang sẵn `content` | Consumer **tự đủ**: chat-service chậm hay chết cũng không làm kẹt việc index (cùng nguyên tắc `createdAt` trong event ở Phase 7) | search-service gọi ngược chat-service để lấy nội dung — thêm phụ thuộc đồng bộ trên đường consumer |
| Cắt ở **4000 code point** | Giới hạn kích thước event trên broker | Không cắt (tin dài làm event phình), hoặc cắt theo byte (có thể cắt đôi ký tự) |
| Cắt bằng `Array.from(text).slice(0, 4000).join('')` | JS `.slice` đếm theo UTF-16 *code unit*; emoji `😀` chiếm **2** đơn vị (surrogate pair). `.slice` có thể **cắt đôi** nó → ký tự rác. `Array.from` đếm theo code point nên không cắt đôi | `text.slice(0, 4000)` |
| **Không** đổi `SendMessageDto` | Không đổi hành vi API hiện có — chỉ cắt khi đưa vào *event* | Giới hạn độ dài ngay ở DTO |
| Luôn publish, kể cả `recipientIds: []` | **Search cần mọi tin**, kể cả tin trong phòng chỉ có mình mình. Trước đây có nhánh `if (recipientIds.length === 0) return` ("không ai để thông báo thì khỏi publish") — nhánh đó phải bỏ | Giữ nhánh cũ và để phòng một người không tìm được tin |

**Hệ quả cần biết.** notification-service vẫn đúng: với `recipientIds: []` nó không có gì để gửi (test sẵn có của nó khoá hành vi này — plan chỉ đổi tên test cho đúng ý). **analytics-service đổi hành vi**: từ nay nó đếm cả tin của phòng một người (xem *Giới hạn đã biết* #7).

### Bước 1 — Viết test trước (RED)

Ba thay đổi test:

- `events.spec.ts`: payload mong đợi có thêm `content`; thêm case "mang toàn bộ nội dung, cắt ở 4000 code point" gồm chuỗi `'a'.repeat(5000)` và `'😀'.repeat(4001)` — kết quả phải đúng `'😀'.repeat(4000)` **và không chứa surrogate mồ côi** (regex `[\uD800-\uDBFF](?![\uDC00-\uDFFF])`). Trường hợp emoji là cái bẫy thật của `.slice`.
- `rooms.service.spec.ts`: test "phòng một người không publish gì" bị **thay** bằng test ngược lại — publish với `recipientIds: []` và `content: 'alone'`. Test cũ dùng `sleep 400ms` để chứng minh "không có gì xảy ra"; test mới dùng `waitFor` (thăm dò có hạn) để chờ một event **có xảy ra**, tất định hơn.
- `notification.consumer.spec.ts`: chỉ đổi tên test thành "acks an event with empty recipientIds and delivers nothing" cho khớp hợp đồng mới.

**Sửa file** `src/messaging/events.spec.ts`:

```edit file=src/messaging/events.spec.ts
<<<<<<< SEARCH
        roomId: 'r1',
        senderId: 's1',
        preview: 'hello',
        recipientIds: ['u1', 'u2'],
        createdAt: '2026-12-01T10:00:00.123Z',
      },
=======
        roomId: 'r1',
        senderId: 's1',
        preview: 'hello',
        content: 'hello',
        recipientIds: ['u1', 'u2'],
        createdAt: '2026-12-01T10:00:00.123Z',
      },
>>>>>>> REPLACE
<<<<<<< SEARCH
    expect(new Date(e.occurredAt).toString()).not.toBe('Invalid Date');
  });

  it('generates a new eventId every time', () => {
    const a = buildMessageCreatedEvent({ message, recipientIds: ['u1'], correlationId: 'c' });
    const b = buildMessageCreatedEvent({ message, recipientIds: ['u1'], correlationId: 'c' });
=======
    expect(new Date(e.occurredAt).toString()).not.toBe('Invalid Date');
  });

  it('carries the full content, cut at 4000 code points', () => {
    const build = (content: string) =>
      buildMessageCreatedEvent({ message: { ...message, content }, recipientIds: [], correlationId: 'c' });

    expect(build('hello').data.content).toBe('hello');
    expect(Array.from(build('a'.repeat(5000)).data.content)).toHaveLength(4000);

    const emoji = build('😀'.repeat(4001)).data.content;
    expect(emoji).toBe('😀'.repeat(4000));
    expect(emoji).not.toMatch(/[\uD800-\uDBFF](?![\uDC00-\uDFFF])/);
  });

  it('generates a new eventId every time', () => {
    const a = buildMessageCreatedEvent({ message, recipientIds: ['u1'], correlationId: 'c' });
    const b = buildMessageCreatedEvent({ message, recipientIds: ['u1'], correlationId: 'c' });
>>>>>>> REPLACE
```
**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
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
=======
      expect(event.data.preview).toBe('a'.repeat(100));
    });

    it('publishes message.created with empty recipientIds when the sender is the only member', async () => {
      const sender = await createUser('ev-solo@example.com');
      const room = await roomsService.createRoom(sender.id, { name: 'Solo' });

      await roomsService.sendMessage(sender.id, room.id, { content: 'alone' });

      await waitFor(() => listener.messages.length === 1);
      const event = JSON.parse(listener.messages[0].content.toString());
      expect(event.data.recipientIds).toEqual([]);
      expect(event.data.content).toBe('alone');
    });

    it('does not publish when the sender is not a member (send is rejected)', async () => {
>>>>>>> REPLACE
```
**Sửa file** `notification-service/src/consumer/notification.consumer.spec.ts`:

```edit file=notification-service/src/consumer/notification.consumer.spec.ts
<<<<<<< SEARCH
    expect((await h.counts())['notifications.work']).toBe(0);
  });

  it('acknowledges an event with no recipients without calling the webhook', async () => {
    h = await createHarness();

    await h.publish(makeEvent({ recipientIds: [] }));
=======
    expect((await h.counts())['notifications.work']).toBe(0);
  });

  it('acks an event with empty recipientIds and delivers nothing', async () => {
    h = await createHarness();

    await h.publish(makeEvent({ recipientIds: [] }));
>>>>>>> REPLACE
```

```bash run expect=fail match="TS2339"
npx jest src/messaging/events src/rooms/rooms.service
```

Đỏ: `events.spec.ts` không biên dịch được vì `content` chưa có trong kiểu `MessageCreatedEvent` (`TS2339: Property 'content' does not exist`), và test phòng một người sẽ hết hạn chờ vì `sendMessage` vẫn `return` sớm.

### Bước 2 — Sửa code (GREEN)

`events.ts`: thêm `content` vào kiểu event, tách hàm dùng chung `cutCodePoints` (dùng cho cả `preview` 100 ký tự lẫn `content` 4000), và đặt hằng `CONTENT_CHARS = 4000`.

**Sửa file** `src/messaging/events.ts`:

```edit file=src/messaging/events.ts
<<<<<<< SEARCH
    roomId: string;
    senderId: string;
    preview: string;
    recipientIds: string[];
    /** When the message was stored (ISO). Lets consumers order messages without a lookup. */
    createdAt: string;
=======
    roomId: string;
    senderId: string;
    preview: string;
    /** The message text, cut at CONTENT_CHARS code points. Lets search-service index without a lookup. */
    content: string;
    recipientIds: string[];
    /** When the message was stored (ISO). Lets consumers order messages without a lookup. */
    createdAt: string;
>>>>>>> REPLACE
<<<<<<< SEARCH
export type ChatEvent = MessageCreatedEvent | MessageReadEvent;

const PREVIEW_CHARS = 100;

export function buildMessageCreatedEvent(input: {
  message: { id: string; roomId: string; senderId: string; content: string; createdAt: Date };
=======
export type ChatEvent = MessageCreatedEvent | MessageReadEvent;

const PREVIEW_CHARS = 100;
const CONTENT_CHARS = 4000;

/** Code points, not UTF-16 units: never cut a surrogate pair in half. */
function cutCodePoints(text: string, max: number): string {
  return Array.from(text).slice(0, max).join('');
}

export function buildMessageCreatedEvent(input: {
  message: { id: string; roomId: string; senderId: string; content: string; createdAt: Date };
>>>>>>> REPLACE
<<<<<<< SEARCH
      messageId: message.id,
      roomId: message.roomId,
      senderId: message.senderId,
      // Code points, not UTF-16 units: never cut a surrogate pair in half.
      preview: Array.from(message.content).slice(0, PREVIEW_CHARS).join(''),
      recipientIds,
      createdAt: message.createdAt.toISOString(),
    },
=======
      messageId: message.id,
      roomId: message.roomId,
      senderId: message.senderId,
      preview: cutCodePoints(message.content, PREVIEW_CHARS),
      content: cutCodePoints(message.content, CONTENT_CHARS),
      recipientIds,
      createdAt: message.createdAt.toISOString(),
    },
>>>>>>> REPLACE
```

`rooms.service.ts`: bỏ dòng `if (recipientIds.length === 0) return;`. Từ giờ `announceMessageCreated` luôn dựng và `void`-publish event (publish chạy nền, nuốt lỗi — gửi tin không bao giờ thất bại vì RabbitMQ).

**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
    try {
      const memberIds = await this.listMemberIds(message.roomId);
      const recipientIds = memberIds.filter((id) => id !== message.senderId);
      if (recipientIds.length === 0) return;

      const event = buildMessageCreatedEvent({
        message,
=======
    try {
      const memberIds = await this.listMemberIds(message.roomId);
      const recipientIds = memberIds.filter((id) => id !== message.senderId);

      const event = buildMessageCreatedEvent({
        message,
>>>>>>> REPLACE
```

```bash run timeout=300 match="Tests:\s+\d+ passed"
npx jest src/messaging src/rooms/rooms.service && npx tsc --noEmit
```

Kiểm tra anti-goal "notification-service không bị ảnh hưởng": chạy lại test consumer của nó trên RabbitMQ thật (cần cài dependency của project này một lần):

```bash run cwd=notification-service timeout=600 match="Tests:\s+\d+ passed"
npm ci --no-audit --no-fund && npx jest src/consumer/notification.consumer
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(chat-service): add content to message.created and publish it for single-member rooms"
```

---

## Task 4: `MessageIndex` và cursor — lớp bọc Elasticsearch

**Mục tiêu.** Một lớp `MessageIndex` làm ba việc trên Elasticsearch thật: tạo index với mapping tường minh (`ensureIndex`), ghi một tin theo `_id = messageId` (`indexMessage`), và tìm có phân trang bằng `search_after` (`search`); cùng bộ mã hoá/giải mã `cursor`. **Vì sao ở lúc này:** consumer (Task 7) và API (Task 10) đều đứng trên lớp này; tách nó ra để test riêng với ES thật trước khi có bất kỳ thứ gì của RabbitMQ hay HTTP.

**File:** Tạo `search-service/src/search/{cursor.ts, cursor.spec.ts, message-index.ts, message-index.spec.ts}`.

**Hợp đồng tạo ra:**
- `new MessageIndex(client, indexName)`; `ensureIndex(): Promise<void>` (idempotent); `indexMessage(m: IndexedMessage)`; `search({ roomId, q, limit, cursor? }) → { items: SearchHit[], nextCursor: string | null }`; ném `InvalidCursorError` khi cursor hỏng.
- `encodeCursor(sort)`, `decodeCursor(raw)` (ném `InvalidCursorError`).
- `IndexedMessage = { messageId, roomId, senderId, content, createdAt (ISO) }`; `SearchHit = IndexedMessage & { highlight: string[] }`.

### 4.1 Thiết kế index — bốn quyết định

```
mappings.properties:
  messageId: keyword    roomId: keyword    senderId: keyword
  content:   text, analyzer chat_text
  createdAt: date
analyzer chat_text = tokenizer standard + filter [lowercase, asciifolding]
```

| Quyết định | Vì sao |
|---|---|
| `roomId` là `keyword` | `term` khớp **chính xác**, không bị tách từ. `roomId` là UUID có dấu `-`; nếu là `text` thì bị tách thành nhiều token và khớp sai |
| `content` là `text` + analyzer riêng | "Xin CHÀO buổi sáng" → token `xin`, `chao`, `buoi`, `sang`. Nhờ vậy tìm "chao buoi" **thấy** "xin chào buổi sáng" (smoke test kiểm đúng câu này) |
| `asciifolding` | Đổi ký tự có dấu thành không dấu ở **cả lúc ghi lẫn lúc tìm** (cùng analyzer), nên "hom nay" và "HÔM NAY" đều khớp "hôm nay" |
| Không có analyzer tiếng Việt chuyên dụng | *Non-goal:* tách từ ghép tiếng Việt cần plugin riêng; chỉ làm khớp không dấu |
| `_id = messageId` | Tin nhắn **bất biến** (chưa có sửa/xoá) nên index lại cùng một event chỉ ghi đè bằng đúng nội dung cũ → **idempotent**, không cần bảng dedupe (như bảng `ReadState` ở Phase 7) |
| Không ép `refresh` khi ghi | Ép refresh mỗi tin làm chậm index nhiều; dữ liệu thấy được sau ~1 giây (eventual) là đủ cho tìm kiếm. Test mới là nơi gọi `refresh()` |
| `ensureIndex` nuốt `resource_already_exists_exception` | Hai instance cùng khởi động có thể cùng tạo index; **đúng loại lỗi đó** được nuốt, mọi lỗi khác vẫn ném |

### 4.2 Truy vấn tìm — bốn quyết định

```ts
query: { bool: {
  must:   [{ match: { content: input.q } }],        // (1) match, KHÔNG query_string
  filter: [{ term:  { roomId: input.roomId } }],    // (2) bắt buộc, nằm trong filter
}},
sort: [ { _score: 'desc' }, { createdAt: 'desc' }, { messageId: 'desc' } ],   // (3)
size: input.limit + 1,                                                         // (4)
```

| # | Quyết định | Vì sao |
|---|---|---|
| 1 | `match`, không `query_string` | `q` là văn bản thuần. Với `query_string`, người dùng gõ `roomId:khac OR *` hoặc `content:(a AND b)` là **chèn được toán tử truy vấn** và đọc tin phòng khác. |
| 2 | `term roomId` trong `bool.filter` | `roomId` đến từ **đường dẫn URL đã qua guard membership**, không bao giờ từ `q`. Mọi truy vấn bị khoá vào đúng một phòng ở tầng ES. `filter` còn nhanh hơn `must` vì không chấm điểm. |
| 3 | Sort `_score → createdAt → messageId` | Cần thứ tự **toàn phần** để `search_after` không bỏ sót/lặp: hai tin cùng điểm và cùng thời điểm vẫn khác `messageId`. |
| 4 | `size = limit + 1` | Nếu nhận thừa một phần tử thì **còn trang sau** → sinh `nextCursor`; không phải đếm tổng (đắt). Phần tử thừa bị cắt bỏ trước khi trả. |

`nextCursor` là `encodeCursor(sort của phần tử cuối trang)` — tức `[điểm, createdAt (epoch ms), messageId]` — đóng gói bằng base64url. Client coi nó là chuỗi mờ (*opaque*) và gửi lại nguyên văn.

### Bước 1 — Viết test trước (RED)

Có hai file test:

- `cursor.spec.ts` — codec thuần (không cần ES): vòng đi-về giữ nguyên giá trị, và các cursor sai hình dạng bị từ chối bằng `InvalidCursorError`.
- `message-index.spec.ts` — chạy trên **ES thật**, mỗi test bắt đầu bằng `resetIndex` + `ensureIndex`. Các case: `ensureIndex` hai lần không lỗi; cùng `messageId` hai lần chỉ còn một tài liệu; khớp không phân biệt hoa-thường và dấu; **cách ly phòng**; văn bản truy vấn được khớp **nguyên văn** (nhóm ba test: `a OR roomId:B`, `*`, `"unbalanced`); **phân trang đủ mọi hit đúng một lần, kể cả khi hai tin trùng `createdAt` nằm vắt qua ranh giới trang**; có `highlight`; cursor rác → `InvalidCursorError`.

**Tạo file** `search-service/src/search/cursor.spec.ts`:

```typescript file=search-service/src/search/cursor.spec.ts
import { decodeCursor, encodeCursor, InvalidCursorError } from './cursor';

const b64 = (s: string) => Buffer.from(s).toString('base64url');

describe('cursor codec', () => {
  it('round-trips sort values', () => {
    const sort = [1.5, 1700000000000, 'm-1'];
    expect(decodeCursor(encodeCursor(sort))).toEqual(sort);
  });

  it.each([
    ['non-base64url', '!!!'],
    ['non-JSON', b64('not json')],
    ['non-array', b64('{"a":1}')],
    ['wrong length', b64('[1,2]')],
    ['wrong element types', b64('["a",2,3]')],
  ])('rejects %s', (_label, raw) => {
    expect(() => decodeCursor(raw)).toThrow(InvalidCursorError);
  });
});
```
**Tạo file** `search-service/src/search/message-index.spec.ts`:

```typescript file=search-service/src/search/message-index.spec.ts
import { Client } from '@elastic/elasticsearch';
import { esClient, refresh, resetIndex } from '../../test/es';
import { InvalidCursorError } from './cursor';
import { IndexedMessage, MessageIndex } from './message-index';

const INDEX = process.env.ES_INDEX as string;

function msg(over: Partial<IndexedMessage> & { messageId: string }): IndexedMessage {
  return {
    roomId: 'A',
    senderId: 'u1',
    content: 'xin chào',
    createdAt: '2026-01-01T00:00:00.000Z',
    ...over,
  };
}

describe('MessageIndex (real Elasticsearch)', () => {
  let client: Client;
  let index: MessageIndex;

  beforeAll(() => {
    client = esClient();
  });
  afterAll(async () => {
    await client.close();
  });
  beforeEach(async () => {
    await resetIndex(client, INDEX);
    index = new MessageIndex(client, INDEX);
    await index.ensureIndex();
  });

  async function seed(...docs: IndexedMessage[]): Promise<void> {
    for (const d of docs) await index.indexMessage(d);
    await refresh(client, INDEX);
  }

  it('ensureIndex twice does not throw', async () => {
    await expect(index.ensureIndex()).resolves.toBeUndefined();
  });

  it('indexing the same messageId twice leaves one document', async () => {
    await seed(msg({ messageId: 'm1' }), msg({ messageId: 'm1', content: 'xin chào lại' }));
    const count = await client.count({ index: INDEX });
    expect(count.count).toBe(1);
  });

  it('matches case- and diacritic-insensitively', async () => {
    await seed(msg({ messageId: 'm1', content: 'hôm nay đi học' }));
    for (const q of ['hom nay', 'HÔM NAY']) {
      const r = await index.search({ roomId: 'A', q, limit: 10 });
      expect(r.items.map((i) => i.messageId)).toEqual(['m1']);
    }
  });

  it('isolates rooms', async () => {
    await seed(msg({ messageId: 'a1' }), msg({ messageId: 'b1', roomId: 'B' }));
    const r = await index.search({ roomId: 'A', q: 'xin chào', limit: 10 });
    expect(r.items.map((i) => i.messageId)).toEqual(['a1']);
  });

  describe('query text is matched literally and scoped to the room', () => {
    beforeEach(async () => {
      await seed(
        msg({ messageId: 'a1', content: 'a b unbalanced' }),
        msg({ messageId: 'b1', roomId: 'B', content: 'a b unbalanced' }),
      );
    });

    it('does not interpret OR / field syntax', async () => {
      const r = await index.search({ roomId: 'A', q: 'a OR roomId:B', limit: 10 });
      expect(r.items.map((i) => i.messageId)).toEqual(['a1']);
    });

    it('treats a lone * as no token (matches nothing, not everything)', async () => {
      const r = await index.search({ roomId: 'A', q: '*', limit: 10 });
      expect(r.items).toEqual([]);
    });

    it('survives an unbalanced quote and still honours the room filter', async () => {
      const r = await index.search({ roomId: 'A', q: '"unbalanced', limit: 10 });
      expect(r.items.map((i) => i.messageId)).toEqual(['a1']);
    });
  });

  it('paginates every hit exactly once, resuming across a tied sort key', async () => {
    // m3 and m4 tie on createdAt and straddle the page boundary (limit 2),
    // so the messageId tiebreaker is exercised on search_after resume.
    const at = (n: number) => `2026-01-01T00:00:0${n}.000Z`;
    await seed(
      msg({ messageId: 'm1', content: 'same text', createdAt: at(1) }),
      msg({ messageId: 'm2', content: 'same text', createdAt: at(2) }),
      msg({ messageId: 'm3', content: 'same text', createdAt: at(3) }),
      msg({ messageId: 'm4', content: 'same text', createdAt: at(3) }),
      msg({ messageId: 'm5', content: 'same text', createdAt: at(5) }),
    );
    const pages: string[][] = [];
    let cursor: string | undefined;
    let last: string | null = 'start';
    do {
      const r = await index.search({ roomId: 'A', q: 'same text', limit: 2, cursor });
      pages.push(r.items.map((i) => i.messageId));
      last = r.nextCursor;
      cursor = r.nextCursor ?? undefined;
    } while (cursor);
    expect(pages).toEqual([['m5', 'm4'], ['m3', 'm2'], ['m1']]);
    expect(last).toBeNull();
  });

  it('returns highlight fragments', async () => {
    await seed(msg({ messageId: 'm1', content: 'hôm nay đi học' }));
    const r = await index.search({ roomId: 'A', q: 'hom', limit: 10 });
    expect(r.items[0].highlight.join('')).toContain('<em>');
  });

  it('throws InvalidCursorError for a garbage cursor', async () => {
    await expect(
      index.search({ roomId: 'A', q: 'x', limit: 2, cursor: '!!!' }),
    ).rejects.toThrow(InvalidCursorError);
  });
});
```

```bash run cwd=search-service expect=fail match="Cannot find module './(cursor|message-index)'"
npx jest src/search/cursor src/search/message-index
```

Đỏ vì cả hai file nguồn chưa có.

> ⚠ **Hai cái bẫy khi viết test này** (bản nháp đầu của dự án mắc cả hai, được sửa trong commit `747d91c`; plan đưa thẳng bản đúng vào đây):
>
> - **Test "chèn toán tử" rỗng nghĩa.** Bản nháp viết `expect(r.items.map(i => i.roomId).every(id => id === 'A')).toBe(true)`. Với danh sách **rỗng**, `.every()` luôn trả `true` — nên test xanh dù truy vấn hỏng hoàn toàn, thậm chí xanh khi đổi sang `query_string`. Bản đúng khẳng định **chính xác** kết quả (`toEqual(['a1'])` cho `a OR roomId:B`, `toEqual([])` cho `*`), nên đổi sang `query_string` là đỏ ngay.
> - **Test phân trang không thử tiêu chí phá hoà.** Bản nháp có hai tin trùng `createdAt` nhưng chúng không nằm ở hai phía ranh giới trang, nên `messageId` (tiêu chí phá hoà của `search_after`) không bao giờ được dùng khi *tiếp tục* trang. Bản đúng cho `m3`, `m4` trùng `createdAt` và đặt `limit: 2` sao cho chúng **vắt qua ranh giới** (`[m5,m4] | [m3,m2] | [m1]`).

### Bước 2 — Viết code (GREEN)

`cursor.ts`:

1. *Nghĩa là gì:* biến mảng giá trị sort thành một chuỗi base64url và ngược lại, kèm kiểm tra hình dạng.
2. *Vì sao cần:* `search_after` cần đúng các giá trị sort của phần tử cuối trang trước; client chỉ cần giữ một chuỗi.
3. *Vì sao chọn cách này:* base64url (không có `+ / =`) an toàn đặt trong URL; **không ký/mã hoá** cursor vì nó chỉ chứa điểm số, thời điểm và id của một tin trong phòng người gọi đã được quyền xem (guard chạy trước) — kẻ giả mạo cursor chỉ nhận lại tin của chính phòng đó (`roomId` luôn nằm trong `filter`).
4. *Hoạt động thế nào:* `decodeCursor` chặn chuỗi có ký tự ngoài `[A-Za-z0-9_-]`, parse JSON, kiểm là mảng đúng 3 phần tử với kiểu đúng; sai ở đâu cũng ném `InvalidCursorError` (API đổi thành **400**).

**Tạo file** `search-service/src/search/cursor.ts`:

```typescript file=search-service/src/search/cursor.ts
export class InvalidCursorError extends Error {
  constructor() {
    super('Invalid cursor');
    this.name = 'InvalidCursorError';
  }
}

/** Sort values of a hit: [_score, createdAt (epoch ms), messageId]. */
export function encodeCursor(sort: unknown[]): string {
  return Buffer.from(JSON.stringify(sort)).toString('base64url');
}

export function decodeCursor(raw: string): unknown[] {
  let parsed: unknown;
  try {
    if (!/^[A-Za-z0-9_-]+$/.test(raw)) throw new Error('not base64url');
    parsed = JSON.parse(Buffer.from(raw, 'base64url').toString('utf8'));
  } catch {
    throw new InvalidCursorError();
  }
  if (
    !Array.isArray(parsed) ||
    parsed.length !== 3 ||
    typeof parsed[0] !== 'number' ||
    typeof parsed[1] !== 'number' ||
    typeof parsed[2] !== 'string'
  ) {
    throw new InvalidCursorError();
  }
  return parsed;
}
```

`message-index.ts` hiện thực đúng các bảng ở 4.1 và 4.2. Để ý `highlight: { fields: { content: {} } }` — đoạn này **chưa an toàn** (xem Task 15, lỗi XSS); ta cố ý để nguyên ở trạng thái đúng với lịch sử để bạn thấy lỗi xuất hiện thế nào.

**Tạo file** `search-service/src/search/message-index.ts`:

```typescript file=search-service/src/search/message-index.ts
import { Client } from '@elastic/elasticsearch';
import { decodeCursor, encodeCursor } from './cursor';

export interface IndexedMessage {
  messageId: string;
  roomId: string;
  senderId: string;
  content: string;
  /** ISO-8601 */
  createdAt: string;
}

export type SearchHit = IndexedMessage & { highlight: string[] };

export interface SearchInput {
  roomId: string;
  q: string;
  limit: number;
  cursor?: string;
}

export class MessageIndex {
  constructor(
    private readonly client: Client,
    private readonly index: string,
  ) {}

  async ensureIndex(): Promise<void> {
    if (await this.client.indices.exists({ index: this.index })) return;
    try {
      await this.client.indices.create({
        index: this.index,
        settings: {
          analysis: {
            analyzer: {
              chat_text: {
                type: 'custom',
                tokenizer: 'standard',
                filter: ['lowercase', 'asciifolding'],
              },
            },
          },
        },
        mappings: {
          properties: {
            messageId: { type: 'keyword' },
            roomId: { type: 'keyword' },
            senderId: { type: 'keyword' },
            content: { type: 'text', analyzer: 'chat_text' },
            createdAt: { type: 'date' },
          },
        },
      });
    } catch (err) {
      const type = (err as { meta?: { body?: { error?: { type?: string } } } }).meta?.body?.error
        ?.type;
      if (type !== 'resource_already_exists_exception') throw err;
    }
  }

  async indexMessage(m: IndexedMessage): Promise<void> {
    await this.client.index({ index: this.index, id: m.messageId, document: m });
  }

  async search(input: SearchInput): Promise<{ items: SearchHit[]; nextCursor: string | null }> {
    const searchAfter = input.cursor ? decodeCursor(input.cursor) : undefined;
    const res = await this.client.search<IndexedMessage>({
      index: this.index,
      size: input.limit + 1,
      query: {
        bool: {
          must: [{ match: { content: input.q } }],
          filter: [{ term: { roomId: input.roomId } }],
        },
      },
      sort: [
        { _score: { order: 'desc' } },
        { createdAt: 'desc' },
        { messageId: 'desc' },
      ],
      ...(searchAfter ? { search_after: searchAfter as (number | string)[] } : {}),
      highlight: { fields: { content: {} } },
    });
    const hits = res.hits.hits;
    const page = hits.slice(0, input.limit);
    const items = page.map((h) => ({
      ...(h._source as IndexedMessage),
      highlight: h.highlight?.content ?? [],
    }));
    const nextCursor =
      hits.length > input.limit ? encodeCursor(page[page.length - 1].sort as unknown[]) : null;
    return { items, nextCursor };
  }
}
```

```bash run cwd=search-service match="Tests:\s+\d+ passed"
npx jest src/search/cursor src/search/message-index && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(search-service): add Elasticsearch message index and cursor codec"
```

---

## Task 5: Củng cố cursor — chặn cursor "đúng kiểu nhưng vô nghĩa" (500 → 400)

**Mục tiêu.** `decodeCursor` từ chối các cursor có kiểu đúng nhưng giá trị không dùng được làm `search_after` (`createdAt` tràn số hoặc có phần thập phân, điểm không hữu hạn), và `MessageIndex.search` đổi lỗi 400 của ES thành `InvalidCursorError`. **Vì sao ở lúc này:** codec đã tồn tại (Task 4); review phát hiện nó còn lỏng trước khi API công khai (Task 10) dùng nó.

**File:** Sửa `search-service/src/search/cursor.ts`, `cursor.spec.ts`, `message-index.ts`.

### Bước 1 — Test trước (RED)

Ba cursor mới, tất cả đều *là mảng đúng 3 phần tử, hai phần tử đầu là số, phần tử cuối là chuỗi* — tức qua được kiểm tra `typeof` của Task 4:

| Cursor | Vì sao vô nghĩa |
|---|---|
| `[1, 1e30, "x"]` | `createdAt` (epoch ms) vượt 2⁵³ — không phải số nguyên an toàn; ES không phân tích được thành `long` |
| `[1, 1.5, "x"]` | epoch ms không thể có phần thập phân |
| `[1e999, 1, "x"]` | `JSON.parse` cho `Infinity` — không phải số hữu hạn |

**Sửa file** `search-service/src/search/cursor.spec.ts`:

```edit file=search-service/src/search/cursor.spec.ts
<<<<<<< SEARCH
    ['non-array', b64('{"a":1}')],
    ['wrong length', b64('[1,2]')],
    ['wrong element types', b64('["a",2,3]')],
  ])('rejects %s', (_label, raw) => {
    expect(() => decodeCursor(raw)).toThrow(InvalidCursorError);
  });
=======
    ['non-array', b64('{"a":1}')],
    ['wrong length', b64('[1,2]')],
    ['wrong element types', b64('["a",2,3]')],
    ['overflowing createdAt', b64('[1,1e30,"x"]')],
    ['fractional createdAt', b64('[1,1.5,"x"]')],
    ['non-finite score', b64('[1e999,1,"x"]')],
  ])('rejects %s', (_label, raw) => {
    expect(() => decodeCursor(raw)).toThrow(InvalidCursorError);
  });
>>>>>>> REPLACE
```

```bash run cwd=search-service expect=fail match="Received function did not throw"
npx jest src/search/cursor
```

Đỏ: `decodeCursor` trả về mảng thay vì ném lỗi.

### Bước 2 — Sửa (GREEN)

**Sửa file** `search-service/src/search/cursor.ts`:

```edit file=search-service/src/search/cursor.ts
<<<<<<< SEARCH
  if (
    !Array.isArray(parsed) ||
    parsed.length !== 3 ||
    typeof parsed[0] !== 'number' ||
    typeof parsed[1] !== 'number' ||
    typeof parsed[2] !== 'string'
  ) {
    throw new InvalidCursorError();
=======
  if (
    !Array.isArray(parsed) ||
    parsed.length !== 3 ||
    !Number.isFinite(parsed[0]) ||
    !Number.isSafeInteger(parsed[1]) ||
    typeof parsed[2] !== 'string'
  ) {
    throw new InvalidCursorError();
>>>>>>> REPLACE
```

Đồng thời `message-index.ts` bọc lệnh `search` trong `try/catch`: nếu *có cursor* mà ES trả **400** (cursor vượt được codec nhưng ES vẫn từ chối làm `search_after`), đổi thành `InvalidCursorError` để API trả 400 thay vì 503. Đây là **lớp phòng thủ thứ hai**: codec không thể biết mọi điều ES chấp nhận.

**Sửa file** `search-service/src/search/message-index.ts`:

```edit file=search-service/src/search/message-index.ts
<<<<<<< SEARCH
import { Client } from '@elastic/elasticsearch';
import { decodeCursor, encodeCursor } from './cursor';

export interface IndexedMessage {
  messageId: string;
=======
import { Client, errors } from '@elastic/elasticsearch';
import { decodeCursor, encodeCursor, InvalidCursorError } from './cursor';

export interface IndexedMessage {
  messageId: string;
>>>>>>> REPLACE
<<<<<<< SEARCH

  async search(input: SearchInput): Promise<{ items: SearchHit[]; nextCursor: string | null }> {
    const searchAfter = input.cursor ? decodeCursor(input.cursor) : undefined;
    const res = await this.client.search<IndexedMessage>({
      index: this.index,
      size: input.limit + 1,
      query: {
        bool: {
          must: [{ match: { content: input.q } }],
          filter: [{ term: { roomId: input.roomId } }],
        },
      },
      sort: [
        { _score: { order: 'desc' } },
        { createdAt: 'desc' },
        { messageId: 'desc' },
      ],
      ...(searchAfter ? { search_after: searchAfter as (number | string)[] } : {}),
      highlight: { fields: { content: {} } },
    });
    const hits = res.hits.hits;
    const page = hits.slice(0, input.limit);
    const items = page.map((h) => ({
=======

  async search(input: SearchInput): Promise<{ items: SearchHit[]; nextCursor: string | null }> {
    const searchAfter = input.cursor ? decodeCursor(input.cursor) : undefined;
    let res;
    try {
      res = await this.client.search<IndexedMessage>({
        index: this.index,
        size: input.limit + 1,
        query: {
          bool: {
            must: [{ match: { content: input.q } }],
            filter: [{ term: { roomId: input.roomId } }],
          },
        },
        sort: [
          { _score: { order: 'desc' } },
          { createdAt: 'desc' },
          { messageId: 'desc' },
        ],
        ...(searchAfter ? { search_after: searchAfter as (number | string)[] } : {}),
        highlight: { fields: { content: {} } },
      });
    } catch (err) {
      // Defensive: a cursor the codec accepts but Elasticsearch refuses as search_after.
      if (searchAfter && err instanceof errors.ResponseError && err.statusCode === 400) {
        throw new InvalidCursorError();
      }
      throw err;
    }
    const hits = res.hits.hits;
    const page = hits.slice(0, input.limit);
    const items = page.map((h) => ({
>>>>>>> REPLACE
```

```bash run cwd=search-service match="Tests:\s+\d+ passed"
npx jest src/search/cursor src/search/message-index && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix(search-service): harden cursor validation and strengthen index tests"
```

### ⚠ Lỗi hay gặp: cursor hỏng gây 500 thay vì 400

- **Triệu chứng.** Client gửi `?cursor=<base64url của [1,1e30,"x"]>` và nhận **500 Internal Server Error** (hoặc, sau Task 11, 503 "Search unavailable") thay vì **400 Invalid cursor**. Log ES: `parse_exception`/`illegal_argument_exception` cho `search_after`.
- **Nguyên nhân gốc.** Bản đầu của `decodeCursor` chỉ kiểm `typeof parsed[0] === 'number'` và `typeof parsed[1] === 'number'`. Trong JS, `typeof Infinity`, `typeof 1.5` và `typeof 1e30` đều là `'number'`, nhưng ES cần `createdAt` là số nguyên (epoch ms) vừa trong `long`. Giá trị không hợp lệ đi thẳng tới ES, ES từ chối bằng 400 rồi lỗi tràn ra thành lỗi server.
- **Các phương án.**
  - **A. Siết codec** bằng `Number.isFinite` (điểm) và `Number.isSafeInteger` (epoch ms). Lỗi bị chặn ngay ở cửa, không tốn một round-trip tới ES. Nhược: chỉ chặn được những gì ta *nghĩ ra*.
  - **B. Chỉ bắt lỗi 400 của ES** và đổi thành `InvalidCursorError`. Bao phủ mọi cursor ES từ chối, kể cả loại ta chưa nghĩ tới. Nhược: tốn một request ES cho mỗi cursor rác; lỗi 400 của ES có thể do nguyên nhân khác ngoài cursor.
  - **C. Ký cursor (HMAC)** để chỉ chấp nhận cursor do server phát. Chặn được cả giả mạo. Nhược: cần quản lý khoá, thêm phức tạp, mà cursor không chứa bí mật — quá tay cho nhu cầu.
- **Chọn gì & vì sao.** **A + B cùng lúc** (phòng thủ nhiều lớp): A chặn hầu hết ở cửa với chi phí bằng không; B là lưới an toàn cho điều A bỏ sót, nhưng **chỉ khi request có cursor** (nên lỗi 400 của một truy vấn không có cursor vẫn được báo đúng là lỗi ES). C bị loại vì không có gì để bảo vệ.
- **Cách sửa.** Khối `edit` của `cursor.ts` (thay `typeof` bằng `Number.isFinite` / `Number.isSafeInteger`) và của `message-index.ts` (try/catch → `InvalidCursorError`).
- **Cách kiểm chứng.** Ba case mới ở `cursor.spec.ts` đỏ trước, xanh sau; test `throws InvalidCursorError for a garbage cursor` của `message-index.spec.ts` vẫn xanh. Tầng HTTP (400) được khoá ở Task 10.

---

## Task 6: Schema event, topology RabbitMQ và phân loại lỗi

**Mục tiêu.** Ba khối nhỏ, độc lập, **chưa cần consumer**: (1) `parseEvent` — kiểm một message có đúng là `message.created` hợp lệ không; (2) `assertTopology` — khai báo exchange/queue của search-service; (3) `classifyError` — phân biệt lỗi ES nên *thử lại* với lỗi *vô phương cứu chữa*. **Vì sao ở lúc này:** consumer (Task 7) là chỗ ghép ba thứ này lại; tách ra để từng khối có test nhỏ, nhanh, và để consumer chỉ còn là "keo".

**File:** Tạo `search-service/src/events/{event.schema.ts, event.schema.spec.ts}`, `search-service/src/broker/{topology.ts, topology.spec.ts}`, `search-service/src/consumer/{classify-error.ts, classify-error.spec.ts}`, `search-service/test/broker.ts`.

**Hợp đồng tạo ra:**
- `parseEvent(buf) → { ok: true, event } | { ok: false, reason: 'invalid-json' | 'invalid-schema' | 'unsupported-version' }`.
- Hằng `EXCHANGE='chat.events'`, `ROUTING_KEY='message.created'`, `WORK_QUEUE='search.work'`, `RETRY_QUEUE='search.retry'`, `DLQ='search.dlq'`; `assertTopology(channel, retryTtlMs)` (idempotent).
- `classifyError(err) → 'retry' | 'poison'`.
- Helper test `withChannel(url, fn)`, `resetBroker(url)`.

### 6.1 Bốn quyết định đáng nhớ

| Khối | Quyết định | Vì sao |
|---|---|---|
| Schema | Kiểm **chặt** `createdAt`: ISO-8601 UTC *có mili-giây* (đúng thứ `Date#toISOString()` sinh ra) | Một chuỗi ngày giờ khác dạng có thể được ES và JS hiểu **khác nhau** và làm sai thứ tự sắp xếp |
| Schema | **Bỏ qua field lạ** (`preview`, `recipientIds`…), `content` bắt buộc, không rỗng | Event dùng chung giữa nhiều consumer; thêm field là thay đổi *bổ sung* và không được làm consumer này hỏng |
| Schema | `version` khác 1 → `unsupported-version` (khác với `invalid-schema`) | Phân biệt "event từ tương lai" với "event hỏng" khi đọc DLQ |
| Topology | `search.retry` có **TTL cố định** và dead-letter qua **default exchange (`''`)** thẳng về `search.work` | Nếu retry quay lại `chat.events` thì **mọi consumer khác** (notification, analytics) cũng nhận một bản trùng. Đi qua default exchange với routing key = tên queue thì chỉ `search.work` nhận (bài học Phase 6–7) |
| Phân loại lỗi | ES 4xx (trừ 429) → `poison`; còn lại (không với tới, 5xx, 429, lỗi lạ) → `retry` | 4xx nghĩa là *tài liệu* bị từ chối (mapping, dữ liệu): thử lại bao nhiêu lần cũng vậy → đừng đốt hạn mức retry. 429 là ES quá tải, tạm thời |

### Bước 1 — Viết test trước (RED)

- `event.schema.spec.ts`: chấp nhận event hợp lệ (kể cả thiếu `recipientIds`/`preview`), bỏ qua field lạ, từ chối JSON hỏng, và một bảng các dạng sai (content rỗng/thiếu/không phải chuỗi, `createdAt` sai dạng hoặc thiếu mili-giây, thiếu `messageId`, `type` là `message.read`, `correlationId` có khoảng trắng, thiếu `data`), payload không phải object, `version: 2`.
- `topology.spec.ts` (RabbitMQ thật): khai báo đủ ba queue và gọi hai lần không lỗi (idempotent); và **chỉ** `message.created` đi vào `search.work` (`message.read`, `message.deleted` thì không).
- `classify-error.spec.ts`: 400/404/409 → poison; 429/500/503 → retry; lỗi kết nối, lỗi thường, chuỗi → retry.

**Tạo file** `search-service/src/events/event.schema.spec.ts`:

```typescript file=search-service/src/events/event.schema.spec.ts
import { parseEvent } from './event.schema';

const iso = '2026-12-01T10:00:00.123Z';

const created = () => ({
  eventId: 'e1',
  type: 'message.created',
  version: 1,
  occurredAt: iso,
  correlationId: 'corr-1',
  data: { messageId: 'm1', roomId: 'r1', senderId: 's1', createdAt: iso, content: 'hello' },
});

const buf = (v: unknown) => Buffer.from(JSON.stringify(v));
const withData = (patch: Record<string, unknown>) => {
  const e = created();
  return { ...e, data: { ...e.data, ...patch } };
};

describe('parseEvent', () => {
  it('accepts message.created without recipientIds or preview', () => {
    expect(parseEvent(buf(created()))).toMatchObject({ ok: true, event: { type: 'message.created' } });
  });

  it('ignores extra fields', () => {
    expect(parseEvent(buf(withData({ preview: 'p', recipientIds: [] }))).ok).toBe(true);
  });

  it('rejects invalid json', () => {
    expect(parseEvent(Buffer.from('{nope'))).toEqual({ ok: false, reason: 'invalid-json' });
  });

  it.each([
    ['empty content', withData({ content: '' })],
    ['missing content', withData({ content: undefined })],
    ['non-string content', withData({ content: 5 })],
    ['non-ISO createdAt', withData({ createdAt: '2026-12-01 10:00:00' })],
    ['ISO createdAt without milliseconds', withData({ createdAt: '2026-12-01T10:00:00Z' })],
    ['missing messageId', withData({ messageId: '' })],
    ['message.read type', { ...created(), type: 'message.read' }],
    ['bad correlationId', { ...created(), correlationId: 'has space' }],
    ['missing data', { ...created(), data: undefined }],
  ])('rejects %s as invalid-schema', (_name, event) => {
    expect(parseEvent(buf(event))).toEqual({ ok: false, reason: 'invalid-schema' });
  });

  it('rejects a non-object payload as invalid-schema', () => {
    expect(parseEvent(buf('str'))).toEqual({ ok: false, reason: 'invalid-schema' });
  });

  it('rejects an unsupported version', () => {
    expect(parseEvent(buf({ ...created(), version: 2 }))).toEqual({ ok: false, reason: 'unsupported-version' });
  });
});
```
**Tạo file** `search-service/test/broker.ts`:

```typescript file=search-service/test/broker.ts
import * as amqp from 'amqplib';

export const QUEUES = ['search.work', 'search.retry', 'search.dlq'];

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
**Tạo file** `search-service/src/broker/topology.spec.ts`:

```typescript file=search-service/src/broker/topology.spec.ts
import { assertTopology, DLQ, EXCHANGE, RETRY_QUEUE, WORK_QUEUE } from './topology';
import { resetBroker, withChannel } from '../../test/broker';

describe('search topology', () => {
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

  it('receives message.created and nothing else', async () => {
    await withChannel(url, async (ch) => {
      await assertTopology(ch, 500);
      for (const key of ['message.created', 'message.read', 'message.deleted']) {
        ch.publish(EXCHANGE, key, Buffer.from(key));
      }
      await ch.waitForConfirms();
      // Routing is synchronous inside the broker once the publisher confirm arrived.
      expect((await ch.checkQueue(WORK_QUEUE)).messageCount).toBe(1);
    });
  });
});
```
**Tạo file** `search-service/src/consumer/classify-error.spec.ts`:

```typescript file=search-service/src/consumer/classify-error.spec.ts
import { errors } from '@elastic/elasticsearch';
import { classifyError } from './classify-error';

const responseError = (statusCode: number) =>
  new errors.ResponseError({ statusCode, body: {}, headers: {}, meta: {} as never, warnings: null });

describe('classifyError', () => {
  it.each([400, 404, 409])('treats ES %i as poison', (status) => {
    expect(classifyError(responseError(status))).toBe('poison');
  });

  it.each([429, 500, 503])('treats ES %i as retryable', (status) => {
    expect(classifyError(responseError(status))).toBe('retry');
  });

  it('treats connection errors and plain errors as retryable', () => {
    expect(classifyError(new errors.ConnectionError('refused', {} as never))).toBe('retry');
    expect(classifyError(new Error('boom'))).toBe('retry');
    expect(classifyError('string')).toBe('retry');
  });
});
```

```bash run cwd=search-service expect=fail match="Cannot find module './(event.schema|topology|classify-error)'"
npx jest src/events src/broker src/consumer/classify-error
```

### Bước 2 — Viết code (GREEN)

`event.schema.ts` đi theo kiểu "kiểm từng lớp rồi trả kết quả có thẻ" (`ok: true/false`) thay vì ném lỗi: consumer cần *lý do* để ghi vào header `x-reason` của DLQ, và việc phân loại là luồng bình thường chứ không phải ngoại lệ.

**Tạo file** `search-service/src/events/event.schema.ts`:

```typescript file=search-service/src/events/event.schema.ts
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
    content: string;
  };
}

export type ParseResult =
  | { ok: true; event: MessageCreatedEvent }
  | { ok: false; reason: 'invalid-json' | 'invalid-schema' | 'unsupported-version' };

const isNonEmptyString = (v: unknown): v is string => typeof v === 'string' && v.length > 0;
// Strict ISO-8601 UTC with milliseconds, i.e. what Date#toISOString() produces. Anything else
// could be interpreted differently by Elasticsearch than by JS and corrupt the ordering.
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

  if (e.type !== 'message.created') {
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
    isNonEmptyString(data.messageId) &&
    isNonEmptyString(data.roomId) &&
    isNonEmptyString(data.senderId) &&
    isIsoDate(data.createdAt) &&
    isNonEmptyString(data.content);

  return dataOk ? { ok: true, event: raw as MessageCreatedEvent } : { ok: false, reason: 'invalid-schema' };
}
```

`topology.ts` khai báo idempotent (khai báo lại cùng thuộc tính thì RabbitMQ chấp nhận; **khác** thuộc tính thì từ chối bằng `PRECONDITION_FAILED` — vì vậy các tham số TTL/DLX phải giống nhau mọi lần):

**Tạo file** `search-service/src/broker/topology.ts`:

```typescript file=search-service/src/broker/topology.ts
import { Channel } from 'amqplib';

export const EXCHANGE = 'chat.events';
export const ROUTING_KEY = 'message.created';
export const WORK_QUEUE = 'search.work';
export const RETRY_QUEUE = 'search.retry';
export const DLQ = 'search.dlq';

/**
 * Idempotent topology declaration. The retry queue has a fixed TTL and dead-letters through the
 * DEFAULT exchange straight back into the work queue, so other consumers bound to chat.events
 * never receive a retried duplicate.
 */
export async function assertTopology(ch: Channel, retryTtlMs: number): Promise<void> {
  await ch.assertExchange(EXCHANGE, 'topic', { durable: true });
  await ch.assertQueue(WORK_QUEUE, { durable: true });
  await ch.bindQueue(WORK_QUEUE, EXCHANGE, ROUTING_KEY);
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

`classify-error.ts`:

**Tạo file** `search-service/src/consumer/classify-error.ts`:

```typescript file=search-service/src/consumer/classify-error.ts
import { errors } from '@elastic/elasticsearch';

/**
 * A 4xx from Elasticsearch (other than 429) means the document itself is refused and retrying
 * cannot help; everything else (unreachable, 5xx, 429, unknown) is assumed transient.
 */
export function classifyError(err: unknown): 'retry' | 'poison' {
  if (err instanceof errors.ResponseError) {
    const status = err.statusCode;
    if (status !== undefined && status >= 400 && status < 500 && status !== 429) return 'poison';
  }
  return 'retry';
}
```

```bash run cwd=search-service match="Tests:\s+\d+ passed"
npx jest src/events src/broker src/consumer/classify-error && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(search-service): event schema, topology and error classification"
```

---

## Task 7: Consumer — nghe `message.created`, index vào Elasticsearch, retry/DLQ

**Mục tiêu.** search-service nối RabbitMQ (tự kết nối lại), nhận `message.created` và index vào ES; lỗi tạm thời thì thử lại qua `search.retry`, lỗi vô phương hoặc hết lượt thì vào `search.dlq`. **Vì sao ở lúc này:** đã có `MessageIndex` (Task 4), schema/topology/phân loại lỗi (Task 6) — phần còn lại chỉ là ghép chúng bằng một vòng đời consumer đúng.

**File:** Tạo `search-service/src/broker/broker.service.ts`, `search-service/src/search/es-client.ts`, `search-service/src/consumer/{search.consumer.ts, search.consumer.spec.ts, search.lifecycle.spec.ts}`, `search-service/test/harness.ts`; Sửa `search-service/src/app.module.ts`.

**Hợp đồng tạo ra:** `BrokerService.onReady(handler)`, `isReady()`, `restart()`; `SearchConsumer` (có `onModuleInit`, `beforeApplicationShutdown`); token `ES_CLIENT`; `createHarness()` cho test (dựng cả `AppModule` thật trên RabbitMQ + ES thật).

### 7.1 Bộ xương và điểm khác analytics

Consumer này gần như **sao chép** analytics-service (nếp repo: mỗi service độc lập, không tách thư viện chung). Chỉ các điểm khác/đáng nhớ:

| Chi tiết | Vì sao |
|---|---|
| `prefetch = 10`, tập `inflight` là `Set` | Index theo `_id` đã **idempotent** nên chạy song song an toàn. Dùng `Set` vì sau một lần kết nối lại, handler cũ còn chạy cạnh handler mới |
| `indexReady` được nhớ (cache) | Chỉ tạo index một lần; tạo lỗi lúc khởi động **không** làm sập service — message đầu tiên sẽ thử lại |
| Chép message sang queue đích bằng `sendToQueue` rồi **chờ confirm** mới `ack` bản gốc | Không bao giờ mất message giữa các queue: nếu chép lỗi thì không `ack`, message được giao lại |
| Bỏ header `x-death` khi chép | Tránh header dead-letter của broker lẫn vào logic đếm lượt retry (ta tự đếm bằng `x-attempt`) |
| `msg === null` → `broker.restart()` | Broker huỷ consumer (ví dụ queue bị xoá) thì tự nối lại |
| Không `ack` được → chờ `reconnectDelayMs` rồi `nack(requeue)` | Không mất message; chờ để khỏi quay vòng nóng khi broker đang trục trặc |

### 7.2 Các nhánh xử lý một message

| Tình huống | Hành động | Header đích |
|---|---|---|
| Không parse được / sai schema / sai version | → `search.dlq`, `ack` bản gốc | `x-reason: <lý do>` |
| Index thành công | `ack` | — |
| Lỗi `poison` (ES 4xx ≠ 429) | → `search.dlq` | `x-reason: poison` |
| Lỗi `retry`, còn lượt (`x-attempt + 1 < maxAttempts`) | → `search.retry` (chờ TTL rồi tự về `search.work`) | `x-attempt: n+1` |
| Lỗi `retry`, hết `maxAttempts = 3` | → `search.dlq` | `x-reason: retries-exhausted` |

### Bước 1 — Viết test trước (RED)

Test chạy trên **RabbitMQ và ES thật** qua `createHarness()` — nó dựng `AppModule` thật, đặt TTL retry 200 ms và độ trễ reconnect 200 ms để test nhanh, và cung cấp `publish`, `counts`, `dlqMessages`, `docCount`.

`search.consumer.spec.ts` kiểm: một `message.created` được publish thì **tìm được**; tin của phòng **không có người nhận** vẫn được index; **cùng một event giao hai lần chỉ còn một tài liệu**; event sai schema vào DLQ không retry; event mà ES từ chối bằng 4xx vào DLQ ngay; ES không với tới thì retry rồi vào DLQ sau `maxAttempts`; index được tạo với mapping tường minh trước khi consume.

`search.lifecycle.spec.ts` kiểm: khởi động **khi broker chưa chạy** rồi tự kết nối và bắt đầu consume khi broker xuất hiện; tắt sạch khi đang nhàn rỗi.

**Tạo file** `search-service/test/harness.ts`:

```typescript file=search-service/test/harness.ts
import * as amqp from 'amqplib';
import { randomUUID } from 'crypto';
import { Client } from '@elastic/elasticsearch';
import { INestApplication } from '@nestjs/common';
import { Test, TestingModule } from '@nestjs/testing';
import { AppModule } from '../src/app.module';
import { CONFIG, loadConfig, SearchConfig } from '../src/config';
import { BrokerService } from '../src/broker/broker.service';
import { MessageIndex } from '../src/search/message-index';
import { esClient, refresh, resetIndex } from './es';
import { resetBroker, withChannel } from './broker';

export const T0 = Date.parse('2026-12-01T10:00:00.000Z');
export const at = (offsetMs: number) => new Date(T0 + offsetMs).toISOString();

export function createdEvent(
  o: {
    messageId?: string;
    roomId?: string;
    senderId?: string;
    content?: string;
    recipientIds?: string[];
    offsetMs?: number;
    eventId?: string;
  } = {},
) {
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
      preview: 'preview',
      recipientIds: o.recipientIds ?? ['member-1'],
      createdAt: at(o.offsetMs ?? 0),
      content: o.content ?? 'hello world',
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
  config: SearchConfig;
  moduleRef: TestingModule;
  /** A real-ES client + index handle, independent of the app's (possibly sabotaged) one. */
  es: Client;
  index: MessageIndex;
  publish(event: { type: string }): Promise<void>;
  publishRaw(routingKey: string, content: Buffer): Promise<void>;
  counts(): Promise<Record<string, number>>;
  dlqMessages(): Promise<amqp.GetMessage[]>;
  /** Number of documents in the test index after a refresh. */
  docCount(): Promise<number>;
  /** True once the work queue has no ready messages. */
  drained(): Promise<boolean>;
  close(): Promise<void>;
}

export async function createHarness(overrides: Partial<SearchConfig> = {}): Promise<Harness> {
  const url = process.env.AMQP_URL!;
  await resetBroker(url);
  const es = esClient();
  const config: SearchConfig = {
    ...loadConfig(),
    retryTtlMs: 200,
    reconnectDelayMs: 200,
    ...overrides,
  };
  await resetIndex(es, config.esIndex);

  const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(CONFIG)
    .useValue(config)
    .compile();
  const app = moduleRef.createNestApplication();
  await app.init();
  await waitFor(() => moduleRef.get(BrokerService).isReady());

  const queueCount = (name: string) => withChannel(url, async (ch) => (await ch.checkQueue(name)).messageCount);

  return {
    app,
    config,
    moduleRef,
    es,
    index: new MessageIndex(es, config.esIndex),
    publish: (event) => harnessPublish(url, event.type, Buffer.from(JSON.stringify(event))),
    publishRaw: (key, content) => harnessPublish(url, key, content),
    counts: async () => ({
      'search.work': await queueCount('search.work'),
      'search.retry': await queueCount('search.retry'),
      'search.dlq': await queueCount('search.dlq'),
    }),
    dlqMessages: () =>
      withChannel(url, async (ch) => {
        const out: amqp.GetMessage[] = [];
        for (;;) {
          const m = await ch.get('search.dlq', { noAck: true });
          if (!m) break;
          out.push(m);
        }
        return out;
      }),
    docCount: async () => {
      if (!(await es.indices.exists({ index: config.esIndex }))) return 0;
      await refresh(es, config.esIndex);
      return (await es.count({ index: config.esIndex })).count;
    },
    drained: async () => (await queueCount('search.work')) === 0,
    close: async () => {
      await app.close();
      await resetBroker(url);
      await es.close();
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
**Tạo file** `search-service/src/consumer/search.consumer.spec.ts`:

```typescript file=search-service/src/consumer/search.consumer.spec.ts
import { MessageIndex } from '../search/message-index';
import { createdEvent, createHarness, Harness, waitFor } from '../../test/harness';
import { refresh } from '../../test/es';

describe('SearchConsumer (real RabbitMQ + Elasticsearch)', () => {
  let h: Harness;

  afterEach(async () => {
    jest.restoreAllMocks();
    await h?.close();
  });

  const search = async (q: string, roomId = 'room-1') => {
    await refresh(h.es, h.config.esIndex);
    return (await h.index.search({ roomId, q, limit: 10 })).items;
  };

  it('makes a published message.created searchable', async () => {
    h = await createHarness();
    await h.publish(createdEvent({ messageId: 'm1', content: 'quarterly budget review' }));

    await waitFor(async () => (await search('budget')).length === 1);
    expect((await search('budget'))[0]).toMatchObject({ messageId: 'm1', roomId: 'room-1', senderId: 'sender-1' });
  });

  it('indexes a message in a room with no recipients', async () => {
    h = await createHarness();
    await h.publish(createdEvent({ messageId: 'solo', content: 'note to self', recipientIds: [] }));

    await waitFor(async () => (await search('note')).length === 1);
  });

  it('leaves one document when the same event is delivered twice', async () => {
    h = await createHarness();
    // Pass-through spy: counts indexing calls that have completed (the deterministic "processed" signal).
    const messageIndex = h.moduleRef.get(MessageIndex);
    const real = messageIndex.indexMessage.bind(messageIndex);
    let completed = 0;
    jest.spyOn(messageIndex, 'indexMessage').mockImplementation(async (m) => {
      await real(m);
      completed++;
    });
    const event = createdEvent({ messageId: 'dup', content: 'duplicate delivery' });
    await h.publish(event);
    await h.publish(event);
    // Messages are consumed concurrently, so the sentinel being searchable does not by itself
    // prove the duplicates were processed: wait until all three indexing calls completed.
    await h.publish(createdEvent({ messageId: 'sentinel', content: 'sentinel marker' }));

    await waitFor(async () => (await search('sentinel')).length === 1);
    await waitFor(() => completed === 3);
    expect(await h.docCount()).toBe(2);
    expect((await search('duplicate')).map((i) => i.messageId)).toEqual(['dup']);
  });

  it('parks an event that fails the schema in the DLQ without retrying', async () => {
    h = await createHarness();
    await h.publishRaw('message.created', Buffer.from('not json'));
    await h.publishRaw('message.created', Buffer.from('{"type":"message.created","version":1}'));

    await waitFor(async () => (await h.counts())['search.dlq'] === 2);
    const reasons = (await h.dlqMessages()).map((m) => m.properties.headers?.['x-reason']).sort();
    expect(reasons).toEqual(['invalid-json', 'invalid-schema']);
    expect((await h.counts())['search.retry']).toBe(0);
  });

  it('parks an event Elasticsearch rejects with a 4xx in the DLQ at once', async () => {
    h = await createHarness({ maxAttempts: 3 });
    // A write block on the index makes ES answer 403 (a non-429 4xx).
    await h.index.ensureIndex();
    await h.es.indices.putSettings({ index: h.config.esIndex, settings: { 'index.blocks.write': true } });

    await h.publish(createdEvent({ messageId: 'blocked' }));

    await waitFor(async () => (await h.counts())['search.dlq'] === 1);
    const [dead] = await h.dlqMessages();
    expect(dead.properties.headers?.['x-reason']).toBe('poison');
    expect(dead.properties.headers?.['x-attempt']).toBeUndefined();
    expect((await h.counts())['search.retry']).toBe(0);
  });

  it('retries when Elasticsearch is unreachable and parks the event after maxAttempts', async () => {
    h = await createHarness({ esUrl: 'http://127.0.0.1:5998', maxAttempts: 2, retryTtlMs: 150 });

    await h.publish(createdEvent({ messageId: 'lost' }));

    await waitFor(async () => (await h.counts())['search.dlq'] === 1, 15000);
    const [dead] = await h.dlqMessages();
    expect(dead.properties.headers?.['x-reason']).toBe('retries-exhausted');
    expect(dead.properties.headers?.['x-attempt']).toBe(1);
  });

  it('creates the index with its explicit mapping before consuming', async () => {
    h = await createHarness();
    const mapping = await h.es.indices.getMapping({ index: h.config.esIndex });
    expect(mapping[h.config.esIndex].mappings.properties?.content).toMatchObject({ type: 'text' });
  });
});
```
**Tạo file** `search-service/src/consumer/search.lifecycle.spec.ts`:

```typescript file=search-service/src/consumer/search.lifecycle.spec.ts
import * as amqp from 'amqplib';
import { Test } from '@nestjs/testing';
import { AppModule } from '../app.module';
import { CONFIG, loadConfig, SearchConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { MessageIndex } from '../search/message-index';
import { resetBroker } from '../../test/broker';
import { esClient, refresh, resetIndex } from '../../test/es';
import { createdEvent, waitFor } from '../../test/harness';

describe('search-service lifecycle', () => {
  it('starts without a broker and connects, then consumes, once the broker is reachable', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
    const es = esClient();
    const config: SearchConfig = {
      ...loadConfig(),
      amqpUrl: 'amqp://chat:chat@127.0.0.1:5999/chat_test',
      reconnectDelayMs: 200,
      retryTtlMs: 200,
    };
    await resetIndex(es, config.esIndex);
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(CONFIG)
      .useValue(config)
      .compile();
    const app = moduleRef.createNestApplication();
    await app.init(); // must not throw or hang although the broker is unreachable
    const broker = moduleRef.get(BrokerService);

    try {
      expect(broker.isReady()).toBe(false);

      config.amqpUrl = url; // the broker "comes back"
      await waitFor(() => broker.isReady(), 8000);

      const connection = await amqp.connect(url);
      const ch = await connection.createConfirmChannel();
      const event = createdEvent({ messageId: 'late', content: 'arrived late' });
      ch.publish('chat.events', 'message.created', Buffer.from(JSON.stringify(event)), { persistent: true });
      await ch.waitForConfirms();
      await connection.close();

      const index = new MessageIndex(es, config.esIndex);
      await waitFor(async () => {
        if (!(await es.indices.exists({ index: config.esIndex }))) return false;
        await refresh(es, config.esIndex);
        return (await index.search({ roomId: 'room-1', q: 'late', limit: 5 })).items.length === 1;
      });
    } finally {
      await app.close();
      await resetBroker(url);
      await es.close();
    }
  });

  it('shuts down cleanly while idle', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(CONFIG)
      .useValue(loadConfig())
      .compile();
    const app = moduleRef.createNestApplication();
    await app.init();
    await waitFor(() => moduleRef.get(BrokerService).isReady());

    await expect(app.close()).resolves.toBeUndefined();
    await resetBroker(url);
  });
});
```

```bash run cwd=search-service expect=fail match="TS2307.*broker/broker.service|has no exported member"
npx jest src/consumer/search
```

Đỏ vì `harness.ts` và `search.lifecycle.spec.ts` import `BrokerService` từ `broker/broker.service`, file này chưa tồn tại (`TS2307: Cannot find module '../broker/broker.service'`); `AppModule` cũng chưa khai báo `SearchConsumer`, `MessageIndex`… nhưng TypeScript dừng ở import thiếu đầu tiên. Chắc chắn không file nào xanh.

### Bước 2 — Viết code (GREEN)

**`BrokerService`** — sở hữu kết nối AMQP và một **confirm channel**, tự kết nối lại. Điểm mấu chốt: mỗi lần (kết nối lại) nó *khai báo lại topology* rồi chạy lại mọi `ReadyHandler` đã đăng ký; lần kết nối **đầu tiên** được `await` nhưng lỗi chỉ lên lịch thử lại chứ không ném — vì vậy service khởi động được ngay cả khi RabbitMQ chưa chạy (lifecycle test kiểm đúng điều này). Một channel bị đóng (ví dụ `PRECONDITION_FAILED`) không cứu được nên **dựng lại cả kết nối**.

**Tạo file** `search-service/src/broker/broker.service.ts`:

```typescript file=search-service/src/broker/broker.service.ts
import { Inject, Injectable, Logger, OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { CONFIG, SearchConfig } from '../config';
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

  constructor(@Inject(CONFIG) private readonly config: SearchConfig) {}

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

**`es-client.ts`** — một provider đóng client ES khi tắt app để Jest/Node không treo vì socket còn mở:

**Tạo file** `search-service/src/search/es-client.ts`:

```typescript file=search-service/src/search/es-client.ts
import { Inject, Injectable, OnApplicationShutdown } from '@nestjs/common';
import { Client } from '@elastic/elasticsearch';

export const ES_CLIENT = Symbol('ES_CLIENT');

@Injectable()
export class EsClientCloser implements OnApplicationShutdown {
  constructor(@Inject(ES_CLIENT) private readonly client: Client) {}

  async onApplicationShutdown(): Promise<void> {
    await this.client.close().catch(() => undefined);
  }
}
```

**`SearchConsumer`** — hiện thực các bảng ở 7.1 và 7.2. Đọc kỹ hàm `handle`: chỉ gọi `channel.ack(msg)` **sau khi** đã xử lý xong *hoặc* đã chép message sang queue đích và được broker xác nhận. Mọi lỗi "không chuyển tiếp nổi" rơi vào `catch` ngoài cùng và dẫn tới `nack(requeue)` — message không bao giờ bị bỏ rơi.

**Tạo file** `search-service/src/consumer/search.consumer.ts`:

```typescript file=search-service/src/consumer/search.consumer.ts
import { BeforeApplicationShutdown, Inject, Injectable, Logger, OnModuleInit } from '@nestjs/common';
import * as amqp from 'amqplib';
import { SearchConfig, CONFIG } from '../config';
import { BrokerService } from '../broker/broker.service';
import { DLQ, RETRY_QUEUE, WORK_QUEUE } from '../broker/topology';
import { MessageCreatedEvent, parseEvent } from '../events/event.schema';
import { MessageIndex } from '../search/message-index';
import { classifyError } from './classify-error';

@Injectable()
export class SearchConsumer implements OnModuleInit, BeforeApplicationShutdown {
  private readonly logger = new Logger(SearchConsumer.name);
  private indexReady = false;
  private current?: { channel: amqp.ConfirmChannel; tag: string };
  // A Set (not one slot): handlers run concurrently (prefetch > 1) and, after a reconnect, an
  // old handler may still be running next to a new one.
  private readonly inflight = new Set<Promise<void>>();

  constructor(
    private readonly broker: BrokerService,
    private readonly index: MessageIndex,
    @Inject(CONFIG) private readonly config: SearchConfig,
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
    // Index creation must not block or fail startup: on failure it is retried by the first message.
    await this.ensureIndex().catch((err) => this.logger.warn(`index creation failed, will retry: ${err.message}`));
    // Several messages in flight on purpose: indexing by messageId is idempotent, so concurrency is safe.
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

  private async ensureIndex(): Promise<void> {
    if (this.indexReady) return;
    await this.index.ensureIndex();
    this.indexReady = true;
  }

  private async apply(event: MessageCreatedEvent): Promise<void> {
    await this.ensureIndex();
    const { messageId, roomId, senderId, content, createdAt } = event.data;
    await this.index.indexMessage({ messageId, roomId, senderId, content, createdAt });
    this.logger.log(`[${event.correlationId}] indexed ${event.type} ${event.eventId}`);
  }

  private async retryOrPark(
    channel: amqp.ConfirmChannel,
    msg: amqp.ConsumeMessage,
    event: MessageCreatedEvent,
    err: Error,
  ): Promise<void> {
    if (classifyError(err) === 'poison') {
      this.logger.error(`[${event.correlationId}] parking ${event.eventId} in the DLQ: ${err.message}`);
      await this.publishConfirmed(channel, DLQ, msg, { 'x-reason': 'poison' });
      return;
    }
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

**`AppModule`** ghép tất cả. Client ES được tạo với `maxRetries: 0`: *không retry ở tầng client* vì chúng ta đã có một cơ chế retry duy nhất, có giới hạn và quan sát được (queue `search.retry`); client tự retry sẽ che giấu sự cố và kéo dài request.

**Sửa file** `search-service/src/app.module.ts`:

```edit file=search-service/src/app.module.ts
<<<<<<< SEARCH
import { Module } from '@nestjs/common';
import { ConfigModule } from './config.module';

@Module({ imports: [ConfigModule] })
export class AppModule {}
=======
import { Module } from '@nestjs/common';
import { Client } from '@elastic/elasticsearch';
import { ConfigModule } from './config.module';
import { CONFIG, SearchConfig } from './config';
import { BrokerService } from './broker/broker.service';
import { SearchConsumer } from './consumer/search.consumer';
import { ES_CLIENT, EsClientCloser } from './search/es-client';
import { MessageIndex } from './search/message-index';

@Module({
  imports: [ConfigModule],
  providers: [
    {
      provide: ES_CLIENT,
      inject: [CONFIG],
      // No client-side retries: the retry queue is the single, bounded retry mechanism.
      useFactory: (c: SearchConfig) => new Client({ node: c.esUrl, maxRetries: 0 }),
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
})
export class AppModule {}
>>>>>>> REPLACE
```

```bash run cwd=search-service timeout=300 match="Tests:\s+\d+ passed"
npx jest src && npx tsc --noEmit && npm run build
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(search-service): consume message.created and index it with retry/DLQ"
```

### ⚠ Lỗi hay gặp: test "giao trùng chỉ còn một tài liệu" xanh giả (phụ thuộc thời gian)

- **Triệu chứng.** Test `leaves one document when the same event is delivered twice` có lúc xanh, có lúc đỏ, và — nguy hiểm hơn — **xanh cả khi mã đã hỏng** (ví dụ khi quên `id: messageId`, hai tài liệu thay vì một).
- **Nguyên nhân gốc.** Bản nháp đầu chờ bằng `waitFor(docCount >= 1)`, rồi `waitFor(queue search.work rỗng)`, rồi khẳng định `docCount === 1`. Vì `prefetch = 10`, hai bản trùng được xử lý **đồng thời**; "queue không còn message *sẵn sàng*" đúng ngay khi chúng vừa được giao đi (đang xử lý, chưa `ack`), và `docCount >= 1` đúng ngay khi bản **thứ nhất** ghi xong. Khẳng định cuối có thể chạy **trước khi bản thứ hai được xử lý**, khi đó "còn một tài liệu" đúng vì *chưa kịp ghi bản hai*, không phải vì idempotent. (Suy luận từ diff của commit `4e6cfc6` và từ cấu hình `prefetch`.)
- **Các phương án.**
  - **A. Thêm `sleep` cố định** sau khi publish. Đơn giản. Nhược: chậm, vẫn phụ thuộc máy, và vẫn có thể xanh giả trên máy chậm.
  - **B. Đếm số lần `indexMessage` đã hoàn tất** bằng một *spy chuyển tiếp* (gọi hàm thật, rồi tăng bộ đếm), publish thêm một event "chốt" (`sentinel`), chờ `completed === 3` rồi mới khẳng định. Tất định: chỉ khẳng định khi **biết chắc** cả ba lần ghi đã xong.
  - **C. Đọc số message *unacked* từ management API của RabbitMQ.** Cũng tất định nhưng thêm phụ thuộc vào plugin quản trị.
- **Chọn gì & vì sao.** **B**: không cần sleep, không cần plugin, và bộ đếm là tín hiệu "đã xử lý xong" đúng nghĩa. Test này là *fault injection tối thiểu* (spy chuyển tiếp, không thay thế hành vi) nên vẫn đúng nguyên tắc "không mock I/O". Một test không ổn định tệ hơn không có test, vì nó dạy người ta lờ đi màu đỏ.
- **Cách sửa.** Test trong `search.consumer.spec.ts` ở trên đã là bản đúng (spy `indexMessage`, `completed === 3`, `docCount() === 2`, và tìm `duplicate` chỉ ra đúng `['dup']`).
- **Cách kiểm chứng.** Chạy `npx jest src/consumer/search.consumer` nhiều lần liên tiếp đều xanh; về mặt logic, nếu bỏ `id: m.messageId` trong `indexMessage` thì ba lần ghi tạo ba tài liệu và `docCount() === 2` đỏ.

---

## Task 8: Củng cố consumer — theo dõi các lần `start` để tắt app không rò

**Mục tiêu.** `SearchConsumer` biết *mình đang bắt đầu consume hay chưa*: `isConsuming()` chỉ `true` sau khi `channel.consume` đã trả về, và `beforeApplicationShutdown` **chờ các lần `start` đang dở** trước khi huỷ consumer. **Vì sao ở lúc này:** consumer đã chạy (Task 7); review phát hiện hai lỗi vòng đời mà test "tắt khi nhàn rỗi" không bắt được — chỉ lộ khi tắt app **ngay sau khi khởi động**.

**File:** Sửa `search-service/src/consumer/search.consumer.ts`, `search-service/src/consumer/search.lifecycle.spec.ts`, `search-service/test/harness.ts`.

**Hợp đồng:** `SearchConsumer.isConsuming(): boolean`; sau `app.close()` không còn consumer hay message dang dở; harness chờ `isConsuming()` thay vì `isReady()`.

### Bước 1 — Test trước (RED)

Hai thay đổi test:

1. Lifecycle spec và harness chờ **`SearchConsumer.isConsuming()`** (đã thực sự consume) thay vì `BrokerService.isReady()` (kết nối + channel đã có nhưng consumer có thể chưa đăng ký).
2. Test mới: *"shuts down cleanly when closed right after init, while the consumer may still be starting"* — `app.init()` rồi `app.close()` ngay, và khẳng định **không có `Logger.error` hay `Logger.warn` nào**.

Harness cũng bỏ hàm `drained()` (dùng bởi test idempotency bản nháp — không còn ai gọi).

**Sửa file** `search-service/src/consumer/search.lifecycle.spec.ts`:

```edit file=search-service/src/consumer/search.lifecycle.spec.ts
<<<<<<< SEARCH
import * as amqp from 'amqplib';
import { Test } from '@nestjs/testing';
import { AppModule } from '../app.module';
import { CONFIG, loadConfig, SearchConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { MessageIndex } from '../search/message-index';
import { resetBroker } from '../../test/broker';
import { esClient, refresh, resetIndex } from '../../test/es';
=======
import * as amqp from 'amqplib';
import { Logger } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { AppModule } from '../app.module';
import { CONFIG, loadConfig, SearchConfig } from '../config';
import { BrokerService } from '../broker/broker.service';
import { SearchConsumer } from './search.consumer';
import { MessageIndex } from '../search/message-index';
import { resetBroker } from '../../test/broker';
import { esClient, refresh, resetIndex } from '../../test/es';
>>>>>>> REPLACE
<<<<<<< SEARCH
      .compile();
    const app = moduleRef.createNestApplication();
    await app.init();
    await waitFor(() => moduleRef.get(BrokerService).isReady());

    await expect(app.close()).resolves.toBeUndefined();
    await resetBroker(url);
  });
});
=======
      .compile();
    const app = moduleRef.createNestApplication();
    await app.init();
    await waitFor(() => moduleRef.get(SearchConsumer).isConsuming());

    await expect(app.close()).resolves.toBeUndefined();
    await resetBroker(url);
  });

  it('shuts down cleanly when closed right after init, while the consumer may still be starting', async () => {
    const url = process.env.AMQP_URL!;
    await resetBroker(url);
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(CONFIG)
      .useValue(loadConfig())
      .compile();
    const app = moduleRef.createNestApplication();
    const errors = jest.spyOn(Logger.prototype, 'error');
    const warns = jest.spyOn(Logger.prototype, 'warn');
    try {
      await app.init();
      await expect(app.close()).resolves.toBeUndefined();
      expect(errors).not.toHaveBeenCalled();
      expect(warns).not.toHaveBeenCalled();
    } finally {
      jest.restoreAllMocks();
      await resetBroker(url);
    }
  });
});
>>>>>>> REPLACE
```
**Sửa file** `search-service/test/harness.ts`:

```edit file=search-service/test/harness.ts
<<<<<<< SEARCH
import { Test, TestingModule } from '@nestjs/testing';
import { AppModule } from '../src/app.module';
import { CONFIG, loadConfig, SearchConfig } from '../src/config';
import { BrokerService } from '../src/broker/broker.service';
import { MessageIndex } from '../src/search/message-index';
import { esClient, refresh, resetIndex } from './es';
import { resetBroker, withChannel } from './broker';
=======
import { Test, TestingModule } from '@nestjs/testing';
import { AppModule } from '../src/app.module';
import { CONFIG, loadConfig, SearchConfig } from '../src/config';
import { SearchConsumer } from '../src/consumer/search.consumer';
import { MessageIndex } from '../src/search/message-index';
import { esClient, refresh, resetIndex } from './es';
import { resetBroker, withChannel } from './broker';
>>>>>>> REPLACE
<<<<<<< SEARCH
  dlqMessages(): Promise<amqp.GetMessage[]>;
  /** Number of documents in the test index after a refresh. */
  docCount(): Promise<number>;
  /** True once the work queue has no ready messages. */
  drained(): Promise<boolean>;
  close(): Promise<void>;
}

=======
  dlqMessages(): Promise<amqp.GetMessage[]>;
  /** Number of documents in the test index after a refresh. */
  docCount(): Promise<number>;
  close(): Promise<void>;
}

>>>>>>> REPLACE
<<<<<<< SEARCH
    .compile();
  const app = moduleRef.createNestApplication();
  await app.init();
  await waitFor(() => moduleRef.get(BrokerService).isReady());

  const queueCount = (name: string) => withChannel(url, async (ch) => (await ch.checkQueue(name)).messageCount);

=======
    .compile();
  const app = moduleRef.createNestApplication();
  await app.init();
  await waitFor(() => moduleRef.get(SearchConsumer).isConsuming());

  const queueCount = (name: string) => withChannel(url, async (ch) => (await ch.checkQueue(name)).messageCount);

>>>>>>> REPLACE
<<<<<<< SEARCH
      await refresh(es, config.esIndex);
      return (await es.count({ index: config.esIndex })).count;
    },
    drained: async () => (await queueCount('search.work')) === 0,
    close: async () => {
      await app.close();
      await resetBroker(url);
=======
      await refresh(es, config.esIndex);
      return (await es.count({ index: config.esIndex })).count;
    },
    close: async () => {
      await app.close();
      await resetBroker(url);
>>>>>>> REPLACE
```

```bash run cwd=search-service expect=fail match="TS2339"
npx jest src/consumer/search.lifecycle
```

Đỏ: `Property 'isConsuming' does not exist on type 'SearchConsumer'`.

### Bước 2 — Sửa (GREEN)

**Sửa file** `search-service/src/consumer/search.consumer.ts`:

```edit file=search-service/src/consumer/search.consumer.ts
<<<<<<< SEARCH
export class SearchConsumer implements OnModuleInit, BeforeApplicationShutdown {
  private readonly logger = new Logger(SearchConsumer.name);
  private indexReady = false;
  private current?: { channel: amqp.ConfirmChannel; tag: string };
  // A Set (not one slot): handlers run concurrently (prefetch > 1) and, after a reconnect, an
  // old handler may still be running next to a new one.
=======
export class SearchConsumer implements OnModuleInit, BeforeApplicationShutdown {
  private readonly logger = new Logger(SearchConsumer.name);
  private indexReady = false;
  private closing = false;
  // Every start() since boot (one per (re)connect), so shutdown can wait for a start in progress.
  private readonly starting = new Set<Promise<void>>();
  private current?: { channel: amqp.ConfirmChannel; tag: string };
  // A Set (not one slot): handlers run concurrently (prefetch > 1) and, after a reconnect, an
  // old handler may still be running next to a new one.
>>>>>>> REPLACE
<<<<<<< SEARCH
  ) {}

  onModuleInit(): void {
    this.broker.onReady((channel) => this.start(channel));
  }

  async beforeApplicationShutdown(): Promise<void> {
    if (this.current) {
      await this.current.channel.cancel(this.current.tag).catch(() => undefined);
      this.current = undefined;
=======
  ) {}

  onModuleInit(): void {
    this.broker.onReady((channel) => {
      const start = this.start(channel).finally(() => this.starting.delete(start));
      this.starting.add(start);
      return start;
    });
  }

  /** True once channel.consume has returned, i.e. messages are actually being delivered. */
  isConsuming(): boolean {
    return this.current !== undefined;
  }

  async beforeApplicationShutdown(): Promise<void> {
    this.closing = true;
    await Promise.allSettled([...this.starting]);
    if (this.current) {
      await this.current.channel.cancel(this.current.tag).catch(() => undefined);
      this.current = undefined;
>>>>>>> REPLACE
<<<<<<< SEARCH
    // Index creation must not block or fail startup: on failure it is retried by the first message.
    await this.ensureIndex().catch((err) => this.logger.warn(`index creation failed, will retry: ${err.message}`));
    // Several messages in flight on purpose: indexing by messageId is idempotent, so concurrency is safe.
    await channel.prefetch(this.config.prefetch);
    const { consumerTag } = await channel.consume(WORK_QUEUE, (msg) => {
      if (!msg) {
=======
    // Index creation must not block or fail startup: on failure it is retried by the first message.
    await this.ensureIndex().catch((err) => this.logger.warn(`index creation failed, will retry: ${err.message}`));
    // Several messages in flight on purpose: indexing by messageId is idempotent, so concurrency is safe.
    if (this.closing) return;
    await channel.prefetch(this.config.prefetch);
    const { consumerTag } = await channel.consume(WORK_QUEUE, (msg) => {
      if (!msg) {
>>>>>>> REPLACE
```

```bash run cwd=search-service timeout=300 match="Tests:\s+\d+ passed"
npx jest src && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix(search-service): deterministic idempotency test and consumer start tracking on shutdown"
```

### ⚠ Lỗi hay gặp: tắt app lúc consumer đang `start` làm rò consumer hoặc ném lỗi

- **Triệu chứng.** Khi `app.close()` được gọi ngay sau `app.init()` (hoặc SIGTERM đến lúc service vừa khởi động), log có `Cannot read properties of undefined` / `Channel closed` ở `start`, hoặc consumer được đăng ký **sau** khi `beforeApplicationShutdown` đã chạy xong → còn một consumer mồ côi trên broker và Jest không thoát (`open handle`).
- **Nguyên nhân gốc.** `start()` là hàm bất đồng bộ nhiều bước (`ensureIndex` → `prefetch` → `consume` → gán `this.current`). Hook tắt cũ chỉ huỷ `this.current` — thứ **chưa được gán** nếu `start` còn dở. Hai bên đua nhau: shutdown xong trước, rồi `start` vẫn đi tiếp và đăng ký consumer trên một channel sắp/đã đóng.
- **Các phương án.**
  - **A. Cờ `closing` đơn thuần:** `start` kiểm cờ và thoát. Nhược: nếu `start` đã qua điểm kiểm tra thì vẫn đăng ký; và shutdown không biết phải chờ ai.
  - **B. Theo dõi tập các lần `start` (`starting: Set<Promise>`)** + cờ `closing`: shutdown đặt `closing = true`, **chờ mọi `start` đang dở** (`Promise.allSettled`), rồi mới huỷ consumer và chờ handler đang chạy. `start` kiểm `closing` ngay trước `prefetch/consume`. Đủ để không còn khe hở. Nhược: thêm một chút trạng thái.
  - **C. Khoá (mutex) giữa `start` và shutdown.** Đúng nhưng nặng tay hơn cần thiết cho một service chỉ có một consumer.
- **Chọn gì & vì sao.** **B**: đơn giản nhất mà vẫn đóng được cả hai khe hở (`start` đang dở; `start` bắt đầu sau khi đã tắt). `isConsuming()` gắn với `this.current !== undefined` — tức chỉ `true` khi `channel.consume` đã trả về — nên test và smoke có thể chờ đúng "đã sẵn sàng nhận message" thay vì "đã có kết nối". Bản đầu của hàm kiểm "sẵn sàng" báo quá sớm gây đúng cuộc đua này trong test.
- **Cách sửa.** Khối `edit` của `search.consumer.ts` ở Bước 2: thêm `closing`, `starting`, `isConsuming()`, bọc `broker.onReady(...)` để đăng ký/gỡ promise trong `starting`, chờ chúng trong `beforeApplicationShutdown`, và `if (this.closing) return;` trước `prefetch`.
- **Cách kiểm chứng.** Test `shuts down cleanly when closed right after init…` (đỏ trước vì chưa có `isConsuming`, và về nguyên tắc sẽ không còn `warn/error`/rò sau khi sửa); các test còn lại dùng `isConsuming()` để chờ nên không còn "sẵn sàng giả".

---

## Task 9: `InternalChatClient` — hỏi chat-service "người này có trong phòng không?"

**Mục tiêu.** Một client HTTP nhỏ, **phòng thủ**, trả `true`/`false` cho câu hỏi "user U có là thành viên phòng R không?" bằng cách gọi endpoint nội bộ có sẵn của chat-service, và **ném `ChatUnavailableError`** trong mọi trường hợp không chắc chắn. **Vì sao ở lúc này:** API tìm kiếm (Task 10) sẽ đứng trên client này; test nó riêng trước, với một server HTTP giả có thể "hỏng" theo ý ta, thì Task 10 chỉ còn phải lo phần ghép guard.

**File:** Tạo `search-service/test/chat-stub.ts`, `search-service/src/chat/internal-chat.client.spec.ts`, `search-service/src/chat/internal-chat.client.ts`.

**Hợp đồng tạo ra:**
- `new InternalChatClient(baseUrl, secret, timeoutMs = 5000)`; `checkMembership(roomId, userId): Promise<boolean>`.
- `ChatUnavailableError` (message `chat-service unavailable: <lý do>`).
- Helper test `startChatStub()` → `{ url, setMember, setDown(mode), lastPath(), lastUserId(), lastSecret(), hits(), close() }`.

**Endpoint được gọi đã tồn tại** từ các phase trước: `GET /internal/rooms/:roomId/members/:userId` của chat-service, bảo vệ bằng header `x-internal-secret`, trả `200 { "isMember": boolean }` cho cả thành viên lẫn người ngoài (người ngoài **không** nhận 403 ở đây — việc từ chối là của guard bên search-service). Không có gì phải viết thêm ở chat-service cho việc này.

### 9.1 Vì sao phải có một "server giả" ở đây (ngoại lệ của quy tắc "không mock")

Quy ước của plan là I/O thật. Nhưng ở test này ta cần chat-service *hỏng đúng kiểu ta chọn*: trả 500, treo không trả lời, trả 302 chuyển hướng, trả một body kỳ quặc. Chat-service thật không thể bị ép làm những việc đó theo yêu cầu. Vì vậy `chat-stub.ts` là một **server HTTP thật** (module `http` của Node, lắng nghe một cổng ngẫu nhiên): client của ta vẫn mở socket thật và gửi request HTTP thật, chỉ có *phía bên kia* là hàng giả. Đây là loại "server giả ở tầng mạng" mà README cho phép, vì chat-service là phụ thuộc **bên ngoài** search-service.

### Bước 1 — Viết test trước (RED)

Các case và lý do:

| Case | Kiểm gì |
|---|---|
| member / non-member | hai nhánh `true` / `false` |
| header `x-internal-secret` | chat-service sẽ từ chối nếu thiếu |
| `a/b`, `x?y=1`, `../../admin`, `%2e%2e` | id độc hại luôn là **một** đoạn đường dẫn (đã percent-encode), không lệch sang đường dẫn khác |
| `.` và `..` | coi là *không phải thành viên* **mà không gọi mạng** (xem hộp lỗi cuối task) |
| 500 / treo / 302 / cổng đóng | mọi cách "không chắc" đều thành `ChatUnavailableError` (không bao giờ thành `false`) |

Server giả trước (nó là hạ tầng test, chưa có logic sản phẩm nào):

**Tạo file** `search-service/test/chat-stub.ts`:

```typescript file=search-service/test/chat-stub.ts
import { createServer, IncomingMessage, ServerResponse } from 'http';
import { AddressInfo } from 'net';

export type ChatStubMode = 'ok' | 'error500' | 'redirect' | 'hang';

export interface ChatStub {
  url: string;
  /** Configures the response for GET /internal/rooms/:roomId/members/:userId. */
  setMember(roomId: string, userId: string, isMember: boolean): void;
  /** ok: normal answers; error500: 500; redirect: 302; hang: never answers. */
  setDown(mode: ChatStubMode): void;
  /** Raw request path (still percent-encoded) of the most recent request. */
  lastPath(): string | undefined;
  /** Decoded `userId` path segment of the most recent members request. */
  lastUserId(): string | undefined;
  lastSecret(): string | undefined;
  /** Total requests received. */
  hits(): number;
  close(): Promise<void>;
}

export async function startChatStub(): Promise<ChatStub> {
  const members = new Map<string, boolean>(); // `${roomId}:${userId}` -> isMember
  let mode: ChatStubMode = 'ok';
  let lastPath: string | undefined;
  let lastUserId: string | undefined;
  let lastSecret: string | undefined;
  let hits = 0;

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    hits++;
    lastPath = req.url;
    lastSecret = req.headers['x-internal-secret'] as string | undefined;

    if (mode === 'hang') return;
    if (mode === 'error500') {
      res.statusCode = 500;
      res.end();
      return;
    }
    if (mode === 'redirect') {
      res.statusCode = 302;
      res.setHeader('Location', '/elsewhere');
      res.end();
      return;
    }

    const url = new URL(req.url ?? '/', 'http://stub');
    const m = url.pathname.match(/^\/internal\/rooms\/([^/]+)\/members\/([^/]+)$/);
    if (m) {
      const roomId = decodeURIComponent(m[1]);
      const userId = decodeURIComponent(m[2]);
      lastUserId = userId;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ isMember: members.get(`${roomId}:${userId}`) ?? false }));
      return;
    }
    res.statusCode = 404;
    res.end();
  });

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;

  return {
    url: `http://127.0.0.1:${port}`,
    setMember: (roomId, userId, isMember) => members.set(`${roomId}:${userId}`, isMember),
    setDown: (next) => {
      mode = next;
    },
    lastPath: () => lastPath,
    lastUserId: () => lastUserId,
    lastSecret: () => lastSecret,
    hits: () => hits,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}
```

Rồi spec:

**Tạo file** `search-service/src/chat/internal-chat.client.spec.ts`:

```typescript file=search-service/src/chat/internal-chat.client.spec.ts
import { ChatStub, startChatStub } from '../../test/chat-stub';
import { ChatUnavailableError, InternalChatClient } from './internal-chat.client';

describe('InternalChatClient (real HTTP stub)', () => {
  let stub: ChatStub;
  let client: InternalChatClient;

  beforeAll(async () => {
    stub = await startChatStub();
  });
  afterAll(async () => {
    await stub.close();
  });
  beforeEach(() => {
    stub.setDown('ok');
    client = new InternalChatClient(stub.url, 'sekret', 200);
  });

  it('returns true for a member and false for a non-member', async () => {
    stub.setMember('r1', 'u1', true);
    await expect(client.checkMembership('r1', 'u1')).resolves.toBe(true);
    await expect(client.checkMembership('r1', 'u2')).resolves.toBe(false);
  });

  it('sends the x-internal-secret header', async () => {
    await client.checkMembership('r1', 'u1');
    expect(stub.lastSecret()).toBe('sekret');
  });

  it.each(['a/b', 'x?y=1', '../../admin', '%2e%2e'])('percent-encodes %p as a single path segment', async (evil) => {
    stub.setMember(evil, evil, true);
    await expect(client.checkMembership(evil, evil)).resolves.toBe(true);
    expect(stub.lastPath()).toBe(
      `/internal/rooms/${encodeURIComponent(evil)}/members/${encodeURIComponent(evil)}`,
    );
  });

  it.each(['.', '..'])('treats the dot segment %p as a non-member without calling chat-service', async (seg) => {
    const before = stub.hits();
    await expect(client.checkMembership(seg, 'u1')).resolves.toBe(false);
    await expect(client.checkMembership('r1', seg)).resolves.toBe(false);
    expect(stub.hits()).toBe(before);
  });

  it('maps a 500 to ChatUnavailableError', async () => {
    stub.setDown('error500');
    await expect(client.checkMembership('r1', 'u1')).rejects.toBeInstanceOf(ChatUnavailableError);
  });

  it('maps a timeout to ChatUnavailableError', async () => {
    stub.setDown('hang');
    await expect(client.checkMembership('r1', 'u1')).rejects.toBeInstanceOf(ChatUnavailableError);
  });

  it('does not follow redirects: a 302 is ChatUnavailableError', async () => {
    stub.setDown('redirect');
    const before = stub.hits();
    await expect(client.checkMembership('r1', 'u1')).rejects.toBeInstanceOf(ChatUnavailableError);
    expect(stub.hits()).toBe(before + 1);
  });

  it('maps a network error (closed port) to ChatUnavailableError', async () => {
    const dead = new InternalChatClient('http://127.0.0.1:1', 'sekret', 200);
    await expect(dead.checkMembership('r1', 'u1')).rejects.toBeInstanceOf(ChatUnavailableError);
  });
});
```

```bash run cwd=search-service expect=fail match="Cannot find module './internal-chat.client'"
npx jest src/chat/internal-chat.client
```

Đỏ vì `internal-chat.client.ts` chưa tồn tại.

### Bước 2 — Viết code (GREEN)

**Tạo file** `search-service/src/chat/internal-chat.client.ts`:

```typescript file=search-service/src/chat/internal-chat.client.ts
export class ChatUnavailableError extends Error {
  constructor(reason: string) {
    super(`chat-service unavailable: ${reason}`);
    this.name = 'ChatUnavailableError';
  }
}

const isDotSegment = (s: string) => s === '.' || s === '..';

export const DEFAULT_CHAT_TIMEOUT_MS = 5000;

export class InternalChatClient {
  constructor(
    private readonly baseUrl: string,
    private readonly secret: string,
    private readonly timeoutMs: number = DEFAULT_CHAT_TIMEOUT_MS,
  ) {}

  /** Throws ChatUnavailableError on timeout, network error, non-2xx (3xx included) or malformed body. */
  async checkMembership(roomId: string, userId: string): Promise<boolean> {
    // encodeURIComponent leaves '.' alone and fetch normalizes dot segments, so '..' would
    // escape the intended path. No real id looks like this: it is simply not a member.
    if (isDotSegment(roomId) || isDotSegment(userId)) return false;
    let res: Response;
    try {
      res = await fetch(
        `${this.baseUrl}/internal/rooms/${encodeURIComponent(roomId)}/members/${encodeURIComponent(userId)}`,
        {
          headers: { 'x-internal-secret': this.secret },
          signal: AbortSignal.timeout(this.timeoutMs),
          redirect: 'manual',
        },
      );
    } catch (err) {
      throw new ChatUnavailableError(err instanceof Error ? err.message : String(err));
    }
    if (!res.ok) {
      throw new ChatUnavailableError(`responded ${res.status}`);
    }
    try {
      const body = (await res.json()) as { isMember?: unknown };
      if (typeof body.isMember !== 'boolean') throw new Error('isMember is not a boolean');
      return body.isMember;
    } catch (err) {
      throw new ChatUnavailableError(`malformed body: ${err instanceof Error ? err.message : String(err)}`);
    }
  }
}
```

Bốn câu hỏi cho các quyết định chính của đoạn mã này:

1. **`redirect: 'manual'` + mọi `!res.ok` là lỗi.** *Nghĩa là gì:* nếu chat-service trả 302, client **không** đi theo, và 3xx không thuộc dải 2xx nên thành `ChatUnavailableError`. *Vì sao cần:* request mang header bí mật `x-internal-secret`; theo redirect nghĩa là có thể gửi bí mật đó tới một địa chỉ khác. *Vì sao chọn vậy:* "không chắc thì từ chối" (fail closed) nhất quán với 500/timeout. *Hoạt động:* test `does not follow redirects` kiểm cả `hits() === before + 1` — đúng một request, không có request thứ hai.
2. **`AbortSignal.timeout(timeoutMs)`.** *Nghĩa là gì:* huỷ request sau 5 giây (mặc định). *Vì sao cần:* nếu chat-service treo, request tìm kiếm của người dùng không được treo theo. *Vì sao chọn:* có sẵn trong Node ≥ 18, không cần thư viện. *Hoạt động:* hết hạn thì `fetch` ném lỗi → bắt và đổi thành `ChatUnavailableError`. Test dùng timeout 200 ms (tham số thứ ba) để không phải chờ 5 giây.
3. **Kiểm `typeof body.isMember !== 'boolean'`.** *Nghĩa là gì:* chỉ chấp nhận đúng `true`/`false`. *Vì sao cần:* nếu viết `if (body.isMember)` thì chuỗi `"false"` (không rỗng) là *truthy* và **cho người lạ vào phòng**. *Vì sao chọn:* kiểm kiểu nghiêm ngặt, mọi thứ khác là "không chắc" → ném lỗi. *Hoạt động:* xem Task 11 — test các body lạ được thêm ở đó.
4. **`encodeURIComponent` + chặn `.`/`..`.** Xem hộp lỗi ngay dưới.

### Bước 3 — Chạy cho xanh và commit

```bash run cwd=search-service timeout=300 match="Tests:\s+\d+ passed"
npx jest src/chat/internal-chat.client && npx tsc --noEmit
```

```bash run
git add -A && git commit -qm "feat(search-service): InternalChatClient with defensive membership lookup"
```

### ⚠ Lỗi hay gặp: `roomId` là `..` làm request thoát khỏi đường dẫn dự định

- **Triệu chứng.** Một người dùng gọi `GET /rooms/../search?q=x` (hoặc id người dùng là `..`) và client của ta hỏi chat-service một **URL khác** với URL ta định hỏi. Ví dụ `roomId = '..'` biến `/internal/rooms/../members/u1` thành `/internal/members/u1`. Không có thông báo lỗi nào — chỉ là câu hỏi sai, và câu trả lời của một endpoint khác bị đọc như thể là "thành viên".
- **Nguyên nhân gốc.** `encodeURIComponent` **không** biến đổi dấu chấm, nên `'..'` đi qua nguyên vẹn; và `fetch` (chuẩn WHATWG URL) **chuẩn hoá dot-segment** trong đường dẫn. Đã kiểm trực tiếp: `new URL('http://x/internal/rooms/' + encodeURIComponent('..') + '/members/u').pathname` cho `/internal/members/u`; còn `encodeURIComponent('%2e%2e')` là `%252e%252e` nên **không** bị chuẩn hoá (đó là lý do `%2e%2e` đã an toàn). (Đây là bài học đã gặp ở Phase 5 với gateway; ở search-service nó được viết ngay từ đầu thay vì sửa sau — nên không có commit sửa riêng, hộp này suy luận từ mã và test.)
- **Các phương án.**
  - **A. Chỉ `encodeURIComponent`.** Ngắn gọn, nhưng **không** chặn được `.` và `..`. Loại.
  - **B. Mã hoá thêm dấu chấm** (thay `.` bằng `%2e`). Trình duyệt/`fetch` vẫn coi `%2e%2e` là dot-segment theo chuẩn URL, và server đầu kia có thể giải mã lại → không đáng tin. Loại.
  - **C. Từ chối sớm:** nếu `roomId` hoặc `userId` đúng bằng `.` hoặc `..` thì trả `false` ngay, **không gọi mạng**. Id thật (UUID, cuid) không bao giờ có dạng này nên không ảnh hưởng người dùng thật.
- **Chọn gì & vì sao.** **C** kết hợp `encodeURIComponent`: rẻ, kiểm chứng được, và rơi về hướng an toàn (không phải thành viên → 403). Đánh đổi: nếu một ngày id hợp lệ có thể là `.` thì phải xem lại — hiện không thể.
- **Cách sửa.** Hàm `isDotSegment` và dòng `if (isDotSegment(roomId) || isDotSegment(userId)) return false;` trong `internal-chat.client.ts` ở Bước 2.
- **Cách kiểm chứng.** `it.each(['.', '..'])` trong spec: trả `false` cho cả hai vị trí **và** `stub.hits()` không đổi (không có request nào tới chat-service); `it.each(['a/b', 'x?y=1', '../../admin', '%2e%2e'])` kiểm đường dẫn nhận được ở server giả đúng bằng `encodeURIComponent(evil)`.

---

## Task 10: API `GET /rooms/:roomId/search` — JWT + membership + tìm kiếm

**Mục tiêu.** Endpoint công khai của search-service: xác thực JWT RS256 bằng JWKS của auth-service (`JwtAuthGuard`), kiểm membership (`MembershipGuard`, dựng trên Task 9), rồi gọi `MessageIndex.search` (Task 4). Dữ liệu đầu vào được kiểm bởi một DTO. **Vì sao ở lúc này:** đã có `MessageIndex` (Task 4) và `InternalChatClient` (Task 9); chỉ còn ráp hai thứ đó sau một cổng xác thực.

**File:** Tạo `search-service/test/jwt.ts`, `search-service/src/search/search.controller.spec.ts`, `search-service/src/search/{search.controller.ts, search.dto.ts}`, `search-service/src/auth/{jwks.service.ts, jwt.strategy.ts, jwt-auth.guard.ts, auth.module.ts}`, `search-service/src/chat/membership.guard.ts`; Sửa `search-service/src/app.module.ts`, `search-service/package.json`.

**Hợp đồng tạo ra:**
- `GET /rooms/:roomId/search?q=&limit=&cursor=` → `200 { items: SearchHit[], nextCursor: string | null }`; `401` thiếu/sai token; `403` không phải thành viên; `400` đầu vào sai hoặc cursor hỏng; `503` chat-service hoặc ES không trả lời được.
- `req.user = { id: <claim sub> }` do `JwtStrategy.validate`.

### 10.1 Thứ tự guard là một phần của an ninh

```
@UseGuards(JwtAuthGuard, MembershipGuard)    // JWT TRƯỚC, membership SAU
```

Nest chạy guard theo thứ tự khai báo. `MembershipGuard` cần `req.user.id` — nó chỉ tồn tại sau khi `JwtAuthGuard` đã verify token. Đảo thứ tự thì `req.user` là `undefined` và guard nổ. Quan trọng hơn: `userId` **chỉ** được lấy từ claim `sub` của một token đã verify bằng chữ ký; không tin bất kỳ header danh tính nào khác (gateway chỉ chuyển `Authorization` và `x-correlation-id`).

### 10.2 Xác thực JWT bằng JWKS — vì sao không dùng khoá bí mật dùng chung

auth-service ký token **RS256** (khoá riêng) và công bố khoá **công khai** ở `/.well-known/jwks.json`. Mọi service khác tự verify bằng khoá công khai đó — không cần gọi auth-service mỗi request và không giữ bí mật nào. `JwksService`:

- *Nghĩa là gì:* kho nhớ khoá công khai theo `kid`, tự tải lại từ JWKS URL.
- *Vì sao cần:* token mang `kid` (id khoá); khi auth-service xoay khoá, ta phải biết khoá mới.
- *Vì sao chọn cách này:* tải lại **tối đa mỗi 10 giây** (`minRefetchMs`) và khoá hết hạn trong 10 phút (`ttlMs`) — một kẻ gửi hàng loạt token với `kid` lạ không thể khiến ta spam auth-service; nhiều request đồng thời dùng chung một lần tải (`inflight`). Tải lỗi thì giữ khoá cũ (chỉ log).
- *Hoạt động:* `getPublicKeyPem(kid)` trả khoá trong bộ nhớ nếu còn tươi; nếu không, và đã quá `minRefetchMs`, tải lại; `kid` vẫn không có → `401 Unknown signing key`.

`JwtStrategy` đặt `algorithms: ['RS256']`, `issuer: 'auth-service'`, `audience: 'realtime-chat'` (lấy từ cấu hình) và `ignoreExpiration: false`. **Chỉ nhận RS256** nên hai kiểu tấn công kinh điển bị chặn: token `alg: none` (không chữ ký) và *algorithm confusion* (kẻ tấn công ký HS256 dùng **khoá công khai** làm "bí mật"). Cả hai có test riêng.

### 10.3 Dependency mới

`class-validator` và `class-transformer` cho DTO. Ghim chính xác (không `^`):

```bash run cwd=search-service timeout=300
npm install --save-exact class-validator@0.14.4 class-transformer@0.5.1
```

### Bước 1 — Viết test trước (RED)

`test/jwt.ts` là hạ tầng test: sinh một cặp khoá RSA, **dựng một server JWKS thật** (cổng ngẫu nhiên) phát khoá công khai, và ký token (đúng như auth-service), kèm hai hàm làm giả (`signHs256WithPublicKey`, `unsignedToken`). Server JWKS giả ở tầng mạng — phụ thuộc bên ngoài, hợp lệ như `chat-stub`.

**Tạo file** `search-service/test/jwt.ts`:

```typescript file=search-service/test/jwt.ts
import { JwtService } from '@nestjs/jwt';
import { createHash, generateKeyPairSync } from 'crypto';
import { createServer } from 'http';
import { AddressInfo } from 'net';

export interface TestKey {
  kid: string;
  privatePem: string;
  publicPem: string;
  jwk: Record<string, string>;
}

export function generateTestKey(): TestKey {
  const { privateKey, publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const { kty, n, e } = publicKey.export({ format: 'jwk' }) as {
    kty: string;
    n: string;
    e: string;
  };
  const kid = createHash('sha256').update(JSON.stringify({ e, kty, n })).digest('base64url');
  return {
    kid,
    privatePem: privateKey.export({ type: 'pkcs8', format: 'pem' }) as string,
    publicPem: publicKey.export({ type: 'spki', format: 'pem' }) as string,
    jwk: { kty, n, e, kid, use: 'sig', alg: 'RS256' },
  };
}

export const defaultKey = generateTestKey();

export interface SignTokenOptions {
  key?: TestKey;
  kid?: string;
  issuer?: string;
  audience?: string;
  expiresInSec?: number;
}

/** Signs an RS256 access token like auth-service does. */
export function signToken(userId: string, opts: SignTokenOptions = {}): string {
  const key = opts.key ?? defaultKey;
  return new JwtService().sign(
    { sub: userId },
    {
      privateKey: key.privatePem,
      algorithm: 'RS256',
      keyid: opts.kid ?? key.kid,
      issuer: opts.issuer ?? 'auth-service',
      audience: opts.audience ?? 'realtime-chat',
      expiresIn: opts.expiresInSec ?? 900,
    },
  );
}

/** Classic algorithm-confusion forgery: HS256 signed with the public key as the secret. */
export function signHs256WithPublicKey(userId: string, key: TestKey = defaultKey): string {
  return new JwtService().sign(
    { sub: userId },
    {
      secret: key.publicPem,
      algorithm: 'HS256',
      keyid: key.kid,
      issuer: 'auth-service',
      audience: 'realtime-chat',
      expiresIn: 900,
    },
  );
}

export function unsignedToken(userId: string): string {
  const enc = (o: unknown) => Buffer.from(JSON.stringify(o)).toString('base64url');
  const header = enc({ alg: 'none', typ: 'JWT', kid: defaultKey.kid });
  const payload = enc({
    sub: userId,
    iss: 'auth-service',
    aud: 'realtime-chat',
    exp: Math.floor(Date.now() / 1000) + 900,
  });
  return `${header}.${payload}.`;
}

export interface JwksServer {
  url: string;
  hits(): number;
  setKeys(keys: TestKey[]): void;
  setDown(down: boolean): void;
  close(): Promise<void>;
}

/** A real HTTP server that serves a JWKS (network-level test infrastructure). */
export async function startJwksServer(initial: TestKey[] = [defaultKey]): Promise<JwksServer> {
  let keys = initial;
  let down = false;
  let hits = 0;

  const server = createServer((req, res) => {
    if (req.url !== '/.well-known/jwks.json') {
      res.statusCode = 404;
      res.end();
      return;
    }
    hits++;
    if (down) {
      res.statusCode = 503;
      res.end();
      return;
    }
    res.setHeader('Content-Type', 'application/json');
    res.end(JSON.stringify({ keys: keys.map((k) => k.jwk) }));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as AddressInfo).port;

  return {
    url: `http://127.0.0.1:${port}/.well-known/jwks.json`,
    hits: () => hits,
    setKeys: (next) => {
      keys = next;
    },
    setDown: (next) => {
      down = next;
    },
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}

let shared: { server: JwksServer; refs: number } | undefined;

/** Shared JWKS server for app-level specs; sets AUTH_JWKS_URL for the app under test. */
export async function acquireJwksServer(): Promise<JwksServer> {
  if (!shared) {
    shared = { server: await startJwksServer(), refs: 0 };
  }
  shared.refs++;
  process.env.AUTH_JWKS_URL = shared.server.url;
  return shared.server;
}

export async function releaseJwksServer(): Promise<void> {
  if (!shared) return;
  shared.refs--;
  if (shared.refs <= 0) {
    const { server } = shared;
    shared = undefined;
    await server.close();
  }
}
```

Spec gọi **app Nest thật** nghe cổng ngẫu nhiên (`app.listen(0)`), **ES thật**, JWKS giả và chat-stub; các nhóm test: xác thực (401), membership (403/503, và `roomId` kiểu `a/b` không lọt sang đường dẫn khác), tìm kiếm (200, trim, 400 cho đầu vào sai, các `q` giống toán tử không bao giờ trả tin phòng khác, phân trang qua `nextCursor` đủ 60 tin đúng một lần, 503 khi ES hỏng):

**Tạo file** `search-service/src/search/search.controller.spec.ts`:

```typescript file=search-service/src/search/search.controller.spec.ts
import { Client } from '@elastic/elasticsearch';
import { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { AppModule } from '../app.module';
import { CONFIG, loadConfig } from '../config';
import { InternalChatClient } from '../chat/internal-chat.client';
import { acquireJwksServer, releaseJwksServer, signHs256WithPublicKey, signToken, unsignedToken } from '../../test/jwt';
import { ChatStub, startChatStub } from '../../test/chat-stub';
import { esClient, refresh, resetIndex } from '../../test/es';
import { MessageIndex } from './message-index';

const INDEX = process.env.ES_INDEX as string;

describe('GET /rooms/:roomId/search (real ES, JWKS server, chat stub)', () => {
  let app: INestApplication;
  let base: string;
  let stub: ChatStub;
  let es: Client;
  let index: MessageIndex;

  const USER = 'user-1';
  const auth = (sub = USER) => ({ authorization: `Bearer ${signToken(sub)}` });
  const get = (path: string, headers: Record<string, string> = auth()) => fetch(`${base}${path}`, { headers });
  const search = (qs: string, room = 'A') => get(`/rooms/${encodeURIComponent(room)}/search${qs}`);

  async function seed(n: number, roomId: string, content: string) {
    for (let i = 0; i < n; i++) {
      await index.indexMessage({
        messageId: `${roomId}-${content.replace(/\W/g, '')}-${String(i).padStart(3, '0')}`,
        roomId,
        senderId: 's',
        content,
        createdAt: new Date(Date.UTC(2026, 0, 1, 0, 0, i)).toISOString(),
      });
    }
  }

  beforeAll(async () => {
    await acquireJwksServer();
    stub = await startChatStub();
    es = esClient();
    await resetIndex(es, INDEX);
    const config = { ...loadConfig(), chatServiceUrl: stub.url };
    const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(CONFIG)
      .useValue(config)
      .overrideProvider(InternalChatClient)
      .useValue(new InternalChatClient(stub.url, config.internalSecret, 300))
      .compile();
    app = moduleRef.createNestApplication();
    await app.listen(0, '127.0.0.1');
    base = await app.getUrl();
    index = moduleRef.get(MessageIndex);
    await index.ensureIndex();
    await seed(3, 'A', 'hello world');
    await seed(2, 'B', 'hello foreign');
    await seed(60, 'A', 'paging target');
    await refresh(es, INDEX);
    stub.setMember('A', USER, true);
  });
  afterAll(async () => {
    await app.close();
    await es.close();
    await stub.close();
    await releaseJwksServer();
  });
  beforeEach(() => stub.setDown('ok'));
  afterEach(() => jest.restoreAllMocks());

  describe('authentication', () => {
    it('401 without a token', async () => {
      expect((await get('/rooms/A/search?q=hello', {})).status).toBe(401);
    });
    it('401 for an HS256 token signed with the public key', async () => {
      const res = await get('/rooms/A/search?q=hello', {
        authorization: `Bearer ${signHs256WithPublicKey(USER)}`,
      });
      expect(res.status).toBe(401);
    });
    it('401 for an alg:none token', async () => {
      const res = await get('/rooms/A/search?q=hello', { authorization: `Bearer ${unsignedToken(USER)}` });
      expect(res.status).toBe(401);
    });
  });

  describe('membership', () => {
    it('403 for a non-member and Elasticsearch is not queried', async () => {
      const spy = jest.spyOn(index, 'search');
      const res = await search('?q=hello', 'B');
      expect(res.status).toBe(403);
      expect(spy).not.toHaveBeenCalled();
    });

    it.each(['error500', 'hang'] as const)('503 when chat-service is down (%s)', async (mode) => {
      stub.setDown(mode);
      const spy = jest.spyOn(index, 'search');
      expect((await search('?q=hello')).status).toBe(503);
      expect(spy).not.toHaveBeenCalled();
    });

    it('does not let an encoded roomId reach another stub path', async () => {
      const res = await search('?q=hello', 'a/b');
      expect(res.status).toBe(403);
      expect(stub.lastPath()).toBe(`/internal/rooms/a%2Fb/members/${USER}`);
    });
  });

  describe('search', () => {
    it('200 with hits only from the requested room; chat-service saw the JWT sub', async () => {
      stub.setMember('A', 'someone-else', true);
      const res = await search('?q=hello', 'A');
      expect(res.status).toBe(200);
      const body = await res.json();
      expect(body.items).toHaveLength(3);
      for (const it of body.items) {
        expect(it.roomId).toBe('A');
        expect(Object.keys(it).sort()).toEqual(
          ['content', 'createdAt', 'highlight', 'messageId', 'roomId', 'senderId'],
        );
        expect(it.highlight.length).toBeGreaterThan(0);
      }
      expect(body.nextCursor).toBeNull();
      expect(stub.lastUserId()).toBe(USER);

      const other = await get('/rooms/A/search?q=hello', auth('someone-else'));
      expect(other.status).toBe(200);
      expect(stub.lastUserId()).toBe('someone-else');
    });

    it('trims q before searching', async () => {
      const spy = jest.spyOn(index, 'search');
      expect((await search('?q=%20%20hello%20%20')).status).toBe(200);
      expect(spy).toHaveBeenCalledWith(expect.objectContaining({ q: 'hello', limit: 20 }));
    });

    it.each([
      ['missing q', ''],
      ['empty q', '?q='],
      ['blank q', '?q=%20%20%20'],
      ['201-char q', `?q=${'a'.repeat(201)}`],
      ['limit 51', '?q=hello&limit=51'],
      ['limit 0', '?q=hello&limit=0'],
      ['limit non-integer', '?q=hello&limit=2.5'],
      ['limit text', '?q=hello&limit=abc'],
      ['garbage cursor', '?q=hello&cursor=garbage'],
    ])('400 for %s', async (_name, qs) => {
      expect((await search(qs)).status).toBe(400);
    });

    it('accepts a 200-char q and limit 50', async () => {
      expect((await search(`?q=${'a'.repeat(200)}&limit=50`)).status).toBe(200);
    });

    it.each(['*', '"x" OR roomId:B', '\\', '"', 'hello AND NOT foreign', 'roomId:B'])(
      'operator-looking q %p never returns foreign-room hits',
      async (q) => {
        const res = await search(`?q=${encodeURIComponent(q)}`);
        expect(res.status).toBe(200);
        const body = await res.json();
        for (const it of body.items) expect(it.roomId).toBe('A');
      },
    );

    it('pages through nextCursor returning every hit exactly once', async () => {
      const seen: string[] = [];
      let cursor: string | null = null;
      let pages = 0;
      do {
        const res = await search(`?q=paging&limit=25${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ''}`);
        expect(res.status).toBe(200);
        const body: { items: { messageId: string }[]; nextCursor: string | null } = await res.json();
        seen.push(...body.items.map((i) => i.messageId));
        cursor = body.nextCursor;
        pages++;
      } while (cursor);
      expect(pages).toBe(3);
      expect(seen).toHaveLength(60);
      expect(new Set(seen).size).toBe(60);
    });

    it('503, not 500, when Elasticsearch is unreachable', async () => {
      const dead = new Client({ node: 'http://127.0.0.1:1', maxRetries: 0 });
      jest
        .spyOn(index, 'search')
        .mockImplementation((input) => new MessageIndex(dead, INDEX).search(input));
      const res = await search('?q=hello');
      expect(res.status).toBe(503);
      await dead.close();
    });

    it('503 when Elasticsearch answers with an error status', async () => {
      const wrong = new MessageIndex(es, 'index_that_does_not_exist');
      jest.spyOn(index, 'search').mockImplementation((input) => wrong.search(input));
      expect((await search('?q=hello')).status).toBe(503);
    });
  });
});
```

```bash run cwd=search-service expect=fail match="Received: 404"
npx jest src/search/search.controller
```

Đỏ vì app chưa có route nào: mọi request trả `404` trong khi test mong `401/403/200…`.

### Bước 2 — Viết code (GREEN)

Phần xác thực:

**Tạo file** `search-service/src/auth/jwks.service.ts`:

```typescript file=search-service/src/auth/jwks.service.ts
import { Inject, Injectable, Logger, UnauthorizedException } from '@nestjs/common';
import { createPublicKey } from 'crypto';

export const JWKS_OPTIONS = Symbol('JWKS_OPTIONS');

export interface JwksOptions {
  url: string;
  ttlMs: number;
  minRefetchMs: number;
}

interface PublishedJwk {
  kid?: string;
  kty?: string;
  n?: string;
  e?: string;
}

@Injectable()
export class JwksService {
  private readonly logger = new Logger(JwksService.name);
  private keys = new Map<string, string>();
  private lastSuccessAt = 0;
  private lastAttemptAt = 0;
  private inflight?: Promise<void>;

  constructor(@Inject(JWKS_OPTIONS) private readonly options: JwksOptions) {}

  async getPublicKeyPem(kid: string | undefined): Promise<string> {
    if (!kid) {
      throw new UnauthorizedException('Missing key id');
    }

    const now = Date.now();
    const cached = this.keys.get(kid);
    const fresh = now - this.lastSuccessAt < this.options.ttlMs;
    if (cached && fresh) {
      return cached;
    }

    if (now - this.lastAttemptAt >= this.options.minRefetchMs) {
      await this.refresh();
    } else if (this.inflight) {
      await this.inflight;
    }

    const key = this.keys.get(kid);
    if (!key) {
      throw new UnauthorizedException('Unknown signing key');
    }
    return key;
  }

  private refresh(): Promise<void> {
    this.lastAttemptAt = Date.now();
    this.inflight = this.fetchKeys().finally(() => {
      this.inflight = undefined;
    });
    return this.inflight;
  }

  private async fetchKeys(): Promise<void> {
    try {
      const res = await fetch(this.options.url, { signal: AbortSignal.timeout(3000) });
      if (!res.ok) {
        throw new Error(`JWKS endpoint responded ${res.status}`);
      }
      const body = (await res.json()) as { keys?: PublishedJwk[] };

      const next = new Map<string, string>();
      for (const jwk of body.keys ?? []) {
        if (!jwk.kid || jwk.kty !== 'RSA') continue;
        const pem = createPublicKey({ key: jwk as never, format: 'jwk' }).export({
          type: 'spki',
          format: 'pem',
        }) as string;
        next.set(jwk.kid, pem);
      }
      this.keys = next;
      this.lastSuccessAt = Date.now();
    } catch (err) {
      this.logger.warn(`JWKS refresh failed: ${(err as Error).message}`);
    }
  }
}
```
**Tạo file** `search-service/src/auth/jwt.strategy.ts`:

```typescript file=search-service/src/auth/jwt.strategy.ts
import { Inject, Injectable } from '@nestjs/common';
import { PassportStrategy } from '@nestjs/passport';
import { ExtractJwt, Strategy } from 'passport-jwt';
import { JwksService } from './jwks.service';

export const JWT_VERIFY_OPTIONS = Symbol('JWT_VERIFY_OPTIONS');

export interface JwtVerifyOptions {
  issuer: string;
  audience: string;
}

function readKid(rawJwt: string): string | undefined {
  try {
    const header = JSON.parse(Buffer.from(rawJwt.split('.')[0], 'base64url').toString());
    return typeof header.kid === 'string' ? header.kid : undefined;
  } catch {
    return undefined;
  }
}

@Injectable()
export class JwtStrategy extends PassportStrategy(Strategy) {
  constructor(jwks: JwksService, @Inject(JWT_VERIFY_OPTIONS) options: JwtVerifyOptions) {
    super({
      jwtFromRequest: ExtractJwt.fromAuthHeaderAsBearerToken(),
      ignoreExpiration: false,
      algorithms: ['RS256'],
      issuer: options.issuer,
      audience: options.audience,
      secretOrKeyProvider: (
        _req: unknown,
        rawJwt: string,
        done: (err: unknown, key?: string) => void,
      ) => {
        jwks.getPublicKeyPem(readKid(rawJwt)).then(
          (pem) => done(null, pem),
          (err) => done(err),
        );
      },
    });
  }

  validate(payload: { sub: string }) {
    return { id: payload.sub };
  }
}
```
**Tạo file** `search-service/src/auth/jwt-auth.guard.ts`:

```typescript file=search-service/src/auth/jwt-auth.guard.ts
import { Injectable } from '@nestjs/common';
import { AuthGuard } from '@nestjs/passport';

@Injectable()
export class JwtAuthGuard extends AuthGuard('jwt') {}
```
**Tạo file** `search-service/src/auth/auth.module.ts`:

```typescript file=search-service/src/auth/auth.module.ts
import { Module } from '@nestjs/common';
import { PassportModule } from '@nestjs/passport';
import { CONFIG, SearchConfig } from '../config';
import { JWKS_OPTIONS, JwksService } from './jwks.service';
import { JWT_VERIFY_OPTIONS, JwtStrategy } from './jwt.strategy';

@Module({
  imports: [PassportModule],
  providers: [
    {
      provide: JWKS_OPTIONS,
      inject: [CONFIG],
      useFactory: (c: SearchConfig) => ({
        url: c.jwksUrl,
        ttlMs: 10 * 60_000,
        minRefetchMs: 10_000,
      }),
    },
    {
      provide: JWT_VERIFY_OPTIONS,
      inject: [CONFIG],
      useFactory: (c: SearchConfig) => ({ issuer: c.jwtIssuer, audience: c.jwtAudience }),
    },
    JwksService,
    JwtStrategy,
  ],
  exports: [JwksService],
})
export class AuthModule {}
```

Phân quyền theo phòng — **fail closed**: không xác minh được thì **503**, tuyệt đối không cho đi tiếp:

**Tạo file** `search-service/src/chat/membership.guard.ts`:

```typescript file=search-service/src/chat/membership.guard.ts
import {
  CanActivate,
  ExecutionContext,
  ForbiddenException,
  Injectable,
  ServiceUnavailableException,
} from '@nestjs/common';
import { ChatUnavailableError, InternalChatClient } from './internal-chat.client';

@Injectable()
export class MembershipGuard implements CanActivate {
  constructor(private readonly chat: InternalChatClient) {}

  async canActivate(context: ExecutionContext): Promise<boolean> {
    const req = context.switchToHttp().getRequest<{ user: { id: string }; params: { roomId: string } }>();
    let isMember: boolean;
    try {
      isMember = await this.chat.checkMembership(req.params.roomId, req.user.id);
    } catch (err) {
      if (err instanceof ChatUnavailableError) {
        throw new ServiceUnavailableException('Membership check unavailable');
      }
      throw err;
    }
    if (!isMember) {
      throw new ForbiddenException('Not a member of this room');
    }
    return true;
  }
}
```

DTO và controller. Các quyết định đáng nhớ: `q` được `trim` **trước** khi kiểm độ dài (`"   "` thành `""` → 400); `limit` chỉ chuyển thành số khi toàn chữ số (`2.5`, `abc` giữ nguyên là chuỗi nên `@IsInt` từ chối → 400); `limit > 50` là **400** chứ không lặng lẽ cắt về 50 (lỗi rõ hơn kết quả bị cắt không báo); `InvalidCursorError` → 400; mọi lỗi khác của ES → 503 (không bao giờ 500).

**Tạo file** `search-service/src/search/search.dto.ts`:

```typescript file=search-service/src/search/search.dto.ts
import { Transform } from 'class-transformer';
import { IsInt, IsOptional, IsString, Length, Max, Min } from 'class-validator';

export class SearchQueryDto {
  @Transform(({ value }) => (typeof value === 'string' ? value.trim() : value))
  @IsString()
  @Length(1, 200)
  q!: string;

  @IsOptional()
  @Transform(({ value }) => (typeof value === 'string' && /^\d+$/.test(value) ? Number(value) : value))
  @IsInt()
  @Min(1)
  @Max(50)
  limit: number = 20;

  @IsOptional()
  @IsString()
  cursor?: string;
}
```
**Tạo file** `search-service/src/search/search.controller.ts`:

```typescript file=search-service/src/search/search.controller.ts
import {
  BadRequestException,
  Controller,
  Get,
  Param,
  Query,
  ServiceUnavailableException,
  UseGuards,
  ValidationPipe,
} from '@nestjs/common';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { MembershipGuard } from '../chat/membership.guard';
import { InvalidCursorError } from './cursor';
import { MessageIndex } from './message-index';
import { SearchQueryDto } from './search.dto';

@Controller('rooms/:roomId/search')
@UseGuards(JwtAuthGuard, MembershipGuard)
export class SearchController {
  constructor(private readonly index: MessageIndex) {}

  @Get()
  async search(
    @Param('roomId') roomId: string,
    @Query(new ValidationPipe({ transform: true, forbidUnknownValues: false })) query: SearchQueryDto,
  ) {
    try {
      return await this.index.search({ roomId, q: query.q, limit: query.limit, cursor: query.cursor });
    } catch (err) {
      if (err instanceof InvalidCursorError) {
        throw new BadRequestException('Invalid cursor');
      }
      throw new ServiceUnavailableException('Search unavailable');
    }
  }
}
```

Cuối cùng ráp vào `AppModule` (controller, `AuthModule`, `InternalChatClient` dựng từ cấu hình, `MembershipGuard`):

**Sửa file** `search-service/src/app.module.ts`:

```edit file=search-service/src/app.module.ts
<<<<<<< SEARCH
import { SearchConsumer } from './consumer/search.consumer';
import { ES_CLIENT, EsClientCloser } from './search/es-client';
import { MessageIndex } from './search/message-index';

@Module({
  imports: [ConfigModule],
  providers: [
    {
      provide: ES_CLIENT,
=======
import { SearchConsumer } from './consumer/search.consumer';
import { ES_CLIENT, EsClientCloser } from './search/es-client';
import { MessageIndex } from './search/message-index';
import { AuthModule } from './auth/auth.module';
import { InternalChatClient } from './chat/internal-chat.client';
import { MembershipGuard } from './chat/membership.guard';
import { SearchController } from './search/search.controller';

@Module({
  imports: [ConfigModule, AuthModule],
  controllers: [SearchController],
  providers: [
    {
      provide: ES_CLIENT,
>>>>>>> REPLACE
<<<<<<< SEARCH
      inject: [ES_CLIENT, CONFIG],
      useFactory: (client: Client, c: SearchConfig) => new MessageIndex(client, c.esIndex),
    },
    EsClientCloser,
    BrokerService,
    SearchConsumer,
=======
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
>>>>>>> REPLACE
```

```bash run cwd=search-service timeout=600 match="Tests:\s+\d+ passed"
npx jest src/search/search.controller && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(search-service): add JWT + membership guarded room search API"
```

> **Về an ninh của truy vấn** (đã làm từ Task 4, được khoá bằng test ở đây): `q` là văn bản thuần trong truy vấn `match`, còn `roomId` nằm trong `bool.filter: term` lấy từ **đường dẫn** (đã qua guard). Nên `q = 'roomId:B OR *'` chỉ là một chuỗi cần tìm, không thể mở sang phòng khác — test `operator-looking q … never returns foreign-room hits` chứng minh.

---

## Task 11: Củng cố API tìm kiếm — fail closed có test, và 503 phải nói được vì sao

**Mục tiêu.** Hai việc nhỏ nhưng quan trọng: (1) khoá bằng test rằng body lạ của chat-service (`{"isMember":"true"}`, thiếu trường, không phải JSON…) **không bao giờ** cho người lạ vào; (2) mọi `503` đều **ghi log lý do**. **Vì sao ở lúc này:** API đã chạy (Task 10); review phát hiện hai khoảng trống trước khi nó ra gateway.

**File:** Sửa `search-service/test/chat-stub.ts`, `search-service/src/chat/internal-chat.client.spec.ts`, `search-service/src/search/search.controller.spec.ts`, `search-service/src/chat/membership.guard.ts`, `search-service/src/search/search.controller.ts`.

### Bước 1 — Test trước (RED)

Server giả được dạy thêm chế độ `raw` (`setRaw(status, body)`: trả đúng trạng thái và nội dung được chỉ định) để tạo ra những body lạ:

**Sửa file** `search-service/test/chat-stub.ts`:

```edit file=search-service/test/chat-stub.ts
<<<<<<< SEARCH
import { createServer, IncomingMessage, ServerResponse } from 'http';
import { AddressInfo } from 'net';

export type ChatStubMode = 'ok' | 'error500' | 'redirect' | 'hang';

export interface ChatStub {
  url: string;
=======
import { createServer, IncomingMessage, ServerResponse } from 'http';
import { AddressInfo } from 'net';

export type ChatStubMode = 'ok' | 'error500' | 'redirect' | 'hang' | 'raw';

export interface ChatStub {
  url: string;
>>>>>>> REPLACE
<<<<<<< SEARCH
  setMember(roomId: string, userId: string, isMember: boolean): void;
  /** ok: normal answers; error500: 500; redirect: 302; hang: never answers. */
  setDown(mode: ChatStubMode): void;
  /** Raw request path (still percent-encoded) of the most recent request. */
  lastPath(): string | undefined;
  /** Decoded `userId` path segment of the most recent members request. */
=======
  setMember(roomId: string, userId: string, isMember: boolean): void;
  /** ok: normal answers; error500: 500; redirect: 302; hang: never answers. */
  setDown(mode: ChatStubMode): void;
  /** Switches to 'raw' mode: every request answers with this status and body verbatim. */
  setRaw(status: number, body: string): void;
  /** Raw request path (still percent-encoded) of the most recent request. */
  lastPath(): string | undefined;
  /** Decoded `userId` path segment of the most recent members request. */
>>>>>>> REPLACE
<<<<<<< SEARCH
  let lastUserId: string | undefined;
  let lastSecret: string | undefined;
  let hits = 0;

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    hits++;
=======
  let lastUserId: string | undefined;
  let lastSecret: string | undefined;
  let hits = 0;
  let raw = { status: 200, body: '' };

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    hits++;
>>>>>>> REPLACE
<<<<<<< SEARCH
    lastSecret = req.headers['x-internal-secret'] as string | undefined;

    if (mode === 'hang') return;
    if (mode === 'error500') {
      res.statusCode = 500;
      res.end();
=======
    lastSecret = req.headers['x-internal-secret'] as string | undefined;

    if (mode === 'hang') return;
    if (mode === 'raw') {
      res.statusCode = raw.status;
      res.end(raw.body);
      return;
    }
    if (mode === 'error500') {
      res.statusCode = 500;
      res.end();
>>>>>>> REPLACE
<<<<<<< SEARCH
    setDown: (next) => {
      mode = next;
    },
    lastPath: () => lastPath,
    lastUserId: () => lastUserId,
    lastSecret: () => lastSecret,
=======
    setDown: (next) => {
      mode = next;
    },
    setRaw: (status, body) => {
      mode = 'raw';
      raw = { status, body };
    },
    lastPath: () => lastPath,
    lastUserId: () => lastUserId,
    lastSecret: () => lastSecret,
>>>>>>> REPLACE
```
**Sửa file** `search-service/src/chat/internal-chat.client.spec.ts`:

```edit file=search-service/src/chat/internal-chat.client.spec.ts
<<<<<<< SEARCH
    expect(stub.hits()).toBe(before + 1);
  });

  it('maps a network error (closed port) to ChatUnavailableError', async () => {
    const dead = new InternalChatClient('http://127.0.0.1:1', 'sekret', 200);
    await expect(dead.checkMembership('r1', 'u1')).rejects.toBeInstanceOf(ChatUnavailableError);
=======
    expect(stub.hits()).toBe(before + 1);
  });

  it.each([
    ['string "true"', '{"isMember":"true"}'],
    ['missing field', '{}'],
    ['number 1', '{"isMember":1}'],
    ['null', '{"isMember":null}'],
    ['not json', 'not json'],
    ['empty body', ''],
  ])('fails closed on a 200 with a malformed isMember (%s)', async (_name, body) => {
    stub.setRaw(200, body);
    await expect(client.checkMembership('r1', 'u1')).rejects.toBeInstanceOf(ChatUnavailableError);
  });

  it('maps a network error (closed port) to ChatUnavailableError', async () => {
    const dead = new InternalChatClient('http://127.0.0.1:1', 'sekret', 200);
    await expect(dead.checkMembership('r1', 'u1')).rejects.toBeInstanceOf(ChatUnavailableError);
>>>>>>> REPLACE
```
**Sửa file** `search-service/src/search/search.controller.spec.ts`:

```edit file=search-service/src/search/search.controller.spec.ts
<<<<<<< SEARCH
import { Client } from '@elastic/elasticsearch';
import { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { AppModule } from '../app.module';
import { CONFIG, loadConfig } from '../config';
=======
import { Client } from '@elastic/elasticsearch';
import { INestApplication, Logger } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { AppModule } from '../app.module';
import { CONFIG, loadConfig } from '../config';
>>>>>>> REPLACE
<<<<<<< SEARCH
      expect(spy).not.toHaveBeenCalled();
    });

    it('does not let an encoded roomId reach another stub path', async () => {
      const res = await search('?q=hello', 'a/b');
      expect(res.status).toBe(403);
=======
      expect(spy).not.toHaveBeenCalled();
    });

    it('503 and no search when chat-service answers a non-boolean isMember', async () => {
      stub.setRaw(200, '{"isMember":"true"}');
      const spy = jest.spyOn(index, 'search');
      expect((await search('?q=hello')).status).toBe(503);
      expect(spy).not.toHaveBeenCalled();
    });

    it('logs a warning with the reason when chat-service is unavailable', async () => {
      const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
      stub.setDown('error500');
      expect((await search('?q=hello')).status).toBe(503);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining('responded 500'));
    });

    it('does not let an encoded roomId reach another stub path', async () => {
      const res = await search('?q=hello', 'a/b');
      expect(res.status).toBe(403);
>>>>>>> REPLACE
<<<<<<< SEARCH
      await dead.close();
    });

    it('503 when Elasticsearch answers with an error status', async () => {
      const wrong = new MessageIndex(es, 'index_that_does_not_exist');
      jest.spyOn(index, 'search').mockImplementation((input) => wrong.search(input));
=======
      await dead.close();
    });

    it('logs a warning when Elasticsearch is unavailable', async () => {
      const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
      const wrong = new MessageIndex(es, 'index_that_does_not_exist');
      jest.spyOn(index, 'search').mockImplementation((input) => wrong.search(input));
      expect((await search('?q=hello')).status).toBe(503);
      expect(warn).toHaveBeenCalledTimes(1);
    });

    it('logs an error and still answers 503 on an unexpected (non-ES) failure', async () => {
      const error = jest.spyOn(Logger.prototype, 'error').mockImplementation(() => undefined);
      jest.spyOn(index, 'search').mockRejectedValue(new TypeError('boom internal'));
      expect((await search('?q=hello')).status).toBe(503);
      expect(error).toHaveBeenCalledWith(expect.stringContaining('boom internal'));
    });

    it('503 when Elasticsearch answers with an error status', async () => {
      const wrong = new MessageIndex(es, 'index_that_does_not_exist');
      jest.spyOn(index, 'search').mockImplementation((input) => wrong.search(input));
>>>>>>> REPLACE
```

```bash run cwd=search-service expect=fail match="Number of calls: 0"
npx jest src/chat src/search/search.controller
```

Các test về body lạ (`it.each` sáu kiểu body, và test `503 and no search when chat-service answers a non-boolean isMember`) **xanh ngay** — vì kiểm `typeof … !== 'boolean'` đã có từ Task 9. Đó là *test khoá hành vi* (characterization): chúng không chứng minh một lỗi đang có, mà đảm bảo ai đó sau này không "đơn giản hoá" thành `Boolean(body.isMember)` mà không bị test bắt. Phần **đỏ thật** là các test log: `logs a warning with the reason…` và `logs a warning when Elasticsearch is unavailable` báo `Number of calls: 0` — hiện chưa có dòng log nào.

### Bước 2 — Sửa (GREEN)

Hai guard/controller bắt lỗi rồi ném 503 nhưng **không ghi gì**: `MembershipGuard` log `warn` kèm `room=… user=…` và lý do; `SearchController` phân biệt `ElasticsearchClientError` (ES không với tới/timeout/5xx — dự kiến được → `warn`) với lỗi khác (bất thường → `error`).

**Sửa file** `search-service/src/chat/membership.guard.ts`:

```edit file=search-service/src/chat/membership.guard.ts
<<<<<<< SEARCH
  ExecutionContext,
  ForbiddenException,
  Injectable,
  ServiceUnavailableException,
} from '@nestjs/common';
import { ChatUnavailableError, InternalChatClient } from './internal-chat.client';

@Injectable()
export class MembershipGuard implements CanActivate {
  constructor(private readonly chat: InternalChatClient) {}

  async canActivate(context: ExecutionContext): Promise<boolean> {
=======
  ExecutionContext,
  ForbiddenException,
  Injectable,
  Logger,
  ServiceUnavailableException,
} from '@nestjs/common';
import { ChatUnavailableError, InternalChatClient } from './internal-chat.client';

@Injectable()
export class MembershipGuard implements CanActivate {
  private readonly logger = new Logger(MembershipGuard.name);

  constructor(private readonly chat: InternalChatClient) {}

  async canActivate(context: ExecutionContext): Promise<boolean> {
>>>>>>> REPLACE
<<<<<<< SEARCH
      isMember = await this.chat.checkMembership(req.params.roomId, req.user.id);
    } catch (err) {
      if (err instanceof ChatUnavailableError) {
        throw new ServiceUnavailableException('Membership check unavailable');
      }
      throw err;
=======
      isMember = await this.chat.checkMembership(req.params.roomId, req.user.id);
    } catch (err) {
      if (err instanceof ChatUnavailableError) {
        this.logger.warn(`membership check failed for room=${req.params.roomId} user=${req.user.id}: ${err.message}`);
        throw new ServiceUnavailableException('Membership check unavailable');
      }
      throw err;
>>>>>>> REPLACE
```
**Sửa file** `search-service/src/search/search.controller.ts`:

```edit file=search-service/src/search/search.controller.ts
<<<<<<< SEARCH
  BadRequestException,
  Controller,
  Get,
  Param,
  Query,
  ServiceUnavailableException,
  UseGuards,
  ValidationPipe,
} from '@nestjs/common';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { MembershipGuard } from '../chat/membership.guard';
import { InvalidCursorError } from './cursor';
=======
  BadRequestException,
  Controller,
  Get,
  Logger,
  Param,
  Query,
  ServiceUnavailableException,
  UseGuards,
  ValidationPipe,
} from '@nestjs/common';
import { errors } from '@elastic/elasticsearch';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { MembershipGuard } from '../chat/membership.guard';
import { InvalidCursorError } from './cursor';
>>>>>>> REPLACE
<<<<<<< SEARCH
@Controller('rooms/:roomId/search')
@UseGuards(JwtAuthGuard, MembershipGuard)
export class SearchController {
  constructor(private readonly index: MessageIndex) {}

  @Get()
=======
@Controller('rooms/:roomId/search')
@UseGuards(JwtAuthGuard, MembershipGuard)
export class SearchController {
  private readonly logger = new Logger(SearchController.name);

  constructor(private readonly index: MessageIndex) {}

  @Get()
>>>>>>> REPLACE
<<<<<<< SEARCH
      if (err instanceof InvalidCursorError) {
        throw new BadRequestException('Invalid cursor');
      }
      throw new ServiceUnavailableException('Search unavailable');
    }
  }
=======
      if (err instanceof InvalidCursorError) {
        throw new BadRequestException('Invalid cursor');
      }
      const reason = err instanceof Error ? err.message : String(err);
      const ctx = `room=${roomId}`;
      if (err instanceof errors.ElasticsearchClientError) {
        this.logger.warn(`search unavailable for ${ctx}: ${reason}`);
      } else {
        this.logger.error(`unexpected search failure for ${ctx}: ${reason}`);
      }
      throw new ServiceUnavailableException('Search unavailable');
    }
  }
>>>>>>> REPLACE
```

```bash run cwd=search-service timeout=600 match="Tests:\s+\d+ passed"
npx jest src && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix(search-service): test fail-closed isMember parsing and log 503 causes"
```

### ⚠ Lỗi hay gặp: `503` im lặng — không ai biết vì sao search hỏng

- **Triệu chứng.** Người dùng báo "tìm kiếm báo 503", vận hành mở log search-service và **không có dòng nào** giải thích: chat-service chết? timeout? ES hỏng? chat-service trả 500? Chỉ có mã 503 từ client.
- **Nguyên nhân gốc.** Bản đầu bắt `ChatUnavailableError` (và lỗi ES) rồi ném `ServiceUnavailableException` mà **không log nguyên nhân**: lý do (`responded 500`, `timeout`, `connect ECONNREFUSED`…) nằm trong thông báo của lỗi gốc và bị vứt đi. Cùng chỗ đó cũng có một khoảng trống kiểm thử: nhánh "body `isMember` không phải boolean" quan trọng về an ninh nhưng chưa có test riêng (chỉ được đảm bảo bởi một dòng code).
- **Các phương án.**
  - **A. Giữ nguyên, chỉ thêm test.** Không giải quyết khả năng quan sát. Loại.
  - **B. Log mọi lỗi ở mức `error`.** Đơn giản, nhưng ES/chat-service tạm thời không với tới là chuyện dự kiến được; mức `error` làm báo động nhiễu.
  - **C. Phân mức theo bản chất:** lỗi *dự kiến* (`ChatUnavailableError`, `ElasticsearchClientError`) → `warn` kèm lý do; lỗi *không dự kiến* (ví dụ `TypeError` từ chính mã của ta) → `error`. Vẫn trả 503 cho cả hai (fail closed).
  - **D. Trả lý do chi tiết cho client trong response.** Lộ chi tiết hạ tầng ra ngoài. Loại.
- **Chọn gì & vì sao.** **C**: cho vận hành đủ thông tin mà không báo động nhầm, và không đổi hợp đồng HTTP (client vẫn chỉ thấy `503`). Có thêm test khoá `isMember` lạ để hành vi fail-closed không bị "dọn dẹp" mất.
- **Cách sửa.** Hai khối `edit` ở Bước 2 (thêm `Logger` vào `MembershipGuard` và `SearchController`).
- **Cách kiểm chứng.** Bốn test mới: log `warn` chứa `responded 500` khi chat-service trả 500; `warn` đúng một lần khi ES không có index; `error` chứa `boom internal` với lỗi bất ngờ; 503 và **không gọi `search`** khi `isMember` là chuỗi.

---
## Task 12: Route `GET /rooms/:roomId/search` trên gateway

**Mục tiêu.** Client chỉ biết gateway (cổng 3020); gateway chuyển **chỉ** `GET /rooms/:roomId/search` sang search-service (cổng 3040), mọi route `rooms/*` khác vẫn đi chat-service. **Vì sao ở lúc này:** search-service đã có API đầy đủ và hardening (Task 10–11); giờ mở nó ra ngoài qua cổng duy nhất của hệ thống.

**File:** Sửa `gateway/src/proxy/proxy.controller.ts`, `gateway/src/proxy/proxy.controller.spec.ts`.

**Hợp đồng:** biến môi trường `SEARCH_SERVICE_URL` (mặc định `http://localhost:3040`); `GET /rooms/:roomId/search?…` được chuyển **nguyên query**, kèm `Authorization` và `X-Correlation-Id`.

### 12.1 Gateway không xác thực hộ search-service

`forward()` của gateway chỉ chuyển tiếp `authorization` và `x-correlation-id`; **không** thêm header danh tính nào. search-service tự verify JWT (Task 10) và tự hỏi chat-service về membership. Vì thế gateway không phải *nơi duy nhất* giữ an ninh: ai đó gọi thẳng cổng 3040 cũng vẫn bị 401/403.

### Bước 1 — Viết test trước (RED)

Test dùng backend giả HTTP thật (đã có từ Phase 5): thêm một `searchBackend` ghi lại `url`, `method`, `authorization`, `x-correlation-id` nhận được. Ba test:

| Test | Chứng minh |
|---|---|
| `GET /rooms/r1/search?q=hello&limit=5` đến search-service | URL **đúng nguyên văn** (kể cả query), có `Authorization` và correlation id |
| `GET /rooms/r1/messages` vẫn đến chat-service | không phá route cũ; search-service **không** nhận gì |
| `POST /rooms/r1/search` đến chat-service | chỉ `GET` được chuyển; các phương thức khác vẫn theo nhánh `rooms/*` |

**Sửa file** `gateway/src/proxy/proxy.controller.spec.ts`:

```edit file=gateway/src/proxy/proxy.controller.spec.ts
<<<<<<< SEARCH
interface FakeBackend {
  url: string;
  lastAuth?: string;
  server: HttpServer;
}

=======
interface FakeBackend {
  url: string;
  lastAuth?: string;
  lastUrl?: string;
  lastMethod?: string;
  lastCorrelationId?: string;
  server: HttpServer;
}

>>>>>>> REPLACE
<<<<<<< SEARCH
  const backend: FakeBackend = { url: '', server: null as unknown as HttpServer };
  const server = createServer((req, res) => {
    backend.lastAuth = req.headers.authorization;
    res.statusCode = statusCode;
    res.setHeader('Content-Type', 'application/json');
    res.end(JSON.stringify(body));
=======
  const backend: FakeBackend = { url: '', server: null as unknown as HttpServer };
  const server = createServer((req, res) => {
    backend.lastAuth = req.headers.authorization;
    backend.lastUrl = req.url;
    backend.lastMethod = req.method;
    backend.lastCorrelationId = req.headers['x-correlation-id'] as string | undefined;
    res.statusCode = statusCode;
    res.setHeader('Content-Type', 'application/json');
    res.end(JSON.stringify(body));
>>>>>>> REPLACE
<<<<<<< SEARCH
  let baseUrl: string;
  let authBackend: FakeBackend;
  let chatBackend: FakeBackend;

  beforeAll(async () => {
    authBackend = await startFakeBackend(200, { ok: 'from-auth' });
    chatBackend = await startFakeBackend(403, { message: 'Not a member of this room' });
    process.env.AUTH_SERVICE_URL = authBackend.url;
    process.env.CHAT_SERVICE_URL = chatBackend.url;

    const moduleRef = await Test.createTestingModule({
      imports: [HttpModule],
=======
  let baseUrl: string;
  let authBackend: FakeBackend;
  let chatBackend: FakeBackend;
  let searchBackend: FakeBackend;

  beforeAll(async () => {
    authBackend = await startFakeBackend(200, { ok: 'from-auth' });
    chatBackend = await startFakeBackend(403, { message: 'Not a member of this room' });
    searchBackend = await startFakeBackend(200, { items: [], nextCursor: null });
    process.env.AUTH_SERVICE_URL = authBackend.url;
    process.env.CHAT_SERVICE_URL = chatBackend.url;
    process.env.SEARCH_SERVICE_URL = searchBackend.url;

    const moduleRef = await Test.createTestingModule({
      imports: [HttpModule],
>>>>>>> REPLACE
<<<<<<< SEARCH
    await app.close();
    await new Promise((r) => authBackend.server.close(r));
    await new Promise((r) => chatBackend.server.close(r));
  });

  it('forwards /auth/* to AUTH_SERVICE_URL and returns its body/status', async () => {
=======
    await app.close();
    await new Promise((r) => authBackend.server.close(r));
    await new Promise((r) => chatBackend.server.close(r));
    await new Promise((r) => searchBackend.server.close(r));
  });

  it('forwards /auth/* to AUTH_SERVICE_URL and returns its body/status', async () => {
>>>>>>> REPLACE
<<<<<<< SEARCH
    expect(await res.json()).toEqual({ message: 'Not a member of this room' });
    expect(chatBackend.lastAuth).toBe('Bearer xyz');
  });
});
=======
    expect(await res.json()).toEqual({ message: 'Not a member of this room' });
    expect(chatBackend.lastAuth).toBe('Bearer xyz');
  });

  it('forwards GET /rooms/:roomId/search to SEARCH_SERVICE_URL with auth, exact query and correlation id', async () => {
    const res = await fetch(`${baseUrl}/rooms/r1/search?q=hello&limit=5`, {
      headers: { Authorization: 'Bearer s1', 'X-Correlation-Id': 'corr-search-1' },
    });

    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ items: [], nextCursor: null });
    expect(searchBackend.lastUrl).toBe('/rooms/r1/search?q=hello&limit=5');
    expect(searchBackend.lastAuth).toBe('Bearer s1');
    expect(searchBackend.lastCorrelationId).toBe('corr-search-1');
  });

  it('still routes GET /rooms/:roomId/messages to chat-service', async () => {
    searchBackend.lastUrl = undefined;
    const res = await fetch(`${baseUrl}/rooms/r1/messages`, { headers: { Authorization: 'Bearer m1' } });

    expect(res.status).toBe(403);
    expect(chatBackend.lastUrl).toBe('/rooms/r1/messages');
    expect(searchBackend.lastUrl).toBeUndefined();
  });

  it('routes POST /rooms/:roomId/search to chat-service, not search-service', async () => {
    searchBackend.lastUrl = undefined;
    await fetch(`${baseUrl}/rooms/r1/search`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: 'Bearer p1' },
      body: JSON.stringify({}),
    });

    expect(chatBackend.lastMethod).toBe('POST');
    expect(chatBackend.lastUrl).toBe('/rooms/r1/search');
    expect(searchBackend.lastUrl).toBeUndefined();
  });
});
>>>>>>> REPLACE
```

```bash run cwd=gateway expect=fail match="Received: 403"
npx jest src/proxy/proxy.controller
```

Đỏ: chưa có route riêng nên `GET /rooms/r1/search` rơi vào nhánh `rooms/*` và tới backend của chat-service (backend giả trả `403`) thay vì `200` từ search-service.

### Bước 2 — Viết code (GREEN)

**Sửa file** `gateway/src/proxy/proxy.controller.ts`:

```edit file=gateway/src/proxy/proxy.controller.ts
<<<<<<< SEARCH
import { All, Controller, Req, Res } from '@nestjs/common';
import { HttpService } from '@nestjs/axios';
import { Request, Response } from 'express';
import { firstValueFrom } from 'rxjs';
=======
import { All, Controller, Get, Req, Res } from '@nestjs/common';
import { HttpService } from '@nestjs/axios';
import { Request, Response } from 'express';
import { firstValueFrom } from 'rxjs';
>>>>>>> REPLACE
<<<<<<< SEARCH
    return this.forward(req, res, process.env.AUTH_SERVICE_URL ?? 'http://localhost:3010');
  }

  @All(['rooms', 'rooms/*'])
  proxyRooms(@Req() req: Request, @Res() res: Response) {
    return this.forward(req, res, process.env.CHAT_SERVICE_URL ?? 'http://localhost:3000');
=======
    return this.forward(req, res, process.env.AUTH_SERVICE_URL ?? 'http://localhost:3010');
  }

  // Must stay above proxyRooms: Nest matches routes in declaration order.
  @Get('rooms/:roomId/search')
  proxySearch(@Req() req: Request, @Res() res: Response) {
    return this.forward(req, res, process.env.SEARCH_SERVICE_URL ?? 'http://localhost:3040');
  }

  @All(['rooms', 'rooms/*'])
  proxyRooms(@Req() req: Request, @Res() res: Response) {
    return this.forward(req, res, process.env.CHAT_SERVICE_URL ?? 'http://localhost:3000');
>>>>>>> REPLACE
```

```bash run cwd=gateway timeout=300 match="Tests:\s+\d+ passed"
npx jest src/proxy/proxy.controller && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(gateway): route GET rooms/:roomId/search to search-service"
```

### ⚠ Lỗi hay gặp: route cụ thể đặt **sau** route tổng quát thì không bao giờ được chọn

- **Triệu chứng.** Mọi thứ build và test các route cũ vẫn xanh, nhưng `GET /rooms/x/search` trả lỗi `404 Cannot GET /rooms/x/search` (do chat-service không có route này) — hoặc, ở test của task này, đi tới nhầm backend (như bước RED ở trên).
- **Nguyên nhân gốc.** Gateway khai báo `@All(['rooms', 'rooms/*']) proxyRooms` — một route "bắt hết" mọi thứ dưới `rooms/`. Nest/Express khớp route **theo thứ tự khai báo**: route nào khớp trước thì thắng. Nếu `@Get('rooms/:roomId/search')` nằm *sau* `proxyRooms` thì không bao giờ được tới.
- **Các phương án.**
  - **A. Khai báo route search ở trên `proxyRooms`** trong cùng controller (kèm comment cảnh báo). Một dòng, đúng nếp hiện có, nhưng phụ thuộc thứ tự — dễ bị đảo khi ai đó sắp xếp lại file.
  - **B. Sửa `proxyRooms` để loại trừ `/search`** (regex/lookahead). Không phụ thuộc thứ tự nhưng route "bắt hết" trở nên khó đọc, và mỗi service mới lại phải sửa nó.
  - **C. Bảng định tuyến khai báo (prefix → service)** dựng route động. Gọn khi có nhiều service, nhưng đổi kiến trúc gateway — quá tay cho một route.
- **Chọn gì & vì sao.** **A**, kèm comment `// Must stay above proxyRooms: Nest matches routes in declaration order.` ngay trên phương thức; và **test** là chốt chặn thật sự: nếu ai đảo thứ tự, test 1 đỏ. Đánh đổi chấp nhận: vẫn là phụ thuộc thứ tự, nhưng được test canh.
- **Cách sửa.** Khối `edit` ở Bước 2 (thêm `Get` vào import và phương thức `proxySearch` đặt ngay trên `proxyRooms`).
- **Cách kiểm chứng.** Test `forwards GET /rooms/:roomId/search to SEARCH_SERVICE_URL…` (xanh sau sửa); hai test còn lại bảo đảm không phá route cũ và `POST` không bị chuyển sang search-service.

---

## Task 13: Cache-aside cho trang tin nhắn đầu tiên (khoá có version)

**Mục tiêu.** `RoomsService.getMessages` đọc **Redis trước**; miss thì đọc Postgres rồi ghi lại (TTL 60 giây). `sendMessage` làm cache mất hiệu lực bằng cách **tăng version của phòng** (không dùng `DEL`). **Vì sao ở lúc này:** phần search đã xong; đây là nửa còn lại của phase, độc lập về code nhưng cùng chạm `RoomsService`. Chưa có `MessagePageCache` nên làm từ test.

**File:** Tạo `src/rooms/message-page-cache.ts`, `src/rooms/message-page-cache.spec.ts`; Sửa `src/rooms/rooms.service.ts`, `src/rooms/rooms.service.spec.ts`, `src/rooms/rooms.module.ts`, `src/rooms/internal.controller.spec.ts`, `src/realtime/presence.controller.spec.ts`.

**Hợp đồng tạo ra:**
- `MessagePageCache.lookup(roomId, limit)` → `{ hit: MessagePage } | { miss: CacheTicket }`; `store(ticket, page)`; `invalidate(roomId)` — **không phương thức nào ném lỗi**.
- Khoá Redis: `chat:msgs:ver:{roomId}` (version, thiếu = `0`, TTL 1 ngày) và `chat:msgs:{roomId}:v{ver}:first:{limit}` (JSON `{ items, nextCursor }`, TTL 60 giây).
- Chỉ cache khi **không có `cursor`** và `1 ≤ limit ≤ 50`; `assertMember` luôn chạy **trước** khi chạm cache.

### 13.1 Bài toán: "cache chỉ ghi, không bao giờ đọc" và race khi xoá

Trước phase này, hệ thống có ghi cache nhưng `getMessages` **không bao giờ đọc nó** — luôn xuống DB, cache vô dụng. Sửa thành "đọc cache trước" thì lộ ra lỗi kinh điển của cache-aside: **làm mất hiệu lực bằng `DEL` bị race**.

```
Reader A: GET cache → miss → đọc DB → trang CŨ (chưa có tin mới)
Writer B: gửi tin mới → ghi DB → DEL cache
Reader A: SET cache = trang CŨ      ← cache lại chứa dữ liệu cũ, không ai xoá nữa (đến hết TTL)
```

Với **khoá có version**, Reader A ghi trang cũ vào khoá của version **đã đọc lúc đầu**:

```
t0  Reader A: GET ver → 5 → key = chat:msgs:R:v5:first:20 → miss → bắt đầu đọc DB (chưa có tin mới)
t1  Writer B: tạo tin mới → INCR ver → 6
t2  Reader A: SET chat:msgs:R:v5:first:20 = trang CŨ     ← ghi vào khoá v5
t3  Reader C: GET ver → 6 → key = …:v6:first:20 → miss → đọc DB → thấy tin mới ✔
```

Trang cũ nằm ở khoá `v5` mà **không ai đọc nữa** (mọi reader giờ thấy version 6); nó tự hết TTL 60 giây. Chìa khoá là `lookup` trả về một **vé (`CacheTicket`) chứa khoá đã chốt version**, và `store` ghi đúng dưới khoá của vé đó — không tính lại version lúc ghi.

### 13.2 Bốn quyết định thiết kế

1. **Phân quyền không bao giờ nằm trong cache.** `assertMember` chạy *trước* `lookup`. Nếu cache cả kết quả kiểm quyền, người vừa bị loại khỏi phòng vẫn đọc được trang đã cache. Có test `still rejects a non-member when the cache is warm`.
2. **Hit và miss phải trả cùng một hình dạng.** DB trả `createdAt` là `Date`, cache lưu **chuỗi** JSON. Nếu miss trả `Date` còn hit trả chuỗi thì body HTTP có thể khác nhau. Đường miss vì thế đi qua `JSON.parse(JSON.stringify(page))` trước khi trả và trước khi lưu. Test so sánh `JSON.stringify` của lần 1 và lần 2 **giống hệt**.
3. **`limit` nằm trong khoá, sau khi áp mặc định.** `getMessages(…)` mặc định `limit = 20`; gọi không tham số và gọi `limit=20` dùng chung một khoá (có test), còn `limit=10` có khoá riêng.
4. **Cache là tối ưu, không phải nguồn sự thật.** Lỗi Redis → coi như miss (xuống DB), không ném. Tại task này nó mới được *bắt* (`try/catch`); việc **chặn thời gian** chờ Redis là Task 14.

### Bước 1 — Viết test trước (RED)

`message-page-cache.spec.ts` (Redis thật; mỗi test dùng `roomId` ngẫu nhiên và dọn Redis giữa các test): miss khi rỗng; lưu rồi đọc lại; hai `limit` là hai khoá; khoá dữ liệu có TTL ≤ 60 giây; `invalidate` tăng version và đặt TTL ≤ 1 ngày; **không phục vụ trang lưu trước một lần invalidate (race ở trên)**; invalidate phòng này không ảnh hưởng phòng khác; khi Redis hỏng thì không ném.

**Tạo file** `src/rooms/message-page-cache.spec.ts`:

```typescript file=src/rooms/message-page-cache.spec.ts
import { randomUUID } from 'crypto';
import Redis from 'ioredis';
import { cleanRedis } from '../../test/redis-cleanup';
import { MessagePage, MessagePageCache } from './message-page-cache';

function pageOf(content: string): MessagePage {
  return {
    items: [
      {
        id: randomUUID(),
        roomId: 'r',
        senderId: 's',
        content,
        createdAt: new Date('2026-01-01T00:00:00.000Z').toISOString(),
      },
    ] as unknown as MessagePage['items'],
    nextCursor: null,
  };
}

describe('MessagePageCache', () => {
  let redis: Redis;
  let cache: MessagePageCache;

  beforeAll(() => {
    redis = new Redis(process.env.REDIS_URL!);
    cache = new MessagePageCache(redis);
  });

  afterAll(async () => {
    await redis.quit();
  });

  beforeEach(async () => {
    await cleanRedis(redis);
  });

  it('misses on an empty cache', async () => {
    const result = await cache.lookup(randomUUID(), 20);
    expect(result).toHaveProperty('miss');
  });

  it('serves the stored page on the next lookup', async () => {
    const roomId = randomUUID();
    const page = pageOf('hello');
    const first = await cache.lookup(roomId, 20);
    if (!('miss' in first)) throw new Error('expected miss');
    await cache.store(first.miss, page);

    const second = await cache.lookup(roomId, 20);
    expect(second).toEqual({ hit: page });
  });

  it('keeps entries for different limits separate', async () => {
    const roomId = randomUUID();
    const first = await cache.lookup(roomId, 20);
    if (!('miss' in first)) throw new Error('expected miss');
    await cache.store(first.miss, pageOf('twenty'));

    expect(await cache.lookup(roomId, 10)).toHaveProperty('miss');
  });

  it('stores under the versioned key with a TTL of at most 60 seconds', async () => {
    const roomId = randomUUID();
    const first = await cache.lookup(roomId, 20);
    if (!('miss' in first)) throw new Error('expected miss');
    await cache.store(first.miss, pageOf('ttl'));

    const ttl = await redis.ttl(`chat:msgs:${roomId}:v0:first:20`);
    expect(ttl).toBeGreaterThan(0);
    expect(ttl).toBeLessThanOrEqual(60);
  });

  it('invalidate bumps the version key and gives it a TTL of at most one day', async () => {
    const roomId = randomUUID();
    await cache.invalidate(roomId);

    expect(await redis.get(`chat:msgs:ver:${roomId}`)).toBe('1');
    const ttl = await redis.ttl(`chat:msgs:ver:${roomId}`);
    expect(ttl).toBeGreaterThan(0);
    expect(ttl).toBeLessThanOrEqual(86_400);
  });

  it('never serves a page stored before an invalidation (stale-writer race)', async () => {
    const roomId = randomUUID();
    const reader = await cache.lookup(roomId, 20); // reader misses, goes to the DB...
    if (!('miss' in reader)) throw new Error('expected miss');

    await cache.invalidate(roomId); // ...a message is sent meanwhile...
    await cache.store(reader.miss, pageOf('stale')); // ...reader writes its old page back

    expect(await cache.lookup(roomId, 20)).toHaveProperty('miss');
  });

  it('invalidating one room does not affect another', async () => {
    const roomA = randomUUID();
    const roomB = randomUUID();
    const page = pageOf('b');
    const ticketB = await cache.lookup(roomB, 20);
    if (!('miss' in ticketB)) throw new Error('expected miss');
    await cache.store(ticketB.miss, page);

    await cache.invalidate(roomA);

    expect(await cache.lookup(roomB, 20)).toEqual({ hit: page });
  });

  describe('when Redis fails', () => {
    function failingRedis(): Redis {
      const reject = () => Promise.reject(new Error('redis down'));
      return { get: reject, incr: reject, set: reject, expire: reject } as unknown as Redis;
    }

    it('never throws; lookup returns a miss whose store is a no-op', async () => {
      const broken = new MessagePageCache(failingRedis());

      const result = await broken.lookup('room', 20);
      if (!('miss' in result)) throw new Error('expected miss');
      await expect(broken.store(result.miss, pageOf('x'))).resolves.toBeUndefined();
      await expect(broken.invalidate('room')).resolves.toBeUndefined();
    });
  });
});
```

Bổ sung vào `rooms.service.spec.ts` một nhóm `first-page cache` (có sẵn Postgres + Redis thật): lặp lại cho body **y hệt** và không truy vấn DB lần hai; tin mới gửi hiện ở cuối trang kế tiếp; non-member vẫn bị từ chối khi cache ấm; có `cursor` hoặc `limit > 50` thì **không** cache; `limit` mặc định dùng chung khoá với `limit=20`; Redis hỏng (cả `get/incr/set/expire` đều lỗi) mà `getMessages` và `sendMessage` vẫn chạy được.

**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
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

/** Drops the publisher's channel so it behaves as if the broker were down; returns an undo. */
function simulateBrokerDown(publisher: EventPublisher): () => void {
  const holder = publisher as unknown as { channel: unknown };
  const saved = holder.channel;
=======
import { randomUUID } from 'crypto';
import { Test, TestingModule } from '@nestjs/testing';
import { ForbiddenException, Logger, NotFoundException } from '@nestjs/common';
import Redis from 'ioredis';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { REDIS } from '../redis/redis.constants';
import { cleanDatabase } from '../../test/db-cleanup';
import { MessagingModule } from '../messaging/messaging.module';
import { EventPublisher } from '../messaging/event.publisher';
import { listenForEvents, resetExchange, EventListener } from '../../test/amqp';
import { waitFor } from '../../test/helpers';
import { cleanRedis } from '../../test/redis-cleanup';
import { MessagePageCache } from './message-page-cache';

/** Drops the publisher's channel so it behaves as if the broker were down; returns an undo. */
function simulateBrokerDown(publisher: EventPublisher): () => void {
  const holder = publisher as unknown as { channel: unknown };
  const saved = holder.channel;
>>>>>>> REPLACE
<<<<<<< SEARCH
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
=======
  beforeAll(async () => {
    moduleRef = await Test.createTestingModule({
      imports: [MessagingModule],
      providers: [
        RoomsService,
        MessagePageCache,
        PrismaService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
      ],
    }).compile();
    await moduleRef.init();
>>>>>>> REPLACE
<<<<<<< SEARCH
      ).rejects.toThrow(ForbiddenException);
    });
  });

  describe('getMessages', () => {
    async function seedMessages(roomId: string, senderId: string, count: number) {
      const messages = [];
      for (let i = 0; i < count; i++) {
        const message = await prisma.message.create({
          data: {
            roomId,
            senderId,
            content: `message-${i}`,
            createdAt: new Date(Date.now() + i * 1000), // strictly increasing
          },
        });
        messages.push(message);
      }
      return messages;
=======
      ).rejects.toThrow(ForbiddenException);
    });
  });

  describe('getMessages', () => {
    async function seedMessages(
      roomId: string,
      senderId: string,
      count: number,
      startMs = Date.now(),
    ) {
      const messages = [];
      for (let i = 0; i < count; i++) {
        const message = await prisma.message.create({
          data: {
            roomId,
            senderId,
            content: `message-${i}`,
            createdAt: new Date(startMs + i * 1000), // strictly increasing
          },
        });
        messages.push(message);
      }
      return messages;
>>>>>>> REPLACE
<<<<<<< SEARCH
      });

      const page2 = await roomsService.getMessages(user.id, room.id, page1.nextCursor!, 2);
      expect(page2.items.map((m) => m.content)).toEqual(['message-0', 'message-1']);
    });
  });

  describe('assertMember', () => {
    it('resolves when the user is a member', async () => {
      const user = await createUser('member@example.com');
=======
      });

      const page2 = await roomsService.getMessages(user.id, room.id, page1.nextCursor!, 2);
      expect(page2.items.map((m) => m.content)).toEqual(['message-0', 'message-1']);
    });

    describe('first-page cache', () => {
      let redisClient: Redis;
      let findMany: jest.SpyInstance;

      async function cacheKeys(): Promise<string[]> {
        return redisClient.keys('chat:msgs:*');
      }

      beforeEach(async () => {
        redisClient = injectedRedis;
        await cleanRedis(redisClient);
        findMany = jest.spyOn(prisma.message, 'findMany');
      });

      afterEach(() => {
        findMany.mockRestore();
      });

      it('serves a repeat call from the cache with an identical body and no second query', async () => {
        const user = await createUser('cachehit@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'Cached' });
        await seedMessages(room.id, user.id, 3);

        const first = await roomsService.getMessages(user.id, room.id);
        const second = await roomsService.getMessages(user.id, room.id);

        expect(second).toEqual(first);
        expect(JSON.stringify(second)).toBe(JSON.stringify(first));
        expect(findMany).toHaveBeenCalledTimes(1);
      });

      it('shows a newly sent message at the end of the page (invalidation)', async () => {
        const user = await createUser('cacheinv@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'Inv' });
        await seedMessages(room.id, user.id, 2, Date.now() - 60_000);
        await roomsService.getMessages(user.id, room.id); // warm

        const sent = await roomsService.sendMessage(user.id, room.id, { content: 'fresh' });
        const page = await roomsService.getMessages(user.id, room.id);

        expect(page.items[page.items.length - 1].id).toBe(sent.id);
      });

      it('still rejects a non-member when the cache is warm', async () => {
        const owner = await createUser('cacheowner@example.com');
        const outsider = await createUser('cacheoutsider@example.com');
        const room = await roomsService.createRoom(owner.id, { name: 'Warm' });
        await roomsService.getMessages(owner.id, room.id);

        await expect(roomsService.getMessages(outsider.id, room.id)).rejects.toThrow(
          ForbiddenException,
        );
      });

      it('does not cache when a cursor is given or the limit exceeds 50', async () => {
        const user = await createUser('cachebypass@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'Bypass' });
        await seedMessages(room.id, user.id, 3);

        await roomsService.getMessages(user.id, room.id, '2999-01-01T00:00:00.000Z|zzz', 2);
        await roomsService.getMessages(user.id, room.id, undefined, 51);

        expect(await cacheKeys()).toEqual([]);
      });

      it('shares one entry between the default limit and an explicit limit of 20', async () => {
        const user = await createUser('cachelimit@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'Limit' });
        await seedMessages(room.id, user.id, 2);

        await roomsService.getMessages(user.id, room.id);
        await roomsService.getMessages(user.id, room.id, undefined, 20);

        expect(findMany).toHaveBeenCalledTimes(1);
        const dataKeys = (await cacheKeys()).filter((k) => !k.includes(':ver:'));
        expect(dataKeys).toEqual([`chat:msgs:${room.id}:v0:first:20`]);
      });

      it('keeps getMessages and sendMessage working when Redis commands fail', async () => {
        const user = await createUser('cachefail@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'Down' });
        await seedMessages(room.id, user.id, 2, Date.now() - 60_000);
        const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation();

        const reject = () => Promise.reject(new Error('redis down'));
        const spies = (['get', 'incr', 'set', 'expire'] as const).map((cmd) =>
          jest.spyOn(redisClient, cmd).mockImplementation(reject as never),
        );
        try {
          const before = await roomsService.getMessages(user.id, room.id);
          expect(before.items).toHaveLength(2);

          const sent = await roomsService.sendMessage(user.id, room.id, { content: 'still ok' });
          const after = await roomsService.getMessages(user.id, room.id);
          expect(after.items[after.items.length - 1].id).toBe(sent.id);
        } finally {
          spies.forEach((s) => s.mockRestore());
          warn.mockRestore();
        }
      });
    });
  });

  describe('assertMember', () => {
    it('resolves when the user is a member', async () => {
      const user = await createUser('member@example.com');
>>>>>>> REPLACE
<<<<<<< SEARCH
  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [MessagingModule],
      providers: [
        RoomsService,
        PrismaService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
      ],
    }).compile();

=======
  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [MessagingModule],
      providers: [
        RoomsService,
        MessagePageCache,
        PrismaService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
      ],
    }).compile();

>>>>>>> REPLACE
```

```bash run expect=fail match="Cannot find module './message-page-cache'"
npx jest src/rooms/message-page-cache src/rooms/rooms.service
```

Đỏ vì `message-page-cache.ts` chưa tồn tại (cả hai spec import nó).

### Bước 2 — Viết code (GREEN)

Lớp cache. Bốn câu hỏi cho các điểm chính:

1. **Vé `CacheTicket { key }`.** *Nghĩa là gì:* kết quả `miss` mang theo khoá đã chốt (`…:v5:first:20`). *Vì sao cần:* để `store` ghi đúng khoá của version đã đọc — đây là chỗ chặn race ở 13.1. *Vì sao chọn:* trả khoá thay vì để `store` gọi lại `GET ver` (lúc đó version có thể đã đổi, ghi trang cũ vào khoá mới = đúng lỗi cần tránh). *Hoạt động:* lỗi Redis ở `lookup` trả `{ miss: { key: null } }` và `store` với `key === null` là no-op.
2. **`INCR` rồi `EXPIRE` ở `invalidate`.** *Nghĩa là gì:* tăng version, và gia hạn khoá version 1 ngày mỗi lần tăng. *Vì sao cần:* không có TTL thì khoá version của phòng không dùng nữa sẽ tồn tại mãi. *Vì sao chọn:* khoá dữ liệu sống 60 giây nên khoá version hết hạn rồi bắt đầu lại từ 0 cũng không "hồi sinh" được trang cũ nào. *Hoạt động:* `INCR` trả 1, 2, 3… (khoá chưa có thì tạo từ 0).
3. **`JSON.parse` lên giá trị đọc từ cache.** Dữ liệu trong khoá do chính ta ghi nên được tin; nhưng nếu hỏng thì `JSON.parse` ném lỗi → bị `try/catch` bắt → miss.
4. **Không có phương thức nào ném lỗi.** Mọi lỗi → `logger.warn` rồi đi tiếp. Đó là hợp đồng của lớp này.

**Tạo file** `src/rooms/message-page-cache.ts`:

```typescript file=src/rooms/message-page-cache.ts
import { Inject, Injectable, Logger } from '@nestjs/common';
import { Message } from '@prisma/client';
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';

export type MessagePage = { items: Message[]; nextCursor: string | null };

/** Opaque handle from a cache miss; carries the versioned key the page must be stored under. */
export type CacheTicket = { readonly key: string | null };

const PAGE_TTL_SECONDS = 60;
const VERSION_TTL_SECONDS = 24 * 60 * 60;

/**
 * Cache-aside for the first page of a room's messages. Entries are keyed by a per-room version
 * that `invalidate` bumps, so a reader that loaded the page before a send can never overwrite
 * the cache with its stale page under the new version (a plain DEL would allow that race).
 * No method ever throws: cache trouble degrades to a DB read.
 */
@Injectable()
export class MessagePageCache {
  private readonly logger = new Logger(MessagePageCache.name);

  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  private versionKey(roomId: string): string {
    return `chat:msgs:ver:${roomId}`;
  }

  async lookup(roomId: string, limit: number): Promise<{ hit: MessagePage } | { miss: CacheTicket }> {
    try {
      const version = (await this.redis.get(this.versionKey(roomId))) ?? '0';
      const key = `chat:msgs:${roomId}:v${version}:first:${limit}`;
      const raw = await this.redis.get(key);
      if (raw !== null) {
        return { hit: JSON.parse(raw) as MessagePage };
      }
      return { miss: { key } };
    } catch (err) {
      this.logger.warn(`cache lookup failed for room ${roomId}: ${(err as Error).message}`);
      return { miss: { key: null } };
    }
  }

  async store(ticket: CacheTicket, page: MessagePage): Promise<void> {
    if (ticket.key === null) return;
    try {
      await this.redis.set(ticket.key, JSON.stringify(page), 'EX', PAGE_TTL_SECONDS);
    } catch (err) {
      this.logger.warn(`cache store failed for ${ticket.key}: ${(err as Error).message}`);
    }
  }

  async invalidate(roomId: string): Promise<void> {
    const key = this.versionKey(roomId);
    try {
      await this.redis.incr(key);
      // Data keys live 60s, so a version key that expires and restarts at 0 cannot resurrect one.
      await this.redis.expire(key, VERSION_TTL_SECONDS);
    } catch (err) {
      this.logger.warn(`cache invalidate failed for room ${roomId}: ${(err as Error).message}`);
    }
  }
}
```

`RoomsService` dùng nó. Thứ tự trong `sendMessage` quan trọng: **ghi DB → `invalidate` → đẩy realtime → publish `message.created`**; `invalidate` nằm *sau* khi tin đã ở DB (để reader nào đọc sau khi version tăng chắc chắn thấy tin) và *trước* khi trả về (để người gửi luôn thấy tin của mình ở lần tải trang kế tiếp).

**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';
import { EventPublisher } from '../messaging/event.publisher';
import { buildMessageCreatedEvent, buildMessageReadEvent } from '../messaging/events';

@Injectable()
=======
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';
import { EventPublisher } from '../messaging/event.publisher';
import { MessagePageCache } from './message-page-cache';
import { buildMessageCreatedEvent, buildMessageReadEvent } from '../messaging/events';

@Injectable()
>>>>>>> REPLACE
<<<<<<< SEARCH
    private readonly prisma: PrismaService,
    @Inject(REDIS) private readonly redis: Redis,
    private readonly events: EventPublisher,
  ) {}

  async createRoom(userId: string, dto: CreateRoomDto): Promise<Room> {
=======
    private readonly prisma: PrismaService,
    @Inject(REDIS) private readonly redis: Redis,
    private readonly events: EventPublisher,
    private readonly pageCache: MessagePageCache,
  ) {}

  async createRoom(userId: string, dto: CreateRoomDto): Promise<Room> {
>>>>>>> REPLACE
<<<<<<< SEARCH
    const message = await this.prisma.message.create({
      data: { roomId, senderId: userId, content: dto.content },
    });
    await this.redis.publish('chat:message:new', JSON.stringify({ roomId, message }));
    await this.announceMessageCreated(message, correlationId);
    return message;
=======
    const message = await this.prisma.message.create({
      data: { roomId, senderId: userId, content: dto.content },
    });
    await this.pageCache.invalidate(roomId);
    await this.redis.publish('chat:message:new', JSON.stringify({ roomId, message }));
    await this.announceMessageCreated(message, correlationId);
    return message;
>>>>>>> REPLACE
<<<<<<< SEARCH
  ): Promise<{ items: Message[]; nextCursor: string | null }> {
    await this.assertMember(userId, roomId);

    const where: {
      roomId: string;
      OR?: Array<{ createdAt: { lt: Date } } | { createdAt: Date; id: { lt: string } }>;
=======
  ): Promise<{ items: Message[]; nextCursor: string | null }> {
    await this.assertMember(userId, roomId);

    const cacheable = !cursor && Number.isInteger(limit) && limit >= 1 && limit <= 50;
    if (!cacheable) {
      return this.queryMessages(roomId, cursor, limit);
    }

    const cached = await this.pageCache.lookup(roomId, limit);
    if ('hit' in cached) {
      return cached.hit;
    }
    const page = await this.queryMessages(roomId, cursor, limit);
    // Round-trip through JSON so a hit and a miss return identical bodies (dates as strings).
    const plain = JSON.parse(JSON.stringify(page)) as typeof page;
    await this.pageCache.store(cached.miss, plain);
    return plain;
  }

  private async queryMessages(
    roomId: string,
    cursor: string | undefined,
    limit: number,
  ): Promise<{ items: Message[]; nextCursor: string | null }> {
    const where: {
      roomId: string;
      OR?: Array<{ createdAt: { lt: Date } } | { createdAt: Date; id: { lt: string } }>;
>>>>>>> REPLACE
```

Đăng ký provider (`RoomsModule`) và khai báo thêm `MessagePageCache` ở hai spec dựng module thủ công — chúng tạo `RoomsService` nên cần đủ dependency:

**Sửa file** `src/rooms/rooms.module.ts`:

```edit file=src/rooms/rooms.module.ts
<<<<<<< SEARCH
import { AuthModule } from '../auth/auth.module';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { JwtOrInternalAuthGuard } from '../auth/jwt-or-internal-auth.guard';
import { RoomsService } from './rooms.service';
import { RoomsController } from './rooms.controller';
import { InternalController } from './internal.controller';
=======
import { AuthModule } from '../auth/auth.module';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { JwtOrInternalAuthGuard } from '../auth/jwt-or-internal-auth.guard';
import { MessagePageCache } from './message-page-cache';
import { RoomsService } from './rooms.service';
import { RoomsController } from './rooms.controller';
import { InternalController } from './internal.controller';
>>>>>>> REPLACE
<<<<<<< SEARCH
@Module({
  imports: [PassportModule, AuthModule],
  controllers: [RoomsController, InternalController],
  providers: [RoomsService, JwtAuthGuard, JwtOrInternalAuthGuard],
  exports: [RoomsService],
})
export class RoomsModule {}
=======
@Module({
  imports: [PassportModule, AuthModule],
  controllers: [RoomsController, InternalController],
  providers: [RoomsService, MessagePageCache, JwtAuthGuard, JwtOrInternalAuthGuard],
  exports: [RoomsService],
})
export class RoomsModule {}
>>>>>>> REPLACE
```
**Sửa file** `src/rooms/internal.controller.spec.ts`:

```edit file=src/rooms/internal.controller.spec.ts
<<<<<<< SEARCH
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { InternalController } from './internal.controller';
=======
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { MessagePageCache } from './message-page-cache';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { InternalController } from './internal.controller';
>>>>>>> REPLACE
<<<<<<< SEARCH
      controllers: [InternalController],
      providers: [
        RoomsService,
        PrismaService,
        InternalAuthGuard,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
=======
      controllers: [InternalController],
      providers: [
        RoomsService,
        MessagePageCache,
        PrismaService,
        InternalAuthGuard,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
>>>>>>> REPLACE
```
**Sửa file** `src/realtime/presence.controller.spec.ts`:

```edit file=src/realtime/presence.controller.spec.ts
<<<<<<< SEARCH
import { PresenceController } from './presence.controller';
import { PresenceService } from './presence.service';
import { MessagingModule } from '../messaging/messaging.module';
import { RoomsService } from '../rooms/rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
=======
import { PresenceController } from './presence.controller';
import { PresenceService } from './presence.service';
import { MessagingModule } from '../messaging/messaging.module';
import { MessagePageCache } from '../rooms/message-page-cache';
import { RoomsService } from '../rooms/rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
>>>>>>> REPLACE
<<<<<<< SEARCH
      controllers: [PresenceController],
      providers: [
        RoomsService,
        PrismaService,
        PresenceService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
=======
      controllers: [PresenceController],
      providers: [
        RoomsService,
        MessagePageCache,
        PrismaService,
        PresenceService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
>>>>>>> REPLACE
```

```bash run timeout=900 match="Tests:\s+\d+ passed"
npx jest src/rooms src/realtime && npx tsc --noEmit
```

### Bước 3 — Thử phá: đổi `INCR` thành `DEL` thì test race phải đỏ

Để chắc rằng test race **thật sự** kiểm điều ta tuyên bố, tạm thay `incr` bằng `del` (lệnh tự khôi phục file):

```bash run expect=fail match="Tests:.*failed"
bak="$(mktemp)"; cp src/rooms/message-page-cache.ts "$bak"
trap 'cp "$bak" src/rooms/message-page-cache.ts' EXIT
sed -i 's/this\.redis\.incr(key)/this.redis.del(key)/' src/rooms/message-page-cache.ts
grep -q 'redis.del(key)' src/rooms/message-page-cache.ts
npx jest src/rooms/message-page-cache
```

```bash run match="Tests:\s+\d+ passed"
grep -q 'redis.incr(key)' src/rooms/message-page-cache.ts && npx jest src/rooms/message-page-cache
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "feat(chat-service): cache-aside the first page of getMessages with versioned keys"
```

### ⚠ Lỗi hay gặp: dùng `DEL` để làm mất hiệu lực → reader chậm ghi lại trang cũ

- **Triệu chứng.** Hiếm và khó tái hiện: người dùng vừa gửi tin, tải lại trang đầu và **không thấy tin của mình** trong tối đa 60 giây (đến hết TTL). Test đơn luồng không bao giờ bắt được vì lỗi cần hai request đan xen.
- **Nguyên nhân gốc.** Ba bước không nguyên tử: *đọc DB → (writer chen vào ghi tin + `DEL`) → ghi cache*. Reader chậm ghi **trang cũ** vào đúng khoá mà mọi người sẽ đọc, sau khi writer đã xoá. `DEL` không biết ai đang cầm dữ liệu cũ.
- **Các phương án.**
  - **A. `DEL` đơn thuần.** Đơn giản, nhưng có race ở trên. Loại.
  - **B. Write-through** (ghi cả cache khi ghi DB). Có hai nguồn sự thật phải giữ khớp, và trang đầu phụ thuộc `limit` nên không có một "trang" duy nhất để ghi. Loại.
  - **C. Khoá có version theo phòng + vé khoá lúc `lookup`** (chọn): invalidate bằng `INCR`; reader chậm ghi vào khoá version cũ — không bao giờ được đọc lại. Chi phí: thêm một lệnh `GET` version mỗi lần đọc và vài khoá mồ côi hết hạn sau 60 giây.
  - **D. Khoá phân tán/`WATCH`/Lua** để làm đọc–ghi nguyên tử. Đúng nhưng nặng, thêm chỗ hỏng cho một tối ưu hoá.
- **Chọn gì & vì sao.** **C**: chặn race **bằng cấu trúc khoá**, không cần khoá phân tán; hit/miss thêm đúng một round-trip Redis. Đánh đổi: khoá mồ côi (tự dọn bằng TTL).
- **Cách sửa.** Toàn bộ `message-page-cache.ts` ở Bước 2 (đặc biệt `lookup` trả vé và `invalidate` dùng `INCR`) và lời gọi `invalidate` trong `sendMessage`.
- **Cách kiểm chứng.** Test `never serves a page stored before an invalidation (stale-writer race)`; và bước "thử phá" ở trên (đổi sang `DEL` thì đỏ).

---

## Task 14: Củng cố cache — chặn thời gian chờ Redis và không để lỗi Redis làm hỏng việc gửi tin

**Mục tiêu.** Hai lỗ hổng cùng một nguyên tắc ("cache và đẩy realtime là tối ưu, **không bao giờ** làm hỏng việc gửi tin"): (1) mỗi lệnh Redis của cache bị **giới hạn 250 ms**; (2) `redis.publish('chat:message:new', …)` trong `sendMessage` được bọc `try/catch`. **Vì sao ở lúc này:** cache đã hoạt động (Task 13); review nhận ra nó chỉ xử lý được Redis "báo lỗi", chưa xử lý Redis "im lặng".

**File:** Sửa `src/rooms/message-page-cache.ts`, `src/rooms/message-page-cache.spec.ts`, `src/rooms/rooms.service.ts`, `src/rooms/rooms.service.spec.ts`.

### Bước 1 — Test trước (RED)

Ba nhóm test mới:

- **Từng lệnh hỏng riêng lẻ** (`get`, `set`, `incr`, `expire` — dùng Redis thật và chỉ làm *một* lệnh ném lỗi): không ném ra ngoài, và trạng thái đúng như mong đợi (ví dụ `expire` lỗi thì version **đã** tăng nên trang cũ vẫn không được phục vụ). Một test chỉ kiểm "Redis chết hẳn" có thể xanh trong khi chỉ riêng `expire` lỗi vẫn làm hỏng request.
- **Redis treo** (`get`/`incr` không bao giờ trả lời): `lookup` và `invalidate` phải xong trong < 1 giây. Dùng đối tượng giả `{ get: never }` — đây là *tiêm lỗi có chủ đích*: Redis thật không thể được ép "im lặng" đúng một lệnh.
- **`redis.publish` hỏng**: `sendMessage` vẫn trả tin đã lưu và tin có trong DB.

**Sửa file** `src/rooms/message-page-cache.spec.ts`:

```edit file=src/rooms/message-page-cache.spec.ts
<<<<<<< SEARCH
import { randomUUID } from 'crypto';
import Redis from 'ioredis';
import { cleanRedis } from '../../test/redis-cleanup';
import { MessagePage, MessagePageCache } from './message-page-cache';

function pageOf(content: string): MessagePage {
  return {
=======
import { randomUUID } from 'crypto';
import { Logger } from '@nestjs/common';
import Redis from 'ioredis';
import { cleanRedis } from '../../test/redis-cleanup';
import { CACHE_REDIS_TIMEOUT_MS, MessagePage, MessagePageCache } from './message-page-cache';

function pageOf(content: string): MessagePage {
  return {
>>>>>>> REPLACE
<<<<<<< SEARCH
      await expect(broken.invalidate('room')).resolves.toBeUndefined();
    });
  });
});
=======
      await expect(broken.invalidate('room')).resolves.toBeUndefined();
    });
  });

  describe('single failing command (real Redis)', () => {
    let warn: jest.SpyInstance;
    beforeEach(() => {
      warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation();
    });
    afterEach(() => {
      jest.restoreAllMocks();
    });

    it('get failing: lookup returns a miss and store is a no-op', async () => {
      const roomId = randomUUID();
      jest.spyOn(redis, 'get').mockRejectedValue(new Error('boom'));
      const result = await cache.lookup(roomId, 20);
      if (!('miss' in result)) throw new Error('expected miss');
      await cache.store(result.miss, pageOf('x'));
      jest.restoreAllMocks();
      expect(await redis.keys(`chat:msgs:${roomId}:*`)).toEqual([]);
      expect(warn).toHaveBeenCalled();
    });

    it('set failing: store does not throw and the next lookup misses', async () => {
      const roomId = randomUUID();
      const first = await cache.lookup(roomId, 20);
      if (!('miss' in first)) throw new Error('expected miss');
      jest.spyOn(redis, 'set').mockRejectedValue(new Error('boom'));
      await expect(cache.store(first.miss, pageOf('x'))).resolves.toBeUndefined();
      jest.restoreAllMocks();
      expect(await cache.lookup(roomId, 20)).toHaveProperty('miss');
    });

    it('incr failing: invalidate does not throw and the version is unchanged', async () => {
      const roomId = randomUUID();
      jest.spyOn(redis, 'incr').mockRejectedValue(new Error('boom'));
      await expect(cache.invalidate(roomId)).resolves.toBeUndefined();
      jest.restoreAllMocks();
      expect(await redis.get(`chat:msgs:ver:${roomId}`)).toBeNull();
    });

    it('expire failing: invalidate does not throw and the version WAS bumped', async () => {
      const roomId = randomUUID();
      const reader = await cache.lookup(roomId, 20);
      if (!('miss' in reader)) throw new Error('expected miss');
      jest.spyOn(redis, 'expire').mockRejectedValue(new Error('boom'));
      await expect(cache.invalidate(roomId)).resolves.toBeUndefined();
      jest.restoreAllMocks();
      expect(await redis.get(`chat:msgs:ver:${roomId}`)).toBe('1');
      await cache.store(reader.miss, pageOf('stale'));
      expect(await cache.lookup(roomId, 20)).toHaveProperty('miss');
    });
  });

  describe('hung Redis', () => {
    beforeEach(() => {
      jest.spyOn(Logger.prototype, 'warn').mockImplementation();
    });
    afterEach(() => {
      jest.restoreAllMocks();
    });
    const never = () => new Promise<never>(() => undefined);

    it('exports a 250 ms timeout', () => {
      expect(CACHE_REDIS_TIMEOUT_MS).toBe(250);
    });

    it('lookup resolves to a miss quickly when get never resolves', async () => {
      const hung = new MessagePageCache({ get: never } as unknown as Redis);
      const started = Date.now();
      const result = await hung.lookup('room', 20);
      expect(Date.now() - started).toBeLessThan(1000);
      expect(result).toHaveProperty('miss');
    });

    it('invalidate resolves quickly when incr never resolves', async () => {
      const hung = new MessagePageCache({ incr: never, expire: never } as unknown as Redis);
      const started = Date.now();
      await expect(hung.invalidate('room')).resolves.toBeUndefined();
      expect(Date.now() - started).toBeLessThan(1000);
    });
  });
});
>>>>>>> REPLACE
```
**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
        expect(dataKeys).toEqual([`chat:msgs:${room.id}:v0:first:20`]);
      });

      it('keeps getMessages and sendMessage working when Redis commands fail', async () => {
        const user = await createUser('cachefail@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'Down' });
=======
        expect(dataKeys).toEqual([`chat:msgs:${room.id}:v0:first:20`]);
      });

      it('getMessages falls back to the DB page when only get fails', async () => {
        const user = await createUser('getfail@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'GetFail' });
        await seedMessages(room.id, user.id, 2, Date.now() - 60_000);
        const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation();
        const spy = jest.spyOn(redisClient, 'get').mockRejectedValue(new Error('boom'));
        try {
          const page = await roomsService.getMessages(user.id, room.id);
          expect(page.items.map((m) => m.content)).toEqual(['message-0', 'message-1']);
        } finally {
          spy.mockRestore();
          warn.mockRestore();
        }
      });

      it('sendMessage still succeeds when only incr fails', async () => {
        const user = await createUser('incrfail@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'IncrFail' });
        const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation();
        const spy = jest.spyOn(redisClient, 'incr').mockRejectedValue(new Error('boom'));
        try {
          const sent = await roomsService.sendMessage(user.id, room.id, { content: 'ok' });
          expect(sent.content).toBe('ok');
        } finally {
          spy.mockRestore();
          warn.mockRestore();
        }
      });

      it('keeps getMessages and sendMessage working when Redis commands fail', async () => {
        const user = await createUser('cachefail@example.com');
        const room = await roomsService.createRoom(user.id, { name: 'Down' });
>>>>>>> REPLACE
<<<<<<< SEARCH
        const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation();

        const reject = () => Promise.reject(new Error('redis down'));
        const spies = (['get', 'incr', 'set', 'expire'] as const).map((cmd) =>
          jest.spyOn(redisClient, cmd).mockImplementation(reject as never),
        );
        try {
=======
        const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation();

        const reject = () => Promise.reject(new Error('redis down'));
        const spies = (['get', 'incr', 'set', 'expire', 'publish'] as const).map((cmd) =>
          jest.spyOn(redisClient, cmd).mockImplementation(reject as never),
        );
        try {
>>>>>>> REPLACE
<<<<<<< SEARCH
          expect(before.items).toHaveLength(2);

          const sent = await roomsService.sendMessage(user.id, room.id, { content: 'still ok' });
          const after = await roomsService.getMessages(user.id, room.id);
          expect(after.items[after.items.length - 1].id).toBe(sent.id);
        } finally {
=======
          expect(before.items).toHaveLength(2);

          const sent = await roomsService.sendMessage(user.id, room.id, { content: 'still ok' });
          expect(sent.content).toBe('still ok');
          expect(await prisma.message.findUnique({ where: { id: sent.id } })).not.toBeNull();
          const after = await roomsService.getMessages(user.id, room.id);
          expect(after.items[after.items.length - 1].id).toBe(sent.id);
        } finally {
>>>>>>> REPLACE
```

```bash run expect=fail match="has no exported member 'CACHE_REDIS_TIMEOUT_MS'"
npx jest src/rooms/message-page-cache
```

Đỏ vì chưa có hằng `CACHE_REDIS_TIMEOUT_MS` (và chưa có cơ chế timeout). Phần `sendMessage` đỏ ở một lệnh riêng:

```bash run expect=fail match="Tests:.*failed"
npx jest src/rooms/rooms.service
```

Đỏ vì `redis.publish` chưa được bảo vệ nên lỗi của nó thành lỗi của `sendMessage`.

### Bước 2 — Sửa (GREEN)

Bốn câu hỏi cho `withTimeout`:

1. **Nghĩa là gì:** đua mỗi lệnh Redis với một đồng hồ 250 ms (`Promise.race`); đồng hồ thắng thì coi như lỗi.
2. **Vì sao cần:** một Redis **treo** (không chết hẳn, chỉ không trả lời) khiến lệnh chờ vô hạn *và không có lỗi để bắt* — mọi `try/catch` ở Task 13 vô dụng, và `getMessages`/`sendMessage` treo theo. Ngay cả khi Redis chết hẳn, ioredis xếp lệnh vào hàng đợi chờ kết nối lại và chỉ báo lỗi sau vài lần thử (client chung cấu hình `maxRetriesPerRequest: 3`), nên lệnh không báo lỗi ngay mà có thể chờ nhiều giây.
3. **Vì sao chọn cách này:** 250 ms là mức chặn trên chấp nhận được cho một lệnh cache (một lần lookup có tối đa hai lệnh). Không dùng `maxRetriesPerRequest` hay `commandTimeout` của client Redis chung vì client này dùng chung cho cả pub/sub và presence — ta chỉ muốn siết **đường cache**.
4. **Hoạt động:** `Promise.race([lệnh, timeout])`, và `clearTimeout` trong `finally` để không để timer sống rò sau khi lệnh xong. **Lưu ý trung thực:** `Promise.race` *không huỷ* lệnh đang bay; nó chỉ ngừng chờ. Kết quả muộn của lệnh bị bỏ.

Ngoài ra `invalidate` có comment về chặn trên của sai lệch: nếu `INCR` lỗi thì trang cũ tồn tại tối đa 60 giây (TTL khoá dữ liệu); ta chấp nhận, **không** retry.

**Sửa file** `src/rooms/message-page-cache.ts`:

```edit file=src/rooms/message-page-cache.ts
<<<<<<< SEARCH
/** Opaque handle from a cache miss; carries the versioned key the page must be stored under. */
export type CacheTicket = { readonly key: string | null };

const PAGE_TTL_SECONDS = 60;
const VERSION_TTL_SECONDS = 24 * 60 * 60;

=======
/** Opaque handle from a cache miss; carries the versioned key the page must be stored under. */
export type CacheTicket = { readonly key: string | null };

/** Upper bound on any single cache Redis call, so a dead or hung Redis never stalls requests. */
export const CACHE_REDIS_TIMEOUT_MS = 250;

const PAGE_TTL_SECONDS = 60;
const VERSION_TTL_SECONDS = 24 * 60 * 60;

>>>>>>> REPLACE
<<<<<<< SEARCH

  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  private versionKey(roomId: string): string {
    return `chat:msgs:ver:${roomId}`;
  }

  async lookup(roomId: string, limit: number): Promise<{ hit: MessagePage } | { miss: CacheTicket }> {
    try {
      const version = (await this.redis.get(this.versionKey(roomId))) ?? '0';
      const key = `chat:msgs:${roomId}:v${version}:first:${limit}`;
      const raw = await this.redis.get(key);
      if (raw !== null) {
        return { hit: JSON.parse(raw) as MessagePage };
      }
=======

  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  private async withTimeout<T>(call: Promise<T>): Promise<T> {
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(
        () => reject(new Error(`redis call timed out after ${CACHE_REDIS_TIMEOUT_MS}ms`)),
        CACHE_REDIS_TIMEOUT_MS,
      );
    });
    try {
      return await Promise.race([call, timeout]);
    } finally {
      clearTimeout(timer);
    }
  }

  private versionKey(roomId: string): string {
    return `chat:msgs:ver:${roomId}`;
  }

  async lookup(roomId: string, limit: number): Promise<{ hit: MessagePage } | { miss: CacheTicket }> {
    try {
      const version = (await this.withTimeout(this.redis.get(this.versionKey(roomId)))) ?? '0';
      const key = `chat:msgs:${roomId}:v${version}:first:${limit}`;
      const raw = await this.withTimeout(this.redis.get(key));
      if (raw !== null) {
        return { hit: JSON.parse(raw) as MessagePage };
      }
>>>>>>> REPLACE
<<<<<<< SEARCH
  async store(ticket: CacheTicket, page: MessagePage): Promise<void> {
    if (ticket.key === null) return;
    try {
      await this.redis.set(ticket.key, JSON.stringify(page), 'EX', PAGE_TTL_SECONDS);
    } catch (err) {
      this.logger.warn(`cache store failed for ${ticket.key}: ${(err as Error).message}`);
    }
  }

  async invalidate(roomId: string): Promise<void> {
    const key = this.versionKey(roomId);
    try {
      await this.redis.incr(key);
      // Data keys live 60s, so a version key that expires and restarts at 0 cannot resurrect one.
      await this.redis.expire(key, VERSION_TTL_SECONDS);
    } catch (err) {
      this.logger.warn(`cache invalidate failed for room ${roomId}: ${(err as Error).message}`);
    }
=======
  async store(ticket: CacheTicket, page: MessagePage): Promise<void> {
    if (ticket.key === null) return;
    try {
      await this.withTimeout(
        this.redis.set(ticket.key, JSON.stringify(page), 'EX', PAGE_TTL_SECONDS),
      );
    } catch (err) {
      this.logger.warn(`cache store failed for ${ticket.key}: ${(err as Error).message}`);
    }
  }

  /**
   * If INCR fails (or times out) the page may be stale for up to the 60 s data-key TTL, which is
   * the upper bound of staleness; the failure is logged and deliberately not retried.
   */
  async invalidate(roomId: string): Promise<void> {
    const key = this.versionKey(roomId);
    try {
      await this.withTimeout(this.redis.incr(key));
      // Data keys live 60s, so a version key that expires and restarts at 0 cannot resurrect one.
      await this.withTimeout(this.redis.expire(key, VERSION_TTL_SECONDS));
    } catch (err) {
      this.logger.warn(`cache invalidate failed for room ${roomId}: ${(err as Error).message}`);
    }
>>>>>>> REPLACE
```
**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
      data: { roomId, senderId: userId, content: dto.content },
    });
    await this.pageCache.invalidate(roomId);
    await this.redis.publish('chat:message:new', JSON.stringify({ roomId, message }));
    await this.announceMessageCreated(message, correlationId);
    return message;
  }
=======
      data: { roomId, senderId: userId, content: dto.content },
    });
    await this.pageCache.invalidate(roomId);
    try {
      await this.redis.publish('chat:message:new', JSON.stringify({ roomId, message }));
    } catch (err) {
      this.logger.warn(`could not publish chat:message:new for room ${roomId}: ${(err as Error).message}`);
    }
    await this.announceMessageCreated(message, correlationId);
    return message;
  }
>>>>>>> REPLACE
```

```bash run timeout=900 match="Tests:\s+\d+ passed"
npx jest src/rooms src/realtime && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix(chat-service): bound cache Redis latency and never fail send on Redis errors"
```

### ⚠ Lỗi hay gặp 1: Redis chậm/treo kéo theo mọi request đọc và gửi tin

- **Triệu chứng.** Khi Redis phản hồi chậm hoặc ngừng trả lời, `GET /rooms/:id/messages` và `POST /rooms/:id/messages` **treo** (không lỗi, không log) cho đến khi client bỏ cuộc. Mọi `try/catch` của cache không được kích hoạt.
- **Nguyên nhân gốc.** `await redis.get(...)` chỉ ném lỗi khi Redis *báo* lỗi. Một lệnh không bao giờ được trả lời (mạng treo, Redis bận, kết nối đang chờ nối lại) thì promise không bao giờ settle. Cache vì thế biến từ "tối ưu" thành "điểm chết duy nhất" của đường đọc.
- **Các phương án.**
  - **A. `Promise.race` với timeout riêng cho đường cache** (chọn). Chỉ siết đúng chỗ cần; không đổi cấu hình client dùng chung.
  - **B. `commandTimeout` trong cấu hình ioredis.** Một chỗ cấu hình, nhưng áp lên *mọi* lệnh của client dùng chung (pub/sub, presence…) và đổi hành vi của cả hệ thống.
  - **C. Circuit breaker** (ngắt hẳn cache sau N lỗi liên tiếp). Tốt khi Redis chết lâu, nhưng thêm trạng thái và ngưỡng phải tinh chỉnh — vượt nhu cầu hiện tại.
- **Chọn gì & vì sao.** **A** vì tác động nhỏ nhất và kiểm chứng được bằng test ngắn; ghi rõ 250 ms bằng hằng `CACHE_REDIS_TIMEOUT_MS`. Đánh đổi: cache bỏ lỡ khi Redis chỉ *chậm* hơn 250 ms (đúng ý — chậm hơn DB thì không đáng cache). Smoke ở Task 16 phải **poll** vì lần đọc đầu có thể bỏ lỡ bước ghi cache vì lý do này.
- **Cách sửa.** `withTimeout` và việc bọc mọi lệnh Redis của `MessagePageCache` (Bước 2).
- **Cách kiểm chứng.** `hung Redis` ở spec: `lookup` và `invalidate` xong < 1 giây khi `get`/`incr` không trả lời; `exports a 250 ms timeout` ghim hằng số.

### ⚠ Lỗi hay gặp 2: `redis.publish` ném lỗi làm hỏng việc gửi một tin **đã được lưu**

- **Triệu chứng.** Redis lỗi ngay sau khi tin đã `INSERT` vào Postgres: `POST /rooms/:id/messages` trả **500**, nhưng tin **đã nằm trong DB**. Người dùng bấm gửi lại → **tin bị trùng**.
- **Nguyên nhân gốc.** `sendMessage` làm tuần tự *ghi DB → invalidate → `await redis.publish(...)` → publish event*. `redis.publish` (đẩy realtime tới socket) không có `try/catch`; lỗi của nó lan ra thành lỗi của cả request dù phần quan trọng (lưu tin) đã xong.
- **Các phương án.**
  - **A. Bọc `try/catch` quanh `redis.publish`, log `warn`, đi tiếp** (chọn).
  - **B. Bỏ `await` (fire-and-forget).** Không chặn gửi tin nhưng lỗi bị bỏ lơ hoàn toàn (không log) và có thể thành *unhandled rejection*.
  - **C. Đưa việc đẩy realtime vào hàng đợi/outbox** để bảo đảm giao. Đúng về dài hạn, nhưng ngoài phạm vi (xem Giới hạn đã biết).
- **Chọn gì & vì sao.** **A**: tin đã lưu thì request **phải** thành công; đẩy realtime là best-effort. Đánh đổi chấp nhận: khi Redis chết, người nhận không nhận realtime tức thời — tin vẫn có trong DB và hiện ở lần tải kế tiếp.
- **Cách sửa.** `try { await this.redis.publish(...) } catch (err) { this.logger.warn(...) }` trong `sendMessage` (khối `edit` ở Bước 2).
- **Cách kiểm chứng.** Test `keeps getMessages and sendMessage working when Redis commands fail` được mở rộng thêm lệnh `publish`, và khẳng định tin **có trong DB**; test `sendMessage still succeeds when only incr fails`.

---
## Task 15: Củng cố sau review cuối — chống XSS ở `highlight`, chặn thời gian chờ ES, ghim emoji

**Mục tiêu.** Một lỗi **Important** (XSS qua `highlight`) và ba việc nhỏ đi cùng: `requestTimeout` cho client Elasticsearch, test ghim việc index tin dài nhiều emoji, và các ghi chú bắt buộc (hành vi của cache, tác động lên analytics). **Vì sao ở lúc này:** đây là những gì **review toàn phase** (nhìn cả hệ thống một lượt, sau khi mọi task đã xanh) mới thấy. Review từng task không bắt được lỗi XSS vì nó chỉ lộ ra khi nhìn *dữ liệu đi hết đường*: nội dung tin → Elasticsearch → `highlight` → client.

**File:** Sửa `search-service/src/search/message-index.ts`, `message-index.spec.ts`, `search-service/src/consumer/search.consumer.spec.ts`, `search-service/src/app.module.ts`, `src/rooms/message-page-cache.ts`, `src/rooms/rooms.service.ts`.

### Bước 1 — Test trước (RED)

Hai test mới:

1. `message-index.spec.ts` — tin `'<b>hi</b> hello'`; tìm `hello`; **mong đợi** `highlight` chứa `&lt;b&gt;` và `<em>hello</em>` và **không** chứa `<b>` (HTML của người dùng bị vô hiệu, chỉ thẻ `<em>` do ES thêm là sống).
2. `search.consumer.spec.ts` — tin 4000 code point gồm `zebrafinch` và 3989 emoji `😀` đi qua RabbitMQ thật vào ES thật, rồi tìm được `zebrafinch`. Đây là test **khoá hành vi** (xanh ngay): chat-service cắt nội dung bằng `Array.from(...)` ở 4000 *code point*, mỗi emoji chiếm 2 đơn vị UTF-16, nên chuỗi dài tới ~8000 đơn vị — ta ghim rằng đường index không bị giới hạn nào cắt hay làm hỏng.

**Sửa file** `search-service/src/search/message-index.spec.ts`:

```edit file=search-service/src/search/message-index.spec.ts
<<<<<<< SEARCH
    }
  });

  it('isolates rooms', async () => {
    await seed(msg({ messageId: 'a1' }), msg({ messageId: 'b1', roomId: 'B' }));
    const r = await index.search({ roomId: 'A', q: 'xin chào', limit: 10 });
=======
    }
  });

  it('returns HTML-encoded highlight fragments so message markup cannot execute', async () => {
    await seed(msg({ messageId: 'm1', content: '<b>hi</b> hello' }));
    const r = await index.search({ roomId: 'A', q: 'hello', limit: 10 });
    const fragments = r.items[0].highlight.join(' ');
    expect(fragments).toContain('&lt;b&gt;');
    expect(fragments).toContain('<em>hello</em>');
    expect(fragments).not.toContain('<b>');
  });

  it('isolates rooms', async () => {
    await seed(msg({ messageId: 'a1' }), msg({ messageId: 'b1', roomId: 'B' }));
    const r = await index.search({ roomId: 'A', q: 'xin chào', limit: 10 });
>>>>>>> REPLACE
```
**Sửa file** `search-service/src/consumer/search.consumer.spec.ts`:

```edit file=search-service/src/consumer/search.consumer.spec.ts
<<<<<<< SEARCH
    expect((await search('budget'))[0]).toMatchObject({ messageId: 'm1', roomId: 'room-1', senderId: 'sender-1' });
  });

  it('indexes a message in a room with no recipients', async () => {
    h = await createHarness();
    await h.publish(createdEvent({ messageId: 'solo', content: 'note to self', recipientIds: [] }));
=======
    expect((await search('budget'))[0]).toMatchObject({ messageId: 'm1', roomId: 'room-1', senderId: 'sender-1' });
  });

  it('indexes a 4000-code-point emoji message and finds a word inside it', async () => {
    h = await createHarness();
    // chat-service cuts content to 4000 code points before publishing; non-BMP chars are 2 UTF-16 units.
    const content = `zebrafinch ${'\u{1F600}'.repeat(3989)}`;
    expect(Array.from(content)).toHaveLength(4000);
    await h.publish(createdEvent({ messageId: 'emoji', content }));

    await waitFor(async () => (await search('zebrafinch')).length === 1);
    expect((await search('zebrafinch'))[0]).toMatchObject({ messageId: 'emoji', roomId: 'room-1' });
  });

  it('indexes a message in a room with no recipients', async () => {
    h = await createHarness();
    await h.publish(createdEvent({ messageId: 'solo', content: 'note to self', recipientIds: [] }));
>>>>>>> REPLACE
```

```bash run cwd=search-service expect=fail match="Tests:\s+1 failed"
npx jest src/search/message-index
```

Đỏ đúng một test (highlight): ES mặc định trả nội dung gốc **không escape** xen thẻ `<em>`.

### Bước 2 — Sửa (GREEN)

Ba chỗ code và hai chỗ comment:

- `message-index.ts`: `highlight: { encoder: 'html', fields: { content: {} } }`.
- `app.module.ts`: client ES có `requestTimeout: 5000` (hằng `ES_REQUEST_TIMEOUT_MS`).
- `message-page-cache.ts`, `rooms.service.ts`: chỉ **comment** — ghi rõ điều có thật nhưng dễ bị hiểu nhầm (xem hộp ⚠ thứ ba).

**Sửa file** `search-service/src/search/message-index.ts`:

```edit file=search-service/src/search/message-index.ts
<<<<<<< SEARCH
          { messageId: 'desc' },
        ],
        ...(searchAfter ? { search_after: searchAfter as (number | string)[] } : {}),
        highlight: { fields: { content: {} } },
      });
    } catch (err) {
      // Defensive: a cursor the codec accepts but Elasticsearch refuses as search_after.
=======
          { messageId: 'desc' },
        ],
        ...(searchAfter ? { search_after: searchAfter as (number | string)[] } : {}),
        // `highlight` is HTML-safe (encoded, only <em> is added) while `content` is plain text.
        highlight: { encoder: 'html', fields: { content: {} } },
      });
    } catch (err) {
      // Defensive: a cursor the codec accepts but Elasticsearch refuses as search_after.
>>>>>>> REPLACE
```
**Sửa file** `search-service/src/app.module.ts`:

```edit file=search-service/src/app.module.ts
<<<<<<< SEARCH
import { MembershipGuard } from './chat/membership.guard';
import { SearchController } from './search/search.controller';

@Module({
  imports: [ConfigModule, AuthModule],
  controllers: [SearchController],
=======
import { MembershipGuard } from './chat/membership.guard';
import { SearchController } from './search/search.controller';

// Bounds a hung Elasticsearch so it cannot hold a search request or startup ensureIndex for 30 s.
const ES_REQUEST_TIMEOUT_MS = 5000;

@Module({
  imports: [ConfigModule, AuthModule],
  controllers: [SearchController],
>>>>>>> REPLACE
<<<<<<< SEARCH
      provide: ES_CLIENT,
      inject: [CONFIG],
      // No client-side retries: the retry queue is the single, bounded retry mechanism.
      useFactory: (c: SearchConfig) => new Client({ node: c.esUrl, maxRetries: 0 }),
    },
    {
      provide: MessageIndex,
=======
      provide: ES_CLIENT,
      inject: [CONFIG],
      // No client-side retries: the retry queue is the single, bounded retry mechanism.
      useFactory: (c: SearchConfig) => new Client({ node: c.esUrl, maxRetries: 0, requestTimeout: ES_REQUEST_TIMEOUT_MS }),
    },
    {
      provide: MessageIndex,
>>>>>>> REPLACE
```
**Sửa file** `src/rooms/message-page-cache.ts`:

```edit file=src/rooms/message-page-cache.ts
<<<<<<< SEARCH
    const key = this.versionKey(roomId);
    try {
      await this.withTimeout(this.redis.incr(key));
      // Data keys live 60s, so a version key that expires and restarts at 0 cannot resurrect one.
      await this.withTimeout(this.redis.expire(key, VERSION_TTL_SECONDS));
    } catch (err) {
      this.logger.warn(`cache invalidate failed for room ${roomId}: ${(err as Error).message}`);
=======
    const key = this.versionKey(roomId);
    try {
      await this.withTimeout(this.redis.incr(key));
      // Under TTL expiry alone a version key that restarts at 0 cannot resurrect an old page (data
      // keys live 60s). Redis evicting the version key (eviction policy) while data keys from the
      // last 60s are still alive could.
      await this.withTimeout(this.redis.expire(key, VERSION_TTL_SECONDS));
    } catch (err) {
      this.logger.warn(`cache invalidate failed for room ${roomId}: ${(err as Error).message}`);
>>>>>>> REPLACE
```
**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
      return this.queryMessages(roomId, cursor, limit);
    }

    const cached = await this.pageCache.lookup(roomId, limit);
    if ('hit' in cached) {
      return cached.hit;
=======
      return this.queryMessages(roomId, cursor, limit);
    }

    // On both the hit and the miss path the returned page is the JSON round-tripped copy, so
    // createdAt is a string at runtime although typed Message[]; the only caller
    // (rooms.controller.ts) serialises it straight to HTTP.
    const cached = await this.pageCache.lookup(roomId, limit);
    if ('hit' in cached) {
      return cached.hit;
>>>>>>> REPLACE
```

```bash run cwd=search-service timeout=900 match="Tests:\s+\d+ passed"
npx jest src && npx tsc --noEmit
```

```bash run timeout=600 match="Tests:\s+\d+ passed"
npx jest src/rooms && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix(search): encode highlight HTML, bound ES request time, pin emoji indexing, document analytics impact"
```

### ⚠ Lỗi hay gặp 1 (Important): `highlight` trả HTML của người gửi → XSS

- **Triệu chứng.** Một người gửi tin `<img src=x onerror=alert(document.cookie)> hello`. Người khác tìm `hello`; response chứa `highlight: ["<img src=x onerror=alert(document.cookie)> <em>hello</em>"]`. Client hiển thị fragment này bằng `innerHTML` (cách tự nhiên để hiện thẻ `<em>` làm nổi từ khoá) thì **mã JavaScript của kẻ gửi chạy trong trình duyệt người xem**. Test đơn vị của từng task đều xanh vì không test nào đặt HTML vào nội dung rồi kiểm `highlight`.
- **Nguyên nhân gốc.** Bộ highlight của ES mặc định (`encoder: 'default'`) **giữ nguyên** văn bản gốc và chỉ chèn `<em>…</em>` quanh từ khớp. Nội dung tin nhắn là *dữ liệu do người dùng kiểm soát*; trộn thẻ do ES chèn với HTML do người dùng viết trong **một** chuỗi khiến client không thể phân biệt thẻ nào đáng tin.
- **Các phương án.**
  - **A. Để client tự escape** trước khi hiển thị. Dễ quên, và phải làm đúng ở mọi client (web, mobile, desktop). Loại.
  - **B. `highlight.encoder: 'html'`** (chọn): ES escape HTML trong nội dung **trước** khi chèn `<em>`; kết quả an toàn để hiển thị bằng `innerHTML`.
  - **C. Bỏ highlight, chỉ trả `content`** (client tự tô). Không có XSS ở tầng server, nhưng mất tính năng và client phải tự tìm từ khớp (nhất là khi `asciifolding` làm "chao" khớp "chào" — client không biết).
  - **D. Tự viết hàm sanitize ở search-service.** Dễ sai (HTML phức tạp) và không cần thiết khi ES có sẵn tuỳ chọn.
- **Chọn gì & vì sao.** **B**: một dòng, do chính công cụ sinh ra fragment bảo đảm. Hợp đồng sau sửa: `highlight` là **HTML an toàn** (chỉ có `<em>` do ES thêm), còn `content` là **văn bản thuần** (client phải hiển thị bằng `textContent`, không phải `innerHTML`). Điều này nên được ghi vào tài liệu API.
- **Cách sửa.** Khối `edit` của `message-index.ts` ở Bước 2.
- **Cách kiểm chứng.** Test `returns HTML-encoded highlight fragments so message markup cannot execute` (đỏ trước, xanh sau).

### ⚠ Lỗi hay gặp 2: ES treo giữ request tìm kiếm (và bước khởi động) tới 30 giây

- **Triệu chứng.** Khi Elasticsearch nhận kết nối nhưng không trả lời, `GET /search` treo rất lâu rồi mới 503; hoặc `ensureIndex` lúc khởi động làm service "đứng hình" gần nửa phút.
- **Nguyên nhân gốc.** Client `@elastic/elasticsearch` có `requestTimeout` mặc định **30 giây** (theo ghi chú trong commit sửa). Ta đã đặt `maxRetries: 0` (Task 7: cơ chế retry duy nhất là hàng đợi) nhưng chưa đặt trần thời gian.
- **Các phương án.** **A.** `requestTimeout: 5000` ở client (chọn) — một dòng, áp cho mọi lệnh. **B.** Timeout riêng cho từng lời gọi `search`/`index` — chi tiết hơn nhưng lặp lại và dễ sót. **C.** Để mặc định 30 giây — người dùng chờ lâu; consumer giữ message chưa ack lâu gây kẹt `prefetch`.
- **Chọn gì & vì sao.** **A**: 5 giây đủ rộng cho một truy vấn bình thường mà vẫn đủ ngắn để lỗi lộ ra → 503 (tìm kiếm) hoặc retry (consumer). Đánh đổi: truy vấn nặng thật sự chậm hơn 5 giây cũng bị cắt.
- **Cách sửa.** Hằng `ES_REQUEST_TIMEOUT_MS = 5000` và tuỳ chọn `requestTimeout` ở `app.module.ts`.
- **Cách kiểm chứng.** **Không có test tự động** cho trần thời gian này (cần ES giả "treo"). Kiểm bằng đọc mã; test 503 hiện có chỉ chứng minh rằng lỗi ES → 503. Ghi vào *Giới hạn đã biết*.

### ⚠ Lỗi hay gặp 3: hai ghi chú ngăn hiểu nhầm hành vi có thật

- **Triệu chứng.** (a) Người đọc `getMessages` thấy kiểu trả về `Message[]` nên tin `createdAt` là `Date`, nhưng thực tế là **chuỗi** (đường miss cũng đi qua `JSON.parse(JSON.stringify(...))`). (b) Người đọc comment ở `invalidate` ("khoá version hết hạn rồi bắt đầu từ 0 không hồi sinh trang cũ") hiểu rằng *mọi* cách mất khoá version đều an toàn — không đúng khi Redis **đẩy khoá ra khỏi bộ nhớ** (eviction).
- **Nguyên nhân gốc.** Mã đúng, nhưng comment gốc nói thiếu: (a) thiếu cảnh báo về kiểu; (b) chỉ nói tới hết hạn TTL.
- **Các phương án.** **A.** Chỉ sửa comment (chọn). **B.** Đổi kiểu trả về cho khớp thực tế (`Serialized<Message>`) — đúng hơn nhưng lan rộng sang controller và test. **C.** Bỏ round-trip JSON ở đường miss — quay lại lỗi "hit và miss khác hình dạng".
- **Chọn gì & vì sao.** **A**: không đổi hành vi, chỉ ghi lại sự thật: nếu Redis đẩy mất khoá `chat:msgs:ver:{room}` trong khi khoá dữ liệu 60 giây gần nhất còn sống thì version quay về 0 và **có thể** gặp lại một khoá cũ `…:v0:…`; chặn trên của sai lệch vẫn là 60 giây. Đây cũng là lý do `maxmemory-policy` của Redis dùng cho cache cần được chọn có chủ đích.
- **Cách sửa.** Hai khối `edit` chỉ chứa comment (`message-page-cache.ts`, `rooms.service.ts`).
- **Cách kiểm chứng.** Không đổi hành vi nên không có test mới; toàn bộ test hiện có vẫn xanh.

> **Tài liệu đi kèm (spec, không nằm trong cây mã so sánh):** commit gốc cũng thêm vào spec mục *"Tác động lên analytics-service"*: vì `message.created` giờ được publish cả cho phòng một thành viên, analytics-service đếm các tin này **từ nay**; tin gửi trước Phase 8 trong các phòng đó vẫn không được đếm, nên số liệu lịch sử là hỗn hợp. Xem *Giới hạn đã biết*.

---

## Task 16: Smoke test đầu-cuối qua gateway thật

**Mục tiêu.** Một script `scripts/smoke-phase8.sh` khởi động **bốn tiến trình thật** (auth-service 3010, chat-service 3000, gateway 3020, search-service 3040 với index riêng `messages_smoke`), đi đúng đường người dùng thật (đăng ký → tạo phòng → gửi tin → **tìm** → đọc trang đầu) và kiểm kết quả. **Vì sao ở lúc này:** các test từng service đã xanh; smoke chứng minh các mảnh nối với nhau qua mạng thật, kể cả những thứ test không bao phủ (build `dist/` đúng, gateway định tuyến đúng, Redis thật giữ khoá cache).

**File:** Tạo `scripts/smoke-phase8.sh` (quyền thực thi). Cần `redis-cli` (gói `redis-tools` hoặc đi kèm Redis) để quét khoá cache.

**Hợp đồng:** thoát `0` khi mọi dòng kiểm đều `ok`, `1` nếu có `FAIL`; luôn tắt các tiến trình nó bật (`trap cleanup EXIT`).

### Kịch bản script kiểm

| Bước | Kiểm tra |
|---|---|
| A gửi "xin chào buổi sáng"; tìm `chao buoi` | **thấy** (khớp không dấu; poll chờ vì index bất đồng bộ) |
| A gửi tin trong phòng **một người**; tìm `mot minh` | **thấy** (Task 3: luôn publish) |
| Người **ngoài phòng** tìm | `403` |
| Không token | `401` |
| `q` rỗng | `400` |
| Đọc trang đầu `GET /rooms/:id/messages` | trong Redis có **khoá dữ liệu** `chat:msgs:{room}:v*:first:*` (poll) |
| Gửi tin mới rồi đọc lại trang đầu | trang **chứa tin mới** (version tăng) |
| Log các service | không có `error`/`exception` |

### Bước 1 — Build bốn project

Smoke chạy `node dist/main.js`, nên phải có `dist/` của cả bốn. Build gốc ở đây chính là phép thử của Task 1: `dist/main.js` phải nằm ở đúng chỗ.

```bash run timeout=900
npm run build
for p in auth-service gateway search-service; do (cd "$p" && npm run build); done
test -f dist/main.js && test ! -e dist/search-service
echo "builds ok"
```

Cổng phải trống **trước** khi chạy (nếu có một service lạ đang giữ cổng, smoke có thể kiểm nhầm nó):

```bash run
for port in 3000 3010 3020 3040; do
  ! curl -s -o /dev/null --max-time 2 "http://localhost:$port/" || { echo "port $port already in use"; exit 1; }
done
echo "ports 3000/3010/3020/3040 are free"
```

### Bước 2 — Viết script

**Tạo file** `scripts/smoke-phase8.sh`:

```bash file=scripts/smoke-phase8.sh exec
#!/usr/bin/env bash
# Boots auth(3010), chat(3000), gateway(3020) and search-service(3040, ES index messages_smoke);
# walks send -> accent-insensitive search (incl. a solo room) -> authz/validation -> getMessages cache.
# Preconditions (NOT started here): Postgres with chat_test/auth_test, Redis, RabbitMQ (vhost chat_test)
# and Elasticsearch on :9200, matching the .env.test files; all projects built (npm run build).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
TMP="$(mktemp -d)"

set -a; . ./.env.test; set +a
CHAT_DB="$DATABASE_URL"; unset DATABASE_URL
AUTH_DB="$(grep '^DATABASE_URL=' auth-service/.env.test | cut -d'"' -f2)"
KEY="$(./scripts/gen-jwt-keys.sh | cut -d'"' -f2)"
JWKS="http://localhost:3010/.well-known/jwks.json"
ES_URL="${ES_URL:-http://localhost:9200}"
export ES_INDEX=messages_smoke
export INTERNAL_SECRET=smoke-internal-secret
REDIS_DB="${REDIS_URL##*/}"
FAIL=0; pids=()
cleanup() { for p in "${pids[@]:-}"; do kill -TERM "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

# a leftover index from a previous run must not influence this one
curl -s -o /dev/null -X DELETE "$ES_URL/$ES_INDEX" || true

(set -a && . ./.env.test && set +a && npx prisma migrate deploy >"$TMP/migrate.log" 2>&1)
(cd auth-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >"$TMP/migrate.log" 2>&1)

PORT=3010 DATABASE_URL="$AUTH_DB" JWT_PRIVATE_KEY="$KEY" node auth-service/dist/main.js >"$TMP/auth.log" 2>&1 & pids+=($!)
PORT=3000 DATABASE_URL="$CHAT_DB" AUTH_JWKS_URL="$JWKS" AMQP_URL="$AMQP_URL" REDIS_URL="$REDIS_URL" node dist/main.js >"$TMP/chat.log" 2>&1 & pids+=($!)
(cd gateway && PORT=3020 AUTH_JWKS_URL="$JWKS" AUTH_SERVICE_URL=http://localhost:3010 CHAT_SERVICE_URL=http://localhost:3000 SEARCH_SERVICE_URL=http://localhost:3040 exec node dist/main.js >"$TMP/gw.log" 2>&1) & pids+=($!)
(cd search-service && PORT=3040 ES_URL="$ES_URL" AMQP_URL="$AMQP_URL" CHAT_SERVICE_URL=http://localhost:3000 AUTH_JWKS_URL="$JWKS" exec node dist/main.js >"$TMP/search.log" 2>&1) & pids+=($!)

for _ in $(seq 1 30); do
  curl -sf localhost:3010/.well-known/jwks.json >/dev/null && curl -s -o /dev/null localhost:3020/rooms \
    && curl -s -o /dev/null localhost:3040/ && break
  sleep 1
done
sleep 3

check() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1 (expected $2, got $3)"; FAIL=1; fi; }
json() { node -pe "JSON.parse(require('fs').readFileSync(0)).$1"; }
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
auth() { curl -s "$@" -H "Authorization: Bearer $TOKEN"; }
# search <room> <token> <q>
search() { curl -s "localhost:3020/rooms/$1/search?q=$3" -H "Authorization: Bearer $2"; }
# wait_search <room> <token> <q> <message id>: poll until the id appears in results (indexing is async)
wait_search() { for _ in $(seq 1 40); do body="$(search "$1" "$2" "$3")"; [[ "$body" == *"$4"* ]] && return 0; sleep 0.5; done; return 1; }

STAMP=$(date +%s)
reg() { curl -s -X POST localhost:3020/auth/register -H 'Content-Type: application/json' -d "{\"email\":\"$1$STAMP@x.com\",\"password\":\"password123\",\"displayName\":\"$1\"}"; }
TA=$(reg a | json accessToken); TB=$(reg b | json accessToken); TC=$(reg c | json accessToken)
mkroom() { curl -s -X POST localhost:3020/rooms -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -d "{\"name\":\"$1\"}" | json id; }
ROOM=$(mkroom smoke8)
curl -s -o /dev/null -X POST "localhost:3020/rooms/$ROOM/join" -H "Authorization: Bearer $TB"
SOLO=$(mkroom smoke8-solo)
send() { curl -s -X POST "localhost:3020/rooms/$1/messages" -H "Authorization: Bearer $TA" -H 'Content-Type: application/json' -d "{\"content\":\"$2\"}" | json id; }

# 1. accent-insensitive search in a 2-member room
M1=$(send "$ROOM" "xin chào buổi sáng")
wait_search "$ROOM" "$TA" 'chao%20buoi' "$M1" && R=found || R=missing
check "search 'chao buoi' finds 'xin chào buổi sáng'" found "$R"

# 2. solo room message is searchable
S1=$(send "$SOLO" "tin nhắn một mình")
wait_search "$SOLO" "$TA" 'mot%20minh' "$S1" && R=found || R=missing
check "solo room message is searchable" found "$R"

# 3-5. authorization and validation
check "non-member cannot search (403)" 403 "$(code "localhost:3020/rooms/$ROOM/search?q=chao" -H "Authorization: Bearer $TC")"
check "no token (401)" 401 "$(code "localhost:3020/rooms/$ROOM/search?q=chao")"
check "empty q (400)" 400 "$(code "localhost:3020/rooms/$ROOM/search?q=" -H "Authorization: Bearer $TA")"

# 6. getMessages first-page cache-aside
first_page() { curl -s "localhost:3020/rooms/$ROOM/messages?limit=20" -H "Authorization: Bearer $TA"; }
# The cache bounds each Redis call to 250 ms, so a cold first read may skip the store: poll until a data key
# (not the chat:msgs:ver:<room> version key) shows up.
FOUND=0
for _ in $(seq 1 20); do
  first_page >/dev/null
  keys="$(redis-cli -u "$REDIS_URL" --scan --pattern "chat:msgs:$ROOM:v*:first:*")"
  [ -n "$keys" ] && { FOUND=1; break; }
  sleep 0.5
done
check "cache holds a first-page data key (db $REDIS_DB)" 1 "$FOUND"
M2=$(send "$ROOM" "after cache")
PAGE="$(first_page)"; [[ "$PAGE" == *"$M2"* ]] && R=fresh || R=stale
check "new message visible on next first page (version bump)" fresh "$R"

grep -ciE "error|exception" "$TMP"/*.log | grep -v ":0" || echo "ok   no errors in service logs (see $TMP)"
exit $FAIL
```

Vài điểm đáng chú ý:

- **`set -a; . ./.env.test; set +a`** nạp biến của chat-service; DB của auth lấy từ `auth-service/.env.test`. Hai `DATABASE_URL` được tách (`CHAT_DB`, `AUTH_DB`) để service này không dùng nhầm DB của service kia.
- **`ES_INDEX=messages_smoke`** và bước `DELETE` đầu script: smoke dùng index riêng, và index còn sót từ lần chạy trước không được ảnh hưởng lần này.
- **`wait_search`** *thăm dò* (tối đa ~20 giây) thay vì ngủ cố định — tin đi qua RabbitMQ rồi mới vào ES (bất đồng bộ).
- **Khoá cache được poll** thay vì kiểm một lần: xem hộp ⚠ bên dưới.
- `trap cleanup EXIT` gửi `SIGTERM` cho từng tiến trình đã bật ⇒ không để cổng/tiến trình thừa.

### Bước 3 — Chạy smoke

```bash run timeout=600 match="ok   new message visible on next first page"
./scripts/smoke-phase8.sh
```

Sau đó, cổng được giải phóng và không còn consumer thừa:

```bash run
for port in 3000 3010 3020 3040; do
  ! curl -s -o /dev/null --max-time 2 "http://localhost:$port/" || { echo "port $port still in use"; exit 1; }
done
echo "ports 3000/3010/3020/3040 are free"
rabbitmqctl list_connections -q -p chat_test | wc -l
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "chore: add Phase 8 smoke test"
```

### ⚠ Lỗi hay gặp 1: `curl … | grep -q` dưới `set -o pipefail` báo FAIL dù kết quả đúng

- **Triệu chứng.** Smoke báo `FAIL search 'chao buoi' …` (hoặc "stale") nhưng chạy tay bằng `curl` thì thấy tin có trong kết quả. Lúc được lúc không, tuỳ kích thước response. (Triệu chứng được suy ra từ cơ chế `SIGPIPE`/`pipefail`; commit chỉ ghi "avoid pipefail on grep -q".)
- **Nguyên nhân gốc.** Script có `set -o pipefail`. `grep -q` **thoát ngay khi khớp**; `curl` đang ghi dở vào ống nên nhận `SIGPIPE`, thoát với mã khác 0; `pipefail` lấy mã lỗi của `curl` làm mã của cả pipeline ⇒ điều kiện `… | grep -q … && …` coi như sai dù `grep` đã khớp.
- **Các phương án.** **A.** Bỏ `pipefail` — mất bảo vệ cho cả script. **B.** `grep` không `-q` (đọc hết) rồi bỏ output — chậm hơn chút, nhưng vẫn là pipeline. **C.** Bắt output vào biến rồi so sánh bằng `[[ "$body" == *"$id"* ]]` (chọn) — không có pipeline nên không có `SIGPIPE`.
- **Chọn gì & vì sao.** **C**: giữ `pipefail` cho phần còn lại của script, loại hẳn nguyên nhân. Áp dụng cho `wait_search` và kiểm "tin mới có trong trang đầu".
- **Cách sửa.** Dạng `body="$(search …)"; [[ "$body" == *"$4"* ]]` trong script ở Bước 2.
- **Cách kiểm chứng.** Chạy smoke nhiều lần liên tiếp: không còn FAIL ngẫu nhiên.

### ⚠ Lỗi hay gặp 2: kiểm khoá cache đúng một lần ngay sau lần đọc đầu → đỏ ngẫu nhiên

- **Triệu chứng.** `FAIL cache holds a first-page data key (expected 1, got 0)` thỉnh thoảng; chạy lại thì xanh.
- **Nguyên nhân gốc.** Mỗi lệnh Redis của cache bị chặn **250 ms** (Task 14), nên ở lần đọc *lạnh* đầu tiên bước ghi cache có thể bị bỏ qua (đúng thiết kế: cache là tối ưu). Bản đầu của script chỉ gọi `first_page` hai lần rồi quét khoá **đúng một lần** — nếu cả hai lần đều bỏ lỡ bước ghi thì không còn cơ hội nào nữa. (Nguyên nhân này lấy từ comment của commit sửa `c75a3e6`; tần suất đỏ thực tế không được ghi lại.)
- **Các phương án.** **A.** `sleep` cố định rồi kiểm — chậm và vẫn flaky. **B.** Nới timeout của cache — làm yếu chính thứ ta vừa siết. **C.** Poll khoá dữ liệu `chat:msgs:$ROOM:v*:first:*` (không khớp khoá `ver`) tối đa 20 lần × 0,5 giây, mỗi vòng gọi lại `first_page` (chọn).
- **Chọn gì & vì sao.** **C**: đo đúng điều cần chứng minh ("cuối cùng cache có khoá dữ liệu") mà chịu được việc một lần ghi bị bỏ lỡ; không nới bất kỳ giới hạn sản phẩm nào.
- **Cách sửa.** Vòng `for _ in $(seq 1 20)` quanh `first_page` + `redis-cli --scan --pattern` trong script.
- **Cách kiểm chứng.** Dòng `ok   cache holds a first-page data key` xuất hiện ổn định qua nhiều lần chạy.

---

## Task 17: Nghiệm thu

**Mục tiêu.** Xác nhận cả phase hoạt động cùng nhau và không làm vỡ phần cũ. Không có commit mới.

### Bước 1 — Typecheck và build

analytics-service chưa được cài ở task nào của phase này, nên cài và áp migration DB test của nó trước (hai lệnh cuối chỉ để chạy được test của nó ở Bước 2):

```bash run timeout=900
(cd analytics-service && npm ci --no-audit --no-fund && npx prisma generate && npm run prisma:migrate:test)
npx tsc --noEmit
(cd search-service && npx tsc --noEmit && npm run build)
(cd gateway && npx tsc --noEmit)
(cd notification-service && npx tsc --noEmit)
(cd analytics-service && npx tsc --noEmit)
echo "typecheck ok"
```

### Bước 2 — Toàn bộ test

**chat-service (gốc)** — gồm `MessagePageCache`, nhóm `first-page cache`, event `message.created` có `content`:

```bash run timeout=900 match="Tests:\s+\d+ passed"
npx jest
```

**search-service** — cursor, `MessageIndex` (ES thật), schema/topology/phân loại lỗi, consumer (RabbitMQ + ES thật), vòng đời, `InternalChatClient`, API (JWKS giả + chat-stub):

```bash run cwd=search-service timeout=900 match="Tests:\s+\d+ passed"
npx jest
```

**gateway** — gồm route search và không phá route cũ:

```bash run cwd=gateway timeout=900 match="Tests:\s+\d+ passed"
npx jest
```

**notification-service** và **analytics-service** — chứng minh việc thêm `content` vào `message.created` (additive) và việc luôn publish **không** làm vỡ hai consumer cũ:

```bash run cwd=notification-service timeout=1200 match="Tests:\s+.*passed"
npx jest
```

```bash run cwd=analytics-service timeout=900 match="Tests:\s+.*passed"
npx jest
```

### Bước 3 — Không để lại tài nguyên thừa

```bash run
for port in 3000 3010 3020 3040; do
  ! curl -s -o /dev/null --max-time 2 "http://localhost:$port/" || { echo "port $port in use"; exit 1; }
done
echo "no listeners on 3000/3010/3020/3040"
rabbitmqctl list_connections -q -p chat_test | wc -l
```

### Checklist tiêu chí hoàn thành

- [x] **1.** Tin nhắn mới đi vào ES và tìm được, kể cả khi gõ **không dấu** — `message-index.spec`, `search.consumer.spec`, smoke (Task 4, 7, 16).
- [x] **2.** Phòng một người **cũng** được index — `rooms.service.spec` (Task 3) và smoke.
- [x] **3.** Kết quả **không bao giờ** chứa tin của phòng người gọi không thuộc; `q` kiểu toán tử vô hại — `search.controller.spec` (Task 10).
- [x] **4.** Không token `401`, người ngoài `403`, đầu vào sai `400`, chat-service/ES hỏng `503` (kèm log lý do) — Task 10–11.
- [x] **5.** `highlight` an toàn để hiển thị (HTML đã escape) — Task 15.
- [x] **6.** Event giao trùng không tạo tài liệu trùng; event hỏng vào DLQ; lỗi tạm thời được retry — `search.consumer.spec` (Task 7–8).
- [x] **7.** Tắt service lúc consumer đang khởi động không rò — `search.lifecycle.spec` (Task 8).
- [x] **8.** Gateway chuyển đúng `GET /rooms/:id/search`, không phá route cũ — `proxy.controller.spec` (Task 12).
- [x] **9.** Cache-aside: lần đọc thứ hai không chạm DB; tin mới hiện ngay; trang lưu trước một lần invalidate không bao giờ được phục vụ — Task 13.
- [x] **10.** Redis hỏng/treo không làm hỏng đọc trang đầu hay gửi tin — Task 14.
- [x] **11.** Build gốc không biên dịch `search-service`: `dist/main.js` đúng chỗ — Task 1, Task 16.
- [x] **12.** Smoke đầu-cuối qua gateway thật toàn `ok` — Task 16.

---

## Bảng quyết định thiết kế

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| Tìm trong **một phòng** | Phân quyền đơn giản: một phòng = một lần kiểm membership | Tìm xuyên phòng (cần membership nhiều phòng ở search-service) |
| gateway → search-service **trực tiếp** | chat-service không gánh thêm; gateway vẫn là cửa duy nhất | Đi qua chat-service làm trung gian |
| search-service tự verify JWT (JWKS) rồi hỏi chat-service membership **mỗi request** | Chỉ tin `sub` đã verify; không cache quyết định phân quyền | Cache `isMember` (rủi ro rò quyền sau khi bị loại khỏi phòng) |
| **Fail closed**: không chắc → `503` | Không xác minh được ai là ai thì không trả gì | Trả kết quả khi lỗi |
| Elasticsearch | Đúng stack mục tiêu; full-text thật, xếp hạng | Postgres full-text (gọn hơn, nhưng không học được ES) |
| `message.created` mang `content` (cắt 4000 code point) | Consumer tự đủ, không gọi ngược chat-service | search-service gọi chat-service lấy nội dung |
| `Array.from(...).slice(...)` để cắt | Đếm theo code point, không cắt đôi emoji | `.slice` trên chuỗi (đếm UTF-16 code unit) |
| Luôn publish `message.created` (kể cả `recipientIds: []`) | Search cần mọi tin | Giữ nhánh "không có người nhận thì thôi" |
| `_id = messageId` | Tin bất biến → index lại là no-op, tự idempotent | Bảng/khoá dedupe riêng |
| `match` (không `query_string`) | `q` là văn bản thuần, không chèn được toán tử | `query_string` |
| `term roomId` trong `bool.filter` | Khoá mọi truy vấn vào đúng phòng ở tầng ES | Lọc sau khi lấy kết quả |
| `lowercase + asciifolding` | "hom nay" khớp "hôm nay" | Analyzer tiếng Việt chuyên dụng (ngoài phạm vi) |
| `search_after` + cursor opaque | Ổn định hơn `from/size`, không đếm tổng | Offset; PIT (đắt) |
| Cursor: codec chặt **và** bắt 400 của ES | Phòng thủ hai lớp | Chỉ một lớp; ký HMAC (quá tay) |
| `limit > 50` → 400 | Lỗi rõ thay vì cắt im lặng | Tự cắt xuống 50 |
| `highlight.encoder = 'html'` | Chặn XSS qua nội dung tin | Escape ở client (dễ quên) |
| Lỗi ES → 503; `maxRetries: 0`; `requestTimeout: 5000` | Lỗi lộ nhanh, không treo; retry duy nhất là hàng đợi | Retry trong client (che giấu sự cố) |
| Retry qua `search.retry` dead-letter **bằng default exchange** | Không phát bản trùng cho consumer khác của `chat.events` | Dead-letter về `chat.events` |
| Cache khoá có version + vé khoá lúc `lookup` | Chặn race "reader chậm ghi lại trang cũ" | `DEL` thuần; write-through; khoá phân tán |
| `assertMember` **trước** cache | Không cache quyết định phân quyền | Cache cả kết quả kiểm quyền |
| Hit và miss cùng trả bản JSON round-trip | Body y hệt (ngày là chuỗi) | Miss trả `Date`, hit trả chuỗi |
| Timeout 250 ms cho mỗi lệnh Redis của cache | Redis treo không kéo cả request | Chờ vô hạn; `commandTimeout` toàn client |
| Bọc `redis.publish` bằng `try/catch` | Tin đã lưu thì không được báo lỗi (tránh gửi lại → trùng) | Để ném → 500 cho tin đã lưu |
| `.` và `..` coi là không phải thành viên | `fetch` chuẩn hoá dot-segment | Chỉ `encodeURIComponent` |
| Sao chép `JwksService`/topology thay vì tách package chung | Nếp của repo: mỗi service độc lập | Thư viện dùng chung |
| Loại `search-service` khỏi `tsconfig` gốc | Tránh `dist/` lệch → chat-service chạy bản cũ | Để build gốc biên dịch tất cả |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Tình huống | Hệ thống phản ứng |
|---|---|
| Event `message.created` bị giao **trùng** | Index lại cùng `_id` → vẫn một tài liệu |
| ES chập chờn / 5xx / 429 | Retry qua `search.retry` (TTL cố định), tối đa 3 lần xử lý, rồi DLQ `retries-exhausted` |
| ES từ chối tài liệu (4xx ≠ 429) | DLQ ngay (`poison`), không retry |
| Event sai schema / JSON hỏng | DLQ ngay kèm lý do |
| Index chưa tạo xong lúc khởi động | Không sập; message đầu tiên thử tạo lại |
| SIGTERM khi đang xử lý hoặc đang `start` | Chờ lần `start` dở, huỷ consumer, chờ handler xong rồi mới thoát |
| `GET /search` không token / token sai (`alg:none`, HS256 bằng khoá công khai, hết hạn) | `401` |
| `GET /search` bởi người **không** thuộc phòng | `403`, ES **không** bị truy vấn |
| chat-service không trả lời / timeout / 5xx / 3xx / body lạ (`isMember:"true"`) | `503`, ES không bị truy vấn, log `warn` kèm lý do |
| `roomId`/`userId` là `.` hoặc `..` | Coi là không phải thành viên → `403`, không gọi mạng |
| `q` rỗng / quá 200 ký tự / `limit > 50` / cursor hỏng | `400` |
| `q = 'roomId:B OR *'` | Là văn bản thuần; không đọc được phòng khác |
| ES không với tới lúc tìm | `503 Search unavailable` (không bao giờ 500) |
| Tin chứa `<img onerror=…>` | `highlight` đã escape; `content` là văn bản thuần |
| Reader chậm ghi trang cũ sau khi có tin mới | Ghi vào khoá version cũ → không ai đọc |
| Redis chết/treo lúc đọc trang đầu | Quá 250 ms hoặc lỗi → coi như miss, xuống DB, trả đúng |
| Redis chết lúc gửi tin | Tin vẫn lưu và trả `201`; mất đẩy realtime và invalidate (log `warn`) |
| `INCR` lỗi riêng lẻ | Trang đầu có thể cũ tối đa 60 giây (TTL), không fail request |
| RabbitMQ chết lúc gửi tin | Tin vẫn lưu (publish nền, nuốt lỗi); search thiếu tin đó (không có outbox) |

---

## Giới hạn đã biết

1. **Tin tạo trước Phase 8 không được index** (không backfill).
2. **Chưa có outbox:** chat-service crash giữa lưu DB và publish → mất event → tin thiếu trong index (cùng loại với Phase 6–7).
3. **Cần chạy search-service ít nhất một lần trước khi đưa vào dùng** để queue `search.work` được tạo; exchange topic bỏ message không có binding, nên event publish trước đó không queue nào bắt.
4. **Gateway trả 500 khi service phía sau không với tới** (mẫu có sẵn của gateway). search-service tự trả `503` đúng, nhưng nếu nó sập hẳn thì client thấy `500` qua gateway.
5. **Index bị xoá lúc đang chạy sẽ được tạo lại với mapping động** (sai analyzer): consumer đã nhớ "index sẵn sàng" nên không `ensureIndex` lại.
6. **`SearchConsumer.isConsuming()` có thể báo `true` sai ngay sau khi kết nối lại** (`current` không bị xoá). Cần sửa trước khi dùng nó làm health/readiness (việc của phase sau).
7. **Analytics đổi hành vi:** phòng một người nay cũng publish, nên analytics đếm các tin này **từ nay**; tin trước Phase 8 trong các phòng đó vẫn không được đếm → số liệu lịch sử là hỗn hợp.
8. **Độ trễ `redis.publish('chat:message:new')` khi Redis treo chưa được chặn:** timeout 250 ms chỉ áp cho đường cache; lỗi của `publish` đã được bắt, nhưng một `publish` *treo* vẫn có thể giữ request.
9. **Chưa có test cho token hết hạn / sai issuer / sai audience / `kid` lạ ở search-service** (logic sao chép từ gateway, được test ở đó).
10. **`requestTimeout` 5 giây của client ES không có test tự động** (xem Task 15).
11. **Không có UI** cho ô tìm kiếm, không tìm xuyên phòng, không đồng bộ sửa/xoá tin (hệ thống chưa có), không analyzer tiếng Việt chuyên dụng.
12. **Chưa có health/readiness và metrics DLQ.**

---

## Tự kiểm tra

1. Cache "chỉ ghi, không đọc" là gì và vì sao nó vô dụng?
2. Vẽ lại race "reader chậm ghi trang cũ" khi dùng `DEL`. Khoá có version chặn nó thế nào — trang cũ đi đâu? Vì sao `store` phải dùng khoá trong *vé* thay vì tính lại version?
3. Vì sao `assertMember` phải chạy **trước** khi chạm cache?
4. Vì sao đường miss cũng phải `JSON.parse(JSON.stringify(...))`?
5. Nếu `INCR` lỗi, trang cũ tồn tại tối đa bao lâu và vì sao chấp nhận thay vì làm fail việc gửi tin?
6. Vì sao bọc `redis.publish('chat:message:new')` bằng `try/catch`? Hậu quả nếu để nó ném khi tin đã lưu DB?
7. `Promise.race` với timeout có **huỷ** lệnh Redis đang bay không? Hệ quả?
8. Vì sao `message.created` mang `content` thay vì để search-service gọi chat-service? Vì sao dùng `Array.from` khi cắt 4000 ký tự?
9. Vì sao phải bỏ nhánh "không có người nhận thì không publish"? Nó ảnh hưởng analytics ra sao?
10. Khác nhau giữa `keyword` và `text`? Vì sao `roomId` là `keyword` còn `content` là `text`? `asciifolding` giúp gì?
11. Vì sao dùng `match` mà không `query_string`? Cho một `q` gây hại nếu dùng `query_string`.
12. Vì sao `roomId` nằm trong `bool.filter` và lấy từ **đường dẫn** (đã qua guard)?
13. XSS ở `highlight` xảy ra thế nào và `encoder: 'html'` chặn ra sao? Vì sao review từng task không bắt được?
14. "Fail closed" nghĩa là gì? Liệt kê các trường hợp search-service trả `503` thay vì kết quả.
15. Vì sao `{ isMember: "false" }` nguy hiểm nếu code chỉ viết `if (isMember)`?
16. Vì sao `.` và `..` phải xử lý riêng dù đã `encodeURIComponent`? Vì sao `redirect: 'manual'`?
17. Vì sao route search của gateway phải khai báo **trước** `rooms/*`?
18. Phân biệt lỗi `retry` và `poison` ở consumer. Vì sao 429 là `retry` còn 400 là `poison`?
19. Vì sao consumer cần theo dõi các lần `start` và có `isConsuming()`? Lỗi shutdown nào xảy ra khi thiếu chúng?
20. Vì sao thêm `search-service` mà không loại khỏi `tsconfig` gốc làm mọi event vào DLQ? Chuỗi nguyên nhân – hệ quả là gì?
21. Vì sao `curl … | grep -q` dưới `pipefail` có thể báo FAIL giả?
