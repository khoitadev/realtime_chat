# Phase 8 — Giải thích chi tiết: search-service (Elasticsearch) + cache-aside

> Bản đọc hiểu của plan
> [`2026-12-07-phase8-search-service-cache-aside-plan.md`](../plans/2026-12-07-phase8-search-service-cache-aside-plan.md)
> (spec: [`design`](../specs/2026-12-07-phase8-search-service-cache-aside-design.md)).
>
> Tài liệu này giải thích dựa trên **code thật** trong `search-service/`, `src/rooms/` và `gateway/`.
>
> Phase 8 xây trên Phase 6–7 — nếu chưa đọc, nên xem
> [`phase6-explain`](./2026-11-08-phase6-rabbitmq-notification-explain.md) (dead-letter qua default exchange, retry, ack sau confirm) và
> [`phase7-explain`](./2026-12-02-phase7-analytics-read-receipts-explain.md) (consumer song song, side-effect idempotent) trước.
> Ở đây chỉ giải thích kỹ **phần mới**; phần giống thì chỉ chỉ ra điểm khác.

---

## Mục lục

0. [Bài toán Phase 8 giải quyết](#0-bài-toán-phase-8-giải-quyết)
1. [Khái niệm cần nắm](#1-khái-niệm-cần-nắm)
2. [Bức tranh tổng thể](#2-bức-tranh-tổng-thể)
3. [Task 1 — Hạ tầng và scaffold](#task-1--hạ-tầng-và-scaffold)
4. [Task 2 — Event mang `content`, luôn được publish](#task-2--event-mang-content-luôn-được-publish)
5. [Task 3 — `MessageIndex` và cursor](#task-3--messageindex-và-cursor)
6. [Task 4 — Schema event, topology, consumer](#task-4--schema-event-topology-consumer)
7. [Task 5 — API tìm kiếm: JWT + membership](#task-5--api-tìm-kiếm-jwt--membership)
8. [Task 6 — Route trên gateway](#task-6--route-trên-gateway)
9. [Task 7 — Cache-aside cho trang đầu `getMessages()`](#task-7--cache-aside-cho-trang-đầu-getmessages)
10. [Task 8 — Smoke test và kiểm chứng cuối](#task-8--smoke-test-và-kiểm-chứng-cuối)
11. [Bảng so sánh ba consumer](#bảng-so-sánh-ba-consumer)
12. [Bảng quyết định thiết kế](#bảng-quyết-định-thiết-kế)
13. [Chuyện gì xảy ra khi… (kịch bản lỗi)](#chuyện-gì-xảy-ra-khi-kịch-bản-lỗi)
14. [Giới hạn đã biết](#giới-hạn-đã-biết)
15. [Tự kiểm tra](#tự-kiểm-tra)

---

## 0. Bài toán Phase 8 giải quyết

Phase 8 làm **hai việc độc lập về code** nhưng cùng chạm vào luồng gửi tin nhắn:

1. **Tìm kiếm tin nhắn trong một phòng** — một service mới (`search-service`, cổng 3040) nghe `message.created`, đưa nội dung vào **Elasticsearch**, và có API `GET /rooms/:roomId/search`.
2. **Cache-aside thật** cho trang đầu của `getMessages()`.

### Về cache: "cache chỉ ghi, không bao giờ đọc"

Bản gốc (Fix #6) có ghi cache nhưng `getMessages()` không bao giờ đọc nó → luôn xuống DB. Cache vô dụng.

Sửa thành đọc cache trước thì lộ ra một lỗi tinh vi khi **làm mất hiệu lực** (invalidate) bằng `DEL`:

```
Reader A: đọc DB → trang cũ (chưa có tin mới)
Writer B: gửi tin mới → ghi DB → DEL cache
Reader A: ghi trang CŨ vào cache      ← cache lại chứa dữ liệu cũ, và không ai xoá nữa (tới hết TTL)
```

| Lỗi dễ mắc | Cách làm đúng ở Phase 8 |
|---|---|
| Cache chỉ ghi, không đọc | Đọc cache trước; miss mới xuống DB rồi ghi lại |
| `DEL` khi có tin mới → reader chậm ghi lại trang cũ | Khóa cache có **version theo phòng**; writer `INCR` version, trang cũ nằm ở khóa version cũ và **không bao giờ được đọc nữa** |

### Về tìm kiếm: "tìm được nhưng không được thấy tin phòng khác"

Điều quan trọng nhất không phải là tìm *nhanh* mà là tìm **đúng người, đúng phòng**. Các **anti-goal** (thất bại dù test xanh):

- Kết quả chứa tin của phòng mà người gọi **không** là thành viên.
- Người dùng chèn được toán tử truy vấn Elasticsearch qua `q`.
- Cache làm người gửi **không thấy tin vừa gửi** ở lần tải trang đầu kế tiếp.
- Cache / Elasticsearch / RabbitMQ lỗi làm **việc gửi tin thất bại** (gửi là đường quan trọng; chỉ search và cache được phép suy giảm).

---

## 1. Khái niệm cần nắm

| Thuật ngữ | Giải thích |
|---|---|
| **Cache-aside** | App tự quản cache: đọc cache → miss thì đọc DB rồi ghi cache. Cache không biết gì về DB |
| **Cache invalidation** | Làm cache hết hiệu lực khi dữ liệu gốc đổi. Khó vì có race giữa reader và writer |
| **Versioned key** | Nhúng số version vào tên khóa. Muốn "xoá" cả nhóm khóa cũ thì chỉ cần **tăng version** — khóa cũ bị bỏ rơi và tự hết TTL |
| **Elasticsearch (ES)** | Search engine dựa trên **inverted index** (từ → danh sách tài liệu chứa từ đó). Giỏi full-text, xếp hạng theo độ liên quan |
| **Index / mapping** | "Bảng" và schema của ES. Mapping khai báo kiểu từng field |
| **`keyword` vs `text`** | `keyword`: khớp **nguyên chuỗi**, dùng để lọc (`roomId`). `text`: được **phân tích** (tách từ, hạ chữ thường…) để tìm full-text (`content`) |
| **Analyzer** | Chuỗi xử lý biến văn bản thành token: tokenizer (tách) + filter (chuẩn hoá) |
| **`asciifolding`** | Filter đổi ký tự có dấu thành không dấu: "hôm nay" → "hom nay". Nhờ đó gõ "hom nay" vẫn khớp |
| **`match` vs `query_string`** | `match`: coi `q` là **văn bản thuần**. `query_string`: `q` có cú pháp (`AND`, `field:`, `*`…) → người dùng chèn được toán tử. Ta chỉ dùng `match` |
| **`filter` vs `must`** | `must` tham gia chấm điểm; `filter` chỉ lọc (nhanh hơn, được cache). `roomId` đi vào `filter` |
| **`search_after`** | Phân trang bằng "tiếp theo sau giá trị sort này" (không dùng offset). Ổn định hơn `from/size` khi dữ liệu thay đổi |
| **Cursor opaque** | Chuỗi client không cần hiểu, chỉ gửi lại. Ở đây là base64url của `[điểm, createdAt, messageId]` |
| **JWKS** | Tập khóa **công khai** của auth-service để service khác tự verify JWT RS256, không cần gọi auth mỗi request |
| **Fail closed** | Khi **không chắc** thì **từ chối**. Ở đây: không xác minh được membership → 503, **không bao giờ** trả kết quả |
| **Dead-letter qua default exchange** | Như Phase 6–7: retry không quay lại `chat.events` nên consumer khác không nhận bản trùng |
| **Poison message** | Message mà thử lại bao nhiêu lần cũng hỏng (vd ES từ chối vì dữ liệu sai) → đừng retry, đẩy thẳng DLQ |
| **Idempotent write** | Ghi cùng một thứ nhiều lần = ghi một lần. Ở đây dùng `_id = messageId` |
| **XSS** | Chèn mã HTML/JS vào nội dung rồi trình duyệt chạy nó. Liên quan tới phần `highlight` (xem Task 3) |

---

## 2. Bức tranh tổng thể

```
 Gửi tin:
 Client ─POST /rooms/:id/messages─► gateway ─► chat-service
                                        1. là thành viên?  2. ghi DB
                                        3. INCR version cache của phòng       ◄── (Task 7)
                                        4. redis.publish (realtime, best-effort)
                                        5. publish message.created {…, content}  ◄── (Task 2: LUÔN publish)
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
 Client ─GET /rooms/:id/search?q=…─► gateway ─(forward Authorization)─► search-service
                                                       1. verify JWT bằng JWKS (RS256)
                                                       2. hỏi chat-service: user có trong phòng không?
                                                          GET /internal/rooms/:id/members/:userId
                                                       3. query ES: match(content) + filter(roomId)

 Đọc trang đầu:
 Client ─GET /rooms/:id/messages─► chat-service
                                        1. assertMember (luôn chạy TRƯỚC cache)
                                        2. GET chat:msgs:ver:{room} → GET chat:msgs:{room}:v{ver}:first:{limit}
                                        3. miss → DB → SET … EX 60
```

Ba điểm đáng chú ý:

1. **search-service là consumer thứ ba** trên cùng exchange — kiểm chứng thêm một lần nữa rằng thiết kế dead-letter của Phase 6 không làm consumer nào nhận bản trùng.
2. **Đường tìm kiếm không đi qua chat-service**: gateway → search-service trực tiếp. Đổi lại, search-service phải tự lo xác thực (JWKS) và tự hỏi chat-service về membership.
3. **Phân quyền không bao giờ nằm trong cache** — `assertMember` chạy trước khi chạm Redis; search kiểm membership **mỗi request**, không cache.

---

## Task 1 — Hạ tầng và scaffold

**Mục tiêu:** có chỗ để chạy Elasticsearch trong test và có khung `search-service/`.

- `docker-compose.yml`: thêm Elasticsearch 8 single-node, tắt security, heap nhỏ.
- `scripts/test-infra.sh`: thêm khối chạy ES cho môi trường test.
- `search-service/`: NestJS, cổng **3040** (chat 3000, auth 3010, gateway 3020, analytics 3030).
- `src/config.ts`: `SearchConfig` + `loadConfig` (cổng, URL ES, tên index, URL chat-service, `INTERNAL_SECRET`, `prefetch`, `maxAttempts`, retry TTL…).
- `test/jest.env.ts` **ép `ES_INDEX='messages_test'`**: hàm dọn index trong test (`resetIndex`) *không bao giờ* có thể xoá một index thật, kể cả khi ai đó chạy test với biến môi trường production.

**Ghi chú trung thực:** máy dev không có Postgres native, nên hạ tầng test chạy qua **Docker**. Khối ES trong `test-infra.sh` mới chỉ được kiểm tra cú pháp, chưa chạy thật (giống Phase 7).

**Vì sao tách `tsconfig`?** (sửa ở commit `5a33e8d`) Ban đầu `tsconfig.json` gốc chưa loại `search-service`. Hậu quả thật sự đã xảy ra: `nest build` ở gốc compile luôn cả `search-service`, đổi cấu trúc thư mục output thành `dist/src/main.js` và để lại `dist/main.js` **cũ**. Chat-service chạy bản cũ → publish event **không có `content`** → search-service đẩy mọi event vào DLQ → smoke test đầu tiên đỏ. Bài học: *một thư mục mới trong monorepo phải được loại khỏi build của package khác*.

---

## Task 2 — Event mang `content`, luôn được publish

**Mục tiêu:** để search-service index được mà **không phải gọi ngược chat-service**.

### 2.1 `message.created` thêm `data.content`

Vẫn `version: 1` (thay đổi **additive** như Phase 7: consumer cũ bỏ qua field lạ).

```ts
// src/messaging/events.ts — dùng chung hàm cắt theo code point
cutCodePoints(text, 4000)   // Array.from(text).slice(0, 4000).join('')
```

| Chi tiết | Vì sao |
|---|---|
| Cắt tối đa **4000 code points** | Giới hạn kích thước event |
| Dùng `Array.from` thay vì `.slice` thuần | JS `.slice` đếm theo UTF-16 *code unit*: emoji như 😀 chiếm **2** đơn vị (surrogate pair). `.slice` có thể **cắt đôi** nó → ký tự rác. `Array.from` đếm theo code point nên không cắt đôi |
| Không đổi validation của `SendMessageDto` | Tránh đổi hành vi API hiện có — chỉ cắt khi đưa vào *event* |

**Vì sao mang cả nội dung mà không để search-service gọi chat-service lấy?** Gọi đồng bộ trên đường consumer tạo coupling: chat-service chậm/lỗi thì việc index kẹt. Event mang sẵn dữ liệu thì consumer **tự đủ** (cùng nguyên tắc `messageCreatedAt` ở Phase 7).

### 2.2 Luôn publish, kể cả phòng một người

Trước đây `announceMessageCreated` có nhánh `if (recipientIds.length === 0) return` (không ai để thông báo thì khỏi publish). Nhưng **search cần mọi tin**, kể cả tin trong phòng chỉ có mình mình. Nhánh đó bị bỏ:

```ts
const recipientIds = memberIds.filter((id) => id !== message.senderId);   // có thể là []
const event = buildMessageCreatedEvent({ message, recipientIds, correlationId });
void this.events.publishMessageCreated(event);                           // luôn publish
```

Hệ quả:
- **notification-service** vẫn đúng: với `recipientIds: []` nó không có gì để gửi (plan thêm test khoá hành vi này).
- **analytics-service** *thay đổi hành vi*: giờ đếm cả tin của phòng một người (xem [Giới hạn đã biết](#giới-hạn-đã-biết) #7). Đây là cách gỡ giới hạn #2 của Phase 7 — cho tin **mới**.

---

## Task 3 — `MessageIndex` và cursor

**Mục tiêu:** lớp bọc Elasticsearch: tạo index, ghi một tin, tìm có phân trang.

### 3.1 Mapping và analyzer

```ts
mappings: { properties: {
  messageId: { type: 'keyword' },
  roomId:    { type: 'keyword' },     // filter bắt buộc
  senderId:  { type: 'keyword' },
  content:   { type: 'text', analyzer: 'chat_text' },
  createdAt: { type: 'date' },
}}
analyzer chat_text = standard tokenizer + lowercase + asciifolding
```

- `roomId` là `keyword` để `term` khớp **chính xác** (không bị tách từ).
- `content` là `text` với analyzer riêng: "Xin CHÀO buổi sáng" → token `xin`, `chao`, `buoi`, `sang`. Nhờ vậy tìm "chao buoi" **thấy** "xin chào buổi sáng" (smoke test kiểm đúng câu này).
- Không có analyzer tiếng Việt chuyên dụng (tách từ ghép) — *non-goal*; chỉ làm khớp không dấu.
- `ensureIndex()` idempotent: nếu index đã tồn tại thì thôi; nếu hai instance cùng tạo, lỗi `resource_already_exists_exception` được **nuốt** (đúng loại lỗi đó thôi, lỗi khác vẫn ném).

### 3.2 Ghi: `_id = messageId`

```ts
await this.client.index({ index, id: m.messageId, document: m });
```

Tin nhắn **bất biến** (chưa có sửa/xoá), nên index lại cùng một event chỉ ghi đè bằng đúng nội dung cũ → **idempotent** như bảng `ReadState` ở Phase 7, không cần bảng dedupe. Không ép `refresh`: dữ liệu thấy được sau ~1 giây (eventual).

### 3.3 Tìm: bốn quyết định

```ts
query: { bool: {
  must:   [{ match: { content: input.q } }],        // (1) match, KHÔNG query_string
  filter: [{ term:  { roomId: input.roomId } }],    // (2) bắt buộc, trong filter
}},
sort: [ { _score: 'desc' }, { createdAt: 'desc' }, { messageId: 'desc' } ],   // (3)
size: input.limit + 1,                                                         // (4)
highlight: { encoder: 'html', fields: { content: {} } },
```

| # | Quyết định | Vì sao |
|---|---|---|
| (1) | `match`, không `query_string` | `q` là văn bản thuần. Nếu dùng `query_string`, người dùng gõ `roomId:khac OR *` hoặc `content:(a AND b)` là **chèn được toán tử truy vấn**. Test injection kiểm điều này (và sau vòng sửa đã được làm *không còn vacuous* — tức thật sự thất bại nếu đổi sang `query_string`) |
| (2) | `term roomId` trong `bool.filter` | `roomId` đến từ **path URL đã qua guard membership**, không bao giờ từ `q`. Mọi truy vấn đều bị khóa vào đúng một phòng ở tầng ES |
| (3) | Sort `_score → createdAt → messageId` | Cần thứ tự **toàn phần** để `search_after` không bỏ sót/lặp: hai tin cùng điểm và cùng giây vẫn khác `messageId` |
| (4) | Lấy `limit + 1` | Mẹo quen thuộc: nếu thừa 1 phần tử thì **có trang sau** → sinh `nextCursor`; không phải đếm tổng (đắt) |

### 3.4 `highlight` và lỗi XSS (lỗi Important của review cuối)

`highlight` trả đoạn nội dung có bọc từ khớp bằng `<em>…</em>`. Mặc định ES **không escape HTML** trong phần còn lại. Tin nhắn `"<img src=x onerror=alert(1)> chào"` bị tìm "chào" sẽ trả về highlight chứa **HTML sống** → client chèn vào trang là chạy mã (XSS).

Sửa: `encoder: 'html'` — ES escape toàn bộ nội dung, **chỉ** `<em>` do chính ES thêm là thẻ thật. Kết hợp với: `content` trong response vẫn là **văn bản thuần** (client hiển thị bằng text), còn `highlight` đã an toàn để render. Có test khoá: payload `<img … onerror>` đi vào và highlight ra chỉ chứa `&lt;img …`.

> Bài học: *dữ liệu người dùng đi qua một hệ thống trung gian (ES) rồi quay lại client thì phải tự hỏi "ai escape?"*. Review cuối đã bắt đúng điểm này mà test đơn vị từng task không bắt.

### 3.5 Cursor (`cursor.ts`)

```ts
encodeCursor(sort)   // base64url(JSON.stringify([score, createdAtMs, messageId]))
decodeCursor(raw)    // kiểm chặt, sai → InvalidCursorError → API trả 400
```

`decodeCursor` **kiểm kỹ** (sửa ở commit `747d91c`):

| Kiểm | Vì sao |
|---|---|
| Chỉ ký tự `[A-Za-z0-9_-]` | Chặn chuỗi lạ trước khi decode |
| JSON hợp lệ, là mảng đúng 3 phần tử | Đúng hình dạng sort |
| `Number.isFinite(parsed[0])` | Điểm phải là số hữu hạn (không `NaN`/`Infinity`) |
| `Number.isSafeInteger(parsed[1])` | `createdAt` là epoch ms hợp lệ |
| `typeof parsed[2] === 'string'` | `messageId` |

Lý do sửa: bản đầu có cursor "hợp kiểu nhưng vô dụng" (ví dụ điểm là chuỗi) lọt qua và làm ES ném lỗi → thành **500** thay vì 400. Có thêm lớp phòng thủ: nếu cursor vượt codec nhưng ES vẫn trả 400 khi `search_after`, `search()` đổi thành `InvalidCursorError`.

---

## Task 4 — Schema event, topology, consumer

**Mục tiêu:** nghe `message.created` và index. Gần như **sao chép** analytics-service (nếp repo: mỗi service độc lập, không tách package chung).

### 4.1 Topology (`broker/topology.ts`)

| Queue | Vai trò |
|---|---|
| `search.work` | bind `message.created` trên `chat.events`; nơi consumer đọc |
| `search.retry` | TTL cố định; hết TTL **dead-letter qua default exchange (`''`)** về `search.work` |
| `search.dlq` | nơi "bỏ cuộc" |

Cùng lý do Phase 6–7: retry đi qua **default exchange** nên `notifications.work`/`analytics.work` **không** nhận bản trùng.

### 4.2 Phân loại lỗi (`classify-error.ts`)

```ts
if (err instanceof errors.ResponseError) {
  const s = err.statusCode;
  if (s >= 400 && s < 500 && s !== 429) return 'poison';
}
return 'retry';
```

| Tình huống | Phân loại | Vì sao |
|---|---|---|
| ES không với tới / timeout / 5xx | `retry` | Tạm thời |
| 429 (quá tải) | `retry` | Tạm thời, thử lại sau |
| 4xx khác 429 (mapping, tài liệu bị từ chối) | `poison` → DLQ ngay (`x-reason: poison`) | Thử lại bao nhiêu lần cũng vậy → đừng đốt hạn mức retry |
| Lỗi lạ khác | `retry` | Mặc định coi là tạm thời |
| Hết `MAX_ATTEMPTS=3` | DLQ (`x-reason: retries-exhausted`) | Bỏ cuộc có lý do ghi rõ |

### 4.3 Consumer (`search.consumer.ts`)

Cùng bộ xương Phase 7, chỉ điểm khác/đáng nhớ:

| Chi tiết | Vì sao |
|---|---|
| `prefetch=10`, `inflight` là `Set` | Index theo `_id` đã idempotent nên **song song an toàn**; `Set` vì sau reconnect handler cũ còn chạy cạnh handler mới |
| `indexReady` được cache | Chỉ tạo index một lần; tạo lỗi lúc khởi động **không** làm sập, message đầu tiên sẽ thử lại |
| Copy + `sendToQueue` **chờ confirm** rồi mới `ack` | Không bao giờ mất message giữa các queue |
| Bỏ header `x-death` | Tránh header dead-letter của broker lẫn vào logic retry |
| `starting` (Set các promise `start`) | Shutdown phải **chờ lần start đang dở**; nếu không có thể hủy consumer trước khi nó kịp tạo → rò |
| `isConsuming()` chỉ `true` khi `channel.consume` đã trả về | Bản đầu báo "sẵn sàng" quá sớm → race khi tắt (sửa ở commit `4e6cfc6`). (Phase 9: thêm điều kiện `current.channel === broker.currentChannel()`, commit `9dd8bd1`) |
| `closing` | Sau khi bắt đầu shutdown thì không start thêm consumer mới |
| `msg === null` → `broker.restart()` | Broker hủy consumer thì tự nối lại |

### 4.4 Test idempotency phải *xác định*

Bản đầu test "giao trùng" phụ thuộc thời gian (có lúc xanh có lúc đỏ). Sửa thành test xác định: cùng một event gửi hai lần → **đúng một** document với `_id = messageId`. Một test không ổn định tệ hơn không có test vì nó dạy người ta lờ đi màu đỏ.

---

## Task 5 — API tìm kiếm: JWT + membership

**Mục tiêu:** `GET /rooms/:roomId/search?q=&limit=&cursor=` — **chỉ** thành viên của phòng mới xem được kết quả.

### 5.1 Hai guard theo thứ tự

```ts
@Controller('rooms/:roomId/search')
@UseGuards(JwtAuthGuard, MembershipGuard)       // JWT TRƯỚC, membership SAU
```

**Guard 1 — `JwtAuthGuard`** (sao chép `gateway/src/auth`): verify RS256 bằng **JWKS** của auth-service, `issuer: auth-service`, `audience: realtime-chat`, chặn `alg: none` và alg-confusion (chỉ nhận RS256). `req.user.id` lấy từ claim `sub` **đã verify** — *không tin bất kỳ header danh tính nào khác* (gateway chỉ chuyển `Authorization` và `x-correlation-id`).

**Guard 2 — `MembershipGuard`:** gọi chat-service `GET /internal/rooms/:roomId/members/:userId` với header `x-internal-secret`. Endpoint này **đã tồn tại** (không cần viết mới) và trả `200 { isMember: boolean }` cho cả thành viên lẫn người ngoài.

| Kết quả hỏi chat-service | Response |
|---|---|
| `isMember: true` | cho đi tiếp |
| `isMember: false` | **403** |
| timeout / lỗi mạng / non-2xx (kể cả 3xx) / body không đúng | **503** (fail closed) |

### 5.2 `InternalChatClient` — client HTTP phòng thủ

```ts
if (isDotSegment(roomId) || isDotSegment(userId)) return false;          // '.' và '..'
fetch(`${base}/internal/rooms/${encodeURIComponent(roomId)}/members/${encodeURIComponent(userId)}`, {
  headers: { 'x-internal-secret': secret },
  signal: AbortSignal.timeout(timeoutMs),      // 5000 ms
  redirect: 'manual',                          // KHÔNG theo redirect
});
if (!res.ok) throw new ChatUnavailableError(...)
if (typeof body.isMember !== 'boolean') throw ...        // body lạ → không tin
```

| Chi tiết | Vì sao |
|---|---|
| `encodeURIComponent` | `roomId` đến từ URL người dùng; không encode thì `a/../b` làm lệch đường dẫn (bài học Phase 5) |
| Chặn `.` và `..` | `encodeURIComponent` **không** đổi dấu chấm, còn `fetch` **chuẩn hoá dot-segment**: `/members/..` thoát khỏi path dự định. Id thật không bao giờ như vậy → coi là **không phải thành viên** |
| `redirect: 'manual'` | Nếu bị chuyển hướng, không để request mang `x-internal-secret` đi tới chỗ khác |
| `AbortSignal.timeout` | Chat-service treo thì request search không treo theo |
| Kiểm `typeof isMember === 'boolean'` | Body `{ isMember: "false" }` (chuỗi!) mà dùng `if (isMember)` sẽ **cho qua** vì chuỗi không rỗng là truthy. Sau vòng sửa Task 5 có test cho đúng trường hợp này |
| Log lý do trước khi ném 503 | Bản đầu nuốt lỗi im lặng nên khi 503 không biết vì sao (sửa ở `7e06d83`) |

### 5.3 DTO và controller

```ts
SearchQueryDto: q  — chuỗi, trim, 1–200 ký tự; limit — mặc định 20, 1..50 (limit > 50 → 400); cursor — tùy chọn
```

- `limit > 50` trả **400** thay vì lặng lẽ cắt xuống 50. *Quyết định của plan:* lỗi rõ ràng hơn kết quả bị cắt không báo.
- Lỗi cursor → **400**. Lỗi ES (không với tới, timeout 5000ms, 5xx…) → **503** `Search unavailable`, **không bao giờ 500**; client ES cấu hình `maxRetries: 0` và `requestTimeout: 5000` để lỗi lộ ra nhanh, không treo.
- Phân biệt khi log: `ElasticsearchClientError` → `warn` (dự kiến được); lỗi khác → `error` (bất thường).

> Vì sao search-service trả `503` còn gateway khi service phía sau không với tới lại trả `500`? Đó là mẫu có sẵn của gateway (xem [Giới hạn đã biết](#giới-hạn-đã-biết) #4).

---

## Task 6 — Route trên gateway

**Mục tiêu:** client chỉ biết gateway; gateway chuyển `GET /rooms/:roomId/search` sang search-service.

```ts
@Get('rooms/:roomId/search')     // khai báo TRƯỚC rooms/*
```

**Thứ tự khai báo quan trọng:** route `rooms/*` (catch-all tới chat-service) khớp mọi thứ dưới `rooms/`. Nếu nó đứng trước, `GET /rooms/x/search` sẽ bị chuyển nhầm sang chat-service và 404. NestJS khớp theo **thứ tự khai báo**, nên route cụ thể hơn phải đứng trước route tổng quát.

- URL đích: `SEARCH_SERVICE_URL` (mặc định `http://localhost:3040`).
- `forward()` giữ nguyên nếp cũ: chỉ chuyển `authorization` và `x-correlation-id`. Gateway **không** tự xác thực hộ — search-service tự verify JWT, nên gateway không phải nơi duy nhất giữ an ninh.

---

## Task 7 — Cache-aside cho trang đầu `getMessages()`

**Mục tiêu:** đọc cache thật, không bao giờ trả dữ liệu cũ cho người vừa gửi tin, không bao giờ làm hỏng request vì Redis.

### 7.1 Khóa và vòng đời

| Khóa | Nội dung | TTL |
|---|---|---|
| `chat:msgs:ver:{roomId}` | Số version của phòng (thiếu = `0`) | 1 ngày (`EXPIRE` mỗi lần `INCR`) |
| `chat:msgs:{roomId}:v{ver}:first:{limit}` | JSON `{ items, nextCursor }` | **60 giây** |

Chỉ cache khi **không có `cursor`** và `1 ≤ limit ≤ 50` (khóa dùng `limit` *sau khi* áp mặc định 20). Các trang sau (có cursor) luôn xuống DB.

### 7.2 Luồng đọc (`RoomsService.getMessages`)

```ts
await this.assertMember(userId, roomId);                  // (1) PHÂN QUYỀN TRƯỚC, không bao giờ cache
const cached = await this.pageCache.lookup(roomId, limit); // (2)
if ('hit' in cached) return cached.hit;
const page = await this.queryMessages(...);                // (3) miss → DB
const plain = JSON.parse(JSON.stringify(page));            // (4) cùng dạng với cache
await this.pageCache.store(cached.miss, plain);            // (5) ghi dưới khóa version ĐÃ ĐỌC ở (2)
return plain;
```

| Bước | Vì sao |
|---|---|
| (1) `assertMember` trước | Không bao giờ để cache quyết định phân quyền: người bị loại khỏi phòng không được đọc trang đã cache |
| (4) round-trip JSON | DB trả `Date`, cache lưu **chuỗi**. Nếu miss trả `Date` còn hit trả chuỗi thì body HTTP có thể khác nhau. Ép cả hai về dạng đã serialize → test so sánh body hit vs miss **giống hệt** |
| (5) ghi dưới khóa của version đã đọc | **Chính điểm này chặn race** — xem 7.3 |

### 7.3 Vì sao versioned key chặn được race

```
t0  Reader A: GET ver = 5 → key = …:v5:first:20 → miss → bắt đầu đọc DB (chưa có tin mới)
t1  Writer B: tạo tin mới → INCR ver  (ver = 6)
t2  Reader A: SET …:v5:first:20 = trang CŨ        ← ghi vào khóa v5
t3  Reader C: GET ver = 6 → key = …:v6:first:20 → miss → đọc DB → thấy tin mới ✔
```

Trang cũ nằm ở khóa `v5` — **không ai đọc `v5` nữa** (mọi reader giờ thấy ver = 6), nó tự hết TTL sau 60s. Với `DEL` thuần, bước t2 sẽ ghi trang cũ vào đúng khóa mà mọi người đang đọc. Có **mutation test** chứng minh: đổi sang `DEL` thì test race đỏ.

`INCR` nằm *trước* khi trả response `sendMessage` → người gửi luôn thấy tin của mình ở lần tải kế tiếp (anti-goal #3).

### 7.4 `MessagePageCache` — không bao giờ ném lỗi

```ts
lookup(roomId, limit) → { hit } | { miss: { key } }     // lỗi Redis → miss với key = null
store(ticket, page)                                       // key null → bỏ qua; lỗi → log warn
invalidate(roomId)                                        // INCR + EXPIRE; lỗi → log warn
```

| Chi tiết | Vì sao |
|---|---|
| Mỗi lệnh Redis bị **đua với timeout 250ms** (`CACHE_REDIS_TIMEOUT_MS`) | Redis treo/chết không được kéo theo mọi request. Chậm hơn 250ms coi như miss |
| `clearTimeout` trong `finally` | Không để timer sống rò sau khi lệnh xong |
| Lỗi → miss (`key: null`) | Cache là **tối ưu**, không phải nguồn sự thật: hỏng thì xuống DB |
| `invalidate` lỗi chỉ log | Nếu `INCR` hỏng, trang cũ có thể tồn tại **tối đa 60s** (TTL của khóa dữ liệu) — chặn trên của sai lệch, chấp nhận thay vì làm fail việc gửi tin |

### 7.5 `sendMessage` và thứ tự bước

```ts
const message = await this.prisma.message.create(...);     // 1. ghi DB (nguồn sự thật)
await this.pageCache.invalidate(roomId);                    // 2. INCR (không ném)
try { await this.redis.publish('chat:message:new', ...) }   // 3. realtime — try/catch, log
catch (err) { this.logger.warn(...) }
await this.announceMessageCreated(message, correlationId);  // 4. event cho 3 consumer
return message;
```

**Bước 3 đã được bọc try/catch ở Phase 8** (trước đó `redis.publish` không được bảo vệ). Lý do: tin nhắn **đã lưu DB**. Nếu Redis chết mà ném lỗi → sender nhận 500 cho một tin đã lưu → họ gửi lại → **tin trùng**. Đẩy realtime là best-effort. Đánh đổi: khi Redis chết, người nhận không được đẩy realtime tức thời, nhưng tin vẫn có trong DB và hiện ở lần tải kế tiếp.

### 7.6 Test lỗi theo từng lệnh

Có test riêng khi **từng** lệnh `get`, `set`, `incr`, `expire` bị lỗi (không chỉ "Redis chết hẳn"): mỗi trường hợp xác nhận request vẫn thành công và trả dữ liệu đúng. Một test chỉ kiểm "Redis chết hẳn" có thể xanh trong khi chỉ riêng `expire` lỗi vẫn làm hỏng request.

---

## Task 8 — Smoke test và kiểm chứng cuối

`scripts/smoke-phase8.sh` khởi động auth (3010), chat (3000), gateway (3020) và search-service (3040, index riêng `messages_smoke`), rồi chạy qua **gateway thật**:

| Bước | Kiểm tra |
|---|---|
| Gửi "xin chào buổi sáng", tìm `chao buoi` | **Thấy** (khớp không dấu, poll chờ index) |
| Phòng một người | Tin của phòng solo **vẫn tìm được** (kết quả của Task 2) |
| User ngoài phòng tìm | **403** |
| Không token | **401** |
| `q` rỗng | **400** |
| Trang đầu `getMessages` | Có **khóa dữ liệu trong Redis** (quan sát được cache hit/ghi) |
| Gửi tin mới rồi tải trang đầu | **Thấy tin mới** (version tăng) |
| Log các service | Không có `error`/`exception` |

**Hai lỗi smoke được sửa (commit `c75a3e6`):**
- Kiểm khóa cache bằng một lần đọc đơn → có thể xem trước khi ghi xong. Sửa thành **poll** có timeout.
- `curl … | grep -q` dưới `set -o pipefail`: `grep -q` thoát sớm khi đã khớp → `curl` bị SIGPIPE → pipeline trả mã lỗi dù kết quả đúng → **false-fail**. Sửa bằng cách bắt output vào biến rồi kiểm.

**Kết quả xác nhận (cây cuối):** root **129** test (1 skipped), search-service **117**, gateway **87**. Các package khác (chạy sau Task 8): auth 33, notification 75 (2 skipped), analytics 51. Smoke toàn `ok`.

**Review cuối** không có lỗi Critical, xác nhận không có đường nào để tin của phòng này tới người không thuộc phòng. Một lỗi Important duy nhất (XSS ở `highlight`, mục 3.4) đã được sửa ở commit `21314c6`, cùng: `requestTimeout` cho client ES, test emoji/nội dung dài, ghi chú tác động lên analytics.

---

## Bảng so sánh ba consumer

| Khía cạnh | notification (Phase 6) | analytics (Phase 7) | search (Phase 8) |
|---|---|---|---|
| Side-effect | Gọi webhook ra ngoài | Ghi Postgres (có điều kiện) | Ghi Elasticsearch (`_id = messageId`) |
| Tự idempotent? | Không → cần Redis claim | Có (khóa chính + upsert) | Có (`_id`) |
| `prefetch` | 1 | 10 | 10 |
| Event nghe | `message.created` | `message.created` + `message.read` | `message.created` |
| Retry | 3 bậc TTL + DLQ | 1 queue TTL + DLQ, `MAX_ATTEMPTS=3` | 1 queue TTL + DLQ, `MAX_ATTEMPTS=3` |
| Phân loại lỗi | 4xx → rejected, 429/5xx → retry | schema hỏng → DLQ; lỗi DB → retry | schema hỏng/ES 4xx (≠429) → DLQ ngay; còn lại retry |
| Dead-letter | Default exchange | Default exchange | Default exchange |
| HTTP | Không | Nội bộ (stats) | **Công khai** qua gateway, tự verify JWT |
| Lưu dữ liệu | Redis | Postgres riêng | Elasticsearch |

**Bài học tổng quát:** cả hai consumer sau đều **bỏ được cơ chế chống trùng** vì làm side-effect tự idempotent. Điểm mới của search-service so với analytics là nó **phục vụ truy vấn của người dùng cuối**, nên phần khó nhất không còn là xử lý event mà là **phân quyền ở biên** (JWT + membership, fail closed).

---

## Bảng quyết định thiết kế

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| Tìm trong **một phòng** | Phân quyền đơn giản: một phòng = một lần kiểm membership | Xuyên phòng (cần membership ở search-service hoặc gọi chéo nhiều phòng) |
| gateway → search-service **trực tiếp** | chat-service không gánh thêm; gateway vẫn là cửa duy nhất | Đi qua chat-service làm trung gian |
| search-service tự verify JWT (JWKS) + hỏi chat-service membership | Không tin header danh tính nào ngoài JWT đã verify; không cache quyết định phân quyền | Cache `isMember` (rủi ro rò quyền) |
| **Fail closed** (503) | Không chắc ai là ai thì không trả gì | Trả kết quả khi không xác minh được |
| Elasticsearch | Đúng stack roadmap, học full-text thật | Postgres full-text (gọn hơn nhưng không học được ES) |
| `message.created` mang `content` | Consumer tự đủ, không coupling đồng bộ | Search-service gọi ngược chat-service |
| `_id = messageId` | Tin bất biến → index lại là no-op; idempotent | Bảng/khóa dedupe |
| `match`, không `query_string` | `q` là văn bản thuần, không chèn được toán tử | `query_string` |
| `term roomId` trong `filter` | Khóa mọi truy vấn vào đúng phòng ở tầng ES | Lọc `roomId` sau khi lấy kết quả |
| `asciifolding` | "hom nay" khớp "hôm nay" | Analyzer tiếng Việt chuyên dụng (ngoài phạm vi) |
| `search_after` + cursor opaque | Ổn định hơn `from/size`, không đếm tổng | Offset; PIT (đắt, chấp nhận lệch nhẹ giữa hai trang) |
| `limit > 50` → 400 | Lỗi rõ thay vì cắt im lặng | Tự cắt xuống 50 |
| `highlight.encoder = 'html'` | Chặn XSS qua nội dung tin nhắn | Escape ở client (dễ quên) |
| Lỗi ES → 503, `maxRetries: 0`, `requestTimeout: 5000` | Lỗi lộ nhanh và rõ, không treo, không 500 | Retry trong client (che giấu sự cố, kéo dài request) |
| Cache khóa có version | Chặn race reader-chậm ghi lại trang cũ | `DEL` thuần; write-through (hai nguồn sự thật dễ lệch) |
| `assertMember` trước cache | Không cache quyết định phân quyền | Cache cả kết quả kiểm quyền |
| Timeout 250ms cho mỗi lệnh Redis cache | Redis chậm/chết không kéo cả request | Chờ vô hạn |
| Bọc `redis.publish` bằng try/catch | Tin đã lưu thì không được báo lỗi (tránh gửi lại gây trùng) | Để ném → 500 cho tin đã lưu |
| Luôn publish `message.created` | Search cần cả tin của phòng một người | Giữ nhánh "không có người nhận thì thôi" |
| `.` và `..` coi như không phải thành viên | Chặn thoát path khi `fetch` chuẩn hoá dot-segment | Chỉ `encodeURIComponent` |
| Copy `JwksService`/topology thay vì tách package chung | Nếp repo: mỗi service độc lập | Tách thư viện dùng chung |
| Loại `search-service` khỏi build gốc | Tránh `dist/` cũ và output lệch | Để build gốc compile tất cả |

---

## Chuyện gì xảy ra khi… (kịch bản lỗi)

| Tình huống | Hệ thống phản ứng |
|---|---|
| Event `message.created` bị giao **trùng** | Index lại cùng `_id` → một document duy nhất |
| ES chập chờn / 5xx / 429 | Retry qua `search.retry` (TTL cố định), tối đa 3 lần xử lý, rồi DLQ `retries-exhausted` |
| ES từ chối document (4xx ≠ 429) | DLQ ngay, `x-reason: poison`, **không** retry |
| Event sai schema / JSON hỏng | DLQ ngay với `x-reason` |
| Index chưa tạo xong lúc khởi động | Không sập; message đầu tiên thử tạo lại |
| Không chuyển tiếp nổi message (broker trục trặc) | Chờ `reconnectDelayMs` rồi `nack(requeue)` — không mất |
| SIGTERM khi đang xử lý / đang start | Chờ lần start dở, hủy consumer, chờ handler đang chạy xong rồi mới thoát |
| search-service retry | Về `search.work` **qua default exchange** → notification/analytics **không** nhận bản trùng |
| `GET /search` không có token / token sai | 401 |
| `GET /search` bởi người **không** thuộc phòng | **403** |
| chat-service không trả lời / timeout / trả 5xx/3xx / body lạ | **503** (không bao giờ trả kết quả) |
| `isMember` là chuỗi `"false"` thay vì boolean | Coi là lỗi → 503 (không để chuỗi truthy lọt qua) |
| `roomId` hoặc `userId` là `.` / `..` | Coi là không phải thành viên → 403 |
| `q` rỗng / quá 200 ký tự / `limit > 50` | 400 |
| `q` chứa `roomId:khac OR *` | Là văn bản thuần; không đọc được phòng khác |
| `cursor` hỏng / sai hình dạng | 400 |
| ES không với tới lúc search | 503 `Search unavailable` |
| Tin nhắn chứa `<img onerror=…>` | `highlight` trả đã escape; không có HTML sống |
| Reader chậm ghi lại trang cũ sau khi có tin mới | Ghi vào khóa version cũ → không ai đọc; người dùng thấy tin mới |
| Redis chết lúc đọc trang đầu | Coi là miss, xuống DB, trả dữ liệu đúng |
| Redis chết lúc gửi tin | Tin vẫn lưu và trả 201; chỉ mất đẩy realtime và invalidate (log warn) |
| `INCR` lỗi riêng lẻ | Trang đầu có thể cũ tối đa 60s (TTL), không fail request |
| Redis chậm hơn 250ms | Lệnh bị bỏ, coi như miss |
| RabbitMQ chết lúc gửi tin | Tin vẫn lưu (publish nền, nuốt lỗi); search thiếu tin đó (không có outbox) |

---

## Giới hạn đã biết

1. **Tin nhắn tạo trước Phase 8 không được index** (không backfill).
2. **Chưa có outbox:** chat-service crash giữa lưu DB và publish thì mất event → tin thiếu trong index (cùng loại với Phase 6–7).
3. **Cần chạy search-service ít nhất một lần trước khi đưa vào dùng** để queue `search.work` được tạo; nếu không, event publish trước đó **không có queue nào bắt** (exchange topic bỏ message không có binding).
4. **Gateway trả 500 khi service phía sau không với tới được** (mẫu có sẵn của gateway, chưa đổi). Search-service tự trả 503 đúng, nhưng nếu nó sập hẳn thì client thấy 500 qua gateway.
5. **Index bị xoá lúc đang chạy sẽ được tạo lại với mapping động** (sai analyzer): vì `indexReady` đã được cache nên consumer không biết phải `ensureIndex` lại.
6. **`SearchConsumer.current` không bị xoá khi kết nối lại** — `isConsuming()` có thể báo `true` sai ngay sau reconnect. Cần sửa trước khi làm health/readiness ở Phase 9. (Phase 9: đã sửa ở commit `9dd8bd1` — `isConsuming()` so `current.channel` với `broker.currentChannel()`, ở cả ba consumer.)
7. **Analytics đổi hành vi:** vì phòng một người nay cũng publish, analytics đếm các tin này **từ nay**; tin trước Phase 8 trong các phòng đó vẫn không được đếm → số liệu lịch sử là **hỗn hợp**.
8. **Độ trễ publish pub/sub khi Redis chết chưa được chặn** (có từ trước): timeout 250ms chỉ áp cho cache, không áp cho `redis.publish('chat:message:new')`.
9. **Chưa có test cho token hết hạn / sai issuer / sai audience / `kid` lạ** ở search-service (logic copy từ gateway đã được test ở đó).
10. **Smoke script chưa kiểm cổng trống trước khi chạy** (nếu cổng bận có thể kiểm nhầm service khác).
11. **Khối ES trong `test-infra.sh` chỉ mới kiểm cú pháp**, chưa chạy thật; hạ tầng test chạy qua Docker.
12. **Không có UI** cho ô tìm kiếm, không tìm xuyên phòng, không đồng bộ sửa/xoá tin (hệ thống chưa có), không analyzer tiếng Việt chuyên dụng.
13. **Chưa có health/readiness và metrics DLQ** → Phase 9. (Phase 9: health/readiness đã làm — xem [`phase9-explain`](./2026-12-07-phase9-health-readiness-explain.md); metrics DLQ vẫn mở.)

---

## Tự kiểm tra

1. Cache chỉ-ghi là gì và vì sao nó vô dụng? Chỉ ra dòng nào làm `getMessages()` không bao giờ dùng cache.
2. Vẽ lại race "reader chậm ghi trang cũ" khi dùng `DEL`. Versioned key chặn nó bằng cách nào — trang cũ đi đâu?
3. Vì sao `assertMember` phải chạy **trước** khi chạm cache? Chuyện gì xảy ra nếu cache cả kết quả phân quyền?
4. Vì sao đường miss cũng phải `JSON.parse(JSON.stringify(...))` trước khi trả?
5. Nếu `INCR` lỗi, trang cũ tồn tại tối đa bao lâu và vì sao chấp nhận mức đó thay vì fail việc gửi tin?
6. Vì sao bọc `redis.publish('chat:message:new')` bằng try/catch? Hậu quả của việc để nó ném lỗi khi tin đã lưu DB?
7. Vì sao `message.created` mang `content` thay vì để search-service gọi chat-service? Vì sao dùng `Array.from` khi cắt 4000 ký tự?
8. Vì sao phải bỏ nhánh "không có người nhận thì không publish"? Nó ảnh hưởng tới analytics như thế nào?
9. Khác nhau giữa `keyword` và `text`? Vì sao `roomId` là `keyword` còn `content` là `text`?
10. `asciifolding` giúp gì? Cho ví dụ truy vấn nào khớp nhờ nó.
11. Vì sao dùng `match` mà không `query_string`? Cho một chuỗi `q` sẽ gây hại nếu dùng `query_string`.
12. Vì sao `roomId` nằm trong `bool.filter` và lấy từ path (đã qua guard) thay vì từ `q`?
13. Vì sao sort cần `messageId` làm tiêu chí cuối? Vì sao lấy `limit + 1` bản ghi?
14. XSS ở `highlight` xảy ra thế nào và `encoder: 'html'` chặn nó ra sao? Vì sao review từng task không bắt được còn review cuối bắt được?
15. "Fail closed" nghĩa là gì? Liệt kê các trường hợp search-service trả 503 thay vì kết quả.
16. Vì sao `{ isMember: "false" }` nguy hiểm nếu code chỉ viết `if (isMember)`?
17. Vì sao `.` và `..` phải bị xử lý riêng dù đã `encodeURIComponent`? Vì sao `redirect: 'manual'`?
18. Vì sao route search trên gateway phải khai báo **trước** `rooms/*`?
19. Phân biệt lỗi `retry` và `poison` ở consumer. Vì sao 429 thuộc `retry` còn 400 thuộc `poison`?
20. Vì sao consumer cần `starting` và `isConsuming()`? Lỗi shutdown nào đã xảy ra khi thiếu chúng?
21. Vì sao việc thêm `search-service` mà không loại khỏi `tsconfig` gốc làm toàn bộ event vào DLQ? Chuỗi nguyên nhân – hệ quả là gì?
22. Vì sao `curl | grep -q` dưới `pipefail` có thể false-fail?
