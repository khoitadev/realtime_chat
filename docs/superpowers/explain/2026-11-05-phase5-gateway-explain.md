# Phase 5 — Giải thích chi tiết: Tách gateway (WebSocket + reverse proxy)

> Bản đọc hiểu của plan
> [`2026-11-05-phase5-gateway-plan.md`](../plans/2026-11-05-phase5-gateway-plan.md)
> (spec: [`design`](../specs/2026-11-05-phase5-gateway-design.md)).
>
> Với mỗi đoạn code: **nó nghĩa là gì → tại sao cần → tại sao chọn cách này → hoạt động thế nào.**
> Nên đọc trước: [`phase2`](./2026-11-01-phase2-realtime-websocket-explain.md) (gateway, ticket),
> [`phase3`](./2026-11-03-phase3-redis-scale-readiness-explain.md) (Redis adapter, presence),
> [`phase4`](./2026-11-05-phase4-auth-service-explain.md) (JWKS, auth-service).
>
> ⚠️ Đã đối chiếu plan với git. Plan có **vài lỗi thật** đã bị phát hiện và sửa khi triển khai
> (bypass xác thực khi thiếu secret, guard bị AND, tin nhắn tới 2 lần, ack treo, injection đường dẫn…).
> Xem [Điều chỉnh sau khi triển khai](#điều-chỉnh-sau-khi-triển-khai) — đây là phần đáng đọc nhất của tài liệu này.

---

## Mục lục

0. [Bài toán Phase 5 giải quyết](#0-bài-toán-phase-5-giải-quyết)
1. [Khái niệm cần nắm](#1-khái-niệm-cần-nắm)
2. [Bức tranh tổng thể](#2-bức-tranh-tổng-thể)
3. [Vấn đề cốt lõi: ai emit `message:new`?](#3-vấn-đề-cốt-lõi-ai-emit-messagenew)
4. [Phần A — chat-service (Task 1–8)](#phần-a--chat-service-task-18)
5. [Phần B — dựng gateway (Task 9–16)](#phần-b--dựng-gateway-task-916)
6. [Phần C — EventsGateway (Task 17–19)](#phần-c--eventsgateway-task-1719)
7. [Phần D — reverse proxy + ráp module (Task 20–22)](#phần-d--reverse-proxy--ráp-module-task-2022)
8. [Phần E — web/ (Task 23) và nghiệm thu (Task 24)](#phần-e--web-task-23-và-nghiệm-thu-task-24)
9. [Điều chỉnh sau khi triển khai](#điều-chỉnh-sau-khi-triển-khai)
10. [Bảng quyết định thiết kế](#bảng-quyết-định-thiết-kế)
11. [Chuyện gì xảy ra khi… (kịch bản)](#chuyện-gì-xảy-ra-khi-kịch-bản)
12. [Giới hạn đã biết](#giới-hạn-đã-biết)
13. [Tự kiểm tra](#tự-kiểm-tra)

---

## 0. Bài toán Phase 5 giải quyết

Sau Phase 4 vẫn còn một cục: chat-service vừa làm **rooms/messages** (HTTP + DB) vừa giữ **tất cả WebSocket**
(gateway, ticket, presence). Phase 5 tách phần realtime ra **gateway** — một service riêng:

| Trước | Sau |
|---|---|
| `web/` gọi 2 backend (`AUTH_URL`, `NEST_URL`) + WebSocket vào chat-service | `web/` chỉ biết **một** `GATEWAY_URL` (cổng 3020) |
| WebSocket sống chung process với rooms/messages | `gateway/` giữ **mọi socket**, không đụng DB |
| chat-service tự `emit('message:new')` ngay sau khi lưu | chat-service **không có socket** → phải *thông báo* cho gateway qua **Redis pub/sub** |
| Gửi tin bằng REST **không** làm client WS thấy tin (lỗ hổng cũ) | Gửi tin bằng REST **cũng** realtime (vì mọi đường đều publish) |

Gateway làm hai việc:
1. **Reverse proxy "ngu"** cho REST: `/auth/*` → auth-service, `/rooms*` → chat-service (chuyển nguyên header `Authorization`, không tự verify).
2. **Chủ sở hữu WebSocket**: ticket, kết nối, room subscribe, presence, phát `message:new`.

---

## 1. Khái niệm cần nắm

| Thuật ngữ | Nghĩa |
|---|---|
| **API Gateway** | Một điểm vào duy nhất đứng trước các service |
| **Reverse proxy** | Nhận request rồi chuyển tiếp tới server phía sau, trả kết quả về |
| **"Dumb" proxy** | Chỉ chuyển tiếp; không xác thực, không biến đổi nghiệp vụ. Service đích vẫn tự bảo vệ mình |
| **Redis pub/sub** | `PUBLISH channel msg` → mọi connection đã `SUBSCRIBE channel` nhận. Fire-and-forget |
| **Subscriber connection** | Connection Redis ở chế độ subscribe **không chạy được lệnh thường** → cần `duplicate()` riêng |
| **Internal API** | Endpoint chỉ cho service gọi nhau, bảo vệ bằng `X-Internal-Secret` |
| **Shared secret** | Chuỗi bí mật dùng chung giữa hai service (ở đây `INTERNAL_SECRET`) |
| **Confused deputy** | Service tin tưởng bị lừa làm việc thay kẻ tấn công. Ở đây: gateway gắn secret vào request → nếu cho client chèn đường dẫn tuỳ ý, gateway sẽ "gọi hộ" |
| **Guard (NestJS)** | Class quyết định request có được vào route không. **Nhiều guard xếp chồng theo AND** |
| **`socket.local`** | Chỉ phát tới socket của **instance hiện tại**, không qua Redis adapter |
| **Ack** | Callback mà client truyền vào `emit`; server trả lời qua nó |
| **Stub (HTTP thật)** | Server HTTP tối giản đóng vai chat-service trong test của gateway (không mock hàm) |
| **Path injection** | Đưa `/`, `#`, `..` vào tham số để thay đổi đường dẫn thực sự được gọi |

---

## 2. Bức tranh tổng thể

```
                         ┌───────────────────────── gateway :3020 ─────────────────────────┐
 Trình duyệt ──REST──►   │ ProxyController: /auth/* ───────────────────────────► auth-service :3010
 (qua Next.js BFF)       │                  /rooms* ────────────────────────────► chat-service :3000
                         │ POST /ws-ticket (xử lý tại chỗ, JWKS verify)             ▲   ▲
                         │                                                          │   │
 Trình duyệt ──WebSocket►│ EventsGateway                                            │   │ X-Internal-Secret
                         │   room:subscribe  ──► InternalChatClient ── HTTP ────────┘   │ (+ X-Internal-User-Id)
                         │   message:send    ──►        │                               │
                         │   presence        ──► Redis (Set, heartbeat)                 │
                         │                                                              │
                         │ MessageSubscriberService ◄── Redis pub/sub "chat:message:new" ◄── chat-service
                         └──────────────────────────────────────────────────────────────┘     (sau khi lưu DB)
```

Điểm quan trọng: **gateway không có DB, không import code từ `src/`** — chỉ nói chuyện với phần còn lại qua
**HTTP** (internal API) và **Redis** (pub/sub + ticket + presence).

---

## 3. Vấn đề cốt lõi: ai emit `message:new`?

Trước Phase 5, `EventsGateway.handleMessageSend` lưu DB rồi tự `server.to(room).emit('message:new')` — vì socket và DB cùng process.

Sau khi tách: chat-service lưu DB nhưng **không giữ socket nào**; gateway giữ socket nhưng **không biết có tin mới**. Cần một kênh:

```
chat-service: lưu DB ──► redis.publish('chat:message:new', {roomId, message})
gateway     : subscribe 'chat:message:new' ──► server.to(roomId).emit('message:new', message)
```

Quy tắc xuyên suốt: **gateway KHÔNG BAO GIỜ tự emit `message:new` từ handler WS**; chỉ `MessageSubscriberService` làm việc đó.

Nhờ vậy **mọi đường gửi tin** (WS, REST qua gateway, REST gọi thẳng chat-service) đều đi qua `RoomsService.sendMessage()` → đều publish → đều realtime.
Đây là cách vá "lỗ hổng cũ": trước đây gửi bằng REST không ai nhận được realtime.

Đây cũng là bài học "service không giữ socket phải đẩy cập nhật qua message broker" (ở đây dùng Redis pub/sub; Phase 6 sẽ dùng RabbitMQ cho tác vụ cần bền vững).

> **Vì sao pub/sub chứ không để gateway gọi ngược?** Chat-service không biết gateway có mấy instance, ở đâu. Pub/sub tách rời:
> chat-service chỉ "nói to" lên một kênh; bao nhiêu gateway lắng nghe cũng được.

---

## Phần A — chat-service (Task 1–8)

### Task 1 — `RoomsService.isMember()`

```ts
async isMember(userId, roomId): Promise<boolean> {
  const m = await this.prisma.roomMember.findUnique({ where: { roomId_userId: { roomId, userId } } });
  return m !== null;
}
async assertMember(userId, roomId) {
  if (!(await this.isMember(userId, roomId))) throw new ForbiddenException('Not a member of this room');
}
```

- `isMember` trả `boolean`; `assertMember` giờ **gọi lại** `isMember` → một nguồn logic, hành vi/exception của `assertMember` **không đổi**.
- `roomId_userId` là khoá unique ghép của Prisma (`@@unique([roomId, userId])`) → tìm theo cả hai trong một truy vấn có index.
- Cần `isMember` (trả boolean) vì internal API phải trả `{ isMember: true/false }` chứ không ném 403.

### Task 2 — `InternalAuthGuard`

Chỉ cho request mang **đúng** header `X-Internal-Secret`. Dùng cho các endpoint `/internal/*`.

> ⚠️ Plan viết `if (req.headers['x-internal-secret'] !== process.env.INTERNAL_SECRET)`. Nếu **cả hai đều `undefined`**
> (thiếu header **và** quên đặt biến môi trường) thì `undefined !== undefined` là `false` → **cho qua**. Code thật thêm `!secret ||` — xem Điều chỉnh #1.

### Task 3 — `JwtOrInternalAuthGuard`

Cho route `POST /rooms/:roomId/messages` nhận **một trong hai**:

```ts
if (secret && secret === process.env.INTERNAL_SECRET) {     // gateway gọi hộ user WS
  const userId = req.headers['x-internal-user-id'];
  if (!userId || typeof userId !== 'string') throw new UnauthorizedException('Missing X-Internal-User-Id');
  req.user = { id: userId };                                // "tin" userId do gateway khai báo
  return true;
}
return this.jwtGuard.canActivate(context);                  // còn lại: JWT thật như cũ
```

**Vì sao cần?** Gateway nhận tin qua WebSocket (user xác thực bằng *ticket*, không có JWT). Khi gọi sang chat-service
nó **không có JWT của user**. Thay vào đó gateway chứng minh "tôi là gateway" bằng secret, rồi khai báo "việc này làm
thay user X". Chat-service tin `X-Internal-User-Id` **chỉ vì** secret đúng.

**Vì sao `typeof userId !== 'string'`?** Header lặp có thể thành mảng; bắt buộc là chuỗi.

> Hệ quả bảo mật (đã ghi ở spec): `INTERNAL_SECRET` là lớp phòng thủ **duy nhất** ở Phase 5 (chưa cách ly mạng — Phase 9; Phase 9 hoãn deploy nên vẫn mở).
> Lộ secret ⇒ giả danh được **bất kỳ user** ở route này.

### Task 4 — `InternalController` (2 endpoint nội bộ)

```
GET /internal/rooms/:roomId/members/:userId  → { isMember: boolean }      (cho room:subscribe)
GET /internal/users/:userId/room-ids         → { roomIds: string[] }      (cho presence broadcast)
```

Chỉ `InternalAuthGuard`. Mỗi endpoint bọc đúng một hàm `RoomsService` đã có (`isMember`, `listRoomIdsOf`) — gateway **không có DB**, nên
phải hỏi chat-service thay vì tự query.

### Task 5 — `sendMessage` publish Redis

```ts
const message = await this.prisma.message.create({ data: { roomId, senderId: userId, content } });
await this.redis.publish('chat:message:new', JSON.stringify({ roomId, message }));
return message;
```

- Publish **sau** khi lưu thành công — không bao giờ thông báo cho tin chưa lưu.
- Payload `{ roomId, message }`: gateway cần `roomId` để biết phát vào room nào, và `message` để gửi nguyên cho client.
- Test thật: tự `subscribe` tạm kênh, gọi `sendMessage`, kiểm nhận đúng payload. Không mock `publish`.
- `RoomsService` giờ inject `REDIS` (global từ `RedisModule`).

> ⚠️ Plan nói "giữ `@UseGuards(JwtAuthGuard)` ở class và override ở method bằng `@UseGuards(JwtOrInternalAuthGuard)` — method-level thắng
> class-level". **Sai với NestJS**: guard **cộng dồn (AND)**, không override. Xem Điều chỉnh #2.

### Task 6 — `PresenceService` chỉ còn **đọc**

`connect/disconnect/touch` (phần ghi) chuyển sang gateway. chat-service giữ lại `isOnline`, `onlineAmong` (cho `GET /rooms/:id/presence`).
Constructor không còn `PRESENCE_OPTIONS` (chỉ cần Redis); `onModuleInit` chỉ đăng ký script `presenceIsOnline`.

**Vì sao chat-service vẫn đọc presence?** Endpoint REST `GET /rooms/:roomId/presence` (Phase 3) nằm ở chat-service (nó hỏi DB lấy member +
Redis hỏi online). Ai **ghi** (gateway) và ai **đọc** (chat-service) khác nhau nhưng chia sẻ cùng schema key Redis.

### Task 7 — Viết lại `presence.controller.spec` không dùng socket thật

Spec cũ dùng `createInstance()` + socket thật để "làm user online". Giờ chat-service không còn `EventsGateway` ⇒ spec dựng một app Nest tối giản
(`PresenceController` + `RoomsService` + `PresenceService` + `AuthModule`) và giả lập trạng thái online bằng cách **ghi thẳng key presence vào Redis**
(`SADD` + `SET ... EX 60`) — đúng thứ mà `connect()` của gateway sẽ ghi. Vẫn là Redis thật, chỉ bỏ phần socket.

### Task 8 — Xoá file WS khỏi chat-service

Xoá: `events.gateway`, `ws-ticket.*`, `redis-io.adapter`, `multi-instance.spec`, `presence.lifecycle.spec`, `realtime.module`. Thêm `PresenceModule`
(chỉ `PresenceController` + `PresenceService` đọc). `main.ts` đơn giản lại — **chat-service giờ là HTTP thuần**, không còn adapter/shutdown hook WS.
Những file bị xoá **không mất** mà được viết lại ở `gateway/` (Phần B–C).

---

## Phần B — dựng gateway (Task 9–16)

### Task 9 — Scaffold `gateway/`

Project NestJS độc lập (cổng 3020), thêm dependency `@nestjs/axios` (cho reverse proxy). Loại `gateway` khỏi `tsconfig` gốc (như `web`, `auth-service`).

### Task 10 — Test helper riêng của gateway

Sao chép `helpers.ts`, `redis-cleanup.ts`, `jwt.ts` vào `gateway/test/` để gateway **tự đủ** (không import từ repo gốc → giữ ranh giới "gateway không import `src/`").
Một lỗi nhỏ được vá sau: thiếu helper giả mạo JWT (`41491f1`).

### Task 11 — Copy `RedisModule` + `RedisIoAdapter`

Nguyên văn từ chat-service. Ý nghĩa như Phase 3: `RedisIoAdapter` để `server.to(room).emit()` đi xuyên nhiều instance **gateway**.

### Task 12 — Copy JWKS verify (`JwksService`, `JwtStrategy`, `JwtAuthGuard`)

Gateway **xử lý trực tiếp** `POST /ws-ticket` (không proxy) nên phải tự verify JWT → cần bản copy cùng cơ chế JWKS (cùng `AUTH_JWKS_URL`, `JWT_ISSUER`, `JWT_AUDIENCE`).
**Trade-off:** lặp code, đổi lại gateway độc lập thật sự (không thư viện chung giữa service ở giai đoạn này).

### Task 13 — Copy `WsTicketService` + `WsTicketController`

Ticket ở **cùng nơi** với kết nối WS (gateway là nơi duy nhất consume ticket). Logic Redis `SET EX 30` + `GETDEL` (Phase 3) giữ nguyên. Test chuyển nguyên.

### Task 14 — Copy `PresenceService` đầy đủ

Gateway giữ bản **đọc + ghi** (Lua scripts connect/disconnect/touch/isOnline). Chat-service chỉ giữ bản đọc. Cả hai dùng chung key `presence:user:*` / `presence:socket:*`.

### Task 15 — `test/chat-stub.ts`: "chat-service giả" bằng HTTP thật

Server HTTP tối giản với các hàm điều khiển: `setMember(roomId, userId, bool)`, `setRoomIds`, `setSendMessageBehavior(fn)`, `lastInternalHeaders()`.
Đây là cùng ý với `startJwksServer` (Phase 4): **không mock hàm**, mà dựng đầu cuối mạng thật → kiểm được việc gateway **thực sự** gắn header, gọi đúng URL, xử lý status.

### Task 16 — `InternalChatClient`

Ba hàm gọi chat-service qua `fetch`:

| Hàm | Gọi | Dùng cho |
|---|---|---|
| `checkMembership(roomId, userId)` | `GET /internal/rooms/:roomId/members/:userId` | `room:subscribe` |
| `listRoomIds(userId)` | `GET /internal/users/:userId/room-ids` | presence broadcast |
| `sendMessage(roomId, userId, content)` | `POST /rooms/:roomId/messages` (+ `x-internal-secret`, `x-internal-user-id`) | `message:send` |

`baseUrl` và `secret` là **getter** đọc `process.env` mỗi lần gọi (không cache lúc khởi tạo) → test đổi env giữa các test được.

`sendMessage` trả `{ success: true }` hoặc `{ success: false, error }` (lấy `message` từ body lỗi của chat-service, ví dụ `'Not a member of this room'`); không ném — để gateway dùng trực tiếp làm ack.

> Plan ban đầu **không** kiểm `res.ok` ở `checkMembership`/`listRoomIds`, **không** timeout, **không** `encodeURIComponent`. Cả ba đều được vá — Điều chỉnh #4, #5.

---

## Phần C — EventsGateway (Task 17–19)

### Task 17 — Kết nối + presence

```ts
afterInit(server) {
  server.use(async (socket, next) => { ...consume ticket → socket.data.userId ... });    // như Phase 2–3
  server.on('connection', (socket) => void this.handleConnection(socket));
  server.on('connection', (socket) => socket.on('disconnect', () => void this.handleDisconnect(socket)));
  this.heartbeatTimer = setInterval(() => void this.refreshHeartbeats(), ...);
}
```

**Khác Phase 3:** `handleConnection/handleDisconnect` **không còn** là hook `OnGatewayConnection/OnGatewayDisconnect` mà gắn thẳng vào
`server.on('connection')` ngay sau middleware. Lý do (plan ghi): bài học Phase 2 — hook của Nest chạy theo thứ tự khó đoán so với middleware; còn
`server.on('connection')` chắc chắn chạy **sau** middleware nên `socket.data.userId` luôn có sẵn.

`broadcastPresence` giờ gọi `internalChatClient.listRoomIds(userId)` (HTTP nội bộ) thay vì `roomsService.listRoomIdsOf` (gọi trực tiếp DB). Phần còn lại giống Phase 3
(Redis Set, heartbeat, `presence:update` qua adapter, graceful shutdown).

### Task 18 — `room:subscribe` / `room:unsubscribe`

```ts
const isMember = await this.internalChatClient.checkMembership(body.roomId, client.data.userId);
if (!isMember) return { success: false, error: 'Not a member of this room' };
await client.join(body.roomId);
return { success: true };
```

Quyết định "có được vào room không" thuộc về chat-service (nơi có DB). Gateway chỉ hỏi và `join` socket. `room:unsubscribe` chỉ `leave` (không cần hỏi ai).

### Task 19 — `message:send` + `MessageSubscriberService`

**`message:send`:**

```ts
if (!body?.content || typeof body.content !== 'string' || !body.content.trim()) return { success:false, error:'content must not be empty' };
return this.internalChatClient.sendMessage(roomId, userId, content);     // chỉ trả ack — KHÔNG emit
```

Kiểm tra nội dung rỗng **trước** (không tốn một round-trip HTTP). Không emit gì: việc phát tin là của subscriber.

**`MessageSubscriberService`:**

```ts
this.sub = redis.duplicate();                       // connection riêng cho subscribe
await this.sub.subscribe('chat:message:new');
this.sub.on('message', (_ch, raw) => {
  const { roomId, message } = JSON.parse(raw);
  this.gateway.server.to(roomId).emit('message:new', message);   // ← bản code trong plan
});
```

- Subscribe ở `onModuleInit`, `unsubscribe` + `quit` ở `onModuleDestroy` (không để connection treo).
- `try/catch` quanh `JSON.parse`: payload hỏng chỉ log, **không** làm sập subscriber (một tin lỗi không được giết mọi tin sau).
- Dòng `server.to(roomId).emit` trong plan chính là nguồn bug **"tin nhắn tới 2 lần"** — Điều chỉnh #3.

---

## Phần D — reverse proxy + ráp module (Task 20–22)

### Task 20 — `ProxyController`

```ts
@All('auth/*')            → AUTH_SERVICE_URL
@All('rooms') @All('rooms/*') → CHAT_SERVICE_URL

private async forward(req, res, target) {
  const response = await firstValueFrom(this.http.request({
    method: req.method,
    url: `${target}${req.originalUrl}`,
    data: req.body,
    headers: req.headers.authorization ? { authorization: req.headers.authorization } : {},
    validateStatus: () => true,        // KHÔNG ném khi 4xx/5xx
  }));
  res.status(response.status).json(response.data);
}
```

- **Dumb proxy:** chỉ chuyển `Authorization` (nguyên văn) + body; service đích **tự verify JWT** như trước. Gateway không biết gì về người dùng ở đường REST.
  *Vì sao không verify tập trung rồi "inject identity"?* (phương án bị loại) — thêm phức tạp và chat-service mất khả năng tự vệ nếu bị gọi thẳng.
- `validateStatus: () => true` → axios **không ném** với 403/409/…; status và body của service đích được trả nguyên cho client (test: 403 + `Not a member...` giữ nguyên).
- `originalUrl` giữ cả query string (`?cursor=...&limit=...`).
- `/ws-ticket` **không** nằm trong proxy (route riêng ở `WsTicketController`).
- Test dùng hai backend giả bằng HTTP thật, kiểm cả `lastAuth` đã được chuyển.

> Bản thật thêm xử lý `X-Correlation-Id` (Phase 6) và dùng `@All(['rooms', 'rooms/*'])` — chỉ là chi tiết cú pháp, không đổi ý.

### Task 21 — `app.module.ts` + `main.ts`

Ráp mọi provider/controller: `RedisModule`, `AuthModule`, `HttpModule`, `EventsGateway`, `WsTicketService/Controller`, `PresenceService`, `InternalChatClient`,
`MessageSubscriberService`, `ProxyController`; `main.ts` gắn `RedisIoAdapter` + `enableShutdownHooks()`, cổng 3020.

### Task 22 — Biến môi trường & `INTERNAL_SECRET`

Sinh **một** secret: `node -e "console.log(require('crypto').randomBytes(32).toString('hex'))"` (64 hex = 256 bit entropy). Cùng giá trị ở `.env` gốc và `gateway/.env`.
`.env.test` dùng giá trị cố định `test-internal-secret` (không phải bí mật thật). Kiểm `git check-ignore` để chắc `.env*` không bao giờ bị commit.

---

## Phần E — web/ (Task 23) và nghiệm thu (Task 24)

### Task 23 — Gộp thành `GATEWAY_URL`

Xoá `web/lib/nest.ts` và `web/lib/auth.ts`, thêm `web/lib/gateway.ts` (`GATEWAY_URL`, mặc định `http://localhost:3020`). Đổi mọi nơi dùng `NEST_URL`/`AUTH_URL`:
`nest-fetch.ts`, `middleware.ts`, `api/login|register/route.ts`, `chat/page.tsx`. Socket.IO client nối vào `NEXT_PUBLIC_GATEWAY_URL`.
Logic cookie/refresh **không đổi**, chỉ đổi base URL (path giữ nguyên: `/auth/login`, `/rooms/...`, `/ws-ticket`).
Kiểm: `grep -rn "NEST_URL\|AUTH_URL" web/...` phải rỗng.

*Vì sao đáng làm?* Nếu `web/` vẫn gọi thẳng auth/chat thì gateway **không thực sự được kiểm chứng** vai trò proxy. Một điểm vào duy nhất cũng là chỗ gắn rate limit, log, tracing về sau.

### Task 24 — Smoke test 3 process + web

Kiểm toàn bộ tiêu chí: đăng ký/đăng nhập qua gateway → auth-service; tạo room/gửi REST qua gateway → chat-service; hai tab, một tab gửi qua WS, tab kia nhận
`message:new`; **gửi bằng `curl` REST thẳng** → tab đang mở WS **vẫn** nhận `message:new` (hành vi mới của Phase 5).

---

## Điều chỉnh sau khi triển khai

Đây là các điểm plan/spec **sai hoặc thiếu**, đã được phát hiện (thường nhờ review hoặc test) và sửa trong code:

| # | Plan/spec | Code thật | Vì sao đây là bug |
|---|---|---|---|
| 1 | `InternalAuthGuard`/`JwtOrInternalAuthGuard`: `req.headers['x-internal-secret'] !== process.env.INTERNAL_SECRET` (hoặc `===`) | `if (!secret \|\| secret !== process.env.INTERNAL_SECRET)` / `if (secret && secret === ...)` (commit `3439892`, + 2 test) | Nếu client **không gửi header** *và* env chưa đặt → `undefined === undefined` là `true` → **bypass xác thực hoàn toàn**; với `JwtOrInternalAuthGuard` còn cho phép giả danh **user bất kỳ** bằng `X-Internal-User-Id` tự chế. Cấu hình thiếu env (rất dễ xảy ra) trở thành lỗ hổng. Test kiểm cả "thiếu header" và "env không đặt" |
| 2 | `RoomsController` giữ `@UseGuards(JwtAuthGuard)` ở class, thêm `@UseGuards(JwtOrInternalAuthGuard)` ở `sendMessage` ("method-level thắng class-level") | Bỏ guard cấp class; gắn `@UseGuards(JwtAuthGuard)` **riêng từng route** còn lại; `sendMessage` chỉ có `JwtOrInternalAuthGuard` (commit `d76c938` + `rooms.controller.spec.ts` mới) | NestJS **cộng dồn guard bằng AND**, không override. Gateway chỉ gửi header nội bộ (không có JWT) → `JwtAuthGuard` cấp class từ chối **trước khi** `JwtOrInternalAuthGuard` kịp cho qua → `message:send` **luôn 401**. Test mới dựng app thật với guard thật (JWT-only, internal-only, không auth) + hồi quy 3 route còn lại vẫn cần JWT |
| 3 | `MessageSubscriberService`: `this.gateway.server.to(roomId).emit(...)` | `this.gateway.server.local.to(roomId).emit(...)` (commit `51fe759` + `message-subscriber.multi-instance.spec.ts`) | Mọi instance gateway **đều subscribe** kênh Redis và đều emit. `server.to(...)` lại đi qua **Redis adapter** — adapter phát tiếp tới *các instance khác*. Kết quả: với N instance, mỗi client nhận **N bản**. `.local` chỉ phát cho socket của instance hiện tại; mỗi instance tự lo socket của nó → đúng **một bản**. Test dựng 2 instance + 1 client mỗi bên, publish 1 lần, khẳng định mỗi client nhận đúng 1 |
| 4 | `room:subscribe`/`message:send` không có `try/catch` quanh lời gọi nội bộ; `checkMembership`/`listRoomIds` không kiểm `res.ok` | Bọc `try/catch` → ack `{ success:false, error:'Service unavailable' }`; hai hàm **ném lỗi** khi status không 2xx; cả ba `fetch` có `AbortSignal.timeout(5000)` (commit `bf66aed` + `events.gateway.unreachable-chat-service.spec.ts`) | (a) `fetch` bị từ chối (chat-service sập) → exception không bắt → handler WS không trả ack → **client treo mãi**. (b) 401/500 từ chat-service bị đọc như body hợp lệ → `body.isMember` là `undefined` → hiểu thành "không phải member" thay vì "lỗi hệ thống" (che giấu sự cố, và cũng nuốt lỗi cấu hình secret). (c) chat-service treo → gateway treo theo. Test dùng cổng "đã đóng" thật để mô phỏng chat-service chết |
| 5 | URL nội bộ: `` `/internal/rooms/${roomId}/members/${userId}` `` | `encodeURIComponent(roomId)` / `encodeURIComponent(userId)` ở cả ba hàm (commit `c3d3bb5` + test capture đường dẫn thô) | `roomId`/`userId` lấy từ body WS do **client** gửi. Giá trị như `x/../../foo` hay có `#` làm đổi đường dẫn thực tế mà gateway gọi — trong khi vẫn **đính kèm `X-Internal-Secret`** → client dò được endpoint nội bộ của chat-service (confused deputy / path injection). Encode khiến mọi ký tự đặc biệt thành dữ liệu, không thành cấu trúc đường dẫn |
> Năm điểm trên (1–5) là những ví dụ điển hình cho một quy tắc: **mọi dữ liệu đi qua ranh giới service đều phải coi là không tin cậy** —
> kể cả header "nội bộ" (có thể thiếu), tham số đường dẫn (do client điều khiển), và phản hồi của service khác (có thể lỗi).

---

## Bảng quyết định thiết kế

| Quyết định | Lựa chọn | Lý do | Đã loại |
|---|---|---|---|
| Gateway với REST | Proxy "ngu", chuyển `Authorization` | Service đích vẫn tự bảo vệ; ít logic ở gateway | Gateway verify tập trung rồi inject identity |
| Gateway → chat-service (không có JWT) | `X-Internal-Secret` + `X-Internal-User-Id`, guard riêng | Có lớp xác thực giữa service | Chỉ dựa cách ly mạng |
| `web/` | Một `GATEWAY_URL` | Gateway thật sự là điểm vào duy nhất | Giữ gọi thẳng auth/chat |
| Ai emit `message:new` | **Chỉ** subscriber Redis | Mọi đường gửi tin đều realtime | Handler WS tự emit |
| Kênh thông báo | Redis pub/sub `chat:message:new` | Đơn giản, đã có Redis | RabbitMQ (để Phase 6 cho tác vụ bền vững) |
| Emit phía gateway | `server.local.to(...)` | Tránh nhân đôi qua adapter | `server.to(...)` |
| Presence broadcast | Vẫn dùng Redis adapter (Phase 3) | `presence:update` khởi nguồn từ chính gateway | Pub/sub thủ công |
| Hook kết nối | `server.on('connection')` sau middleware | Thứ tự rõ ràng, `userId` luôn sẵn | `OnGatewayConnection` |
| Test gateway | Stub HTTP thật thay chat-service | Kiểm đầu-cuối mạng, không mock hàm | Mock `InternalChatClient` |
| Copy code (JWKS, Redis, presence) | Sao chép sang `gateway/` | Độc lập hoàn toàn | Thư viện dùng chung (chưa cần) |
| Timeout nội bộ | 5 giây | Không treo dây chuyền | Không giới hạn |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Kịch bản | Kết quả |
|---|---|
| User gửi tin qua WS | WS → gateway → HTTP nội bộ → chat-service lưu DB + publish Redis → **mọi** gateway instance emit tới socket local của mình → mọi client trong room nhận đúng 1 bản. Ack `{success:true}` có thể tới **sau** `message:new` (hai sự kiện độc lập) |
| Gửi tin bằng `curl` REST | Cùng đường `sendMessage` → publish → client WS vẫn nhận (hành vi mới Phase 5) |
| chat-service sập khi user `room:subscribe`/`message:send` | Ack `{success:false, error:'Service unavailable'}` (không treo), có log |
| chat-service trả 401 (secret sai) | `checkMembership` **ném lỗi** → "Service unavailable" (không bị hiểu nhầm là "không phải member") |
| Client gửi `roomId = "../admin"` | Bị encode → chat-service nhận một id lạ → "không phải member"; không đổi đường dẫn |
| Quên đặt `INTERNAL_SECRET` ở chat-service, kẻ tấn công không gửi header | **401** (nhờ `!secret`), không bypass |
| Gateway sập | Toàn bộ REST + WS ngừng (single point of failure) — chưa có retry/circuit breaker |
| 2 instance gateway, 1 tin mới | Mỗi client nhận đúng 1 bản (nhờ `.local`) |
| Redis pub/sub rớt khi gateway mất kết nối | Tin đang bay mất; lịch sử vẫn lấy lại qua REST cursor |
| Payload `chat:message:new` hỏng | Log lỗi, bỏ qua; subscriber vẫn sống |
| `web/` gọi `/ws-ticket` | Đi qua gateway; xử lý tại gateway (JWKS verify) — không proxy |

---

## Giới hạn đã biết

- **`INTERNAL_SECRET` là lớp phòng thủ duy nhất** cho API nội bộ — chưa cách ly mạng (Phase 9; Phase 9 hoãn deploy nên vẫn mở). Lộ secret ⇒ giả danh được bất kỳ user ở route `sendMessage`.
- **Gateway là single point of failure mới**; chưa retry/circuit breaker khi auth-service/chat-service sập giữa lúc proxy (lỗi axios trả thô).
- **Thêm một hop HTTP** cho `room:subscribe` / `message:send` so với gọi trong process.
- **Không đảm bảo thứ tự** giữa ack và `message:new`.
- Pub/sub fire-and-forget (xem Phase 3).
- *Quan sát thêm:* `InternalChatClient.sendMessage` chỉ trả `message` của lỗi; lỗi mạng giữa chừng (sau khi chat-service đã lưu DB) → client thấy "Service unavailable" dù tin **có thể đã lưu và đã phát** → client gửi lại có thể gây tin trùng (chưa có idempotency key cho message).
- *Quan sát thêm:* proxy dùng `res.json(response.data)` nên chỉ hợp với phản hồi JSON; phản hồi không phải JSON (file, stream) sẽ bị biến dạng.
- *Quan sát thêm:* proxy chuyển mỗi header `Authorization` — các header khác (`Cookie`, `X-Forwarded-For`…) không được chuyển, nên chat-service không biết IP client gốc (ảnh hưởng rate limit/log ở các phase sau; Phase 6 chỉ thêm `X-Correlation-Id`).

---

## Tự kiểm tra

1. Vì sao gateway không được tự `emit('message:new')` trong handler `message:send`?
2. Hệ quả tích cực của việc "mọi đường gửi tin đều publish Redis" là gì?
3. `server.to(room).emit` khác `server.local.to(room).emit` thế nào? Vì sao dùng `.local` ở subscriber?
4. Vì sao `undefined === undefined` trong guard là lỗ hổng? Test nào chứng minh đã vá?
5. NestJS xử lý nhiều `@UseGuards` (class + method) thế nào? Vì sao plan sai và triệu chứng là gì?
6. `X-Internal-User-Id` tin được vì lý do gì, và điều kiện gì khiến nó **không** tin được?
7. Vì sao `checkMembership` phải ném lỗi khi `!res.ok` thay vì trả `false`?
8. Mô tả một cuộc tấn công path injection qua `roomId`; `encodeURIComponent` chặn nó thế nào?
9. Vì sao `room:subscribe` thiếu `try/catch` làm client "treo mãi"?
10. Vì sao `handleConnection` gắn qua `server.on('connection')` thay vì `OnGatewayConnection`?
11. Vì sao gateway cần `JwksService` riêng dù đã có ở chat-service? Ưu/nhược của việc copy?
12. `ProxyController` dùng `validateStatus: () => true` để làm gì?
13. Vì sao chat-service vẫn giữ `PresenceService` bản đọc, trong khi gateway giữ bản ghi?
14. Ack tới trước hay sau `message:new`? Vì sao chấp nhận được?
