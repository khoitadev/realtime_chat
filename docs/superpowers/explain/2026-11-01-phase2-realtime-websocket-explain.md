# Phase 2 — Giải thích chi tiết: Realtime qua Socket.IO + Next.js BFF

> Bản đọc hiểu của plan
> [`2026-11-01-phase2-realtime-websocket-plan.md`](../plans/2026-11-01-phase2-realtime-websocket-plan.md)
> (spec: [`design`](../specs/2026-11-01-phase2-realtime-websocket-design.md)).
>
> Với mỗi đoạn code: **nó nghĩa là gì → tại sao cần → tại sao chọn cách này → hoạt động thế nào.**
> Nên đọc [`phase1-explain`](./2026-10-11-phase1-auth-rooms-messages-explain.md) trước (JWT, refresh token rotation, `assertMember`).
>
> ⚠️ **Plan này khác code thật ở một số chỗ quan trọng** (đã đối chiếu với lịch sử git). Xem mục
> [Điều chỉnh sau khi triển khai](#điều-chỉnh-sau-khi-triển-khai) — đặc biệt cách xác thực kết nối
> WebSocket (middleware thay vì `handleConnection`) và bug "thu hồi dây chuyền" ở BFF.

---

## Mục lục

0. [Bài toán Phase 2 giải quyết](#0-bài-toán-phase-2-giải-quyết)
1. [Khái niệm cần nắm](#1-khái-niệm-cần-nắm)
2. [Bức tranh tổng thể](#2-bức-tranh-tổng-thể)
3. [Vì sao xác thực WebSocket cần "ticket"](#3-vì-sao-xác-thực-websocket-cần-ticket)
4. [Task 1 — Cài Socket.IO](#task-1--cài-socketio)
5. [Task 2 — WsTicketService](#task-2--wsticketservice)
6. [Task 3 — Mở `assertMember` ra dùng chung](#task-3--mở-assertmember-ra-dùng-chung)
7. [Task 4 — Xác thực kết nối](#task-4--xác-thực-kết-nối)
8. [Task 5 — subscribe / unsubscribe](#task-5--subscribe--unsubscribe)
9. [Task 6 — message:send và message:new](#task-6--messagesend-và-messagenew)
10. [Task 7–8 — Ráp module và endpoint ticket](#task-78--ráp-module-và-endpoint-ticket)
11. [Task 9–13 — Next.js BFF](#task-913--nextjs-bff)
12. [Task 14 — Nghiệm thu](#task-14--nghiệm-thu)
13. [Điều chỉnh sau khi triển khai](#điều-chỉnh-sau-khi-triển-khai)
14. [Bảng quyết định thiết kế](#bảng-quyết-định-thiết-kế)
15. [Chuyện gì xảy ra khi… (kịch bản)](#chuyện-gì-xảy-ra-khi-kịch-bản)
16. [Giới hạn đã biết](#giới-hạn-đã-biết)
17. [Tự kiểm tra](#tự-kiểm-tra)

---

## 0. Bài toán Phase 2 giải quyết

Ở Phase 1, gửi tin chỉ qua REST — muốn thấy tin mới phải tải lại. Phase 2 thêm **realtime**: gửi tin xong
mọi người trong phòng thấy ngay, không cần refresh.

Làm bằng **Socket.IO** chạy **trong cùng app NestJS** (một instance, bộ nhớ trong, chưa cần Redis — để Phase 3),
cộng thêm **một app Next.js** (`web/`) làm giao diện và đóng vai **BFF** (Backend-For-Frontend).

Hai thách thức cần giải:

| Thách thức | Cách giải ở Phase 2 |
|---|---|
| **Xác thực kết nối WebSocket** thế nào cho an toàn? (xem mục 3) | **Ticket** ngắn hạn (30 giây), **dùng một lần** |
| **Token thật** (JWT + refresh token) **không được lộ ra trình duyệt** | Next.js giữ token trong cookie **`httpOnly`**; mọi lời gọi tới NestJS đi qua Route Handler của Next.js |

Ngoài ra: gửi tin chuyển từ REST sang WebSocket, nhưng **tái dùng 100%** `RoomsService.sendMessage()` của Phase 1
(cùng kiểm tra thành viên, cùng lưu DB). REST chỉ còn dùng để đọc lịch sử.

---

## 1. Khái niệm cần nắm

| Thuật ngữ | Giải thích |
|---|---|
| **WebSocket** | Kết nối hai chiều lâu dài giữa trình duyệt và server; server **đẩy** dữ liệu xuống bất cứ lúc nào (khác HTTP: client hỏi mới trả lời) |
| **Socket.IO** | Thư viện xây trên WebSocket: thêm **room**, **ack**, tự **reconnect**, và fallback khi WebSocket không dùng được |
| **Gateway (NestJS)** | Lớp NestJS để định nghĩa các sự kiện Socket.IO bằng decorator (`@SubscribeMessage`) |
| **Room (Socket.IO)** | Nhóm socket do server quản lý: `client.join(roomId)` rồi `server.to(roomId).emit(...)` gửi cho cả nhóm. **Khác** với `Room` trong DB (đó là phòng chat nghiệp vụ) |
| **Ack (acknowledgement)** | Hàm callback mà client truyền vào `emit`; server gọi lại để báo kết quả. Giống "response" của HTTP nhưng cho sự kiện WS |
| **Handshake** | Bước bắt tay khi kết nối: client gửi `auth` (ở đây là `{ ticket }`) |
| **Ticket** | Vé ngẫu nhiên, sống 30 giây, **đổi được một lần** lấy danh tính — chỉ để mở kết nối WS |
| **BFF** | Một server trung gian riêng cho giao diện (ở đây là Next.js): browser chỉ nói chuyện với BFF, BFF mới nói với backend |
| **Cookie `httpOnly`** | Cookie mà **JavaScript trong trang không đọc được** — XSS (mã độc chèn vào trang) không lấy được token |
| **Route Handler (Next.js)** | File `route.ts` trong `app/api/...` chạy **phía server** của Next.js |
| **Server Component / Client Component** | Server Component render trên server (đọc được cookie, gọi backend trực tiếp); Client Component chạy trên trình duyệt (có state, socket) |
| **Middleware (Socket.IO)** | Hàm chạy **trong lúc handshake**, có thể từ chối kết nối trước khi nó được chấp nhận |

---

## 2. Bức tranh tổng thể

```
Browser (không bao giờ thấy JWT/refresh token — chỉ cookie httpOnly + ticket 30s)
   │ fetch /api/...                                  │ io(NEST_URL, { auth: { ticket } })
   ▼                                                 │
Next.js BFF (web/, cổng 3001)                         │
   Route Handlers: /api/register /api/login           │
                   /api/ws-ticket /api/rooms/...      │
   nestFetch(): gắn Bearer từ cookie, 401 → refresh   │
   │                                                  │
   ▼ HTTP (Bearer access token)                       ▼ WebSocket
NestJS (cổng 3000) ─────────────────────────────────────────────
   AuthController  POST /auth/ws-ticket  ──► WsTicketService (Map trong RAM)
   RealtimeModule  EventsGateway: xác thực ticket khi bắt tay
                      room:subscribe  → assertMember → client.join(roomId)
                      message:send    → RoomsService.sendMessage → server.to(roomId).emit('message:new')
   RoomsService    (Phase 1, dùng chung cho REST và WS)
   Postgres
```

Hợp đồng sự kiện:

| Sự kiện | Hướng | Payload | Kết quả |
|---|---|---|---|
| `room:subscribe` | client→server (có ack) | `{ roomId }` | Là thành viên ⇒ `join`, ack `{success:true}`; không ⇒ ack `{success:false, error:'Not a member of this room'}` |
| `room:unsubscribe` | client→server (có ack) | `{ roomId }` | `leave`, ack `{success:true}` (không cần kiểm thành viên) |
| `message:send` | client→server (có ack) | `{ roomId, content }` | Lưu DB qua `sendMessage`, ack, và phát `message:new` cho cả phòng |
| `message:new` | server→client | `Message` | Phát cho **mọi socket đã subscribe, kể cả người gửi** |

---

## 3. Vì sao xác thực WebSocket cần "ticket"

Đây là ý tưởng trung tâm của Phase 2; hiểu nó là hiểu nửa phase.

**Vấn đề:** HTTP thường xác thực bằng header `Authorization: Bearer <token>`. Nhưng **WebSocket phía trình duyệt
không cho đặt header tùy ý** khi mở kết nối. Vậy truyền token kiểu gì?

| Cách | Vấn đề |
|---|---|
| Nhét JWT vào **query string** (`ws://host?token=...`) | URL bị **ghi vào log** (proxy, server, lịch sử trình duyệt) ⇒ lộ token. Token JWT lại còn dài hạn hơn ticket |
| Gửi JWT trong `handshake.auth` | Trình duyệt phải **biết JWT** ⇒ JWT phải để trong JS (localStorage / biến) ⇒ XSS lấy được |
| **Ticket một lần (cách chọn)** | Ticket sống 30 giây và chỉ đổi được **một lần**. Lộ ra log cũng vô dụng sau khi đã dùng hoặc hết hạn |

**Luồng đầy đủ (BFF ticket exchange):**

```
Browser          Next.js (BFF)                 NestJS
  |--POST /api/login---->|                          |
  |                      |--POST /auth/login------->|
  |                      |<--{accessToken,refreshToken}
  |<--Set-Cookie httpOnly (access, refresh)--|      |    ← token thật CHỈ nằm trong cookie
  |--GET /api/ws-ticket->|                          |
  |                      |--POST /auth/ws-ticket--->|    (Bearer lấy từ cookie, BFF làm hộ)
  |                      |<--{ticket, expiresIn:30}-|
  |<--{ticket}-----------|                          |    ← browser chỉ thấy ticket 30s
  |====== io.connect({ auth:{ ticket } }) ==========>|
  |                                                  |  consume(ticket): hợp lệ → gán userId
  |<===== kết nối sống lâu dài ======================|  (không kiểm lại token sau bắt tay)
```

Hai lớp bảo vệ bổ sung nhau:
1. **BFF + cookie `httpOnly`:** trình duyệt không bao giờ chạm vào JWT/refresh token thật.
2. **Ticket một lần, 30 giây:** thứ duy nhất trình duyệt cầm để mở WS, giá trị rất ngắn.

---

## Task 1 — Cài Socket.IO

Thêm `@nestjs/websockets`, `@nestjs/platform-socket.io`, `socket.io` vào `dependencies`; `socket.io-client` vào
`devDependencies` (test dùng client thật để kết nối vào gateway). Chạy `npm run build` để chắc app cũ không hỏng.
Mục đích: hạ tầng, không có logic.

---

## Task 2 — WsTicketService

```ts
@Injectable()
export class WsTicketService {
  private tickets = new Map<string, { userId: string; expiresAt: number }>();

  issue(userId: string, ttlMs = 30_000): string {
    const ticket = randomBytes(24).toString('hex');
    this.tickets.set(ticket, { userId, expiresAt: Date.now() + ttlMs });
    return ticket;
  }

  consume(ticket: string): string | null {
    const entry = this.tickets.get(ticket);
    this.tickets.delete(ticket);                         // xóa NGAY, dù hợp lệ hay không
    if (!entry || entry.expiresAt < Date.now()) return null;
    return entry.userId;
  }
}
```

| Chi tiết | Vì sao |
|---|---|
| `randomBytes(24)` | Ngẫu nhiên an toàn mật mã; không đoán được ticket |
| `Map` trong RAM | Đủ cho **một instance**. Phase 3 chuyển sang Redis khi có nhiều instance (mỗi instance có `Map` riêng thì ticket cấp ở instance A không dùng được ở B) |
| **`delete` trước khi kiểm tra hợp lệ** | "Dùng một lần" nghĩa là **dù thất bại cũng đốt vé**. Nếu chỉ xóa khi thành công, kẻ tấn công thử lại cùng một ticket hết hạn nhiều lần vô hạn |
| Lưu `expiresAt` thay vì dùng timer | Không cần `setTimeout` cho từng ticket; chỉ so sánh lúc dùng |
| `ttlMs` là tham số | Test truyền `-1` để tạo ticket "đã hết hạn ngay" mà không phải chờ 30 giây |

**Không có job dọn ticket:** ticket hết hạn mà chưa ai dùng vẫn nằm trong `Map` đến khi `consume` — ở quy mô một instance/dev
số này không đáng kể. (Redis TTL ở Phase 3 sẽ tự dọn.)

Năm test: ticket khác nhau mỗi lần; consume đúng trả `userId`; consume lần hai trả `null` (one-time); ticket lạ trả `null`;
ticket hết hạn trả `null`.

> Ghi chú nhỏ: bước smoke test ở Task 8 ghi kết quả mong đợi là *"ticket 64 ký tự hex"*, nhưng `randomBytes(24)` cho **48** ký tự hex
> (mỗi byte = 2 ký tự hex). Đây là sai số trong plan, không ảnh hưởng hoạt động.

---

## Task 3 — Mở `assertMember` ra dùng chung

`RoomsService.assertMember` đổi từ `private` sang `public` và `RoomsModule` thêm `exports: [RoomsService]`.

**Vì sao?** Gateway cần kiểm tra "người này có là thành viên phòng không" khi `room:subscribe`. Thay vì **viết lại**
logic kiểm tra (và có nguy cơ hai nơi lệch nhau), gateway gọi thẳng hàm có sẵn của Phase 1. Đúng nguyên tắc DRY và bảo đảm
**REST và WS luôn áp cùng một luật phân quyền**.

TDD: viết test gọi `roomsService.assertMember(...)` trước — lỗi biên dịch "property is private" ⇒ đổi sang public ⇒ pass.
Hai test: thành viên ⇒ resolve; không phải thành viên ⇒ `ForbiddenException`.

---

## Task 4 — Xác thực kết nối

> ⚠️ Phần này **plan khác code thật**. Plan viết cách (A); code thật dùng cách (B). Đọc cả hai để hiểu vì sao.

### (A) Trong plan: `handleConnection` + `disconnect(true)`

```ts
handleConnection(client: Socket): void {
  const ticket = client.handshake.auth?.ticket as string | undefined;
  const userId = ticket ? this.wsTicketService.consume(ticket) : null;
  if (!userId) { client.disconnect(true); return; }
  client.data.userId = userId;
}
```

### (B) Trong code thật (commit `e845ba2`): **middleware** của Socket.IO

```ts
afterInit(server: Server): void {
  server.use((socket, next) => {
    const ticket = socket.handshake.auth?.ticket as string | undefined;
    const userId = ticket ? this.wsTicketService.consume(ticket) : null;
    if (!userId) { next(new Error('Unauthorized')); return; }
    socket.data.userId = userId;
    next();
  });
}
```

### Khác nhau ở đâu và vì sao (B) tốt hơn?

| | (A) `handleConnection` | (B) middleware `server.use` |
|---|---|---|
| Chạy khi nào | **Sau** khi kết nối đã được chấp nhận | **Trong** bước bắt tay, trước khi chấp nhận |
| Khi từ chối | Kết nối đã thành công một thoáng rồi bị ngắt | Kết nối **không bao giờ** được thiết lập |
| Client thấy gì | Sự kiện `connect`, rồi `disconnect` | Sự kiện **`connect_error`** với lỗi `Unauthorized` |
| Test mong đợi | Test chờ `connect_error` (xem dưới) ⇒ không khớp | Khớp |

Test trong plan định nghĩa "từ chối" là `socket.on('connect_error', reject)`. Chỉ khi **middleware** từ chối ngay trong
handshake thì client mới nhận `connect_error`. Với (A), client có thể đã nhận `connect` trước khi bị ngắt, nên test "rejects"
không đáng tin. Vì vậy code thật chuyển sang middleware. (Lý do phía Socket.IO là suy từ cách hai cơ chế hoạt động; bằng chứng
trực tiếp là code thật dùng `afterInit` + `server.use`, còn `handleConnection` không còn nữa.)

Trong cả hai cách, `client.data.userId` / `socket.data.userId` là nơi **lưu danh tính** để các handler sau đọc —
**không bao giờ tin `userId` do client gửi trong payload**.

### Test (TDD, kết nối thật bằng `socket.io-client`)

Dựng `Test.createNestApplication()` nghe cổng ngẫu nhiên (`app.listen(0)`), rồi dùng client thật:

```ts
const socket = io(baseUrl, { auth: { ticket }, reconnection: false, forceNew: true });
socket.on('connect', () => resolve(socket));
socket.on('connect_error', (err) => reject(err));
```

- `reconnection: false`: test không muốn client tự thử lại.
- `forceNew: true`: mỗi test một kết nối riêng, không dùng chung.

Ba ca: ticket hợp lệ ⇒ kết nối; ticket lạ ⇒ bị từ chối; **dùng lại ticket** ⇒ bị từ chối (chứng minh "một lần").
Bước RED: gateway rỗng chấp nhận mọi kết nối nên hai test "từ chối" fail (treo hoặc resolve thay vì reject).

---

## Task 5 — subscribe / unsubscribe

```ts
@SubscribeMessage('room:subscribe')
async handleSubscribe(@ConnectedSocket() client: Socket, @MessageBody() body: { roomId: string }): Promise<AckResponse> {
  try {
    await this.roomsService.assertMember(client.data.userId, body.roomId);
    await client.join(body.roomId);
    return { success: true };
  } catch (err) { return { success: false, error: (err as Error).message }; }
}
```

- **Hai khái niệm "room" khác nhau:** `client.join(roomId)` đưa **socket** vào **nhóm Socket.IO** cùng tên với `roomId` trong DB. Dùng chung `roomId` làm tên nhóm để `server.to(roomId)` phát đúng phòng chat.
- **`subscribe` ≠ `join` phòng chat:** nó **không tạo `RoomMember`**. Chỉ thành viên *đã có* mới subscribe được (Global Constraint). Việc trở thành thành viên vẫn do REST `POST /rooms/:roomId/join` (Phase 1).
- **Giá trị trả về của handler = ack:** NestJS tự gọi callback ack của client bằng giá trị `return`. Lỗi nghiệp vụ (403) **không ném ra ngoài** mà trả `{ success:false, error }` — gateway **không crash, socket không bị ngắt**. Chỉ ticket sai lúc bắt tay mới ngắt kết nối.
- `unsubscribe` **không kiểm thành viên**: rời một nhóm mình chưa vào cũng vô hại.
- Test RED: không có listener nên callback ack **không bao giờ được gọi** và test treo đến hết timeout.

---

## Task 6 — message:send và message:new

```ts
@SubscribeMessage('message:send')
async handleMessageSend(@ConnectedSocket() client, @MessageBody() body): Promise<AckResponse> {
  // (kiểm tra content rỗng → ack lỗi)
  const message = await this.roomsService.sendMessage(client.data.userId, body.roomId, { content: body.content });
  this.server.to(body.roomId).emit('message:new', message);   // phát cho cả phòng
  return { success: true };
}
```

| Chi tiết | Vì sao |
|---|---|
| Gọi `RoomsService.sendMessage` **nguyên vẹn** | Không lặp logic: kiểm thành viên (`403`) và lưu DB đều dùng chung với REST |
| `userId` lấy từ `client.data.userId` | Danh tính do server gán lúc bắt tay, **không tin payload** |
| `@WebSocketServer() server` | Handle tới server Socket.IO để phát (`server.to(room).emit`) |
| **Phát cho cả người gửi** | Client không cần "cập nhật lạc quan" (optimistic update): tin của mình cũng quay về qua `message:new`, nên giao diện chỉ có **một đường** để thêm tin |
| Lỗi qua ack, không ném | Như Task 5 |
| Ack **chỉ** `{ success: true }` | Spec ghi ack có kèm `message` nhưng plan/code trả `{ success }`; tin đầy đủ đến qua `message:new` |

Ba ca test: (1) hai socket của cùng một user (hai tab) cùng subscribe — gửi từ A thì B nhận `message:new`, và DB có tin; (2) nội dung toàn khoảng trắng ⇒ ack lỗi `content must not be empty`; (3) không phải thành viên ⇒ ack lỗi `Not a member of this room`.

Một commit sau đó (`2535b3d`) thêm khẳng định `message:new` **cũng tới chính socket người gửi**, đúng Global Constraint.

---

## Task 7–8 — Ráp module và endpoint ticket

### Task 7 — `RealtimeModule`

```ts
@Module({ imports: [RoomsModule], providers: [WsTicketService, EventsGateway], exports: [WsTicketService] })
```

- `imports: [RoomsModule]`: để `EventsGateway` inject được `RoomsService` (nhờ `exports` ở Task 3).
- `exports: [WsTicketService]`: để `AuthModule` lấy được service này (Task 8).
- Đăng ký vào `AppModule` thì gateway mới thật sự chạy.

(Câu tính tổng số test trong plan tự chỉnh giữa chừng "30… wait… 32"; kết quả đúng là **32 = 10 auth + 13 rooms + 9 events**.)

### Task 8 — `POST /auth/ws-ticket`

```ts
@Post('ws-ticket') @UseGuards(JwtAuthGuard)
wsTicket(@Req() req) { return { ticket: this.wsTicketService.issue(req.user.id), expiresIn: 30 }; }
```

- Có `JwtAuthGuard`: chỉ người **đã đăng nhập** mới xin được ticket; `req.user.id` lấy từ JWT.
- `AuthModule` import `RealtimeModule` để `AuthController` inject được `WsTicketService`.
- Trả `expiresIn: 30` để client biết phải dùng nhanh.

---

## Task 9–13 — Next.js BFF

Các task này **không TDD** (UI và proxy mỏng — cùng ngoại lệ Phase 1 dành cho controller). Mục tiêu: một ứng dụng web chạy được
end-to-end mà **token thật không bao giờ tới trình duyệt**.

### Task 9 — Scaffold `web/`

Project Next.js 14 (App Router) **độc lập** (package.json riêng, không chung `node_modules`) chạy cổng **3001**. `lib/nest.ts` xuất
`NEST_URL` (mặc định `http://localhost:3000`). Trang `/` chỉ `redirect('/login')`.

### Task 10 — `/api/register` và `/api/login`

```ts
const { accessToken, refreshToken } = await nestResponse.json();
const response = NextResponse.json({ success: true });
response.cookies.set('access_token', accessToken, { httpOnly: true, path: '/' });
response.cookies.set('refresh_token', refreshToken, { httpOnly: true, path: '/' });
```

BFF gọi NestJS rồi **tự đặt cookie `httpOnly`** và chỉ trả `{ success: true }` cho trình duyệt — token thật **không nằm trong body**.
Lỗi từ NestJS được chuyển nguyên (`status` + body) để form hiển thị thông báo.

### Task 11 — `nestFetch` và các proxy

`nestFetch(path, init)` là **điểm duy nhất** biết cách gắn token và làm mới token cho mọi lời gọi tới NestJS:

```ts
let response = await doFetch(accessToken);                 // thử với access token trong cookie
if (response.status === 401 && refreshToken) {             // hết hạn → xin cặp mới
  const refreshRes = await fetch(`${NEST_URL}/auth/refresh`, ...);
  if (refreshRes.ok) { ...lấy token mới...; response = await doFetch(accessToken); }   // thử lại một lần
}
```

Các route proxy mỏng: `GET /api/ws-ticket`, `GET|POST /api/rooms`, `POST /api/rooms/:roomId/join`, `GET /api/rooms/:roomId/messages`
(chuyển nguyên `?cursor&limit` qua `request.nextUrl.search`).

> ⚠️ **Plan ghi "Known simplification": `nestFetch` dùng token mới cho đúng lời gọi đó nhưng không lưu lại cookie.** Đây thực ra là
> một **bug nghiêm trọng**, không phải đơn giản hóa — xem mục [Điều chỉnh sau khi triển khai](#điều-chỉnh-sau-khi-triển-khai), mục (2).

### Task 12 — Trang register/login

Form thuần (Client Component): `fetch('/api/register' | '/api/login')`, lỗi hiển thị `body.message`, thành công `router.push('/chat')`.

### Task 13 — Trang chat

- **`chat/page.tsx` (Server Component):** đọc cookie `access_token` ngay trên server; thiếu thì `redirect('/login')`; gọi `GET {NEST_URL}/rooms` với `cache: 'no-store'` (danh sách phòng thay đổi, không cache); lỗi thì về `/login`; truyền danh sách xuống `ChatClient`.
- **`chat-client.tsx` (Client Component):** giữ state (phòng đang chọn, tin nhắn…) và socket trong `useRef`.
  - Mount: xin ticket qua `/api/ws-ticket` rồi `io(...)`.
  - `selectRoom`: đặt phòng đang chọn, `emit('room:subscribe')`, tải lịch sử qua REST.
  - `sendMessage`: `emit('message:send', ..., () => setDraft(''))` — xóa ô nhập **khi nhận ack**.
  - Lắng nghe `message:new`, chỉ thêm vào danh sách nếu `message.roomId === activeRoomIdRef.current`.
  - **`activeRoomIdRef`:** handler `message:new` được đăng ký **một lần** lúc mount; nếu đọc thẳng state `activeRoomId` trong handler, nó sẽ giữ giá trị cũ (closure cũ). Ref luôn trỏ giá trị mới nhất.
  - Cleanup `socket.disconnect()` khi unmount.

---

## Task 14 — Nghiệm thu

| Bước | Kiểm tra |
|---|---|
| Backend: `typecheck` + test | **32** test xanh |
| Frontend: `typecheck` + `build` | sạch |
| Smoke bằng curl + `socket.io-client` | `first connect: OK` rồi `reuse rejected: OK` — **ticket chỉ dùng một lần** |
| Trình duyệt, hai user | A tạo phòng, B join bằng id, cả hai chọn phòng, A gửi ⇒ **cả hai cửa sổ thấy tin ngay** không refresh |
| `GET .../messages` bằng REST | Có tin vừa gửi ⇒ **đã lưu DB** qua cùng `RoomsService.sendMessage` |

---

## Điều chỉnh sau khi triển khai

Đối chiếu plan với lịch sử git (các commit của ngày 2026-11-01 và sau đó) cho thấy **code thật khác plan** ở các điểm sau.
Nếu bạn đọc code trong repo rồi thấy không khớp plan, đây là lý do.

| # | Trong plan | Code thật | Vì sao |
|---|---|---|---|
| 1 | Xác thực kết nối bằng `handleConnection` + `disconnect(true)` | **Middleware** `server.use` trong `afterInit`, `next(new Error('Unauthorized'))` (commit `e845ba2`) | Client mới nhận `connect_error` khi bị từ chối ngay lúc bắt tay (Task 4) |
| 2 | `nestFetch` làm mới token nhưng **không lưu** ("Known simplification") | `nestFetch` **lưu cặp token mới vào cookie** ngay (commit `ccff471`) | **Bug thu hồi dây chuyền** (xem ngay dưới) |
| 3 | Mở socket sau khi lấy ticket một lần: `auth: { ticket }` | `auth` là **callback**, gọi lại **mỗi lần kết nối/kết nối lại**; thêm `socket.on('connect')` re-emit `room:subscribe` cho phòng đang chọn (commit `6f8c9c0`) | Socket.IO tự reconnect nhưng gửi lại **đúng ticket cũ đã bị tiêu**; mất mạng thoáng qua là realtime chết im lặng. Và sau reconnect socket là một socket mới nên **chưa thuộc nhóm nào** — phải subscribe lại |
| 4 | Effect lấy ticket bằng `async` rồi mới `io(...)` | Commit trung gian `89a5670` thêm cờ `cancelled`; sau đó (3) bỏ khoảng trống bất đồng bộ bằng cách gọi `io(...)` đồng bộ | Unmount nhanh trong lúc đang `await fetch` ⇒ socket vẫn được tạo sau đó và **rò rỉ kết nối** |
| 5 | `message:send`: kiểm `content` ngoài `try`; `catch` trả `err.message` | Kiểm `content` **trong** `try` (`body?.content`, `typeof === 'string'`); `catch` chỉ trả `err.message` cho `HttpException`, còn lại trả `'Invalid request'` (commit `2b7a330`) | Body bất thường (`undefined`, `content` không phải chuỗi) làm handler **ném ra ngoài** thay vì ack lỗi; và `err.message` của lỗi nội bộ (ví dụ lỗi Prisma) **lộ chi tiết nội bộ** cho client |
| 6 | Trang `/chat` là Server Component đọc cookie | Thêm **Next.js middleware** làm mới access token hết hạn *trước khi* trang render (commit `ebe951a`, ngày 11-05) | Server Component **không ghi được cookie khi render**, nên không thể làm mới token: tải lại trang sau 15 phút bị đá về `/login` dù refresh token còn hạn. Plan Phase 2 đã ghi nhận và **hoãn** việc này khi review cuối |
| 7 | `tsconfig` gốc không biết `web/` | Commit `3b957f3`, `3f1555a` thêm `web` vào `exclude` của `tsconfig.json` và `tsconfig.build.json` | TypeScript backend cố biên dịch cả code Next.js |

### Chi tiết (2) — bug "thu hồi dây chuyền" (kết nối trực tiếp tới Phase 1)

Đây là chỗ hai phase **va vào nhau**, đáng hiểu kỹ:

```
1. access token trong cookie hết hạn (sau 15 phút).
2. nestFetch gặp 401 → gọi /auth/refresh với refresh token R1
   → NestJS XOAY VÒNG: thu hồi R1, cấp R2 (và access token mới A2).
3. [Bản trong plan] nestFetch dùng A2 cho lời gọi này nhưng KHÔNG lưu R2, A2 vào cookie.
   Cookie vẫn giữ R1 (đã bị thu hồi!).
4. Request kế tiếp: access token cũ vẫn hết hạn → 401 → nestFetch lại gửi R1.
5. NestJS thấy token ĐÃ THU HỒI bị dùng lại  ⇒  reuse detection (Phase 1, Task 9)
   ⇒ coi là bị đánh cắp ⇒ THU HỒI TẤT CẢ phiên của user  ⇒  người dùng bị đăng xuất.
```

Tức là cơ chế bảo mật tốt của Phase 1 (phát hiện dùng lại) bị **kích hoạt nhầm** bởi chính BFF. Plan coi đây là "chấp nhận
được, chỉ tốn thêm một lượt refresh" — nhưng thực tế **mỗi lần refresh không được lưu là một lần tự đánh bom phiên của mình**.
Bản sửa: ngay sau khi refresh thành công, `cookieStore.set('access_token', ...)` và `cookieStore.set('refresh_token', ...)`.
Điều kiện để cách này làm được: `nestFetch` chỉ chạy **bên trong Route Handler**, nơi `cookies()` của Next.js **ghi được** và được hợp nhất vào
`NextResponse` trả về.

**Bài học:** khi dùng refresh token xoay vòng, **mọi nơi gọi refresh phải lưu ngay token mới**. Làm mới mà "quên lưu" không chỉ lãng phí mà còn
gây sự cố bảo mật dây chuyền.

---

## Bảng quyết định thiết kế

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| Socket.IO trong cùng app NestJS, một instance | Giữ đơn giản; đủ cho dev; Redis adapter để Phase 3 | Tách gateway ngay; Redis adapter ngay |
| Xác thực WS bằng **ticket một lần 30 giây** | Trình duyệt không đặt được header; tránh JWT trong URL/JS; ticket lộ log cũng vô dụng | JWT trong query string; JWT trong `handshake.auth` |
| `consume` **xóa trước, kiểm sau** | "Một lần" kể cả khi thất bại; chặn thử lại | Chỉ xóa khi thành công |
| Ticket lưu `Map` trong RAM | Đủ cho một instance, không cần hạ tầng | Redis ngay (đợi Phase 3) |
| BFF + cookie `httpOnly` | Token thật không bao giờ tới JS trình duyệt (chống XSS lấy token) | Lưu JWT trong `localStorage` |
| Gateway dùng lại `RoomsService.sendMessage`/`assertMember` | Một luật phân quyền cho REST và WS; không lặp logic | Viết lại kiểm tra trong gateway |
| Lỗi nghiệp vụ trả qua **ack**, không ném | Gateway không crash, socket không bị ngắt | Ném exception / ngắt kết nối |
| `message:new` phát cả cho người gửi | Giao diện chỉ có một đường thêm tin, không cần optimistic update | Chỉ phát cho người khác + cập nhật lạc quan |
| `room:subscribe` **không** tạo `RoomMember` | Tách "được quyền" (REST join) khỏi "nhận realtime" | Subscribe tự động join |
| Không kiểm lại token giữa phiên WS | Đơn giản; hoãn | Kiểm định kỳ / thu hồi giữa phiên |
| Next.js app độc lập, không workspace | Đúng tinh thần "flat" của roadmap | Monorepo workspace |
| TDD cho `WsTicketService`, `EventsGateway`; không TDD cho UI/Route Handler | Có logic dễ sai ở hai chỗ đầu; UI/proxy mỏng | TDD mọi thứ |
| Test gateway bằng `socket.io-client` + Postgres **thật** | Bắt lỗi ở biên mạng/DB; không mock | Mock socket |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Tình huống | Kết quả |
|---|---|
| Kết nối WS với ticket đúng | Thành công, `socket.data.userId` được gán |
| Ticket sai / đã dùng / hết hạn / không gửi | Bị từ chối lúc bắt tay, client nhận `connect_error` |
| Dùng lại cùng ticket lần hai | Bị từ chối (đã bị xóa ở lần `consume` đầu) |
| Ticket hết 30 giây chưa dùng | `consume` trả `null` |
| `room:subscribe` khi không phải thành viên | Ack `{success:false, error:'Not a member of this room'}`; không ảnh hưởng phòng khác |
| `room:unsubscribe` phòng chưa subscribe | Vẫn `{success:true}` |
| `message:send` nội dung rỗng/khoảng trắng | Ack `{success:false, error:'content must not be empty'}` |
| `message:send` khi không phải thành viên | Ack lỗi `Not a member of this room`; **không** có `message:new` nào |
| `message:send` thành công | Lưu DB; mọi socket trong phòng (kể cả người gửi) nhận `message:new` |
| Hai tab của cùng user | Mỗi tab là một socket; cả hai nhận `message:new` |
| Mất mạng thoáng qua (bản đã sửa) | Socket.IO tự nối lại, **xin ticket mới**, tự subscribe lại phòng đang chọn |
| Mất mạng thoáng qua (bản plan) | Gửi lại ticket cũ đã tiêu ⇒ bị từ chối ⇒ realtime chết im lặng |
| Access token cookie hết hạn khi gọi API | `nestFetch` refresh, **lưu cookie mới**, thử lại |
| Như trên nhưng không lưu cookie (bản plan) | Lần sau dùng refresh token đã thu hồi ⇒ reuse detection ⇒ **mọi phiên bị thu hồi** |
| Body `message:send` sai hình dạng | Ack lỗi, gateway không crash (bản đã sửa) |

---

## Giới hạn đã biết

**Cố ý hoãn (spec):**
1. **Presence và Redis adapter** — Phase 3. Với một instance, `Map` ticket và nhóm Socket.IO trong RAM là đủ; nhiều instance thì không.
2. **Không kiểm lại token giữa phiên WS:** kết nối đã bắt tay xong thì sống đến khi đóng, kể cả khi user bị thu hồi quyền.
3. **Typing indicator, sửa/xóa tin** — Phase 10.
4. **Cleanup ticket hết hạn** — chỉ dọn khi `consume`.

**Quan sát thêm** (rút ra khi đọc plan, kiểm lại nếu quan trọng):
5. `cors: true` ở `@WebSocketGateway` cho phép **mọi origin**. Ổn cho dev; production cần giới hạn origin.
6. Ticket sống trong RAM của **một** process: restart server là mất toàn bộ ticket chưa dùng (ảnh hưởng nhỏ vì chỉ sống 30 giây).
7. Danh sách tin trong `chat-client` chỉ **nối thêm** `message:new`; không loại trùng nếu tin vừa tải qua REST rồi lại nhận qua WS cùng lúc.

---

## Tự kiểm tra

1. Vì sao WebSocket trình duyệt không dùng được header `Authorization`? Hai cách thay thế nào bị loại và vì sao?
2. Vì sao `consume` xóa ticket **trước** khi kiểm tra hợp lệ?
3. BFF giải quyết điều gì mà ticket không giải quyết, và ngược lại? Cookie `httpOnly` chống được loại tấn công nào?
4. Vì sao `room:subscribe` không tạo `RoomMember`? Ai chịu trách nhiệm việc đó?
5. Có hai khái niệm "room". Chúng khác nhau thế nào và vì sao dùng chung `roomId` làm tên?
6. Vì sao xác thực kết nối nên đặt ở middleware thay vì `handleConnection`? Client nhìn thấy gì khác nhau?
7. Vì sao lỗi nghiệp vụ trả qua ack thay vì ném exception?
8. Vì sao `message:new` phát cả cho người gửi? Lợi ích với giao diện là gì?
9. Giải thích bug "thu hồi dây chuyền": chuỗi sự kiện nào dẫn tới việc bị đăng xuất? Phase 1 đóng vai gì trong đó?
10. Vì sao `auth` của `io(...)` phải là callback? Điều gì xảy ra với ticket cũ khi Socket.IO tự reconnect?
11. Vì sao handler `message:new` đọc `activeRoomIdRef.current` thay vì state `activeRoomId`?
12. Vì sao gateway gọi lại `RoomsService.sendMessage` thay vì tự lưu tin? Lợi ích với bảo mật/phân quyền?
