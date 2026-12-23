# Phase 2 — Realtime qua Socket.IO + BFF ticket (NestJS gateway trong monolith + `web/` Next.js)
<!-- replay: base=aff4e97 end=9fbe2bc -->

> **Phase này làm gì.** Thêm **realtime** vào monolith NestJS của Phase 1: một Socket.IO gateway chạy **ngay trong cùng process** (một instance, adapter bộ nhớ mặc định) để gửi tin qua WebSocket và đẩy `message:new` tới mọi người trong phòng. Đồng thời dựng một app **Next.js** tối thiểu (`web/`, `package.json` riêng) đóng vai **BFF** (Backend-For-Frontend): trình duyệt chỉ giữ cookie `httpOnly` và một **ticket 30 giây dùng một lần** để mở WebSocket — JWT và refresh token thật không bao giờ chạm vào JavaScript của trang.
>
> - **Spec:** [`2026-11-01-phase2-realtime-websocket-design.md`](../specs/2026-11-01-phase2-realtime-websocket-design.md)
> - **Điều kiện đọc trước:** Phase 1 (JWT access token 15 phút, refresh token **xoay vòng** và cơ chế *reuse detection* thu hồi mọi phiên, `RoomsService.assertMember`/`sendMessage`). Phase 2 va chạm trực tiếp với reuse detection ở Task 12 — nếu chưa hiểu nó, hãy đọc lại Task 9 của Phase 1.
> - **Trạng thái xác minh:** plan này được kiểm chứng bằng công cụ replay (`scripts/plan-replay`): áp dụng từng bước lên commit nền `aff4e97` (kết quả Phase 1), chạy lệnh thật — Postgres thật, Socket.IO thật (`socket.io-client` kết nối vào gateway), Next.js thật (`next build`, `next dev`) — rồi so cây file với commit cuối phase `9fbe2bc`. Lần replay xanh gần nhất: **2026-12-21**.
> - **Cách đọc:** làm lần lượt từ Task 1 đến hết. Mỗi task kết thúc bằng một commit ở trạng thái xanh. Các task **củng cố** (Task 12, 15, 16) là những lỗi thật đã xảy ra khi code chạy thật — mỗi cái có triệu chứng, nguyên nhân gốc, các phương án và lý do chọn; đừng bỏ qua.

---

## 0. Bài toán

Ở Phase 1, gửi tin chỉ qua REST: muốn thấy tin mới thì phải tải lại. Phase 2 đưa vào realtime — gửi xong, mọi người trong phòng thấy **ngay**, không refresh. Nghe đơn giản, nhưng có ba chỗ dễ làm sai:

| # | Vấn đề | Hậu quả nếu làm sai | Cách giải ở Phase 2 | Task |
|---|---|---|---|---|
| 1 | **Xác thực kết nối WebSocket** — trình duyệt không đặt được header `Authorization` khi mở WebSocket | Nhét JWT vào URL (`?token=…`) thì URL bị ghi vào log proxy/server/lịch sử; để JWT trong JS thì XSS lấy được | **Ticket** ngẫu nhiên, sống 30 giây, **đổi được một lần**; từ chối ngay trong bước bắt tay (middleware) | 2, 4, 8 |
| 2 | **Token thật không được lộ ra trình duyệt** | XSS đọc được JWT/refresh token ⇒ chiếm phiên | Next.js BFF giữ token trong cookie `httpOnly`; mọi lời gọi tới NestJS đi qua Route Handler của Next.js | 9–12 |
| 3 | **Logic gửi tin bị nhân đôi** giữa REST và WebSocket | Hai nơi kiểm quyền khác nhau ⇒ lỗ hổng phân quyền lệch pha | Gateway gọi lại **nguyên vẹn** `RoomsService.sendMessage` và `assertMember` của Phase 1 | 3, 6 |

Ngoài ra Phase 2 còn **bốn lỗi thật** đã gặp khi chạy thử và được ghi lại ở các task củng cố: BFF làm mới token nhưng không lưu (tự kích hoạt reuse detection của Phase 1 và **tự đăng xuất người dùng**), socket reconnect bằng ticket đã tiêu, rò rỉ socket khi unmount nhanh, và handler `message:send` ném lỗi ra ngoài khi nhận payload bất thường (kèm lộ chi tiết lỗi nội bộ).

**Vì sao làm realtime trong cùng process, một instance?** Nguyên tắc của roadmap: *chỉ tách/nhân khi có lý do thật*. Với một instance, `Map` trong RAM cho ticket và nhóm (room) của Socket.IO là đủ. Khi cần nhiều instance (ticket cấp ở A phải dùng được ở B; tin phát ở A phải tới người đang nối vào B) thì mới cần Redis — việc đó để Phase 3.

**Phạm vi — không làm ở phase này:** presence (ai đang online) và Redis adapter (Phase 3), typing indicator / sửa / xoá tin, kiểm lại token giữa phiên WebSocket đang mở.

---

## 1. Khái niệm cần nắm

| Thuật ngữ | Giải thích |
|---|---|
| **WebSocket** | Kết nối hai chiều lâu dài giữa trình duyệt và server; server **đẩy** dữ liệu xuống bất cứ lúc nào (khác HTTP: client hỏi mới trả lời). |
| **Socket.IO** | Thư viện xây trên WebSocket: thêm **room**, **ack**, tự **reconnect**, và fallback long-polling khi WebSocket không dùng được. Có hai nửa: `socket.io` (server) và `socket.io-client`. |
| **Gateway (NestJS)** | Lớp NestJS để khai báo các sự kiện Socket.IO bằng decorator (`@SubscribeMessage`), có DI như controller. |
| **Room (Socket.IO)** | Nhóm socket do **server** quản lý: `client.join(roomId)` rồi `server.to(roomId).emit(...)` gửi cho cả nhóm. **Khác** `Room` trong DB (phòng chat nghiệp vụ). Ta cố ý dùng chung `roomId` làm tên nhóm để `server.to(roomId)` phát đúng phòng chat. |
| **Ack (acknowledgement)** | Hàm callback client truyền vào `emit`; server gọi lại để báo kết quả. Với NestJS, **giá trị `return` của handler chính là ack**. |
| **Handshake & middleware** | Bước bắt tay khi kết nối: client gửi `auth` (ở đây `{ ticket }`). Middleware (`server.use`) chạy **trong** bước này và có thể từ chối trước khi kết nối được chấp nhận ⇒ client nhận `connect_error`. |
| **Ticket** | Vé ngẫu nhiên 24 byte (48 ký tự hex), sống 30 giây, đổi **một lần** lấy danh tính. Chỉ dùng để mở kết nối WebSocket. |
| **BFF** | Một server trung gian riêng cho giao diện (ở đây Next.js): trình duyệt chỉ nói chuyện với BFF; BFF mới nói với backend. |
| **Cookie `httpOnly`** | Cookie mà **JavaScript trong trang không đọc được** — XSS không lấy được token. Trình duyệt vẫn tự gửi nó kèm mỗi request cùng origin. |
| **Route Handler (Next.js)** | File `route.ts` dưới `app/api/...` chạy **phía server** Next.js; ghi được cookie vào response. |
| **Server Component / Client Component** | Server Component render trên server (đọc cookie, gọi backend trực tiếp, **không ghi được cookie khi render**); Client Component chạy trên trình duyệt (state, socket). |
| **Reuse detection (Phase 1)** | Dùng lại refresh token **đã thu hồi** ⇒ coi là bị đánh cắp ⇒ thu hồi mọi phiên của user. Quan trọng cho Task 12. |

---

## 2. Bức tranh tổng thể

```
Browser (không bao giờ thấy JWT / refresh token — chỉ cookie httpOnly + ticket 30s)
   │ fetch /api/...                                   │ io(NEST_URL, { auth: (cb) => … { ticket } })
   ▼                                                  │
Next.js BFF  (web/, cổng 3001)                        │
   Route Handlers: /api/register  /api/login          │
                   /api/ws-ticket /api/rooms/...      │
   nestFetch(): gắn Bearer từ cookie; 401 → refresh   │
                và LƯU cặp token mới vào cookie       │
   │                                                  │
   ▼ HTTP (Bearer access token)                       ▼ WebSocket (Socket.IO)
NestJS (cổng 3000) ─────────────────────────────────────────────────────────
   AuthController  POST /auth/ws-ticket ──► WsTicketService (Map trong RAM)
   RealtimeModule  EventsGateway
                      middleware: consume(ticket) → socket.data.userId
                      room:subscribe  → assertMember → client.join(roomId)
                      message:send    → RoomsService.sendMessage → server.to(roomId).emit('message:new')
   RoomsService    (Phase 1 — dùng chung cho REST và WebSocket)
   Postgres
```

**Luồng xác thực đầy đủ (BFF ticket exchange):**

```
Browser          Next.js (BFF)                 NestJS
  |--POST /api/login---->|                          |
  |                      |--POST /auth/login------->|
  |                      |<--{accessToken,refreshToken}
  |<--Set-Cookie httpOnly (access, refresh)--|      |   ← token thật CHỈ nằm trong cookie
  |--GET /api/ws-ticket->|                          |
  |                      |--POST /auth/ws-ticket--->|   (Bearer lấy từ cookie, BFF làm hộ)
  |                      |<--{ticket, expiresIn:30}-|
  |<--{ticket}-----------|                          |   ← trình duyệt chỉ thấy ticket 30 giây
  |====== io(…, { auth: { ticket } }) =============>|
  |                                                  |   middleware: consume(ticket) → gán userId
  |<===== kết nối sống lâu dài ======================|   (không kiểm lại token sau bắt tay)
```

**Hợp đồng sự kiện Socket.IO:**

| Sự kiện | Hướng | Payload | Kết quả |
|---|---|---|---|
| `room:subscribe` | client→server (có ack) | `{ roomId }` | Là thành viên ⇒ `join`, ack `{success:true}`; không ⇒ ack `{success:false, error:'Not a member of this room'}` |
| `room:unsubscribe` | client→server (có ack) | `{ roomId }` | `leave`, ack `{success:true}` (không cần kiểm thành viên) |
| `message:send` | client→server (có ack) | `{ roomId, content }` | Lưu DB qua `RoomsService.sendMessage`, ack `{success:true}`, phát `message:new` cho cả phòng |
| `message:new` | server→client | `Message` | Phát cho **mọi socket đã subscribe, kể cả người gửi** |

**Cây file thêm/sửa trong phase** (`node_modules/`, `dist/`, `.next/`, `.env*` không nằm trong git):

```
package.json  tsconfig.json  tsconfig.build.json                     # sửa
src/realtime/{ws-ticket.service.ts, ws-ticket.service.spec.ts,
              events.gateway.ts, events.gateway.spec.ts, realtime.module.ts}   # mới
src/rooms/{rooms.service.ts, rooms.service.spec.ts, rooms.module.ts}           # sửa
src/auth/{auth.controller.ts, auth.controller.spec.ts, auth.module.ts}         # sửa / mới
src/app.module.ts                                                              # sửa
web/package.json  web/tsconfig.json  web/next.config.js  web/next-env.d.ts  web/.gitignore
web/lib/{nest.ts, nest-fetch.ts}
web/app/{layout.tsx, page.tsx}
web/app/{login,register}/page.tsx
web/app/api/{login,register,ws-ticket}/route.ts
web/app/api/rooms/route.ts  web/app/api/rooms/[roomId]/{join,messages}/route.ts
web/app/chat/{page.tsx, chat-client.tsx}
```

**Nhịp TDD của plan:** Task 2–6 và 8 là TDD thật (test viết trước, đỏ đúng lý do, rồi xanh). Task 1, 7, 9–11, 13, 14 là hạ tầng/ráp nối/UI mỏng — kiểm bằng `tsc`, `next build` và lệnh `curl` thật chứ không viết test trước (cùng ngoại lệ Phase 1 dành cho controller). Task 12, 15, 16 là củng cố: có bước RED tái hiện lỗi **bằng tiến trình thật** (server Nest + Next đang chạy, `socket.io-client` thật).

---

## 3. Quy ước & ràng buộc (không được phá)

- **Một instance NestJS, không Redis adapter** — adapter bộ nhớ mặc định của Socket.IO là đủ (Redis để Phase 3).
- **Ticket:** ngẫu nhiên, sống **30 giây**, **dùng một lần** — `consume` xoá nó ngay, hợp lệ hay không đều xoá.
- **JWT/refresh token thật không bao giờ tới trình duyệt** — chỉ cookie `httpOnly` do Next.js đặt; trình duyệt chỉ thấy ticket.
- **`room:subscribe` không tạo `RoomMember`** — chỉ thành viên *đã có* mới subscribe được; việc tham gia phòng vẫn là REST `POST /rooms/:roomId/join` (Phase 1).
- **Sau bắt tay thành công, kết nối sống đến khi đóng** — không kiểm lại token giữa phiên (hoãn).
- **`message:send` gọi `RoomsService.sendMessage` nguyên vẹn** (cùng kiểm tra thành viên, cùng lưu DB) — không lặp logic trong gateway.
- **`message:new` phát cho mọi socket trong phòng, kể cả socket người gửi.**
- **Danh tính lấy từ `socket.data.userId` do server gán lúc bắt tay — không bao giờ tin `userId` do client gửi trong payload.**
- **Lỗi nghiệp vụ trả qua ack**, không ném ra ngoài và không ngắt socket.
- **TDD với I/O thật** (Postgres test thật, `socket.io-client` thật) cho `WsTicketService` và `EventsGateway`; **không mock**. Trang Next.js và Route Handler không cần test viết trước.
- **`web/` là project độc lập** (`package.json` riêng, không workspace); backend và frontend typecheck riêng.
- Code, tên file, lệnh và comment trong code viết tiếng Anh ngắn gọn; giải thích bằng tiếng Việt. **Không** thêm dòng `Co-Authored-By` vào commit.

---

## 4. Chuẩn bị môi trường

### 4.1 Công cụ

| Công cụ | Phiên bản | Ghi chú |
|---|---|---|
| Node.js | **20 LTS trở lên** (plan được replay trên Node 22) | Next.js 14.2 yêu cầu Node ≥ 18.17. |
| npm | 10.x | Hai project có `package.json` riêng: gốc repo và `web/`. |
| PostgreSQL | **16** | Như Phase 1: hai database `chat_dev` và `chat_test`. Phase 2 **không cần Redis**. |
| git | bất kỳ | Mỗi task kết thúc bằng một commit. |
| `curl` | bất kỳ | Dùng cho các kiểm tra tay trên server thật. |

Bạn đang ở **thư mục gốc repo, tại commit `aff4e97`** — kết quả của Phase 1 (21 test xanh). Mọi lệnh chạy từ thư mục gốc, trừ khi ghi `cwd=web`.

```bash run
node -e 'const [major] = process.versions.node.split(".").map(Number); if (major < 20) { console.error("need Node >= 20, got " + process.version); process.exit(1); }'
npm --version
curl --version | head -1
```

### 4.2 Hạ tầng Postgres — hai đường

Giống hệt Phase 1; nhắc lại cho đủ.

**Đường A — Docker (minh hoạ).** `docker-compose.yml` của Phase 1 đã có:

```bash
docker compose up -d postgres-dev postgres-test    # dev: localhost:5434/chat_dev · test: localhost:5433/chat_test
docker compose ps
```

Với Docker, `.env` dùng cổng **5434** và `.env.test` dùng cổng **5433** (xem Phase 1, mục 4.2); mọi thứ khác không đổi.

**Đường B — Postgres native (đường replay chạy thật).** Một server Postgres 16 ở cổng **5432**, user/password `postgres`/`postgres`; hai database trên cùng server.

Lệnh dưới **đặt lại hai database về trạng thái sạch** (xoá rồi tạo lại). Lý do: bước 4.3 áp migration của Phase 1 bằng `prisma migrate deploy`, mà migration chỉ đi **một chiều**. Nếu database còn dấu vết của một phase **sau** (ví dụ Phase 4 đã xoá bảng `User`/`RefreshToken`), các bước sau sẽ lỗi `The table public.RefreshToken does not exist` hoặc Prisma dừng với `P3009`. Hai database này chỉ chứa dữ liệu thử nên xoá là an toàn — **đừng chạy lệnh này nếu bạn để dữ liệu quan trọng trong `chat_dev`**.

```bash run match="chat_test"
pg_isready -h localhost -p 5432
for db in chat_dev chat_test; do
  su postgres -c "psql -p 5432 -qAtc \"DROP DATABASE IF EXISTS $db WITH (FORCE)\""
  su postgres -c "createdb -p 5432 $db"
done
su postgres -c "psql -p 5432 -Atc \"select datname from pg_database where datname in ('chat_dev','chat_test') order by 1\""
```

> Không có quyền `su postgres`? Dùng `psql "postgresql://postgres:postgres@localhost:5432/postgres" -c 'CREATE DATABASE chat_dev'` (và `chat_test`) — cùng kết quả.

### 4.3 Dependency và cấu hình của project đã có (Phase 1)

Nếu bạn vừa xong Phase 1 thì các tệp này đã có; ghi lại **y hệt** là vô hại (`.env*` bị git bỏ qua nên plan phải giữ giá trị để dựng lại được).

**Tạo file** `.env`:

```text file=.env
DATABASE_URL="postgresql://postgres:postgres@localhost:5432/chat_dev"
JWT_SECRET="dev-secret-change-me"
PORT=3000
```

**Tạo file** `.env.test`:

```text file=.env.test
DATABASE_URL="postgresql://postgres:postgres@localhost:5432/chat_test"
JWT_SECRET="test-secret"
```

Cài dependency gốc, sinh Prisma Client, áp migration lên cả hai database (idempotent — "No pending migrations" nếu đã áp), rồi kiểm tra **điểm xuất phát xanh**: typecheck sạch và 21 test của Phase 1 đều qua.

```bash run timeout=600 match="21 passed"
npm install --no-audit --no-fund
npx prisma generate
npx prisma migrate deploy
npm run prisma:migrate:test
npx tsc --noEmit
npx jest
```

> Nếu một bước ở trên đỏ, **đừng sang Task 1**: Phase 2 xây trên Phase 1, bắt đầu từ nền hỏng thì mọi lỗi sau đều khó định vị.

### 4.4 Script phụ trợ cho các lần kiểm tra tay (ngoài repo)

Từ Task 7 trở đi ta khởi động server NestJS (cổng 3000) và Next.js (cổng 3001) thật để kiểm tra bằng `curl`/`socket.io-client`. Các hàm dưới được ghi vào `/tmp/p2-lib.sh` — **cố ý ở ngoài repo** (đây là công cụ kiểm tra, không phải sản phẩm). Ý chính: mỗi tiến trình chạy trong **session riêng** (`setsid`) và `p2_stop` giết cả nhóm, để không bao giờ để lại tiến trình/cổng thừa.

```bash run
cat > /tmp/p2-lib.sh <<'LIB'
# Helpers for Phase 2 manual end-to-end checks (outside the repo on purpose).
NEST_LOCAL=http://localhost:3000
WEB_LOCAL=http://localhost:3001

p2_wait_http() { # p2_wait_http URL [tries]; succeeds once the port answers (any HTTP status)
  for _ in $(seq 1 "${2:-120}"); do curl -s -o /dev/null "$1" && return 0; sleep 0.5; done
  echo "timeout waiting for $1"; return 1
}
p2_start_nest() { # needs a fresh `npm run build`
  (setsid node dist/main.js > /tmp/p2-nest.log 2>&1 & echo $! > /tmp/p2-nest.pid)
  p2_wait_http "$NEST_LOCAL/auth/me" 60 || { tail -20 /tmp/p2-nest.log; return 1; }
}
p2_start_web() { # p2_start_web dev|start
  (cd web; setsid node node_modules/next/dist/bin/next "${1:-dev}" -p 3001 > /tmp/p2-web.log 2>&1 & echo $! > /tmp/p2-web.pid)
  p2_wait_http "$WEB_LOCAL/" 240 || { tail -20 /tmp/p2-web.log; return 1; }
}
p2_stop() { # kill both process groups, ignore errors
  for n in web nest; do
    if [ -f /tmp/p2-$n.pid ]; then kill -- -"$(cat /tmp/p2-$n.pid)" 2>/dev/null || true; rm -f /tmp/p2-$n.pid; fi
  done
}
LIB
echo "wrote /tmp/p2-lib.sh"
```

---

## Task 1: Cài Socket.IO cho backend

**Mục tiêu.** Thêm thư viện WebSocket vào NestJS và chắc chắn app cũ vẫn build được. **Vì sao ở lúc này:** mọi task sau (ticket, gateway, test bằng client thật) đều `import` các gói này; làm trước để lỗi cài đặt không lẫn với lỗi logic.

**File:** Sửa `package.json` (và `package-lock.json` do npm sinh).

**Hợp đồng tạo ra:** có `@nestjs/websockets`, `@nestjs/platform-socket.io`, `socket.io` (server) trong `dependencies`; `socket.io-client` trong `devDependencies`.

### Bước 1 — `package.json` với phiên bản ghim chính xác

Bốn gói mới:

| Gói | Vào đâu | Vai trò |
|---|---|---|
| `@nestjs/websockets` | dependencies | Decorator `@WebSocketGateway`, `@SubscribeMessage`, `@ConnectedSocket`, `@MessageBody`… |
| `@nestjs/platform-socket.io` | dependencies | **Adapter** nối NestJS với Socket.IO (Nest hỗ trợ cả `ws` thuần; ta chọn Socket.IO vì có room/ack/reconnect sẵn) |
| `socket.io` | dependencies | Server Socket.IO thật |
| `socket.io-client` | **devDependencies** | Client dùng trong **test** của backend: TDD với kết nối thật, không mock socket (frontend `web/` có bản riêng ở Task 9) |

Ghim đúng như lockfile commit cuối phase (không `^`/`~`), giống Phase 1; toàn bộ file được ghi lại để dù repo của bạn đang dùng `^` hay số ghim thì kết quả vẫn giống nhau:

**Ghi đè file** `package.json`:

```json file=package.json
{
  "name": "realtime-chat-v2",
  "version": "0.1.0",
  "private": true,
  "scripts": {
    "build": "nest build",
    "start": "node dist/main.js",
    "start:dev": "nest start --watch",
    "prisma:generate": "prisma generate",
    "prisma:migrate:dev": "prisma migrate dev --name init",
    "prisma:migrate:test": "dotenv -e .env.test -- prisma migrate deploy",
    "test": "jest",
    "typecheck": "tsc --noEmit"
  },
  "dependencies": {
    "@nestjs/common": "10.4.22",
    "@nestjs/config": "3.3.0",
    "@nestjs/core": "10.4.22",
    "@nestjs/jwt": "10.2.0",
    "@nestjs/passport": "10.0.3",
    "@nestjs/platform-express": "10.4.22",
    "@nestjs/platform-socket.io": "10.4.22",
    "@nestjs/websockets": "10.4.22",
    "@prisma/client": "5.22.0",
    "bcrypt": "5.1.1",
    "class-transformer": "0.5.1",
    "class-validator": "0.14.4",
    "passport": "0.7.0",
    "passport-jwt": "4.0.1",
    "reflect-metadata": "0.2.2",
    "rxjs": "7.8.2",
    "socket.io": "4.8.4"
  },
  "devDependencies": {
    "@nestjs/cli": "10.4.9",
    "@nestjs/testing": "10.4.22",
    "@types/bcrypt": "5.0.2",
    "@types/express": "4.17.25",
    "@types/jest": "29.5.14",
    "@types/node": "20.19.43",
    "@types/passport-jwt": "4.0.1",
    "dotenv": "16.6.1",
    "dotenv-cli": "7.4.4",
    "jest": "29.7.0",
    "prisma": "5.22.0",
    "socket.io-client": "4.8.4",
    "ts-jest": "29.4.14",
    "ts-node": "10.9.2",
    "typescript": "5.9.3"
  }
}
```

### Bước 2 — Cài và kiểm tra build cũ không hỏng

```bash run timeout=300
npm install --no-audit --no-fund
npm run build
```

Task này không có logic nên không có RED; thước đo "xanh" là **build vẫn qua** sau khi thêm dependency.

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "chore: add Socket.IO dependencies"
```

---

## Task 2: `WsTicketService` — vé WebSocket dùng một lần (TDD)

**Mục tiêu.** Một service nhỏ phát hành và đổi ticket: `issue(userId)` → chuỗi ticket; `consume(ticket)` → `userId` hoặc `null`. **Vì sao ở lúc này:** ticket là *ý tưởng trung tâm* của phase (xem mục 0, dòng #1). Nó là hàm thuần (không I/O), nên là chỗ lý tưởng để bắt đầu TDD.

**File:** Tạo `src/realtime/ws-ticket.service.spec.ts`, `src/realtime/ws-ticket.service.ts`.

**Hợp đồng tạo ra:**

- `issue(userId: string, ttlMs = 30_000): string` — ticket ngẫu nhiên 24 byte (48 ký tự hex).
- `consume(ticket: string): string | null` — trả `userId` nếu hợp lệ; **xoá ticket trong mọi trường hợp**; `null` nếu lạ, đã dùng, hoặc hết hạn.

### Bước 1 — Viết test trước (RED)

Năm test, mỗi cái chốt một luật: ticket **khác nhau** mỗi lần; consume đúng trả `userId`; consume **lần hai** trả `null` (một lần); ticket lạ trả `null`; ticket **hết hạn** trả `null`. Test hết hạn không phải chờ 30 giây: `issue('user-1', -1)` tạo ticket "đã hết hạn ngay khi phát" — đó là lý do `ttlMs` là **tham số** chứ không phải hằng số cứng.

**Tạo file** `src/realtime/ws-ticket.service.spec.ts`:

```typescript file=src/realtime/ws-ticket.service.spec.ts
import { WsTicketService } from './ws-ticket.service';

describe('WsTicketService', () => {
  let service: WsTicketService;

  beforeEach(() => {
    service = new WsTicketService();
  });

  it('issues a different ticket each time', () => {
    const a = service.issue('user-1');
    const b = service.issue('user-1');
    expect(a).not.toBe(b);
  });

  it('consumes a freshly issued ticket and returns the userId', () => {
    const ticket = service.issue('user-1');
    expect(service.consume(ticket)).toBe('user-1');
  });

  it('returns null when consuming the same ticket twice (one-time use)', () => {
    const ticket = service.issue('user-1');
    service.consume(ticket);
    expect(service.consume(ticket)).toBeNull();
  });

  it('returns null for an unknown ticket', () => {
    expect(service.consume('does-not-exist')).toBeNull();
  });

  it('returns null for an expired ticket', () => {
    const ticket = service.issue('user-1', -1); // already expired on issue
    expect(service.consume(ticket)).toBeNull();
  });
});
```

```bash run expect=fail match="Cannot find module './ws-ticket.service'"
npx jest src/realtime/ws-ticket
```

Đỏ vì file `ws-ticket.service.ts` chưa tồn tại — đúng lý do ta muốn (test chạm tới code chưa viết).

### Bước 2 — Viết `WsTicketService` (GREEN)

**Tạo file** `src/realtime/ws-ticket.service.ts`:

```typescript file=src/realtime/ws-ticket.service.ts
import { Injectable } from '@nestjs/common';
import { randomBytes } from 'crypto';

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
    this.tickets.delete(ticket); // one-time use: delete regardless of outcome
    if (!entry || entry.expiresAt < Date.now()) {
      return null;
    }
    return entry.userId;
  }
}
```

1. **Nghĩa là gì:** `Map<ticket, {userId, expiresAt}>` trong RAM. `issue` sinh ticket, lưu cùng thời điểm hết hạn; `consume` tra, **xoá**, rồi mới kiểm hạn.
2. **Vì sao cần:** WebSocket trình duyệt không đặt được header `Authorization` (xem mục 0). Ticket là "giấy thông hành" ngắn hạn chỉ để mở kết nối.
3. **Vì sao chọn cách này:**
   - `randomBytes(24)` — ngẫu nhiên an toàn mật mã, không đoán được (48 hex = 192 bit).
   - **`delete` *trước* khi kiểm hợp lệ** — "một lần" nghĩa là *dù thất bại cũng đốt vé*. Nếu chỉ xoá khi thành công, kẻ tấn công có thể thử đi thử lại cùng một ticket (hết hạn hoặc sai) vô hạn.
   - Lưu `expiresAt` thay vì dùng `setTimeout` cho mỗi ticket — không cần timer, chỉ so sánh lúc dùng.
   - `Map` trong RAM — đủ cho **một instance**; nhiều instance thì mỗi instance một `Map` riêng, ticket cấp ở A không dùng được ở B (lý do cần Redis ở Phase 3).
4. **Hoạt động thế nào:** `issue('u1')` → `"3f9a…"` (48 hex); `consume("3f9a…")` → `'u1'` và ticket biến mất; gọi lại → `null`. Ticket phát ra mà không ai dùng thì **nằm lại** trong `Map` đến khi bị `consume` — chấp nhận ở quy mô một instance (ghi ở "Giới hạn đã biết").

```bash run match="5 passed"
npx jest src/realtime/ws-ticket && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add WsTicketService (one-time short-lived WS tickets)"
```

---

## Task 3: Mở `RoomsService.assertMember` ra dùng chung (TDD)

**Mục tiêu.** Cho phép gateway gọi `assertMember` (kiểm "người này có là thành viên phòng không") thay vì viết lại. **Vì sao ở lúc này:** Task 5 và 6 cần nó; Phase 1 đã viết `assertMember` nhưng để `private`.

**File:** Sửa `src/rooms/rooms.service.spec.ts`, `src/rooms/rooms.service.ts`, `src/rooms/rooms.module.ts`.

**Hợp đồng:** `RoomsService.assertMember(userId, roomId): Promise<void>` là `public`; ném `ForbiddenException('Not a member of this room')` nếu không phải thành viên. `RoomsModule` **exports** `RoomsService` để module khác inject được.

### Bước 1 — Viết test trước (RED)

Hai test gọi trực tiếp `assertMember`: thành viên ⇒ `resolves.toBeUndefined()`; người ngoài ⇒ ném `ForbiddenException` **và** thông báo `Not a member of this room`.

```bash
# Hai khẳng định cho CÙNG một ca "người ngoài" — vì sao cả hai?
await expect(roomsService.assertMember(outsider.id, room.id)).rejects.toThrow(ForbiddenException);
await expect(roomsService.assertMember(outsider.id, room.id)).rejects.toThrow('Not a member of this room');
```

Lịch sử thật của hai khẳng định này là một bài học nhỏ về test (commit `8fa85fc` → `cb370ad` → `5df2eb8`): bản đầu chỉ kiểm **lớp** (`ForbiddenException`); bản hai đổi sang kiểm **thông báo** (vì client — gateway, giao diện — hiển thị đúng chuỗi này qua ack, nên nó là một phần hợp đồng) nhưng **mất** kiểm lớp; bản ba trả lại cả hai. Kiểm riêng thông báo thì ai đó đổi sang `NotFoundException('Not a member of this room')` test vẫn xanh nhưng mã HTTP đổi từ 403 sang 404 — REST của Phase 1 hỏng. Kiểm riêng lớp thì ai sửa lời thông báo, gateway ack sai mà test vẫn xanh. Cần **cả hai**.

**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
      expect(page2.items.map((m) => m.content)).toEqual(['message-0', 'message-1']);
    });
  });
});
=======
      expect(page2.items.map((m) => m.content)).toEqual(['message-0', 'message-1']);
    });
  });

  describe('assertMember', () => {
    it('resolves when the user is a member', async () => {
      const user = await createUser('member@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'X' });

      await expect(roomsService.assertMember(user.id, room.id)).resolves.toBeUndefined();
    });

    it('throws ForbiddenException when the user is not a member', async () => {
      const owner = await createUser('owner5@example.com');
      const outsider = await createUser('outsider3@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'Y' });

      await expect(roomsService.assertMember(outsider.id, room.id)).rejects.toThrow(
        ForbiddenException,
      );
      await expect(roomsService.assertMember(outsider.id, room.id)).rejects.toThrow(
        'Not a member of this room',
      );
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="TS2341"
npx jest src/rooms
```

Đỏ vì TypeScript từ chối biên dịch spec: `Property 'assertMember' is private and only accessible within class 'RoomsService'` (mã `TS2341`). Đỏ ở **biên dịch** chứ không phải ở lúc chạy — `ts-jest` chạy kiểm kiểu trước.

### Bước 2 — Đổi `private` → `public` và export service (GREEN)

**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
    return memberships.map((m) => m.room);
  }

  private async assertMember(userId: string, roomId: string): Promise<void> {
    const membership = await this.prisma.roomMember.findUnique({
      where: { roomId_userId: { roomId, userId } },
    });
=======
    return memberships.map((m) => m.room);
  }

  async assertMember(userId: string, roomId: string): Promise<void> {
    const membership = await this.prisma.roomMember.findUnique({
      where: { roomId_userId: { roomId, userId } },
    });
>>>>>>> REPLACE
```

**Sửa file** `src/rooms/rooms.module.ts`:

```edit file=src/rooms/rooms.module.ts
<<<<<<< SEARCH
  imports: [PassportModule],
  controllers: [RoomsController],
  providers: [RoomsService],
})
export class RoomsModule {}
=======
  imports: [PassportModule],
  controllers: [RoomsController],
  providers: [RoomsService],
  exports: [RoomsService],
})
export class RoomsModule {}
>>>>>>> REPLACE
```

1. **Nghĩa là gì:** bỏ từ khoá `private` ở `assertMember`; thêm `exports: [RoomsService]` vào `RoomsModule`.
2. **Vì sao cần:** `EventsGateway` (ở `RealtimeModule`) phải inject `RoomsService`. NestJS chỉ cho module khác dùng một provider nếu module chứa nó **export** provider đó.
3. **Vì sao chọn cách này:** gateway gọi thẳng hàm Phase 1 thay vì copy logic ⇒ REST và WebSocket **luôn áp cùng một luật phân quyền** (nếu sau này đổi luật — ví dụ thêm role — chỉ sửa một nơi). Phương án đã loại: viết lại kiểm tra trong gateway (hai nơi sẽ lệch dần).
4. **Hoạt động thế nào:** `findUnique({ where: { roomId_userId } })` — không thấy hàng `RoomMember` ⇒ ném `ForbiddenException` (HTTP 403 nếu gọi từ REST; ack lỗi nếu gọi từ gateway).

```bash run match="13 passed"
npx jest src/rooms && npx tsc --noEmit
```

(11 test cũ của Phase 1 + 2 test mới = 13.)

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: expose RoomsService.assertMember publicly for gateway reuse"
```

---

## Task 4: `EventsGateway` — xác thực kết nối bằng ticket (TDD)

**Mục tiêu.** Một gateway Socket.IO từ chối mọi kết nối không có ticket hợp lệ, và gán `socket.data.userId` cho kết nối hợp lệ. **Vì sao ở lúc này:** `WsTicketService` (Task 2) đã có; handler `room:subscribe`/`message:send` (Task 5, 6) cần danh tính do bước này gán.

**File:** Tạo `src/realtime/events.gateway.spec.ts`, `src/realtime/events.gateway.ts`.

**Hợp đồng tạo ra:** gateway nhận `RoomsService` và `WsTicketService` qua constructor; trong `afterInit` đăng ký **middleware** Socket.IO: lấy `socket.handshake.auth.ticket`, `consume` nó; không hợp lệ ⇒ `next(new Error('Unauthorized'))` (client nhận `connect_error`); hợp lệ ⇒ `socket.data.userId = userId`.

### Bước 1 — Viết test trước (RED)

Test dựng một app Nest thật nghe cổng ngẫu nhiên (`app.listen(0)`, hệ điều hành chọn cổng trống) và kết nối bằng **`socket.io-client` thật**, đúng DB test thật:

- `connectWithTicket(ticket)` mở socket với `auth: { ticket }`, `reconnection: false` (test không muốn client tự thử lại) và `forceNew: true` (mỗi test một kết nối riêng, không dùng chung). Nó **resolve** khi `connect`, **reject** khi `connect_error`.
- Ba ca: ticket hợp lệ ⇒ kết nối được; ticket lạ ⇒ bị từ chối; **dùng lại** ticket ⇒ bị từ chối (chứng minh "một lần" ở tầng mạng, không chỉ ở service).

**Tạo file** `src/realtime/events.gateway.spec.ts`:

```typescript file=src/realtime/events.gateway.spec.ts
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import { io, Socket as ClientSocket } from 'socket.io-client';
import { EventsGateway } from './events.gateway';
import { WsTicketService } from './ws-ticket.service';
import { RoomsService } from '../rooms/rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';

describe('EventsGateway', () => {
  let app: INestApplication;
  let prisma: PrismaService;
  let wsTicketService: WsTicketService;
  let roomsService: RoomsService;
  let baseUrl: string;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      providers: [EventsGateway, WsTicketService, RoomsService, PrismaService],
    }).compile();

    app = moduleRef.createNestApplication();
    await app.listen(0);

    const address = app.getHttpServer().address() as AddressInfo;
    baseUrl = `http://localhost:${address.port}`;

    prisma = moduleRef.get(PrismaService);
    wsTicketService = moduleRef.get(WsTicketService);
    roomsService = moduleRef.get(RoomsService);
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await app.close();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });

  async function createUser(email: string) {
    return prisma.user.create({ data: { email, passwordHash: 'x', displayName: email } });
  }

  function connectWithTicket(ticket: string): Promise<ClientSocket> {
    return new Promise((resolve, reject) => {
      const socket = io(baseUrl, { auth: { ticket }, reconnection: false, forceNew: true });
      socket.on('connect', () => resolve(socket));
      socket.on('connect_error', (err) => reject(err));
    });
  }

  describe('handleConnection', () => {
    it('accepts a connection with a valid ticket', async () => {
      const user = await createUser('wsuser@example.com');
      const ticket = wsTicketService.issue(user.id);

      const socket = await connectWithTicket(ticket);
      expect(socket.connected).toBe(true);
      socket.disconnect();
    });

    it('rejects a connection with an unknown ticket', async () => {
      await expect(connectWithTicket('not-a-real-ticket')).rejects.toBeDefined();
    });

    it('rejects a connection when the ticket is reused', async () => {
      const user = await createUser('wsuser2@example.com');
      const ticket = wsTicketService.issue(user.id);

      const first = await connectWithTicket(ticket);
      first.disconnect();

      await expect(connectWithTicket(ticket)).rejects.toBeDefined();
    });
  });
});
```

```bash run expect=fail match="Cannot find module './events.gateway'"
npx jest src/realtime/events
```

### Bước 2 — Viết gateway (GREEN)

**Tạo file** `src/realtime/events.gateway.ts`:

```typescript file=src/realtime/events.gateway.ts
import { Injectable } from '@nestjs/common';
import { OnGatewayInit, WebSocketGateway } from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
import { RoomsService } from '../rooms/rooms.service';

@Injectable()
@WebSocketGateway({ cors: true })
export class EventsGateway implements OnGatewayInit {
  constructor(
    private readonly wsTicketService: WsTicketService,
    private readonly roomsService: RoomsService,
  ) {}

  afterInit(server: Server): void {
    server.use((socket: Socket, next: (err?: Error) => void) => {
      const ticket = socket.handshake.auth?.ticket as string | undefined;
      const userId = ticket ? this.wsTicketService.consume(ticket) : null;

      if (!userId) {
        next(new Error('Unauthorized'));
        return;
      }

      socket.data.userId = userId;
      next();
    });
  }
}
```

1. **Nghĩa là gì:** `@WebSocketGateway({ cors: true })` biến class thành Socket.IO gateway chạy cùng HTTP server của Nest. `afterInit(server)` là hook Nest gọi một lần khi server Socket.IO đã sẵn sàng; ta đăng ký middleware bằng `server.use(...)`.
2. **Vì sao cần:** mọi kết nối phải được xác thực **trước khi** làm được bất cứ việc gì. Danh tính lưu ở `socket.data.userId`; các handler sau chỉ đọc nó — **không bao giờ tin `userId` client gửi trong payload**.
3. **Vì sao chọn cách này (middleware thay vì `handleConnection`):** xem hộp lỗi ngay dưới. Tóm lại: middleware chạy **trong** bắt tay nên kết nối bị từ chối **không bao giờ được thiết lập**, client nhận đúng `connect_error`.
4. **Hoạt động thế nào:** client gọi `io(url, { auth: { ticket } })` ⇒ server chạy middleware ⇒ `consume(ticket)` ⇒ có `userId` thì `next()` (kết nối mở), không thì `next(new Error('Unauthorized'))` (client nhận `connect_error` với `message === 'Unauthorized'`). `cors: true` cho mọi origin — ổn khi dev, production phải giới hạn (ghi ở "Giới hạn đã biết").

```bash run match="3 passed"
npx jest src/realtime/events && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add EventsGateway connection auth via one-time ticket"
```

### ⚠ Lỗi hay gặp: xác thực bằng `handleConnection` + `disconnect(true)` thì test "từ chối" không bao giờ đỏ/xanh đúng

- **Triệu chứng.** Plan cũ viết xác thực trong `handleConnection(client)` và gọi `client.disconnect(true)` khi ticket sai. Với cách đó, hai test từ chối báo:
  ```
  ✕ rejects a connection with an unknown ticket
  expect(received).rejects.toBeDefined()
  Received promise resolved instead of rejected
  ```
  (và tương tự cho ca "dùng lại ticket"). Ca "ticket hợp lệ" vẫn xanh nên dễ tưởng là ổn.
- **Nguyên nhân gốc.** `handleConnection` chạy **sau** khi kết nối đã được chấp nhận. Client kịp nhận sự kiện `connect` (test resolve) rồi mới nhận `disconnect`. Test của ta định nghĩa "bị từ chối" là sự kiện `connect_error` — thứ chỉ xuất hiện khi server từ chối **ngay trong bắt tay**. Về mặt sản phẩm cũng tệ: một ticket sai vẫn "kết nối được" trong tích tắc, và giao diện không có sự kiện nào để biết là xác thực thất bại.
- **Các phương án.**
  - **A. `handleConnection` + `client.disconnect(true)`** (plan cũ). Ngắn gọn; nhưng từ chối xảy ra *sau* khi mở, client thấy `connect` rồi `disconnect`, khó phân biệt "bị đá vì xác thực" với "rớt mạng".
  - **B. Middleware `server.use` trong `afterInit`** (chọn). Từ chối trong bắt tay: không có `connect`, client nhận `connect_error` kèm lý do `Unauthorized`.
  - **C. Guard của NestJS (`@UseGuards`) trên từng handler.** Kiểm lúc *mỗi sự kiện*, kết nối vẫn mở cho người không có vé — mở cửa cho tấn công giữ kết nối rỗng; và phải lặp lại ở mọi handler.
- **Chọn gì & vì sao.** **B.** Từ chối đúng lúc, đúng sự kiện (`connect_error`), một chỗ duy nhất, và `socket.data.userId` được đảm bảo có mặt trước mọi handler. (Phía Socket.IO của lập luận này suy từ cách hai cơ chế hoạt động; bằng chứng đo được là test trên đỏ với `handleConnection` và xanh với middleware — đã chạy thử khi viết plan.)
- **Cách sửa.** Dùng đúng đoạn `afterInit` + `server.use` ở Bước 2.
- **Cách kiểm chứng.** Ba test của `describe('handleConnection')` — hai test "từ chối" chỉ xanh khi middleware từ chối trong bắt tay.

---

## Task 5: `room:subscribe` và `room:unsubscribe` (TDD)

**Mục tiêu.** Cho một socket đã xác thực "đăng ký nhận realtime" của một phòng mà nó **đã là thành viên**, và huỷ đăng ký. **Vì sao ở lúc này:** `message:new` (Task 6) chỉ gửi tới socket nằm trong nhóm Socket.IO của phòng; subscribe là thứ đưa socket vào nhóm. Task 3 đã mở `assertMember` để kiểm quyền.

**File:** Sửa `src/realtime/events.gateway.spec.ts`, `src/realtime/events.gateway.ts`.

**Hợp đồng:**

- `room:subscribe` `{ roomId }` → là thành viên ⇒ `client.join(roomId)`, ack `{ success: true }`; không ⇒ ack `{ success: false, error: 'Not a member of this room' }`.
- `room:unsubscribe` `{ roomId }` → `client.leave(roomId)`, ack `{ success: true }` (không kiểm thành viên).

### Bước 1 — Viết test trước (RED)

Ba test: thành viên subscribe được; **người ngoài** bị từ chối đúng thông báo; unsubscribe không cần kiểm thành viên. Dùng helper `emitWithAck` (bọc `socket.emit(event, payload, callback)` thành `Promise`): chính callback là **ack**.

**Sửa file** `src/realtime/events.gateway.spec.ts`:

```edit file=src/realtime/events.gateway.spec.ts
<<<<<<< SEARCH
      await expect(connectWithTicket(ticket)).rejects.toBeDefined();
    });
  });
});
=======
      await expect(connectWithTicket(ticket)).rejects.toBeDefined();
    });
  });

  describe('room:subscribe / room:unsubscribe', () => {
    function emitWithAck<T>(socket: ClientSocket, event: string, payload: unknown): Promise<T> {
      return new Promise((resolve) => socket.emit(event, payload, resolve));
    }

    it('allows a member to subscribe to a room', async () => {
      const user = await createUser('subuser@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Sub' });
      const ticket = wsTicketService.issue(user.id);
      const socket = await connectWithTicket(ticket);

      const ack = await emitWithAck<{ success: boolean }>(socket, 'room:subscribe', {
        roomId: room.id,
      });

      expect(ack.success).toBe(true);
      socket.disconnect();
    });

    it('rejects subscribe when the user is not a member', async () => {
      const owner = await createUser('subowner@example.com');
      const outsider = await createUser('suboutsider@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'SubPrivate' });
      const ticket = wsTicketService.issue(outsider.id);
      const socket = await connectWithTicket(ticket);

      const ack = await emitWithAck<{ success: boolean; error?: string }>(
        socket,
        'room:subscribe',
        { roomId: room.id },
      );

      expect(ack.success).toBe(false);
      expect(ack.error).toBe('Not a member of this room');
      socket.disconnect();
    });

    it('allows unsubscribing without a membership check', async () => {
      const user = await createUser('unsubuser@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Unsub' });
      const ticket = wsTicketService.issue(user.id);
      const socket = await connectWithTicket(ticket);

      const ack = await emitWithAck<{ success: boolean }>(socket, 'room:unsubscribe', {
        roomId: room.id,
      });

      expect(ack.success).toBe(true);
      socket.disconnect();
    });
  });
});
>>>>>>> REPLACE
```

Lần này ta chạy với `--testTimeout=3000` để bước đỏ ngắn lại (mặc định 15 giây/test, ba test treo sẽ mất 45 giây):

```bash run expect=fail match="Exceeded timeout of 3000 ms" timeout=120
npx jest src/realtime/events --testTimeout=3000
```

**Vì sao đỏ kiểu "treo"?** Chưa có handler cho sự kiện `room:subscribe`: server **nhận rồi bỏ qua**, callback ack không bao giờ được gọi, `await emitWithAck(...)` chờ mãi đến hết timeout. (Đỏ đúng lý do: thiếu hành vi, không phải lỗi cú pháp.)

### Bước 2 — Viết hai handler (GREEN)

**Sửa file** `src/realtime/events.gateway.ts`:

```edit file=src/realtime/events.gateway.ts
<<<<<<< SEARCH
import { Injectable } from '@nestjs/common';
import { OnGatewayInit, WebSocketGateway } from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
import { RoomsService } from '../rooms/rooms.service';

@Injectable()
@WebSocketGateway({ cors: true })
export class EventsGateway implements OnGatewayInit {
=======
import { Injectable } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
  OnGatewayInit,
  SubscribeMessage,
  WebSocketGateway,
} from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
import { RoomsService } from '../rooms/rooms.service';

interface AckResponse {
  success: boolean;
  error?: string;
}

@Injectable()
@WebSocketGateway({ cors: true })
export class EventsGateway implements OnGatewayInit {
>>>>>>> REPLACE
<<<<<<< SEARCH
      next();
    });
  }
}
=======
      next();
    });
  }

  @SubscribeMessage('room:subscribe')
  async handleSubscribe(
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { roomId: string },
  ): Promise<AckResponse> {
    try {
      await this.roomsService.assertMember(client.data.userId, body.roomId);
      await client.join(body.roomId);
      return { success: true };
    } catch (err) {
      return { success: false, error: (err as Error).message };
    }
  }

  @SubscribeMessage('room:unsubscribe')
  async handleUnsubscribe(
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { roomId: string },
  ): Promise<AckResponse> {
    await client.leave(body.roomId);
    return { success: true };
  }
}
>>>>>>> REPLACE
```

1. **Nghĩa là gì:** `@SubscribeMessage('room:subscribe')` gắn method với sự kiện; `@ConnectedSocket()` đưa vào socket của người gửi; `@MessageBody()` đưa vào payload. **Giá trị `return` của handler được NestJS gọi vào ack của client.**
2. **Vì sao cần:** subscribe là cổng vào của realtime theo phòng: chỉ người **đã là thành viên** mới nghe được tin của phòng đó.
3. **Vì sao chọn cách này:**
   - **Hai khái niệm "room" khác nhau.** `client.join(roomId)` đưa **socket** vào **nhóm Socket.IO** tên `roomId`; không liên quan trực tiếp tới bảng `Room`/`RoomMember`. Dùng chung `roomId` làm tên nhóm để `server.to(roomId)` phát đúng phòng chat.
   - **`subscribe` ≠ tham gia phòng.** Nó **không tạo `RoomMember`**; việc trở thành thành viên vẫn là REST `POST /rooms/:roomId/join`. Tách "được quyền" khỏi "đang nghe realtime".
   - **Lỗi nghiệp vụ trả qua ack, không ném.** `try/catch` đổi `ForbiddenException` thành `{ success:false, error }`: gateway không crash và socket **không bị ngắt**. Chỉ ticket sai ở bắt tay mới ngắt.
   - `unsubscribe` **không kiểm thành viên**: rời một nhóm mình chưa vào là vô hại.
4. **Hoạt động thế nào:** `assertMember(client.data.userId, roomId)` — `userId` lấy từ `socket.data` do middleware (Task 4) gán, **không** từ payload; qua rồi mới `await client.join(roomId)` và ack `{ success: true }`.

```bash run match="6 passed"
npx jest src/realtime/events && npx tsc --noEmit
```

> **Lưu ý còn lại ở handler này.** Nhánh `catch` của `room:subscribe` trả `err.message` cho **mọi** loại lỗi. Với lỗi nghiệp vụ (403) đó là điều ta muốn; với lỗi nội bộ (ví dụ payload thiếu `roomId` làm Prisma báo lỗi) nó sẽ lộ chi tiết nội bộ. Task 16 xử lý đúng vấn đề này cho `message:send` (nơi được khảo sát kỹ) và ghi lại phần còn lại ở "Giới hạn đã biết".

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add EventsGateway room:subscribe/unsubscribe"
```

---

## Task 6: `message:send` và phát `message:new` (TDD)

**Mục tiêu.** Gửi tin qua WebSocket: lưu DB bằng `RoomsService.sendMessage` rồi phát `message:new` cho **cả phòng, kể cả người gửi**. **Vì sao ở lúc này:** có xác thực (Task 4) và subscribe (Task 5) rồi, đây là giá trị cuối cùng của realtime.

**File:** Sửa `src/realtime/events.gateway.spec.ts`, `src/realtime/events.gateway.ts`.

**Hợp đồng:**

- `message:send` `{ roomId, content }` → thành công: ack `{ success: true }` **và** `server.to(roomId).emit('message:new', message)`; lỗi (nội dung rỗng, không là thành viên) → ack `{ success: false, error }`.
- Ack **chỉ** `{ success }` (spec gốc từng ghi ack kèm `message`, nhưng code chọn gửi tin đầy đủ qua `message:new`, nên giao diện có đúng một đường nhận tin).

### Bước 1 — Viết test trước (RED)

Ba ca:

1. **Phát sóng:** hai socket của **cùng một user** (hai tab) cùng subscribe một phòng; gửi từ A ⇒ ack thành công, **cả B lẫn A** nhận `message:new` (A là người gửi — chứng minh "kể cả người gửi"), và DB có tin.
2. **Nội dung toàn khoảng trắng** ⇒ ack lỗi `content must not be empty`.
3. **Không là thành viên** ⇒ ack lỗi `Not a member of this room`.

(Trong lịch sử thật, khẳng định "A cũng nhận" được thêm bởi một commit `test:` riêng — `2535b3d` — sau khi review thấy test ban đầu chỉ kiểm B. Plan này đưa nó vào luôn vì nó là một Ràng buộc của phase: giao diện chỉ có **một** đường thêm tin nhờ `message:new` quay về cả người gửi.)

**Sửa file** `src/realtime/events.gateway.spec.ts`:

```edit file=src/realtime/events.gateway.spec.ts
<<<<<<< SEARCH
      socket.disconnect();
    });
  });
});
=======
      socket.disconnect();
    });
  });

  describe('message:send', () => {
    function emitWithAck<T>(socket: ClientSocket, event: string, payload: unknown): Promise<T> {
      return new Promise((resolve) => socket.emit(event, payload, resolve));
    }

    it('persists the message, acks success, and broadcasts message:new to subscribers', async () => {
      const user = await createUser('sender-ws@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Broadcast' });

      const socketA = await connectWithTicket(wsTicketService.issue(user.id)); // sender
      const socketB = await connectWithTicket(wsTicketService.issue(user.id)); // second tab

      await emitWithAck(socketA, 'room:subscribe', { roomId: room.id });
      await emitWithAck(socketB, 'room:subscribe', { roomId: room.id });

      const receivedByB = new Promise<{ content: string }>((resolve) =>
        socketB.once('message:new', resolve),
      );
      const receivedByA = new Promise<{ content: string }>((resolve) =>
        socketA.once('message:new', resolve),
      );

      const ack = await emitWithAck<{ success: boolean }>(socketA, 'message:send', {
        roomId: room.id,
        content: 'hello from A',
      });

      expect(ack.success).toBe(true);
      const [broadcastToB, broadcastToA] = await Promise.all([receivedByB, receivedByA]);
      expect(broadcastToB.content).toBe('hello from A');
      expect(broadcastToA.content).toBe('hello from A');

      const stored = await prisma.message.findFirst({ where: { roomId: room.id } });
      expect(stored?.content).toBe('hello from A');

      socketA.disconnect();
      socketB.disconnect();
    });

    it('rejects an empty message with an ack error', async () => {
      const user = await createUser('emptysender@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'EmptyMsg' });
      const socket = await connectWithTicket(wsTicketService.issue(user.id));
      await emitWithAck(socket, 'room:subscribe', { roomId: room.id });

      const ack = await emitWithAck<{ success: boolean; error?: string }>(socket, 'message:send', {
        roomId: room.id,
        content: '   ',
      });

      expect(ack.success).toBe(false);
      expect(ack.error).toBe('content must not be empty');
      socket.disconnect();
    });

    it('rejects when the sender is not a room member', async () => {
      const owner = await createUser('msgowner-ws@example.com');
      const outsider = await createUser('msgoutsider-ws@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'PrivateWs' });
      const socket = await connectWithTicket(wsTicketService.issue(outsider.id));

      const ack = await emitWithAck<{ success: boolean; error?: string }>(socket, 'message:send', {
        roomId: room.id,
        content: 'intruder',
      });

      expect(ack.success).toBe(false);
      expect(ack.error).toBe('Not a member of this room');
      socket.disconnect();
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="Exceeded timeout of 3000 ms" timeout=120
npx jest src/realtime/events --testTimeout=3000
```

Đỏ vì chưa có handler `message:send` ⇒ ack không bao giờ về ⇒ treo (cùng lý do như Task 5).

### Bước 2 — Viết `message:send` (GREEN)

**Sửa file** `src/realtime/events.gateway.ts`:

```edit file=src/realtime/events.gateway.ts
<<<<<<< SEARCH
  OnGatewayInit,
  SubscribeMessage,
  WebSocketGateway,
} from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
=======
  OnGatewayInit,
  SubscribeMessage,
  WebSocketGateway,
  WebSocketServer,
} from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
>>>>>>> REPLACE
<<<<<<< SEARCH
@Injectable()
@WebSocketGateway({ cors: true })
export class EventsGateway implements OnGatewayInit {
  constructor(
    private readonly wsTicketService: WsTicketService,
    private readonly roomsService: RoomsService,
=======
@Injectable()
@WebSocketGateway({ cors: true })
export class EventsGateway implements OnGatewayInit {
  @WebSocketServer()
  server!: Server;

  constructor(
    private readonly wsTicketService: WsTicketService,
    private readonly roomsService: RoomsService,
>>>>>>> REPLACE
<<<<<<< SEARCH
    await client.leave(body.roomId);
    return { success: true };
  }
}
=======
    await client.leave(body.roomId);
    return { success: true };
  }

  @SubscribeMessage('message:send')
  async handleMessageSend(
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { roomId: string; content: string },
  ): Promise<AckResponse> {
    if (!body.content || !body.content.trim()) {
      return { success: false, error: 'content must not be empty' };
    }

    try {
      const message = await this.roomsService.sendMessage(client.data.userId, body.roomId, {
        content: body.content,
      });
      this.server.to(body.roomId).emit('message:new', message);
      return { success: true };
    } catch (err) {
      return { success: false, error: (err as Error).message };
    }
  }
}
>>>>>>> REPLACE
```

1. **Nghĩa là gì:** `@WebSocketServer() server` là handle tới server Socket.IO để phát; `handleMessageSend` kiểm nội dung, gọi `sendMessage`, rồi `this.server.to(body.roomId).emit('message:new', message)`.
2. **Vì sao cần:** đây là chức năng chính của phase — gửi một lần, mọi người trong phòng thấy ngay.
3. **Vì sao chọn cách này:**
   - Gọi **`RoomsService.sendMessage` nguyên vẹn**: kiểm thành viên (403) và lưu DB dùng chung với REST — không lặp logic, không lệch phân quyền.
   - `userId` từ `client.data.userId` (do server gán lúc bắt tay), **không tin payload**.
   - **Phát cho cả người gửi:** client không cần "cập nhật lạc quan" (optimistic update); tin của mình cũng quay về qua `message:new`, nên giao diện có đúng một đường thêm tin vào danh sách. Phương án đã loại: chỉ phát cho người khác + client tự thêm tin của mình (hai đường, dễ trùng/lệch).
   - Lỗi trả qua ack như Task 5.
4. **Hoạt động thế nào:** handler trả `{ success: true }` ⇒ NestJS gọi ack; ngay trước đó `server.to(roomId).emit(...)` đã đẩy `message:new` tới mọi socket trong nhóm `roomId`.

> **Bản này cố ý chưa hoàn hảo.** Việc kiểm `body.content` đặt **ngoài** `try`, và `catch` trả `err.message` cho mọi lỗi. Cả hai là lỗi thật, được tái hiện và sửa ở **Task 16**. Plan cố ý để chúng ở đây vì đó là thứ bạn sẽ viết ra theo bản năng, và Task 16 cho bạn thấy vì sao nó sai.

```bash run match="9 passed"
npx jest src/realtime/events && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add EventsGateway message:send with message:new broadcast"
```

---

## Task 7: Ráp `RealtimeModule` vào ứng dụng

**Mục tiêu.** Gateway và `WsTicketService` thật sự chạy trong app (không chỉ trong test). **Vì sao ở lúc này:** ba phần (ticket, gateway, `assertMember`) đã đủ và có test; còn thiếu việc *đăng ký* chúng vào `AppModule`. Test của gateway dùng `Test.createTestingModule` tự dựng provider nên **chưa chứng minh** gì về việc app thật có gateway.

**File:** Tạo `src/realtime/realtime.module.ts`; sửa `src/app.module.ts`.

**Hợp đồng:** `RealtimeModule` import `RoomsModule`, cung cấp `WsTicketService` + `EventsGateway`, **export** `WsTicketService` (Task 8 cần).

### Bước 1 — Chứng minh gateway **chưa** chạy trong app (RED)

Task này là ráp nối nên không có test jest; ta dùng một kiểm tra thật: build, bật server, hỏi bắt tay long-polling của Socket.IO. Nếu gateway chưa được đăng ký, đường `/socket.io/` không tồn tại ⇒ 404.

```bash run expect=fail match="handshake status=404" timeout=300
source /tmp/p2-lib.sh
trap p2_stop EXIT
npm run build
p2_start_nest
STATUS=$(curl -s -o /tmp/p2-handshake.txt -w '%{http_code}' "$NEST_LOCAL/socket.io/?EIO=4&transport=polling")
echo "handshake status=$STATUS"
test "$STATUS" = 200
```

### Bước 2 — Viết module và đăng ký (GREEN)

**Tạo file** `src/realtime/realtime.module.ts`:

```typescript file=src/realtime/realtime.module.ts
import { Module } from '@nestjs/common';
import { RoomsModule } from '../rooms/rooms.module';
import { WsTicketService } from './ws-ticket.service';
import { EventsGateway } from './events.gateway';

@Module({
  imports: [RoomsModule],
  providers: [WsTicketService, EventsGateway],
  exports: [WsTicketService],
})
export class RealtimeModule {}
```

**Sửa file** `src/app.module.ts`:

```edit file=src/app.module.ts
<<<<<<< SEARCH
import { PrismaModule } from './prisma/prisma.module';
import { AuthModule } from './auth/auth.module';
import { RoomsModule } from './rooms/rooms.module';

@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true }), PrismaModule, AuthModule, RoomsModule],
})
export class AppModule {}
=======
import { PrismaModule } from './prisma/prisma.module';
import { AuthModule } from './auth/auth.module';
import { RoomsModule } from './rooms/rooms.module';
import { RealtimeModule } from './realtime/realtime.module';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true }),
    PrismaModule,
    AuthModule,
    RoomsModule,
    RealtimeModule,
  ],
})
export class AppModule {}
>>>>>>> REPLACE
```

1. **Nghĩa là gì:** `imports: [RoomsModule]` để `EventsGateway` inject được `RoomsService` (nhờ `exports` ở Task 3). `exports: [WsTicketService]` để module khác (Task 8: `AuthModule`) lấy được service. Thêm `RealtimeModule` vào `imports` của `AppModule` thì Nest mới khởi tạo gateway.
2. **Vì sao cần:** một class gateway không ai import thì **không bao giờ được khởi tạo** — không lỗi, chỉ im lặng không có realtime. Đó là lý do bước RED trên dùng HTTP thật.
3. **Vì sao chọn cách này:** một module riêng cho realtime giữ ranh giới rõ (sau này tách thành service chỉ cần mang cả thư mục đi); `WsTicketService` được **export** thay vì provide lại ở `AuthModule` để cả hai nơi dùng **cùng một instance** (nếu mỗi nơi tự tạo thì hai `Map` riêng — ticket do controller phát sẽ không bao giờ được gateway thấy).
4. **Hoạt động thế nào:** khi Nest khởi động, `EventsGateway` được tạo, `afterInit` đăng ký middleware, và Socket.IO bắt đầu phục vụ `/socket.io/` trên cùng cổng 3000.

```bash run match="handshake status=200" timeout=300
source /tmp/p2-lib.sh
trap p2_stop EXIT
npx tsc --noEmit
npm run build
p2_start_nest
STATUS=$(curl -s -o /tmp/p2-handshake.txt -w '%{http_code}' "$NEST_LOCAL/socket.io/?EIO=4&transport=polling")
echo "handshake status=$STATUS"
head -c 60 /tmp/p2-handshake.txt; echo
test "$STATUS" = 200
```

Phản hồi bắt đầu bằng `0{"sid":"…` là gói "open" của Engine.IO — server Socket.IO đã sống. (Gói này chưa đi qua middleware ticket; middleware chỉ chạy khi client vào namespace `/`.)

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: wire RealtimeModule into the app"
```

---

## Task 8: Endpoint `POST /auth/ws-ticket` (TDD)

**Mục tiêu.** Người đã đăng nhập xin được một ticket để mở WebSocket. **Vì sao ở lúc này:** ticket (Task 2) và gateway biết đổi ticket (Task 4) đã có; chưa có đường nào để *lấy* ticket. BFF (Task 11) sẽ gọi endpoint này.

**File:** Tạo `src/auth/auth.controller.spec.ts`; sửa `src/auth/auth.controller.ts`, `src/auth/auth.module.ts`.

**Hợp đồng:** `POST /auth/ws-ticket` (cần `Authorization: Bearer <access token>`) → `201 { ticket, expiresIn: 30 }`; thiếu/sai token → `401`.

### Bước 1 — Viết test trước (RED)

Plan cũ ghi "endpoint mỏng, không TDD"; lịch sử thật bổ sung test sau (`e82cd01`, "add coverage for POST /auth/ws-ticket through JwtAuthGuard") vì **phần dễ sai nằm ở chỗ ráp**: guard có thật sự chặn không, DI có đủ không, ticket trả về có đúng hình dạng không. Plan này viết test **trước**.

Test dựng một app Nest **thật** với `AuthController` + `JwtStrategy` qua DI (không mock) và gọi `/auth/ws-ticket` bằng `fetch` thật tới cổng ngẫu nhiên:

- Không có header `Authorization` ⇒ `401`.
- Có access token hợp lệ (lấy từ `authService.register`) ⇒ `201`, `expiresIn === 30`, và `ticket` khớp `/^[0-9a-f]{48}$/`.

**Tạo file** `src/auth/auth.controller.spec.ts`:

```typescript file=src/auth/auth.controller.spec.ts
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { JwtModule } from '@nestjs/jwt';
import { PassportModule } from '@nestjs/passport';
import { AddressInfo } from 'net';
import { AuthController } from './auth.controller';
import { AuthService } from './auth.service';
import { JwtStrategy } from './jwt.strategy';
import { PrismaService } from '../prisma/prisma.service';
import { WsTicketService } from '../realtime/ws-ticket.service';
import { cleanDatabase } from '../../test/db-cleanup';

describe('AuthController (POST /auth/ws-ticket)', () => {
  let app: INestApplication;
  let prisma: PrismaService;
  let authService: AuthService;
  let baseUrl: string;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [
        ConfigModule.forRoot({ isGlobal: true }),
        PassportModule,
        JwtModule.registerAsync({
          imports: [ConfigModule],
          inject: [ConfigService],
          useFactory: (config: ConfigService) => ({
            secret: config.get<string>('JWT_SECRET'),
            signOptions: { expiresIn: '15m' },
          }),
        }),
      ],
      controllers: [AuthController],
      providers: [AuthService, JwtStrategy, PrismaService, WsTicketService],
    }).compile();

    app = moduleRef.createNestApplication();
    await app.listen(0);

    const address = app.getHttpServer().address() as AddressInfo;
    baseUrl = `http://localhost:${address.port}`;

    prisma = moduleRef.get(PrismaService);
    authService = moduleRef.get(AuthService);
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await app.close();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });

  it('returns 401 without an Authorization header', async () => {
    const res = await fetch(`${baseUrl}/auth/ws-ticket`, { method: 'POST' });
    expect(res.status).toBe(401);
  });

  it('returns a 48-char hex ticket with expiresIn 30 for a valid access token', async () => {
    const { accessToken } = await authService.register({
      email: 'wsticket@example.com',
      password: 'password123',
      displayName: 'WsTicket',
    });

    const res = await fetch(`${baseUrl}/auth/ws-ticket`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${accessToken}` },
    });

    expect(res.status).toBe(201);
    const body = await res.json();
    expect(body.expiresIn).toBe(30);
    expect(typeof body.ticket).toBe('string');
    expect(body.ticket).toMatch(/^[0-9a-f]{48}$/);
  });
});
```

```bash run expect=fail match="Received: 404"
npx jest src/auth/auth.controller
```

Đỏ vì route chưa tồn tại: Nest trả `404`, test kỳ vọng `401`/`201` (`Expected: 401 … Received: 404`).

### Bước 2 — Thêm endpoint và nối module (GREEN)

**Sửa file** `src/auth/auth.controller.ts`:

```edit file=src/auth/auth.controller.ts
<<<<<<< SEARCH
import { RefreshDto } from './dto/refresh.dto';
import { JwtAuthGuard } from './jwt-auth.guard';
import { PrismaService } from '../prisma/prisma.service';

@Controller('auth')
export class AuthController {
  constructor(
    private readonly authService: AuthService,
    private readonly prisma: PrismaService,
  ) {}

  @Post('register')
=======
import { RefreshDto } from './dto/refresh.dto';
import { JwtAuthGuard } from './jwt-auth.guard';
import { PrismaService } from '../prisma/prisma.service';
import { WsTicketService } from '../realtime/ws-ticket.service';

@Controller('auth')
export class AuthController {
  constructor(
    private readonly authService: AuthService,
    private readonly prisma: PrismaService,
    private readonly wsTicketService: WsTicketService,
  ) {}

  @Post('register')
>>>>>>> REPLACE
<<<<<<< SEARCH
    const user = await this.prisma.user.findUniqueOrThrow({ where: { id: req.user.id } });
    return { id: user.id, email: user.email, displayName: user.displayName };
  }
}
=======
    const user = await this.prisma.user.findUniqueOrThrow({ where: { id: req.user.id } });
    return { id: user.id, email: user.email, displayName: user.displayName };
  }

  @Post('ws-ticket')
  @UseGuards(JwtAuthGuard)
  wsTicket(@Req() req: { user: { id: string } }) {
    return { ticket: this.wsTicketService.issue(req.user.id), expiresIn: 30 };
  }
}
>>>>>>> REPLACE
```

**Sửa file** `src/auth/auth.module.ts`:

```edit file=src/auth/auth.module.ts
<<<<<<< SEARCH
import { AuthService } from './auth.service';
import { AuthController } from './auth.controller';
import { JwtStrategy } from './jwt.strategy';

@Module({
  imports: [
    ConfigModule,
    PassportModule,
    JwtModule.registerAsync({
      imports: [ConfigModule],
      inject: [ConfigService],
=======
import { AuthService } from './auth.service';
import { AuthController } from './auth.controller';
import { JwtStrategy } from './jwt.strategy';
import { RealtimeModule } from '../realtime/realtime.module';

@Module({
  imports: [
    ConfigModule,
    PassportModule,
    RealtimeModule,
    JwtModule.registerAsync({
      imports: [ConfigModule],
      inject: [ConfigService],
>>>>>>> REPLACE
```

1. **Nghĩa là gì:** thêm `wsTicket` vào `AuthController` với `@UseGuards(JwtAuthGuard)`; inject `WsTicketService`; `AuthModule` import `RealtimeModule` để có provider đó.
2. **Vì sao cần:** chỉ người đã đăng nhập mới được xin ticket; `req.user.id` do `JwtStrategy` (Phase 1) trích từ JWT, nên ticket gắn đúng danh tính người gọi.
3. **Vì sao chọn cách này:** dùng lại `JwtAuthGuard` y như `/auth/me`, không phát minh cơ chế xác thực mới. `expiresIn: 30` cho client biết phải dùng vé ngay.
4. **Hoạt động thế nào:** request đi qua guard (401 nếu sai) → `issue(req.user.id)` → trả `{ ticket, expiresIn: 30 }`. Ticket nằm trong `Map` của **chính instance** `WsTicketService` mà gateway cũng dùng (nhờ Task 7 export).

```bash run match="39 passed" timeout=300
npx tsc --noEmit
npx jest
```

Toàn bộ bộ test backend hiện là **39** (21 của Phase 1 + 5 ticket + 2 `assertMember` + 9 gateway + 2 controller).

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add POST /auth/ws-ticket endpoint"
```

### ⚠ Lỗi hay gặp: plan cũ ghi "ticket 64 ký tự hex" nhưng thực tế là 48

- **Triệu chứng.** Bước smoke test của plan cũ ghi kết quả mong đợi là ticket 64 ký tự hex; chạy thật chỉ thấy chuỗi ngắn hơn. Một người đối chiếu cẩn thận sẽ nghi code sai.
- **Nguyên nhân gốc.** Lỗi số học trong plan, không phải lỗi code: `randomBytes(24)` là 24 **byte**, mỗi byte hiển thị bằng 2 ký tự hex ⇒ **48** ký tự. (64 hex sẽ tương ứng 32 byte.)
- **Các phương án.** **A.** Sửa plan thành 48 (độ dài đúng của code). **B.** Đổi code thành `randomBytes(32)` cho khớp plan. **C.** Bỏ khẳng định độ dài.
- **Chọn gì & vì sao.** **A.** 192 bit entropy đã quá đủ cho vé sống 30 giây dùng một lần; đổi code chỉ vì một con số sai trong tài liệu là sai thứ tự. Khẳng định độ dài đáng giữ vì nó bắt được ai đó vô tình đổi `toString('hex')` sang định dạng khác — nên test dùng `/^[0-9a-f]{48}$/`.
- **Cách sửa.** Test ở Bước 1 đã dùng `{48}`.
- **Cách kiểm chứng.** Test `returns a 48-char hex ticket with expiresIn 30 for a valid access token`.

---

## Task 9: Dựng khung `web/` (Next.js) và tách nó khỏi backend

**Mục tiêu.** Một app Next.js 14 (App Router) **độc lập** chạy ở cổng 3001, build được, với trang `/` chỉ chuyển hướng sang `/login`; đồng thời làm cho `tsc`/`nest build` của backend **không đụng vào `web/`**. **Vì sao ở lúc này:** backend xong phần realtime (Task 1–8); ta chuyển sang phía trình duyệt. Mọi task BFF sau (10–14) cần khung này.

**File:** Tạo `web/package.json`, `web/tsconfig.json`, `web/next.config.js`, `web/next-env.d.ts`, `web/.gitignore`, `web/lib/nest.ts`, `web/app/layout.tsx`, `web/app/page.tsx`; sửa `tsconfig.json`, `tsconfig.build.json` ở gốc.

**Hợp đồng tạo ra:** `web/lib/nest.ts` xuất `NEST_URL` (mặc định `http://localhost:3000`, ghi đè bằng biến môi trường `NEST_URL`); script `dev`/`build`/`start` ở cổng 3001 và `typecheck` trong `web/package.json`.

### Bước 1 — Tạo các tệp của `web/`

`web/` có `package.json` riêng, **không** dùng chung `node_modules` hay workspace với backend: đúng tinh thần "flat" của roadmap (không tách sớm). Cái giá là hai lần `npm install` và hai lần typecheck — ta chấp nhận.

Phiên bản ghim chính xác từ lockfile `web/package-lock.json` của commit cuối phase:

**Tạo file** `web/package.json`:

```json file=web/package.json
{
  "name": "realtime-chat-web",
  "version": "0.1.0",
  "private": true,
  "scripts": {
    "dev": "next dev -p 3001",
    "build": "next build",
    "start": "next start -p 3001",
    "typecheck": "tsc --noEmit"
  },
  "dependencies": {
    "next": "14.2.35",
    "react": "18.3.1",
    "react-dom": "18.3.1",
    "socket.io-client": "4.8.4"
  },
  "devDependencies": {
    "@types/node": "20.19.43",
    "@types/react": "18.3.31",
    "@types/react-dom": "18.3.7",
    "typescript": "5.9.3"
  }
}
```

Cấu hình TypeScript của Next (chuẩn của `create-next-app`: `jsx: preserve`, `moduleResolution: bundler`, `plugins: [{ name: "next" }]`) và `next.config.js` rỗng:

**Tạo file** `web/tsconfig.json`:

```json file=web/tsconfig.json
{
  "compilerOptions": {
    "target": "ES2017",
    "lib": ["dom", "dom.iterable", "esnext"],
    "allowJs": true,
    "skipLibCheck": true,
    "strict": true,
    "noEmit": true,
    "esModuleInterop": true,
    "module": "esnext",
    "moduleResolution": "bundler",
    "resolveJsonModule": true,
    "isolatedModules": true,
    "jsx": "preserve",
    "incremental": true,
    "plugins": [{ "name": "next" }]
  },
  "include": ["next-env.d.ts", "**/*.ts", "**/*.tsx", ".next/types/**/*.ts"],
  "exclude": ["node_modules"]
}
```

**Tạo file** `web/next.config.js`:

```javascript file=web/next.config.js
/** @type {import('next').NextConfig} */
const nextConfig = {};
module.exports = nextConfig;
```

`next-env.d.ts` thường do Next sinh ra ở lần chạy đầu; ta ghi sẵn để `tsc --noEmit` chạy được **trước** lần `next build` đầu tiên (cây file cuối phase cũng có nó):

**Tạo file** `web/next-env.d.ts`:

```typescript file=web/next-env.d.ts
/// <reference types="next" />
/// <reference types="next/image-types/global" />

// NOTE: This file should not be edited
// see https://nextjs.org/docs/app/building-your-application/configuring/typescript for more information.
```

`web/.gitignore` — dòng cuối (`*.tsbuildinfo`) giải thích ở hộp lỗi phía dưới:

**Tạo file** `web/.gitignore`:

```bash file=web/.gitignore
node_modules/
.next/
.env.local
*.tsbuildinfo
```

Hằng số địa chỉ backend, layout gốc và trang `/`:

**Tạo file** `web/lib/nest.ts`:

```typescript file=web/lib/nest.ts
export const NEST_URL = process.env.NEST_URL ?? 'http://localhost:3000';
```

**Tạo file** `web/app/layout.tsx`:

```tsx file=web/app/layout.tsx
export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
```

**Tạo file** `web/app/page.tsx`:

```tsx file=web/app/page.tsx
import { redirect } from 'next/navigation';

export default function HomePage() {
  redirect('/login');
}
```

1. **Nghĩa là gì:** `layout.tsx` là khung HTML gốc bắt buộc của App Router; `page.tsx` ở `/` gọi `redirect('/login')` (chạy phía server, trả `307`).
2. **Vì sao cần:** cần một app Next chạy được trước khi thêm route nghiệp vụ.
3. **Vì sao chọn cách này:** Next.js App Router cho Route Handler (`app/api/**/route.ts`) chạy phía server cùng project với giao diện — đủ làm BFF mà không dựng thêm server riêng.
4. **Hoạt động thế nào:** `next dev -p 3001` / `next start -p 3001` phục vụ cả giao diện lẫn `/api/*` ở một cổng.

Cài dependency của `web/` (project thứ hai, `package.json` riêng):

```bash run cwd=web timeout=600
npm install --no-audit --no-fund
```

### Bước 2 — Vấn đề: `tsc` ở gốc "nhặt" luôn `web/` (RED)

Chạy typecheck của **backend** ngay bây giờ:

```bash run expect=fail match="TS17004"
npx tsc --noEmit
```

Bạn thấy `error TS17004: Cannot use JSX unless the '--jsx' flag is provided` ở `web/app/layout.tsx`. Backend không hề liên quan tới JSX — nó đang biên dịch nhầm code của frontend.

### Bước 3 — Sửa `tsconfig.json` gốc

**Sửa file** `tsconfig.json`:

```edit file=tsconfig.json
<<<<<<< SEARCH
    "strictBindCallApply": true,
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true
  }
}
=======
    "strictBindCallApply": true,
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true
  },
  "exclude": ["node_modules", "dist", "web"]
}
>>>>>>> REPLACE
```

```bash run
npx tsc --noEmit
```

`tsc` ở gốc sạch. Nhưng đây mới là một nửa lỗi — kiểm tra **`nest build`** (dùng một cấu hình *khác*):

```bash run expect=fail match="TS17004" timeout=300
npm run build
```

### Bước 4 — Sửa `tsconfig.build.json`

**Sửa file** `tsconfig.build.json`:

```edit file=tsconfig.build.json
<<<<<<< SEARCH
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "**/*spec.ts", "test"]
}
=======
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "web", "**/*spec.ts", "test"]
}
>>>>>>> REPLACE
```

```bash run timeout=300
npx tsc --noEmit
npm run build
```

### Bước 5 — Kiểm tra phía `web/` và commit

Typecheck và build **độc lập** của frontend (đó là lý do hai project có script riêng):

```bash run cwd=web timeout=600 match="Compiled successfully"
npm run typecheck
npm run build
```

Chắc chắn các tệp sinh ra không lọt vào git:

```bash run
git check-ignore -q web/tsconfig.tsbuildinfo && echo "tsbuildinfo ignored"
git check-ignore -q web/.next && echo ".next ignored"
```

```bash run
git add -A && git commit -qm "chore: scaffold Next.js BFF app (exclude web/ from backend tsc and nest build)"
```

> Trong lịch sử thật đây là bốn commit: `5a86cae` (scaffold), `3b957f3` và `3f1555a` (hai bản sửa `tsconfig`), `9fbe2bc` (`.gitignore`). Plan gộp lại để **mọi commit đều xanh** — commit `5a86cae` một mình làm `npx tsc --noEmit` ở gốc đỏ.

### ⚠ Lỗi hay gặp: backend `tsc`/`nest build` biên dịch nhầm `web/` (hai lớp)

- **Triệu chứng.** Sau khi thêm `web/`, `npx tsc --noEmit` ở gốc báo hàng loạt `error TS17004: Cannot use JSX unless the '--jsx' flag is provided` ở `web/app/**/*.tsx`. Sửa `tsconfig.json` rồi mà `npm run build` **vẫn** báo đúng lỗi đó.
- **Nguyên nhân gốc.** (1) `tsconfig.json` gốc không có `include`/`exclude` nên mặc định gom mọi `.ts/.tsx` dưới thư mục gốc — kể cả `web/`, một project khác với cấu hình JSX riêng. (2) `nest build` **không** đọc `tsconfig.json` mà đọc `tsconfig.build.json`; file này có mảng `exclude` riêng, và `exclude` của file con **ghi đè** chứ không gộp với file cha (`extends`). Nên sửa cha không đủ. (Thông điệp commit `3f1555a` nêu đúng cơ chế này.)
- **Các phương án.**
  - **A. Thêm `"web"` vào `exclude` của cả hai tệp** (chọn). Một dòng mỗi tệp; ý đồ rõ ("backend không bao giờ với tới `web/`").
  - **B. Đặt `"include": ["src", "test"]`** ở gốc. Cũng đúng, nhưng phải liệt kê mọi thư mục mã nguồn backend; thêm `scripts/` hay `prisma/seed.ts` sau này lại quên.
  - **C. Biến repo thành workspace + project references.** Chuẩn cho monorepo thật nhưng đi ngược quyết định "flat, không tách sớm" của roadmap và thêm nhiều cấu hình.
- **Chọn gì & vì sao.** **A:** thay đổi nhỏ nhất, đủ cho hai project độc lập; B và C đúng nhưng nặng tay hơn nhu cầu.
- **Cách sửa.** Hai khối `edit` ở Bước 3 và 4.
- **Cách kiểm chứng.** Bước 2 và đoạn `nest build` đỏ có chủ đích với `TS17004`; sau sửa `npx tsc --noEmit` và `npm run build` ở gốc đều sạch.

### ⚠ Lỗi hay gặp: `web/tsconfig.tsbuildinfo` lọt vào `git status`

- **Triệu chứng.** Sau `npm run typecheck` trong `web/`, `git status` hiện tệp lạ `web/tsconfig.tsbuildinfo`; `git add -A` sẽ commit nó.
- **Nguyên nhân gốc.** `web/tsconfig.json` có `incremental: true`; vì `noEmit: true` và không có `outDir`, `tsc` ghi tệp cache `*.tsbuildinfo` ngay cạnh `tsconfig.json`. (Ở backend nó nằm trong `dist/` nên đã bị ignore từ trước.)
- **Các phương án.** **A.** Thêm `*.tsbuildinfo` vào `web/.gitignore` (chọn). **B.** Tắt `incremental` (mất tăng tốc, và `next build` có thể tự bật lại). **C.** Đặt `tsBuildInfoFile` vào `.next/`. 
- **Chọn gì & vì sao.** **A:** một dòng, không đổi hành vi biên dịch, và là chỗ mọi người sẽ tìm khi gặp tệp lạ này.
- **Cách sửa.** Dòng cuối của `web/.gitignore` (Bước 1) — commit `9fbe2bc` thêm đúng dòng đó.
- **Cách kiểm chứng.** `git check-ignore -q web/tsconfig.tsbuildinfo` ở Bước 5.

---

## Task 10: BFF — `/api/register` và `/api/login`

**Mục tiêu.** Hai Route Handler nhận email/mật khẩu từ trình duyệt, gọi NestJS, rồi **tự đặt cookie `httpOnly`** chứa token thật; trình duyệt chỉ nhận `{ "success": true }`. **Vì sao ở lúc này:** khung `web/` đã có (Task 9); mọi tính năng sau (ticket, phòng, tin nhắn) cần phiên đăng nhập là cookie.

**File:** Tạo `web/app/api/register/route.ts`, `web/app/api/login/route.ts`.

**Hợp đồng:** `POST /api/register|login` với body JSON như REST của NestJS → `200 { success: true }` + hai cookie `access_token`, `refresh_token` (`httpOnly`, `path=/`); lỗi từ NestJS được chuyển nguyên (`status` + body) để form hiển thị thông báo.

### Bước 1 — Viết hai route

Hai file gần như giống hệt nhau (chỉ khác `/auth/register` ↔ `/auth/login`):

**Tạo file** `web/app/api/register/route.ts`:

```typescript file=web/app/api/register/route.ts
import { NextRequest, NextResponse } from 'next/server';
import { NEST_URL } from '../../../lib/nest';

export async function POST(request: NextRequest) {
  const body = await request.json();
  const nestResponse = await fetch(`${NEST_URL}/auth/register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });

  if (!nestResponse.ok) {
    const error = await nestResponse.json();
    return NextResponse.json(error, { status: nestResponse.status });
  }

  const { accessToken, refreshToken } = await nestResponse.json();
  const response = NextResponse.json({ success: true });
  response.cookies.set('access_token', accessToken, { httpOnly: true, path: '/' });
  response.cookies.set('refresh_token', refreshToken, { httpOnly: true, path: '/' });
  return response;
}
```

**Tạo file** `web/app/api/login/route.ts`:

```typescript file=web/app/api/login/route.ts
import { NextRequest, NextResponse } from 'next/server';
import { NEST_URL } from '../../../lib/nest';

export async function POST(request: NextRequest) {
  const body = await request.json();
  const nestResponse = await fetch(`${NEST_URL}/auth/login`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });

  if (!nestResponse.ok) {
    const error = await nestResponse.json();
    return NextResponse.json(error, { status: nestResponse.status });
  }

  const { accessToken, refreshToken } = await nestResponse.json();
  const response = NextResponse.json({ success: true });
  response.cookies.set('access_token', accessToken, { httpOnly: true, path: '/' });
  response.cookies.set('refresh_token', refreshToken, { httpOnly: true, path: '/' });
  return response;
}
```

1. **Nghĩa là gì:** `fetch` tới NestJS (từ **server** Next, không phải từ trình duyệt); thành công thì lấy `{ accessToken, refreshToken }` và `response.cookies.set(..., { httpOnly: true, path: '/' })`; trả về chỉ `{ success: true }`.
2. **Vì sao cần:** đây là chỗ biến "token thật" thành "cookie `httpOnly`". JavaScript trong trang **không đọc được** cookie đó (XSS không lấy được token); trình duyệt vẫn tự gửi nó kèm mỗi request tới cùng origin.
3. **Vì sao chọn cách này:** BFF mỏng — không có nghiệp vụ, chỉ chuyển tiếp và đổi nơi cất token. Phương án đã loại: trả token về JSON rồi để JS lưu `localStorage` (XSS đọc được toàn bộ); để trình duyệt gọi thẳng NestJS (phải đặt token ở JS hoặc cấu hình CORS + cookie chéo origin).
4. **Hoạt động thế nào:** lỗi NestJS (`409` email trùng, `401` sai mật khẩu, `400` body sai) được trả lại **cùng status** để `body.message` hiện lên form ở Task 13. Cookie chưa đặt `maxAge` (cookie phiên: mất khi đóng trình duyệt), `secure`, `sameSite` — xem "Giới hạn đã biết".

### Bước 2 — Kiểm tra bằng server thật

Không có test jest cho route Next (xem mục 3), nên ta kiểm bằng lời gọi thật: bật Nest + Next, đăng ký qua BFF, kiểm cookie và thân phản hồi.

```bash run timeout=600 match="BFF register/login OK"
source /tmp/p2-lib.sh
trap p2_stop EXIT
npx tsc --noEmit && (cd web && npm run typecheck)
npm run build
p2_start_nest
p2_start_web dev
EMAIL="bff-$(date +%s)-$$@example.com"
BODY="{\"email\":\"$EMAIL\",\"password\":\"password123\",\"displayName\":\"Bff\"}"

curl -s -D /tmp/p2-h.txt -o /tmp/p2-b.txt -X POST "$WEB_LOCAL/api/register" -H 'content-type: application/json' -d "$BODY"
grep -qi '^set-cookie: access_token=.*HttpOnly' /tmp/p2-h.txt
grep -qi '^set-cookie: refresh_token=.*HttpOnly' /tmp/p2-h.txt
test "$(cat /tmp/p2-b.txt)" = '{"success":true}'
echo "ok   register: httpOnly cookies set, body has no token"

S=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$WEB_LOCAL/api/register" -H 'content-type: application/json' -d "$BODY")
test "$S" = 409; echo "ok   duplicate register forwarded as $S"

S=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$WEB_LOCAL/api/login" -H 'content-type: application/json' -d "{\"email\":\"$EMAIL\",\"password\":\"wrong-password\"}")
test "$S" = 401; echo "ok   wrong password forwarded as $S"

S=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$WEB_LOCAL/api/login" -H 'content-type: application/json' -d "{\"email\":\"$EMAIL\",\"password\":\"password123\"}")
test "$S" = 200; echo "ok   login $S"
echo "BFF register/login OK"
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add BFF register/login proxy routes"
```

---

## Task 11: BFF — `nestFetch` và các route proxy (ws-ticket, rooms)

**Mục tiêu.** Một hàm duy nhất `nestFetch` biết cách gắn token từ cookie và xử lý token hết hạn cho mọi lời gọi tới NestJS, cùng các route mỏng dùng nó: `GET /api/ws-ticket`, `GET|POST /api/rooms`, `POST /api/rooms/:roomId/join`, `GET /api/rooms/:roomId/messages`. **Vì sao ở lúc này:** có phiên cookie (Task 10); giờ trình duyệt cần làm việc có xác thực mà không thấy token.

**File:** Tạo `web/lib/nest-fetch.ts`, `web/app/api/ws-ticket/route.ts`, `web/app/api/rooms/route.ts`, `web/app/api/rooms/[roomId]/join/route.ts`, `web/app/api/rooms/[roomId]/messages/route.ts`.

**Hợp đồng:** `nestFetch(path, init)` trả `Response` của NestJS; đọc `access_token`/`refresh_token` từ cookie; gặp `401` và có refresh token thì gọi `/auth/refresh` rồi thử lại **một lần**.

> **Bản này là bản "plan cũ viết"** và có một lỗi nghiêm trọng, được tái hiện và sửa ở **Task 12**. Đừng bỏ qua task đó.

### Bước 1 — Viết `nestFetch` và các route

**Tạo file** `web/lib/nest-fetch.ts`:

```typescript file=web/lib/nest-fetch.ts
import { cookies } from 'next/headers';
import { NEST_URL } from './nest';

export async function nestFetch(path: string, init: RequestInit = {}): Promise<Response> {
  const cookieStore = cookies();
  let accessToken = cookieStore.get('access_token')?.value;
  const refreshToken = cookieStore.get('refresh_token')?.value;

  const doFetch = (token?: string) =>
    fetch(`${NEST_URL}${path}`, {
      ...init,
      headers: { ...init.headers, Authorization: `Bearer ${token ?? ''}` },
    });

  let response = await doFetch(accessToken);

  if (response.status === 401 && refreshToken) {
    const refreshRes = await fetch(`${NEST_URL}/auth/refresh`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ refreshToken }),
    });
    if (refreshRes.ok) {
      const tokens = await refreshRes.json();
      accessToken = tokens.accessToken;
      response = await doFetch(accessToken);
    }
  }

  return response;
}
```

1. **Nghĩa là gì:** `doFetch(token)` gọi NestJS với `Authorization: Bearer …`. Nếu trả `401` mà có `refreshToken`, gọi `POST /auth/refresh`; nếu ok thì dùng access token mới thử lại đúng một lần.
2. **Vì sao cần:** access token chỉ sống 15 phút. Không có bước này, người dùng bị lỗi `401` mỗi 15 phút dù phiên (refresh token, 7 ngày) vẫn hợp lệ.
3. **Vì sao chọn cách này:** gom logic "gắn và làm mới token" vào **một chỗ** — mọi route proxy gọi `nestFetch` thay vì tự `fetch`. Phương án đã loại: để trình duyệt tự gọi `/auth/refresh` (JS phải chạm vào refresh token — trái mục tiêu).
4. **Hoạt động thế nào:** lần gọi đầu dùng token trong cookie; `401` ⇒ refresh ⇒ thử lại. Hàm chỉ chạy **bên trong Route Handler**, nơi `cookies()` của `next/headers` đọc được cookie của request.

Các route proxy mỏng — mỗi cái chỉ gọi `nestFetch` rồi chuyển nguyên status/body:

**Tạo file** `web/app/api/ws-ticket/route.ts`:

```typescript file=web/app/api/ws-ticket/route.ts
import { NextResponse } from 'next/server';
import { nestFetch } from '../../../lib/nest-fetch';

export async function GET() {
  const nestResponse = await nestFetch('/auth/ws-ticket', { method: 'POST' });
  if (!nestResponse.ok) {
    return NextResponse.json({ error: 'Not authenticated' }, { status: 401 });
  }
  return NextResponse.json(await nestResponse.json());
}
```

**Tạo file** `web/app/api/rooms/route.ts`:

```typescript file=web/app/api/rooms/route.ts
import { NextRequest, NextResponse } from 'next/server';
import { nestFetch } from '../../../lib/nest-fetch';

export async function GET() {
  const nestResponse = await nestFetch('/rooms');
  return NextResponse.json(await nestResponse.json(), { status: nestResponse.status });
}

export async function POST(request: NextRequest) {
  const body = await request.json();
  const nestResponse = await nestFetch('/rooms', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  return NextResponse.json(await nestResponse.json(), { status: nestResponse.status });
}
```

**Tạo file** `web/app/api/rooms/[roomId]/join/route.ts`:

```typescript file=web/app/api/rooms/[roomId]/join/route.ts
import { NextResponse } from 'next/server';
import { nestFetch } from '../../../../../lib/nest-fetch';

export async function POST(_request: Request, { params }: { params: { roomId: string } }) {
  const nestResponse = await nestFetch(`/rooms/${params.roomId}/join`, { method: 'POST' });
  return NextResponse.json(await nestResponse.json(), { status: nestResponse.status });
}
```

**Tạo file** `web/app/api/rooms/[roomId]/messages/route.ts`:

```typescript file=web/app/api/rooms/[roomId]/messages/route.ts
import { NextRequest, NextResponse } from 'next/server';
import { nestFetch } from '../../../../../lib/nest-fetch';

export async function GET(request: NextRequest, { params }: { params: { roomId: string } }) {
  const search = request.nextUrl.search; // forwards ?cursor&limit as-is
  const nestResponse = await nestFetch(`/rooms/${params.roomId}/messages${search}`);
  return NextResponse.json(await nestResponse.json(), { status: nestResponse.status });
}
```

Điểm đáng chú ý: route `messages` chuyển nguyên `?cursor=…&limit=…` qua `request.nextUrl.search` (phân trang cursor của Phase 1 đi xuyên BFF); route `ws-ticket` đổi mọi lỗi thành `{ error: 'Not authenticated' }` + `401` để trình duyệt không thấy chi tiết lỗi của backend.

### Bước 2 — Kiểm tra bằng server thật

```bash run timeout=600 match="BFF proxies OK"
source /tmp/p2-lib.sh
trap p2_stop EXIT
(cd web && npm run typecheck)
npm run build
p2_start_nest
p2_start_web dev
JAR=/tmp/p2-jar.txt; rm -f "$JAR"
EMAIL="proxy-$(date +%s)-$$@example.com"
json() { node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{const v=JSON.parse(s)[process.argv[1]];process.stdout.write(v===undefined||v===null?"":String(v))})' "$1"; }
status() { curl -s -o /dev/null -w '%{http_code}' "$@"; }

test "$(status "$WEB_LOCAL/api/rooms")" = 401; echo "ok   rooms without cookie -> 401"
test "$(status "$WEB_LOCAL/api/ws-ticket")" = 401; echo "ok   ws-ticket without cookie -> 401"

curl -s -c "$JAR" -o /dev/null -X POST "$WEB_LOCAL/api/register" -H 'content-type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"password123\",\"displayName\":\"Proxy\"}"

test "$(status -b "$JAR" "$WEB_LOCAL/api/rooms")" = 200; echo "ok   list rooms -> 200"
ROOM=$(curl -s -b "$JAR" -X POST "$WEB_LOCAL/api/rooms" -H 'content-type: application/json' -d '{"name":"proxy room"}' | json id)
test -n "$ROOM"; echo "ok   create room -> $ROOM"
TICKET_BODY=$(curl -s -b "$JAR" "$WEB_LOCAL/api/ws-ticket")
test "$(echo "$TICKET_BODY" | json expiresIn)" = 30; echo "ok   ws-ticket via BFF"
test "$(status -b "$JAR" "$WEB_LOCAL/api/rooms/$ROOM/messages?limit=5")" = 200; echo "ok   messages (cursor query forwarded) -> 200"
test "$(status -b "$JAR" -X POST "$WEB_LOCAL/api/rooms/does-not-exist/join")" = 404; echo "ok   join unknown room -> 404 forwarded"
echo "BFF proxies OK"
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add BFF proxy routes for ws-ticket and rooms"
```

---

## Task 12: Củng cố — `nestFetch` phải lưu token vừa xoay vòng

**Mục tiêu.** Sau khi `nestFetch` làm mới token, cặp token mới phải được **ghi lại vào cookie** ngay. **Vì sao ở lúc này:** `nestFetch` đã có (Task 11) và đây là lúc nó va chạm trực tiếp với *reuse detection* của Phase 1 (Task 9 Phase 1). Lỗi này nằm ngay trong code mẫu của plan cũ ("Known simplification") nên người làm theo sẽ **tự đăng xuất mình** mà không hiểu vì sao.

**File:** Sửa `web/lib/nest-fetch.ts`.

**Hợp đồng:** sau một lần refresh thành công, cookie `access_token` và `refresh_token` trong response của Route Handler chứa cặp **mới**; lần gọi kế tiếp không còn dùng refresh token cũ.

### Bước 1 — Tái hiện lỗi (RED)

Ta cần một access token "hết hạn" mà không chờ 15 phút. Mẹo: đăng ký qua BFF (có cookie thật trong một *cookie jar* của curl), rồi **thay `access_token` trong jar bằng chuỗi rác** — với backend, token rác và token hết hạn cùng cho `401`. Sau đó gọi `/api/rooms` hai lần liên tiếp bằng cùng cookie jar (như một trình duyệt thật: cookie nào server đặt thì lần sau được gửi lại). Cuối cùng đếm số phiên còn hiệu lực trong DB.

```bash run expect=fail match="call 2 status=401" timeout=600
source /tmp/p2-lib.sh
trap p2_stop EXIT
npm run build
p2_start_nest
p2_start_web dev
JAR=/tmp/p2-jar.txt; rm -f "$JAR"
EMAIL="cascade-$(date +%s)-$$@example.com"
curl -s -c "$JAR" -o /dev/null -X POST "$WEB_LOCAL/api/register" -H 'content-type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"password123\",\"displayName\":\"Cascade\"}"
sed -i -E 's/(access_token)\t.*/\1\tgarbage/' "$JAR"   # simulate an expired access token

S1=$(curl -s -o /dev/null -w '%{http_code}' -b "$JAR" -c "$JAR" "$WEB_LOCAL/api/rooms"); echo "call 1 status=$S1"
S2=$(curl -s -o /dev/null -w '%{http_code}' -b "$JAR" -c "$JAR" "$WEB_LOCAL/api/rooms"); echo "call 2 status=$S2"
ACTIVE=$(psql "postgresql://postgres:postgres@localhost:5432/chat_dev" -Atc "select count(*) from \"RefreshToken\" r join \"User\" u on u.id = r.\"userId\" where u.email = '$EMAIL' and r.\"revokedAt\" is null")
echo "active refresh tokens left=$ACTIVE"
test "$S1" = 200 && test "$S2" = 200 && test "$ACTIVE" = 1
```

Kết quả với bản Task 11:

```
call 1 status=200
call 2 status=401
active refresh tokens left=0
```

Lần 1 thành công (nhờ refresh) nhưng lần 2 **thất bại** và user **không còn phiên nào hợp lệ** — mọi refresh token đã bị thu hồi.

### Bước 2 — Sửa (GREEN)

**Sửa file** `web/lib/nest-fetch.ts`:

```edit file=web/lib/nest-fetch.ts
<<<<<<< SEARCH
import { cookies } from 'next/headers';
import { NEST_URL } from './nest';

export async function nestFetch(path: string, init: RequestInit = {}): Promise<Response> {
  const cookieStore = cookies();
  let accessToken = cookieStore.get('access_token')?.value;
=======
import { cookies } from 'next/headers';
import { NEST_URL } from './nest';

// nestFetch is only ever called from inside Next.js Route Handlers
// (web/app/api/.../route.ts), where cookies() from next/headers is writable:
// cookieStore.set(...) here is merged into that handler's returned
// NextResponse. So when a refresh rotates the token pair, we persist the new
// pair back onto the cookie store immediately — otherwise the next request
// would present the now-revoked refresh token, which the backend's reuse
// detection treats as theft and revokes every session for the user.
export async function nestFetch(path: string, init: RequestInit = {}): Promise<Response> {
  const cookieStore = cookies();
  let accessToken = cookieStore.get('access_token')?.value;
>>>>>>> REPLACE
<<<<<<< SEARCH
    if (refreshRes.ok) {
      const tokens = await refreshRes.json();
      accessToken = tokens.accessToken;
      response = await doFetch(accessToken);
    }
  }
=======
    if (refreshRes.ok) {
      const tokens = await refreshRes.json();
      accessToken = tokens.accessToken;
      cookieStore.set('access_token', tokens.accessToken, { httpOnly: true, path: '/' });
      cookieStore.set('refresh_token', tokens.refreshToken, { httpOnly: true, path: '/' });
      response = await doFetch(accessToken);
    }
  }
>>>>>>> REPLACE
```

1. **Nghĩa là gì:** ngay sau khi `/auth/refresh` trả cặp mới, gọi `cookieStore.set('access_token', …)` và `cookieStore.set('refresh_token', …)` (cùng tuỳ chọn `httpOnly`, `path: '/'` như lúc đăng nhập). Chú thích dài giải thích vì sao việc này làm được.
2. **Vì sao cần:** Phase 1 **xoay vòng** refresh token — dùng R1 để lấy R2 thì R1 bị thu hồi *ngay*. Nếu BFF dùng R2 cho đúng một lời gọi rồi vứt, cookie vẫn giữ R1 (đã chết).
3. **Vì sao chọn cách này:** xem các phương án trong hộp lỗi.
4. **Hoạt động thế nào:** trong Route Handler, `cookies()` của Next.js **ghi được**, và các `Set-Cookie` đó được gộp vào `NextResponse` mà handler trả về. Trình duyệt nhận cookie mới ở ngay phản hồi của lời gọi đã kích hoạt refresh.

Chạy lại **đúng** kịch bản trên:

```bash run timeout=600 match="active refresh tokens left=1"
source /tmp/p2-lib.sh
trap p2_stop EXIT
(cd web && npm run typecheck)
npm run build
p2_start_nest
p2_start_web dev
JAR=/tmp/p2-jar.txt; rm -f "$JAR"
EMAIL="cascade-$(date +%s)-$$@example.com"
curl -s -c "$JAR" -o /dev/null -X POST "$WEB_LOCAL/api/register" -H 'content-type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"password123\",\"displayName\":\"Cascade\"}"
sed -i -E 's/(access_token)\t.*/\1\tgarbage/' "$JAR"   # simulate an expired access token

S1=$(curl -s -o /dev/null -w '%{http_code}' -b "$JAR" -c "$JAR" "$WEB_LOCAL/api/rooms"); echo "call 1 status=$S1"
S2=$(curl -s -o /dev/null -w '%{http_code}' -b "$JAR" -c "$JAR" "$WEB_LOCAL/api/rooms"); echo "call 2 status=$S2"
ACTIVE=$(psql "postgresql://postgres:postgres@localhost:5432/chat_dev" -Atc "select count(*) from \"RefreshToken\" r join \"User\" u on u.id = r.\"userId\" where u.email = '$EMAIL' and r.\"revokedAt\" is null")
echo "active refresh tokens left=$ACTIVE"
test "$S1" = 200 && test "$S2" = 200 && test "$ACTIVE" = 1
```

Giờ cả hai lần đều `200` và user còn đúng **một** phiên hợp lệ (cặp token vừa xoay).

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix: persist rotated tokens in nestFetch to prevent revocation cascade"
```

### ⚠ Lỗi hay gặp: BFF làm mới token nhưng không lưu ⇒ tự kích hoạt reuse detection và đăng xuất người dùng

- **Triệu chứng.** Dùng app khoảng 15 phút thì bắt đầu gặp `401` lặp đi lặp lại ở mọi API, và **đăng nhập lại cũng ổn nhưng mọi tab/thiết bị khác của user cũng bị văng**. Không có thông báo lỗi rõ ràng ở phía người dùng; ở backend chỉ thấy `401 Session revoked — please log in again`. Kiểm DB: `RefreshToken` của user đều có `revokedAt`.
- **Nguyên nhân gốc.** Chuỗi sự kiện:
  ```
  1. access token trong cookie hết hạn (sau 15 phút).
  2. nestFetch gặp 401 → /auth/refresh với R1 → NestJS XOAY VÒNG: thu hồi R1, cấp R2 (+ access mới A2).
  3. [bản Task 11] nestFetch dùng A2 cho lời gọi này nhưng KHÔNG lưu R2/A2. Cookie vẫn giữ R1 (đã thu hồi).
  4. Lời gọi kế tiếp: access cookie vẫn hết hạn → 401 → nestFetch lại gửi R1.
  5. NestJS thấy token ĐÃ THU HỒI bị dùng lại ⇒ reuse detection (Phase 1) ⇒ coi là bị đánh cắp
     ⇒ THU HỒI TẤT CẢ phiên của user ⇒ người dùng bị đăng xuất.
  ```
  Tức cơ chế bảo mật tốt của Phase 1 bị **kích hoạt nhầm bởi chính BFF**. Plan cũ ghi đây là "Known simplification, chỉ tốn thêm một lượt refresh" — sai: **mỗi lần refresh không được lưu là một lần tự đánh bom phiên của mình**. (Bằng chứng trực tiếp: output của Bước 1 — `call 2 status=401` và `active refresh tokens left=0`.)
- **Các phương án.**
  - **A. Ghi cặp token mới vào cookie ngay trong `nestFetch`** (chọn). Điều kiện: `nestFetch` chỉ chạy trong **Route Handler**, nơi `cookies()` ghi được và `Set-Cookie` được gộp vào response.
  - **B. Không làm mới trong `nestFetch`, để trình duyệt tự gọi `/api/refresh` khi nhận 401.** Cũng đúng về an toàn, nhưng phức tạp phía client (mỗi `fetch` phải bọc retry) và lộ luồng làm mới cho JS.
  - **C. Làm mới bằng Next.js middleware trước khi route chạy.** Sạch và còn phủ được trang Server Component (nơi không ghi được cookie khi render), nhưng thêm một tầng và thay đổi phạm vi phase.
  - **D. Nới backend: cho dùng lại token cũ trong "grace period" vài giây.** Che được lỗi này (và cả chạy song song, xem "Giới hạn đã biết") nhưng làm **yếu** reuse detection ngay chỗ nó đang bảo vệ.
- **Chọn gì & vì sao.** **A.** Sửa tận gốc ở nơi gây ra (BFF dùng token xoay vòng mà không lưu), không đụng bảo mật của Phase 1, thay đổi 2 dòng. C là hướng tốt hơn về lâu dài và giải quyết luôn trang `/chat`; nó nằm ngoài phạm vi phase này.
- **Cách sửa.** Khối `edit` ở Bước 2 (`cookieStore.set` hai lần ngay sau `await refreshRes.json()`).
- **Cách kiểm chứng.** Kịch bản curl ở Bước 1 và 2: trước sửa `call 2 status=401`, `active … left=0`; sau sửa `200`, `200`, `left=1`. Test jest không phủ được lỗi này vì nó nằm ở web/`next/headers`.

> **Bài học tổng quát.** Khi dùng refresh token xoay vòng, **mọi nơi gọi refresh phải lưu ngay token mới**. Làm mới rồi "quên lưu" không chỉ lãng phí mà còn kích hoạt cơ chế phòng thủ nhắm vào chính bạn.

---

## Task 13: Trang `/register` và `/login`

**Mục tiêu.** Hai form thuần gọi `/api/register`, `/api/login` và chuyển sang `/chat` khi thành công. **Vì sao ở lúc này:** Route Handler (Task 10) đã có; người dùng cần giao diện để đăng nhập.

**File:** Tạo `web/app/register/page.tsx`, `web/app/login/page.tsx`.

**Hợp đồng:** form thành công ⇒ `router.push('/chat')`; thất bại ⇒ hiển thị `body.message` của NestJS (hoặc `Register failed`/`Login failed`).

### Bước 1 — Viết hai trang

**Tạo file** `web/app/register/page.tsx`:

```tsx file=web/app/register/page.tsx
'use client';
import { useState } from 'react';
import { useRouter } from 'next/navigation';

export default function RegisterPage() {
  const router = useRouter();
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [displayName, setDisplayName] = useState('');
  const [error, setError] = useState<string | null>(null);

  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    setError(null);
    const res = await fetch('/api/register', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email, password, displayName }),
    });
    if (!res.ok) {
      const body = await res.json();
      setError(body.message ?? 'Register failed');
      return;
    }
    router.push('/chat');
  }

  return (
    <form onSubmit={handleSubmit}>
      <h1>Register</h1>
      {error && <p style={{ color: 'red' }}>{error}</p>}
      <input placeholder="Email" value={email} onChange={(e) => setEmail(e.target.value)} />
      <input
        placeholder="Display name"
        value={displayName}
        onChange={(e) => setDisplayName(e.target.value)}
      />
      <input
        placeholder="Password"
        type="password"
        value={password}
        onChange={(e) => setPassword(e.target.value)}
      />
      <button type="submit">Register</button>
    </form>
  );
}
```

**Tạo file** `web/app/login/page.tsx`:

```tsx file=web/app/login/page.tsx
'use client';
import { useState } from 'react';
import { useRouter } from 'next/navigation';

export default function LoginPage() {
  const router = useRouter();
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [error, setError] = useState<string | null>(null);

  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    setError(null);
    const res = await fetch('/api/login', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email, password }),
    });
    if (!res.ok) {
      const body = await res.json();
      setError(body.message ?? 'Login failed');
      return;
    }
    router.push('/chat');
  }

  return (
    <form onSubmit={handleSubmit}>
      <h1>Login</h1>
      {error && <p style={{ color: 'red' }}>{error}</p>}
      <input placeholder="Email" value={email} onChange={(e) => setEmail(e.target.value)} />
      <input
        placeholder="Password"
        type="password"
        value={password}
        onChange={(e) => setPassword(e.target.value)}
      />
      <button type="submit">Login</button>
      <p>
        No account? <a href="/register">Register</a>
      </p>
    </form>
  );
}
```

1. **Nghĩa là gì:** `'use client'` biến trang thành **Client Component** (có `useState`, `useRouter`). Submit gọi `fetch('/api/…')` — tới **BFF cùng origin**, không phải tới NestJS.
2. **Vì sao cần:** không có form thì không có cách nào đặt cookie phiên bằng giao diện.
3. **Vì sao chọn cách này:** form thuần, không thư viện; không TDD vì không có logic đáng test (cùng ngoại lệ Phase 1 dành cho controller). Trình duyệt **không bao giờ** thấy token: phản hồi của BFF chỉ là `{ success: true }` và cookie `httpOnly`.
4. **Hoạt động thế nào:** `res.ok` sai ⇒ đọc `body.message` (do BFF chuyển nguyên từ NestJS: `Email already registered`, `Invalid credentials`…) và hiện chữ đỏ.

### Bước 2 — Kiểm tra

```bash run cwd=web timeout=600 match="Compiled successfully"
npm run typecheck
npm run build
```

Kiểm tra render thật (bản production, không cần backend vì trang chỉ là form):

```bash run timeout=600 match="auth pages OK"
source /tmp/p2-lib.sh
trap p2_stop EXIT
p2_start_web start
curl -s "$WEB_LOCAL/login" | grep -q "Login"
curl -s "$WEB_LOCAL/register" | grep -q "Register"
S=$(curl -s -o /dev/null -w '%{http_code}' "$WEB_LOCAL/")
LOC=$(curl -s -o /dev/null -w '%{redirect_url}' "$WEB_LOCAL/")
echo "/ -> $S $LOC"
test "$S" = 307
echo "auth pages OK"
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add register/login pages"
```

---

## Task 14: Trang `/chat` — giao diện realtime

**Mục tiêu.** Trang chat: liệt kê phòng, tạo phòng, tham gia phòng theo id, chọn phòng (tải lịch sử bằng REST + subscribe qua socket), gửi tin qua WebSocket và thấy tin tới realtime. **Vì sao ở lúc này:** mọi mảnh đã có — gateway (Task 4–8), ticket qua BFF (Task 11), phiên cookie (Task 10, 13).

**File:** Tạo `web/app/chat/page.tsx`, `web/app/chat/chat-client.tsx`.

**Hợp đồng:** `/chat` chưa đăng nhập ⇒ chuyển `/login`; đã đăng nhập ⇒ render `ChatClient` với danh sách phòng ban đầu. `ChatClient` giữ socket Socket.IO tới `NEXT_PUBLIC_NEST_URL` (mặc định `http://localhost:3000`).

> **Bản này là bản "plan cũ viết".** Nó chạy được trong trường hợp suôn sẻ nhưng có hai lỗi: (1) socket có thể **rò rỉ** khi unmount nhanh, và (2) khi Socket.IO **tự kết nối lại** nó gửi lại **ticket cũ đã bị tiêu**, nên mất mạng thoáng qua là realtime chết im lặng (kèm không xử lý lỗi khi tạo/tham gia phòng thất bại). Cả hai được tái hiện và sửa ở **Task 15**.

### Bước 1 — Trang `page.tsx` (Server Component)

**Tạo file** `web/app/chat/page.tsx`:

```tsx file=web/app/chat/page.tsx
import { cookies } from 'next/headers';
import { redirect } from 'next/navigation';
import { NEST_URL } from '../../lib/nest';
import { ChatClient } from './chat-client';

interface Room {
  id: string;
  name: string;
}

export default async function ChatPage() {
  const accessToken = cookies().get('access_token')?.value;
  if (!accessToken) {
    redirect('/login');
  }

  const res = await fetch(`${NEST_URL}/rooms`, {
    headers: { Authorization: `Bearer ${accessToken}` },
    cache: 'no-store',
  });

  if (!res.ok) {
    redirect('/login');
  }

  const rooms: Room[] = await res.json();

  return <ChatClient initialRooms={rooms} />;
}
```

1. **Nghĩa là gì:** chạy **trên server Next** mỗi lần tải trang: đọc cookie `access_token`, thiếu thì `redirect('/login')`; gọi trực tiếp `GET {NEST_URL}/rooms` với Bearer; lỗi thì về `/login`; truyền danh sách xuống `ChatClient`.
2. **Vì sao cần:** danh sách phòng có ngay trong HTML đầu tiên, không nhấp nháy "đang tải".
3. **Vì sao chọn cách này:** Server Component đọc được cookie `httpOnly` (JS trình duyệt thì không). `cache: 'no-store'` vì danh sách phòng thay đổi — không được cache của Next.
4. **Hoạt động thế nào:** **không** dùng `nestFetch` ở đây — Server Component **không ghi được cookie khi render**, nên không thể lưu token xoay vòng (xem Task 12). Hệ quả là một giới hạn đã biết: sau 15 phút, tải lại `/chat` bị đưa về `/login` dù refresh token còn hạn.

### Bước 2 — `chat-client.tsx` (Client Component)

**Tạo file** `web/app/chat/chat-client.tsx`:

```tsx file=web/app/chat/chat-client.tsx
'use client';
import { useEffect, useRef, useState } from 'react';
import { io, Socket } from 'socket.io-client';

interface Room {
  id: string;
  name: string;
}

interface Message {
  id: string;
  roomId: string;
  senderId: string;
  content: string;
  createdAt: string;
}

export function ChatClient({ initialRooms }: { initialRooms: Room[] }) {
  const [rooms, setRooms] = useState<Room[]>(initialRooms);
  const [activeRoomId, setActiveRoomId] = useState<string | null>(null);
  const [messages, setMessages] = useState<Message[]>([]);
  const [newRoomName, setNewRoomName] = useState('');
  const [joinRoomId, setJoinRoomId] = useState('');
  const [draft, setDraft] = useState('');
  const socketRef = useRef<Socket | null>(null);
  const activeRoomIdRef = useRef<string | null>(null);

  useEffect(() => {
    activeRoomIdRef.current = activeRoomId;
  }, [activeRoomId]);

  useEffect(() => {
    let socket: Socket;
    (async () => {
      const res = await fetch('/api/ws-ticket');
      const { ticket } = await res.json();
      socket = io(process.env.NEXT_PUBLIC_NEST_URL ?? 'http://localhost:3000', {
        auth: { ticket },
      });
      socket.on('message:new', (message: Message) => {
        if (message.roomId === activeRoomIdRef.current) {
          setMessages((prev) => [...prev, message]);
        }
      });
      socketRef.current = socket;
    })();

    return () => {
      socket?.disconnect();
    };
  }, []);

  async function selectRoom(roomId: string) {
    setActiveRoomId(roomId);
    socketRef.current?.emit('room:subscribe', { roomId });

    const res = await fetch(`/api/rooms/${roomId}/messages`);
    const { items } = await res.json();
    setMessages(items);
  }

  async function createRoom() {
    const res = await fetch('/api/rooms', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ name: newRoomName }),
    });
    const room: Room = await res.json();
    setRooms((prev) => [...prev, room]);
    setNewRoomName('');
  }

  async function joinRoom() {
    await fetch(`/api/rooms/${joinRoomId}/join`, { method: 'POST' });
    const res = await fetch('/api/rooms');
    setRooms(await res.json());
    setJoinRoomId('');
  }

  function sendMessage() {
    if (!activeRoomId || !draft.trim()) return;
    socketRef.current?.emit('message:send', { roomId: activeRoomId, content: draft }, () => {
      setDraft('');
    });
  }

  return (
    <div style={{ display: 'flex', gap: '2rem' }}>
      <aside>
        <h2>Rooms</h2>
        <ul>
          {rooms.map((room) => (
            <li key={room.id}>
              <button onClick={() => selectRoom(room.id)}>{room.name}</button>
            </li>
          ))}
        </ul>
        <input
          value={newRoomName}
          onChange={(e) => setNewRoomName(e.target.value)}
          placeholder="New room name"
        />
        <button onClick={createRoom}>Create room</button>
        <input
          value={joinRoomId}
          onChange={(e) => setJoinRoomId(e.target.value)}
          placeholder="Room id to join"
        />
        <button onClick={joinRoom}>Join room</button>
      </aside>
      <main>
        <ul>
          {messages.map((m) => (
            <li key={m.id}>{m.content}</li>
          ))}
        </ul>
        {activeRoomId && (
          <div>
            <input value={draft} onChange={(e) => setDraft(e.target.value)} />
            <button onClick={sendMessage}>Send</button>
          </div>
        )}
      </main>
    </div>
  );
}
```

1. **Nghĩa là gì:** state: danh sách phòng, phòng đang chọn, tin nhắn, ô nhập. Socket giữ trong `useRef`. Lúc mount: xin ticket qua `/api/ws-ticket` rồi `io(...)`. `selectRoom`: đặt phòng, `emit('room:subscribe')`, tải lịch sử qua `/api/rooms/:id/messages`. `sendMessage`: `emit('message:send', …, () => setDraft(''))` — **xoá ô nhập khi nhận ack**.
2. **Vì sao cần `activeRoomIdRef`:** handler `message:new` được đăng ký **một lần** lúc mount. Nếu nó đọc thẳng state `activeRoomId`, nó giữ giá trị của lần render lúc đó (closure cũ) và mãi nghĩ chưa chọn phòng nào. Ref luôn trỏ giá trị mới nhất.
3. **Vì sao chọn cách này:** tin đến chỉ qua `message:new` (kể cả tin của chính mình — Task 6) nên danh sách tin chỉ có **một** đường thêm; không cần cập nhật lạc quan.
4. **Hoạt động thế nào:** chỉ nối thêm tin có `roomId === activeRoomIdRef.current`; tin của phòng khác bị bỏ qua phía client (server vẫn chỉ gửi cho socket đã subscribe).

### Bước 3 — Kiểm tra bằng server thật

Trang `/chat` là Server Component nên kiểm tra được bằng HTTP: chưa đăng nhập ⇒ `307` về `/login`; đã đăng nhập ⇒ `200` và có tiêu đề `Rooms`.

```bash run timeout=900 match="chat page OK"
source /tmp/p2-lib.sh
trap p2_stop EXIT
(cd web && npm run typecheck && npm run build)
npm run build
p2_start_nest
p2_start_web start
JAR=/tmp/p2-jar.txt; rm -f "$JAR"

S=$(curl -s -o /dev/null -w '%{http_code}' "$WEB_LOCAL/chat")
LOC=$(curl -s -o /dev/null -w '%{redirect_url}' "$WEB_LOCAL/chat")
echo "/chat without cookie -> $S $LOC"
test "$S" = 307

EMAIL="chat-$(date +%s)-$$@example.com"
curl -s -c "$JAR" -o /dev/null -X POST "$WEB_LOCAL/api/register" -H 'content-type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"password123\",\"displayName\":\"Chat\"}"
S=$(curl -s -o /tmp/p2-chat.html -w '%{http_code}' -b "$JAR" "$WEB_LOCAL/chat")
echo "/chat with cookie -> $S"
test "$S" = 200
grep -q "Rooms" /tmp/p2-chat.html
echo "chat page OK"
```

(Phần tương tác — gửi/nhận tin giữa hai tab — là giao diện trình duyệt, không có máy tự động ở đây; luồng WebSocket thật được kiểm đầu-cuối bằng `socket.io-client` ở Task 17.)

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "feat: add realtime chat page"
```

---

## Task 15: Củng cố — chat client: làm mới ticket mỗi lần kết nối, không rò rỉ socket

**Mục tiêu.** `ChatClient` phải (a) xin **ticket mới ở mỗi lần kết nối** (kể cả kết nối lại), (b) subscribe lại phòng đang chọn sau mỗi lần kết nối, (c) không để rò rỉ socket khi component bị gỡ nhanh, (d) không sập khi tạo/tham gia phòng thất bại. **Vì sao ở lúc này:** `ChatClient` (Task 14) đã có và chạy được trong ca suôn sẻ; ca không suôn sẻ thì thấy realtime "chết im".

**File:** Sửa `web/app/chat/chat-client.tsx`.

**Hợp đồng:** `io(url, { auth: (cb) => … cb({ ticket }) })` — `auth` là **hàm** được Socket.IO gọi **mỗi lần** thử kết nối; sự kiện `connect` re-emit `room:subscribe` cho phòng đang chọn.

### Bước 1 — Tái hiện lỗi ticket cũ (RED)

Giao diện không chạy được trong máy tự động, nhưng **cơ chế gây lỗi nằm ở thư viện `socket.io-client`**, nên ta tái hiện nó bằng `socket.io-client` thật nối vào Nest thật. Script dưới (ghi ra ngoài repo) làm đúng như trang chat: xin ticket qua `POST /auth/ws-ticket`, mở socket, rồi **giả lập rớt mạng** bằng `socket.io.engine.close()` (đóng transport; Socket.IO coi là mất kết nối và tự kết nối lại). Hai chế độ:

- `MODE=static`: truyền `auth: { ticket }` — **đúng như bản Task 14**.
- `MODE=dynamic`: truyền `auth: (cb) => …` xin ticket mới mỗi lần — **đúng như bản đã sửa**.

```bash run
cat > /tmp/p2-reconnect.js <<'JS'
// Simulates a transient network drop and checks whether Socket.IO manages to reconnect.
const { io } = require('socket.io-client');
const BASE = 'http://localhost:3000';

async function ticketFor(access) {
  const r = await fetch(BASE + '/auth/ws-ticket', { method: 'POST', headers: { Authorization: 'Bearer ' + access } });
  return (await r.json()).ticket;
}

(async () => {
  const reg = await fetch(BASE + '/auth/register', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ email: `rc-${Date.now()}-${process.pid}@example.com`, password: 'password123', displayName: 'RC' }),
  });
  const { accessToken } = await reg.json();
  const auth =
    process.env.MODE === 'static'
      ? { ticket: await ticketFor(accessToken) }
      : (cb) => ticketFor(accessToken).then((ticket) => cb({ ticket }));
  const socket = io(BASE, { auth, reconnectionDelay: 200 });
  let connects = 0;
  socket.on('connect', () => {
    connects += 1;
    console.log('connect #' + connects);
    if (connects === 1) setTimeout(() => socket.io.engine.close(), 100); // simulate a network blip
    if (connects === 2) {
      console.log('reconnect OK');
      socket.disconnect();
      process.exit(0);
    }
  });
  socket.on('connect_error', (e) => console.log('connect_error: ' + e.message + ' (socket.active=' + socket.active + ')'));
  setTimeout(() => {
    console.log('reconnect FAILED (not connected again after 3s)');
    process.exit(1);
  }, 3000);
})();
JS
echo "wrote /tmp/p2-reconnect.js"
```

```bash run expect=fail match="reconnect FAILED" timeout=300
source /tmp/p2-lib.sh
trap p2_stop EXIT
npm run build
p2_start_nest
MODE=static NODE_PATH="$PWD/node_modules" node /tmp/p2-reconnect.js
```

Output:

```
connect #1
connect_error: Unauthorized (socket.active=false)
reconnect FAILED (not connected again after 3s)
```

Kết nối đầu thành công; sau khi rớt, Socket.IO **tự thử lại** nhưng gửi lại **đúng ticket cũ** (đã bị `consume` xoá ở lần đầu) ⇒ middleware trả `Unauthorized`, và `socket.active=false` nghĩa là Socket.IO **bỏ cuộc**. Người dùng thấy một giao diện bình thường nhưng không còn nhận tin.

### Bước 2 — Sửa `chat-client.tsx` (GREEN)

**Sửa file** `web/app/chat/chat-client.tsx`:

```edit file=web/app/chat/chat-client.tsx
<<<<<<< SEARCH
  }, [activeRoomId]);

  useEffect(() => {
    let socket: Socket;
    (async () => {
      const res = await fetch('/api/ws-ticket');
      const { ticket } = await res.json();
      socket = io(process.env.NEXT_PUBLIC_NEST_URL ?? 'http://localhost:3000', {
        auth: { ticket },
      });
      socket.on('message:new', (message: Message) => {
        if (message.roomId === activeRoomIdRef.current) {
          setMessages((prev) => [...prev, message]);
        }
      });
      socketRef.current = socket;
    })();

    return () => {
      socket?.disconnect();
    };
  }, []);

=======
  }, [activeRoomId]);

  useEffect(() => {
    // Unlike the previous "fetch ticket then create socket" shape, io(...) is
    // called synchronously here and the ticket is fetched fresh on every
    // connection attempt (initial connect AND reconnect) via the auth
    // callback below. There's no async gap before the socket exists, so a
    // fast unmount is handled entirely by calling socket.disconnect() in the
    // cleanup below, which is safe to call regardless of connection state.
    const socket = io(process.env.NEXT_PUBLIC_NEST_URL ?? 'http://localhost:3000', {
      auth: (cb) => {
        fetch('/api/ws-ticket')
          .then((res) => res.json())
          .then(({ ticket }) => cb({ ticket }))
          .catch(() => cb({}));
      },
    });

    socket.on('message:new', (message: Message) => {
      if (message.roomId === activeRoomIdRef.current) {
        setMessages((prev) => [...prev, message]);
      }
    });

    socket.on('connect', () => {
      if (activeRoomIdRef.current) {
        socket.emit('room:subscribe', { roomId: activeRoomIdRef.current });
      }
    });

    socketRef.current = socket;

    return () => {
      socket.disconnect();
    };
  }, []);

>>>>>>> REPLACE
<<<<<<< SEARCH
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ name: newRoomName }),
    });
    const room: Room = await res.json();
    setRooms((prev) => [...prev, room]);
    setNewRoomName('');
  }

  async function joinRoom() {
    await fetch(`/api/rooms/${joinRoomId}/join`, { method: 'POST' });
    const res = await fetch('/api/rooms');
    setRooms(await res.json());
    setJoinRoomId('');
  }
=======
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ name: newRoomName }),
    });
    if (!res.ok) {
      console.error('Failed to create room', res.status);
      return;
    }
    const room: Room = await res.json();
    setRooms((prev) => [...prev, room]);
    setNewRoomName('');
  }

  async function joinRoom() {
    const joinRes = await fetch(`/api/rooms/${joinRoomId}/join`, { method: 'POST' });
    if (!joinRes.ok) {
      console.error('Failed to join room', joinRes.status);
      return;
    }
    const res = await fetch('/api/rooms');
    if (!res.ok) {
      console.error('Failed to list rooms', res.status);
      return;
    }
    setRooms(await res.json());
    setJoinRoomId('');
  }
>>>>>>> REPLACE
```

1. **Nghĩa là gì:** `auth` đổi từ **đối tượng** `{ ticket }` thành **hàm** `(cb) => …`; Socket.IO gọi hàm này **mỗi lần** thử kết nối (lần đầu *và* mỗi lần kết nối lại), hàm xin ticket mới rồi `cb({ ticket })`. Thêm `socket.on('connect', …)` để `room:subscribe` lại phòng đang chọn. `io(...)` giờ được gọi **đồng bộ** trong effect; cleanup chỉ là `socket.disconnect()`. `createRoom`/`joinRoom` kiểm `res.ok` trước khi đọc JSON.
2. **Vì sao cần:** (a) ticket dùng một lần nên không thể tái sử dụng khi kết nối lại; (b) sau khi kết nối lại, socket là **socket mới** nên chưa thuộc nhóm phòng nào — nếu không subscribe lại, người dùng không nhận `message:new`; (c) xem hộp lỗi về rò rỉ; (d) trước đây nếu `POST /api/rooms/:id/join` trả lỗi (ví dụ id sai ⇒ `404`), code vẫn cố đọc body lỗi như danh sách phòng và làm hỏng state.
3. **Vì sao chọn cách này:** xem hai hộp lỗi bên dưới.
4. **Hoạt động thế nào:** `.catch(() => cb({}))` — nếu không lấy được ticket, vẫn gọi `cb` (với `auth` rỗng) để Socket.IO không treo vô hạn; server từ chối ⇒ `connect_error` thay vì im lặng.

### Bước 3 — Kiểm chứng (GREEN)

Cùng script, chế độ `dynamic` (đúng hình dạng của code đã sửa):

```bash run match="reconnect OK" timeout=300
source /tmp/p2-lib.sh
trap p2_stop EXIT
npm run build
p2_start_nest
MODE=dynamic NODE_PATH="$PWD/node_modules" node /tmp/p2-reconnect.js
```

```
connect #1
connect #2
reconnect OK
```

Rồi kiểm tra mã TypeScript của giao diện:

```bash run cwd=web timeout=600 match="Compiled successfully"
npm run typecheck
npm run build
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "fix: refresh ws ticket on every socket connect/reconnect, re-subscribe room"
```

### ⚠ Lỗi hay gặp 1: kết nối lại bằng ticket đã tiêu ⇒ realtime chết im lặng

- **Triệu chứng.** Đang chat, mạng chớp tắt một lát (đổi wifi, máy ngủ rồi dậy). Giao diện vẫn bình thường, gõ và gửi tin không báo lỗi — nhưng **không nhận thêm tin nào** và tin gửi đi không được ack. Trong console: `connect_error: Unauthorized`, không thử lại nữa.
- **Nguyên nhân gốc.** Socket.IO tự kết nối lại nhưng dùng lại **đúng cấu hình `auth` cũ**. Cấu hình đó chứa ticket đã bị `consume` (xoá ngay lần đầu — chủ ý của Task 2). Vì thế bản kết nối lại bị middleware từ chối, và vì lỗi đến từ middleware nên `socket.active === false` (không tự thử lại nữa). Ngoài ra, ngay cả khi kết nối lại thành công, socket mới **chưa thuộc nhóm phòng nào**.
- **Các phương án.**
  - **A. `auth` là hàm, xin ticket mới mỗi lần + re-subscribe khi `connect`** (chọn). Dùng đúng cơ chế Socket.IO cung cấp cho tình huống này.
  - **B. Tự viết vòng lặp kết nối lại** (`disconnect` → xin ticket → `connect`). Kiểm soát hoàn toàn nhưng phải tự lo backoff, huỷ khi unmount, trạng thái tạm.
  - **C. Cho ticket sống lâu / dùng nhiều lần.** Hết lỗi nhưng **phá hỏng** thiết kế bảo mật ("một lần, 30 giây") — một ticket lộ ra log dùng lại được.
  - **D. Phát một "token WS" dài hạn riêng.** Đưa lại đúng vấn đề mà ticket sinh ra để tránh.
- **Chọn gì & vì sao.** **A:** giữ nguyên bảo mật của ticket, đúng một chỗ sửa, dựa vào API chính thức của thư viện. (Hàm `auth` còn là chỗ lý tưởng để sau này thêm xử lý khi chưa đăng nhập.)
- **Cách sửa.** Khối `edit` ở Bước 2 (`auth: (cb) => …` và `socket.on('connect', …)`).
- **Cách kiểm chứng.** Script `/tmp/p2-reconnect.js`: `MODE=static` đỏ (`reconnect FAILED`), `MODE=dynamic` xanh (`reconnect OK`). Script dùng `socket.io-client` thật nên phản ánh đúng hành vi thư viện; riêng việc `ChatClient` thật dùng đúng hình dạng đó được kiểm bằng `tsc` và `next build` (không có trình duyệt tự động).

### ⚠ Lỗi hay gặp 2: rò rỉ kết nối socket khi component bị gỡ nhanh

- **Triệu chứng.** Mở rồi rời trang `/chat` rất nhanh (hoặc, ở môi trường dev của Next, trang mount hai lần) để lại một kết nối WebSocket "mồ côi" vẫn sống phía server, vẫn nhận `message:new`. *(Suy luận từ thông điệp commit `89a5670` và mô hình thực thi của React — không có test tự động vì cần trình duyệt.)*
- **Nguyên nhân gốc.** Bản Task 14 tạo socket **sau** một `await fetch('/api/ws-ticket')`. React có thể chạy hàm cleanup của effect **trước khi** `await` xong; lúc đó biến `socket` còn `undefined` nên `socket?.disconnect()` không làm gì; sau đó `await` hoàn thành và `io(...)` vẫn được gọi ⇒ socket không còn ai quản lý. Theo tài liệu Next.js, App Router dev bật React Strict Mode mặc định (mount → unmount → mount), nên tình huống này là thường xuyên chứ không hiếm.
- **Các phương án.**
  - **A. Cờ `cancelled`:** đặt `true` trong cleanup và kiểm `if (cancelled) return` sau `await`. Đây là bản sửa trung gian trong lịch sử (`89a5670`) — đúng nhưng chỉ vá triệu chứng; ta vẫn tạo socket sau một khoảng trống bất đồng bộ.
  - **B. Tạo socket đồng bộ, đưa việc lấy ticket vào `auth` callback** (chọn, commit `6f8c9c0`). Không còn khoảng trống: socket tồn tại ngay, cleanup luôn `disconnect()` được; `disconnect()` an toàn ở mọi trạng thái kết nối.
  - **C. `AbortController` cho `fetch` ticket.** Huỷ được request nhưng không giải quyết việc socket tạo muộn.
- **Chọn gì & vì sao.** **B**, vì nó giải quyết cùng lúc **hai** lỗi (rò rỉ và ticket cũ) bằng cùng một thay đổi cấu trúc — không cần cờ `cancelled` nữa.
- **Cách sửa.** Cùng khối `edit` ở Bước 2.
- **Cách kiểm chứng.** Đọc code: không còn `await` trước `io(...)`. `tsc`/`next build` sạch. (Không có test tự động — cần trình duyệt/React testing, ngoài phạm vi phase.)

---

## Task 16: Củng cố — `message:send` không được ném lỗi ra ngoài, không lộ lỗi nội bộ

**Mục tiêu.** Mọi payload `message:send` bất thường đều phải nhận **ack lỗi**, handler không bao giờ ném ra ngoài, và lỗi **không phải nghiệp vụ** không được lộ chi tiết nội bộ cho client. **Vì sao ở lúc này:** Task 6 viết handler theo hợp đồng "lỗi trả qua ack" nhưng chỉ bảo vệ phần `sendMessage`; kiểm nội dung nằm **ngoài** `try`.

**File:** Sửa `src/realtime/events.gateway.ts`. (Một test tạm được tạo rồi xoá trong chính task này.)

**Hợp đồng:** với bất kỳ payload nào (thiếu body, `content` không phải chuỗi, thiếu `roomId`…), ack luôn là `{ success: false, error }`; `error` chỉ là thông báo nghiệp vụ (`HttpException`) hoặc chuỗi chung `'Invalid request'`.

### Bước 1 — Test tạm tái hiện lỗi (RED)

Commit gốc sửa lỗi này (`2b7a330`) không kèm test. Để không đoán mò, ta viết một **test tạm** chứng minh lỗi rồi xoá nó (cây file cuối phase không có nó; nếu bạn muốn giữ như test hồi quy thì đưa nó vào `events.gateway.spec.ts` — an toàn, không phá gì). Nó dùng lại đúng cách dựng ở Task 4: Nest thật, `socket.io-client` thật, DB test thật. Hàm `emitWithAck` trả `'NO_ACK'` nếu server không trả lời trong 1,5 giây — để "ack không bao giờ về" hiện thành một khẳng định thất bại rõ ràng thay vì treo.

**Tạo file** `src/realtime/malformed.tmp.spec.ts`:

```typescript file=src/realtime/malformed.tmp.spec.ts
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import { io, Socket as ClientSocket } from 'socket.io-client';
import { EventsGateway } from './events.gateway';
import { WsTicketService } from './ws-ticket.service';
import { RoomsService } from '../rooms/rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';

// Temporary regression check (deleted before commit): malformed payloads must come back as an ack error.
describe('EventsGateway malformed message:send', () => {
  let app: INestApplication;
  let prisma: PrismaService;
  let tickets: WsTicketService;
  let baseUrl: string;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      providers: [EventsGateway, WsTicketService, RoomsService, PrismaService],
    }).compile();
    app = moduleRef.createNestApplication();
    await app.listen(0);
    baseUrl = `http://localhost:${(app.getHttpServer().address() as AddressInfo).port}`;
    prisma = moduleRef.get(PrismaService);
    tickets = moduleRef.get(WsTicketService);
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await app.close();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });

  function connect(ticket: string): Promise<ClientSocket> {
    return new Promise((resolve, reject) => {
      const socket = io(baseUrl, { auth: { ticket }, reconnection: false, forceNew: true });
      socket.on('connect', () => resolve(socket));
      socket.on('connect_error', reject);
    });
  }

  // Resolves with the ack, or with 'NO_ACK' if the server never answers within 1.5s.
  function emitWithAck(socket: ClientSocket, ...args: unknown[]): Promise<any> {
    return new Promise((resolve) => {
      const timer = setTimeout(() => resolve('NO_ACK'), 1500);
      socket.emit('message:send', ...args, (ack: unknown) => {
        clearTimeout(timer);
        resolve(ack);
      });
    });
  }

  it('acks an error when the body is missing', async () => {
    const user = await prisma.user.create({ data: { email: 'm1@example.com', passwordHash: 'x', displayName: 'm1' } });
    const socket = await connect(tickets.issue(user.id));
    expect(await emitWithAck(socket)).toEqual({ success: false, error: 'content must not be empty' });
    socket.disconnect();
  });

  it('acks an error when content is not a string', async () => {
    const user = await prisma.user.create({ data: { email: 'm2@example.com', passwordHash: 'x', displayName: 'm2' } });
    const socket = await connect(tickets.issue(user.id));
    expect(await emitWithAck(socket, { roomId: 'r', content: 123 })).toEqual({
      success: false,
      error: 'content must not be empty',
    });
    socket.disconnect();
  });

  it('does not leak internal (non-HTTP) error messages', async () => {
    const user = await prisma.user.create({ data: { email: 'm3@example.com', passwordHash: 'x', displayName: 'm3' } });
    const socket = await connect(tickets.issue(user.id));
    const ack = await emitWithAck(socket, { content: 'hi' }); // roomId missing -> Prisma validation error
    expect(ack).toEqual({ success: false, error: 'Invalid request' });
    socket.disconnect();
  });
});
```

```bash run expect=fail match="NO_ACK" timeout=300
npx jest src/realtime/malformed
```

Ba test đỏ, mỗi cái một lý do:

- Thiếu body ⇒ `Cannot read properties of undefined (reading 'content')`; Nest in `[WsExceptionsHandler]` ra log và **ack không bao giờ về** (`Received: "NO_ACK"`).
- `content: 123` ⇒ `body.content.trim is not a function`; cũng `NO_ACK`.
- `roomId` thiếu ⇒ ack **về** nhưng `error` là nguyên văn lỗi Prisma — `Invalid \`this.prisma.roomMember.findUnique()\` invocation in /đường/dẫn/tuyệt/đối/src/rooms/rooms.service.ts:43:53 …` — lộ cả **đường dẫn file trên server** và cấu trúc truy vấn.

### Bước 2 — Sửa handler (GREEN)

**Sửa file** `src/realtime/events.gateway.ts`:

```edit file=src/realtime/events.gateway.ts
<<<<<<< SEARCH
import { Injectable } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
=======
import { HttpException, Injectable } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
>>>>>>> REPLACE
<<<<<<< SEARCH
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { roomId: string; content: string },
  ): Promise<AckResponse> {
    if (!body.content || !body.content.trim()) {
      return { success: false, error: 'content must not be empty' };
    }

    try {
      const message = await this.roomsService.sendMessage(client.data.userId, body.roomId, {
        content: body.content,
      });
      this.server.to(body.roomId).emit('message:new', message);
      return { success: true };
    } catch (err) {
      return { success: false, error: (err as Error).message };
    }
  }
}
=======
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { roomId: string; content: string },
  ): Promise<AckResponse> {
    try {
      if (!body?.content || typeof body.content !== 'string' || !body.content.trim()) {
        return { success: false, error: 'content must not be empty' };
      }

      const message = await this.roomsService.sendMessage(client.data.userId, body.roomId, {
        content: body.content,
      });
      this.server.to(body.roomId).emit('message:new', message);
      return { success: true };
    } catch (err) {
      if (err instanceof HttpException) {
        return { success: false, error: err.message };
      }
      return { success: false, error: 'Invalid request' };
    }
  }
}
>>>>>>> REPLACE
```

1. **Nghĩa là gì:** đưa việc kiểm `body?.content` (có thể `undefined`), `typeof … !== 'string'` và rỗng vào **trong** `try`; `catch` chỉ trả `err.message` khi lỗi là `HttpException` (lỗi nghiệp vụ như `ForbiddenException`), còn lại trả chuỗi cố định `'Invalid request'`.
2. **Vì sao cần:** handler Socket.IO nào ném lỗi ra ngoài thì Nest chuyển cho `WsExceptionsHandler`, nó phát sự kiện `exception` và **bỏ qua ack** — client chờ vô hạn. Và `err.message` của lỗi nội bộ đưa thẳng cho client là rò rỉ thông tin.
3. **Vì sao chọn cách này:** xem hộp lỗi dưới.
4. **Hoạt động thế nào:** `ForbiddenException('Not a member of this room')` là `HttpException` ⇒ ack giữ nguyên thông báo (test Task 6 vẫn xanh); `TypeError`/lỗi Prisma không phải `HttpException` ⇒ ack `'Invalid request'`.

```bash run match="3 passed"
npx jest src/realtime/malformed
```

### Bước 3 — Xoá test tạm, chạy toàn bộ, commit

```delete
src/realtime/malformed.tmp.spec.ts
```

```bash run match="39 passed" timeout=300
npx tsc --noEmit
npx jest
```

```bash run
git add -A && git commit -qm "fix: keep handleMessageSend's content check inside try/catch"
```

### ⚠ Lỗi hay gặp: handler `message:send` ném ra ngoài khi payload bất thường và lộ lỗi nội bộ

- **Triệu chứng.** Client độc hại (hoặc đơn giản là một bản giao diện bug) gửi `emit('message:send')` không payload, hoặc `content` là số: ack **không bao giờ về**; log server in `TypeError: Cannot read properties of undefined (reading 'content')`. Với payload thiếu `roomId`, ack về nhưng chứa nguyên văn lỗi Prisma kèm đường dẫn file server.
- **Nguyên nhân gốc.** Hai lỗi chung một gốc: ranh giới `try/catch` quá hẹp và `catch` quá rộng. (1) Phép kiểm `!body.content || !body.content.trim()` nằm trước `try`, không kiểm kiểu — ném `TypeError` lúc `body` là `undefined` hoặc `content` không phải chuỗi. (2) `catch` trả `(err as Error).message` cho **mọi** loại lỗi, kể cả lỗi hạ tầng.
- **Các phương án.**
  - **A. Bọc kiểm tra trong `try` + trả thông báo chung cho lỗi không phải `HttpException`** (chọn).
  - **B. DTO + `ValidationPipe` cho WebSocket** (`class-validator` như REST). Chuẩn mực và đầy đủ hơn (kiểm cả `roomId`), nhưng phải cấu hình pipe cho gateway và đổi cách trả lỗi cho khớp `{success,error}`; là việc lớn hơn nhu cầu phase.
  - **C. Bắt toàn cục bằng `ExceptionFilter` của gateway** để đổi mọi exception thành ack lỗi. Sạch, phủ mọi handler; nhưng phức tạp hơn và Nest không luôn có ack trong tay ở filter.
  - **D. Giữ `err.message` nhưng cắt bớt.** Vẫn rò rỉ ý nghĩa nội bộ; khó đảm bảo "đã cắt đủ".
- **Chọn gì & vì sao.** **A:** thay đổi nhỏ, sát chỗ lỗi, giữ nguyên các thông báo nghiệp vụ mà giao diện và test đang dựa vào. B/C là hướng nâng cấp hợp lý (ghi ở "Giới hạn đã biết").
- **Cách sửa.** Khối `edit` ở Bước 2.
- **Cách kiểm chứng.** Test tạm ở Bước 1: đỏ trước sửa (`NO_ACK`, lộ lỗi Prisma), xanh sau sửa; sau đó toàn bộ 39 test vẫn xanh (không phá thông báo nghiệp vụ).

---

## Task 17: Nghiệm thu

**Mục tiêu.** Chứng minh cả phase hoạt động **trên server thật, đầu-cuối**, không chỉ test xanh. **Vì sao ở lúc này:** mọi mảnh đã có. Test tích hợp (Task 2–8, 16) kiểm từng phần của backend; còn phải xem chuỗi thật: BFF → cookie → ticket → Socket.IO → DB → REST.

### Bước 1 — Typecheck, build, toàn bộ test (cả hai project)

```bash run match="39 passed" timeout=900
npx tsc --noEmit
npm run build
npx jest
```

```bash run cwd=web timeout=600 match="Compiled successfully"
npm run typecheck
npm run build
```

### Bước 2 — Kịch bản đầu-cuối bằng client thật

Script Node dưới đóng vai **hai trình duyệt** (A và B, đi qua BFF với cookie) và một người ngoài (C), kết nối Socket.IO thật tới backend bằng ticket lấy qua BFF. Nó kiểm: ticket đúng hình dạng và **dùng một lần**; subscribe bị chặn với người ngoài; **cả A (người gửi) lẫn B** nhận `message:new`; người ngoài không gửi được và không ai nhận gì; payload sai không làm sập gateway; tin đã **lưu DB** (đọc lại qua REST của BFF); `/chat` chuyển hướng khi chưa đăng nhập.

```bash run
cat > /tmp/p2-e2e.js <<'JS'
// End-to-end acceptance check for Phase 2 (outside the repo on purpose).
const { io } = require('socket.io-client');
const NEST = 'http://localhost:3000';
const WEB = 'http://localhost:3001';
const sfx = `${Date.now()}-${process.pid}`;

function ok(cond, label) {
  if (!cond) { console.log('FAIL ' + label); process.exit(1); }
  console.log('ok   ' + label);
}
const cookieOf = (res) => res.headers.getSetCookie().map((c) => c.split(';')[0]).join('; ');

async function register(name) {
  const res = await fetch(WEB + '/api/register', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ email: `${name}-${sfx}@example.com`, password: 'password123', displayName: name }),
  });
  ok(res.status === 200, `register ${name} via BFF`);
  return cookieOf(res);
}
async function web(cookie, path, init = {}) {
  const res = await fetch(WEB + path, { ...init, headers: { 'content-type': 'application/json', cookie, ...(init.headers || {}) } });
  return { status: res.status, body: await res.json() };
}
async function ticketVia(cookie) {
  const { status, body } = await web(cookie, '/api/ws-ticket');
  ok(status === 200 && /^[0-9a-f]{48}$/.test(body.ticket) && body.expiresIn === 30, 'ticket via BFF has the right shape');
  return body.ticket;
}
function connectWith(ticket) {
  return new Promise((resolve, reject) => {
    const s = io(NEST, { auth: { ticket }, reconnection: false, forceNew: true });
    s.on('connect', () => resolve(s));
    s.on('connect_error', reject);
  });
}
const ack = (s, ev, payload) => new Promise((r) => s.emit(ev, payload, r));
const next = (s, ev, ms = 3000) =>
  new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('timeout waiting for ' + ev)), ms);
    s.once(ev, (m) => { clearTimeout(t); resolve(m); });
  });
const silence = (s, ev, ms = 400) =>
  new Promise((resolve) => { let got = false; s.on(ev, () => { got = true; }); setTimeout(() => resolve(!got), ms); });

(async () => {
  const [a, b, c] = [await register('alice'), await register('bob'), await register('carol')];

  // ticket is one-time: first use connects, second use is rejected during the handshake
  const t = await ticketVia(a);
  const first = await connectWith(t);
  ok(first.connected, 'first use of a ticket connects');
  first.disconnect();
  let reuseError = null;
  try { await connectWith(t); } catch (e) { reuseError = e; }
  ok(reuseError && reuseError.message === 'Unauthorized', 'reusing the ticket is rejected with connect_error Unauthorized');

  // alice creates a room, bob joins by id
  const room = await web(a, '/api/rooms', { method: 'POST', body: JSON.stringify({ name: 'e2e room' }) });
  ok(room.status === 201 && room.body.id, 'alice creates a room');
  const joined = await web(b, `/api/rooms/${room.body.id}/join`, { method: 'POST' });
  ok(joined.status === 201, 'bob joins the room via REST');

  const sa = await connectWith(await ticketVia(a));
  const sb = await connectWith(await ticketVia(b));
  const sc = await connectWith(await ticketVia(c));

  ok((await ack(sa, 'room:subscribe', { roomId: room.body.id })).success === true, 'alice subscribes');
  ok((await ack(sb, 'room:subscribe', { roomId: room.body.id })).success === true, 'bob subscribes');
  const denied = await ack(sc, 'room:subscribe', { roomId: room.body.id });
  ok(denied.success === false && denied.error === 'Not a member of this room', 'carol (not a member) cannot subscribe');

  // alice sends: both alice (the sender) and bob get message:new
  const gotA = next(sa, 'message:new');
  const gotB = next(sb, 'message:new');
  const sent = await ack(sa, 'message:send', { roomId: room.body.id, content: 'hello realtime' });
  ok(sent.success === true, 'message:send acks success');
  const [ma, mb] = await Promise.all([gotA, gotB]);
  ok(ma.content === 'hello realtime' && mb.content === 'hello realtime', 'both sender and other member receive message:new');

  // carol cannot send, and nobody receives anything
  const quietA = silence(sa, 'message:new');
  const quietB = silence(sb, 'message:new');
  const bad = await ack(sc, 'message:send', { roomId: room.body.id, content: 'intruder' });
  ok(bad.success === false && bad.error === 'Not a member of this room', 'non-member message:send is refused');
  ok((await quietA) && (await quietB), 'no message:new is broadcast for the refused message');

  // malformed payloads do not crash the gateway and do not leak internals
  const m1 = await ack(sa, 'message:send', undefined);
  ok(m1 && m1.success === false, 'missing payload gets an ack error');
  const m2 = await ack(sa, 'message:send', { content: 'no room id' });
  ok(m2.success === false && m2.error === 'Invalid request', 'internal errors are masked as "Invalid request"');

  // the message is persisted: readable through the BFF REST proxy
  const history = await web(b, `/api/rooms/${room.body.id}/messages`);
  ok(history.status === 200 && history.body.items.length === 1 && history.body.items[0].content === 'hello realtime', 'message is stored and readable via REST');

  // /chat: redirect without cookie, renders with cookie
  const anon = await fetch(WEB + '/chat', { redirect: 'manual' });
  ok(anon.status === 307 && anon.headers.get('location').endsWith('/login'), '/chat without cookie redirects to /login');
  const authed = await fetch(WEB + '/chat', { headers: { cookie: a } });
  ok(authed.status === 200 && (await authed.text()).includes('Rooms'), '/chat with cookie renders');

  [sa, sb, sc].forEach((s) => s.disconnect());
  console.log('E2E OK');
  process.exit(0);
})().catch((e) => { console.log('ERROR ' + e.message); process.exit(1); });
JS
echo "wrote /tmp/p2-e2e.js"
```

```bash run match="E2E OK" timeout=900
source /tmp/p2-lib.sh
trap p2_stop EXIT
p2_start_nest
p2_start_web start
NODE_PATH="$PWD/node_modules" node /tmp/p2-e2e.js
```

> Bước 1 đã chạy `next build` nên `p2_start_web start` chạy bản production của frontend.

Kiểm tra sau khi tắt: không còn tiến trình lắng nghe cổng 3000/3001.

```bash run
source /tmp/p2-lib.sh
p2_stop
sleep 1
! curl -s -o /dev/null --max-time 2 http://localhost:3000/auth/me
! curl -s -o /dev/null --max-time 2 http://localhost:3001/
echo "ports 3000 and 3001 are free"
```

### Checklist tiêu chí hoàn thành (từ spec)

- [x] `POST /auth/ws-ticket` cấp ticket hợp lệ, dùng một lần; dùng lại bị từ chối (Task 8; kịch bản đầu-cuối).
- [x] Kết nối Socket.IO bằng ticket hợp lệ thành công; ticket sai/hết hạn/đã dùng bị từ chối **trong bắt tay** (`connect_error`) (Task 4).
- [x] `room:subscribe` chặn người không phải thành viên bằng ack lỗi, không ảnh hưởng phòng khác (Task 5).
- [x] `message:send` ⇒ người gửi **và** các client khác cùng phòng đều nhận `message:new`; REST `GET …/messages` đọc lại được tin (Task 6; kịch bản đầu-cuối).
- [x] `web/` chạy đầu-cuối: register → login → tạo phòng → hai user cùng phòng → tin tới realtime (Task 9–14; kịch bản đầu-cuối dùng `socket.io-client` thay cho trình duyệt).
- [x] `npx tsc --noEmit` sạch ở cả `src/` và `web/`; 39 test backend xanh (Task 17, Bước 1).
- [x] Các lỗi thật đã được tái hiện và sửa: tsconfig nhặt nhầm `web/` (Task 9), thu hồi dây chuyền ở BFF (Task 12), ticket cũ khi kết nối lại và rò rỉ socket (Task 15), handler `message:send` ném ra ngoài và lộ lỗi nội bộ (Task 16).

---

## Bảng quyết định thiết kế

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| Socket.IO chạy **trong** monolith, một instance, adapter bộ nhớ | Chỉ tách/nhân khi có lý do thật; `Map` trong RAM đủ cho một instance | Dựng service realtime riêng ngay; Redis adapter ngay (để Phase 3) |
| Chọn Socket.IO thay vì `ws` thuần | Có sẵn room, ack, tự reconnect, fallback long-polling | `@nestjs/platform-ws` (phải tự làm nhóm, ack, reconnect) |
| Xác thực WebSocket bằng **ticket 30 giây, một lần** (Task 2) | Trình duyệt không đặt được header `Authorization`; vé lộ ra log cũng vô hại sau 30 giây / một lần dùng | JWT trong query string (lộ vào log); JWT trong JS (XSS lấy được); ticket dài hạn / dùng nhiều lần (Task 15, phương án C) |
| `consume` xoá ticket **trước** khi kiểm hợp lệ | Dù thất bại cũng đốt vé; không cho thử đi thử lại | Chỉ xoá khi thành công |
| `ttlMs` là tham số của `issue` | Test hết hạn bằng `issue(id, -1)` không phải chờ 30 giây | Hằng số cứng + fake timers |
| Xác thực bằng **middleware** `server.use` trong `afterInit` (Task 4) | Từ chối ngay trong bắt tay ⇒ client nhận `connect_error`; `socket.data.userId` có trước mọi handler | `handleConnection` + `disconnect(true)` (từ chối sau khi đã mở); guard trên từng handler |
| `RoomsService.assertMember` thành `public` + `RoomsModule` export service (Task 3) | REST và WebSocket dùng **một** luật phân quyền | Viết lại kiểm tra trong gateway |
| Test `assertMember` kiểm **cả** lớp ngoại lệ lẫn thông báo | Lớp ⇒ mã HTTP 403; thông báo ⇒ chuỗi hiện ở ack của giao diện | Chỉ kiểm một trong hai (lịch sử `8fa85fc` → `cb370ad` → `5df2eb8`) |
| `room:subscribe` **không** tạo `RoomMember` (Task 5) | Tách "được quyền" (REST join) khỏi "đang nghe realtime" | Subscribe tự động join phòng |
| Dùng `roomId` làm tên nhóm Socket.IO | `server.to(roomId)` phát đúng phòng chat, không cần bảng ánh xạ | Tên nhóm riêng + bảng ánh xạ |
| Lỗi nghiệp vụ trả qua **ack**, không ném (Task 5, 16) | Ném ra ngoài ⇒ Nest bỏ qua ack, client treo | Để `WsExceptionsHandler` xử lý |
| `message:new` phát cho **cả người gửi**; ack chỉ `{ success }` (Task 6) | Giao diện chỉ có **một** đường thêm tin; không cần cập nhật lạc quan | Chỉ phát cho người khác + client tự thêm tin của mình |
| Gateway gọi `RoomsService.sendMessage` nguyên vẹn | Cùng kiểm thành viên, cùng lưu DB với REST | Lặp logic lưu tin trong gateway |
| Lỗi không phải `HttpException` ⇒ ack `'Invalid request'` (Task 16) | Không lộ đường dẫn/cấu trúc truy vấn nội bộ | Trả `err.message` cho mọi lỗi; cắt bớt thông báo |
| Sửa `message:send` bằng `try/catch` rộng hơn, chưa dùng DTO + `ValidationPipe` | Thay đổi nhỏ, sát lỗi, giữ nguyên thông báo nghiệp vụ | DTO/pipe cho WebSocket; `ExceptionFilter` của gateway (ghi ở Giới hạn) |
| Next.js App Router làm **BFF** (`web/`, `package.json` riêng) | Route Handler chạy phía server cùng project với giao diện; token chỉ ở cookie `httpOnly` | Trình duyệt gọi thẳng NestJS (phải để token ở JS hoặc CORS + cookie chéo origin); `localStorage` |
| `web/` là project độc lập, không workspace; loại `web` khỏi `tsc` và `nest build` (Task 9) | Đúng tinh thần "flat" của roadmap; sửa nhỏ nhất | `include` liệt kê thư mục backend; workspace + project references |
| Loại `web` ở **cả** `tsconfig.json` lẫn `tsconfig.build.json` | `exclude` của file con ghi đè chứ không gộp với file cha | Chỉ sửa một file |
| `*.tsbuildinfo` vào `web/.gitignore` | Một dòng, không đổi hành vi biên dịch | Tắt `incremental`; đổi `tsBuildInfoFile` |
| Cookie `access_token`/`refresh_token` đặt `httpOnly`, `path=/` (Task 10) | JavaScript trong trang không đọc được | Token trong JSON + `localStorage` |
| `nestFetch` làm mới token **và lưu cặp mới vào cookie** (Task 12) | Refresh token xoay vòng: dùng xong R1 là R1 chết; không lưu ⇒ tự kích hoạt reuse detection | Trình duyệt tự gọi `/api/refresh`; middleware Next; nới backend bằng grace period (làm yếu bảo mật) |
| `auth` của `io(...)` là **hàm** xin ticket mới mỗi lần; tạo socket **đồng bộ** (Task 15) | Ticket một lần ⇒ mỗi lần (kể cả reconnect) cần vé mới; không còn khoảng trống bất đồng bộ nên không rò socket | Tự viết vòng reconnect; ticket dài hạn; cờ `cancelled` |
| `connect` ⇒ `room:subscribe` lại phòng đang chọn | Socket sau reconnect là socket mới, chưa thuộc nhóm nào | Chỉ subscribe khi bấm chọn phòng |
| `activeRoomIdRef` cho handler `message:new` | Handler đăng ký một lần lúc mount; đọc state sẽ giữ giá trị cũ (closure) | Đăng ký lại handler mỗi lần đổi phòng |
| `/chat` (Server Component) đọc phòng trực tiếp, **không** qua `nestFetch` | Server Component không ghi được cookie khi render | Gọi `nestFetch` (không lưu được token xoay vòng) — xem Giới hạn |
| Ghim phiên bản chính xác ở **cả hai** `package.json` | Tái lập được | Khoảng `^` |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Tình huống | Kết quả |
|---|---|
| Kết nối WebSocket không có ticket / ticket lạ / đã dùng / hết hạn | `connect_error` với `message === 'Unauthorized'`; kết nối **không** được thiết lập |
| Dùng lại một ticket đã đổi thành công | Bị từ chối như trên (ticket đã bị `consume` xoá) |
| Ticket phát ra mà không ai dùng | Nằm lại trong `Map` đến khi có người `consume` nó (không có bộ dọn) |
| `room:subscribe` phòng mà mình không là thành viên | Ack `{ success: false, error: 'Not a member of this room' }`; socket vẫn mở |
| `room:unsubscribe` phòng chưa subscribe | Ack `{ success: true }` (vô hại) |
| `message:send` khi không là thành viên | Ack `{ success: false, error: 'Not a member of this room' }`; không ai nhận `message:new` |
| `message:send` nội dung toàn khoảng trắng | Ack `{ success: false, error: 'content must not be empty' }` |
| `message:send` không có payload / `content` không phải chuỗi | Ack `{ success: false, error: 'content must not be empty' }` (không còn treo) |
| `message:send` thiếu `roomId` | Ack `{ success: false, error: 'Invalid request' }` (không lộ lỗi Prisma) |
| Hai tab của cùng user cùng subscribe một phòng | Cả hai nhận `message:new`, kể cả tab gửi |
| Mạng chớp tắt, Socket.IO tự kết nối lại | `auth` là hàm ⇒ xin ticket mới ⇒ kết nối lại thành công, tự subscribe lại phòng |
| Mở rồi rời `/chat` rất nhanh | Cleanup `socket.disconnect()` luôn chạy được vì socket đã tồn tại; không để lại kết nối mồ côi |
| Access token trong cookie hết hạn (sau 15 phút) | `nestFetch` refresh, **lưu cặp mới vào cookie**, thử lại; người dùng không thấy gì |
| Tải lại `/chat` sau khi access token hết hạn | Server Component không refresh được ⇒ `redirect('/login')` (giới hạn đã biết) |
| `POST /api/rooms/<id-lạ>/join` | `404` từ NestJS được chuyển nguyên |
| Đăng ký email đã có / sai mật khẩu qua BFF | `409` / `401` được chuyển nguyên; form hiện `body.message` |
| `GET /api/ws-ticket` không có cookie | `401 { error: 'Not authenticated' }` |
| Backend `tsc` / `nest build` sau khi có `web/` | Sạch — `web/` bị `exclude` ở cả hai tệp cấu hình |

---

## Giới hạn đã biết

**Cố ý chưa làm (phase sau):** presence và Redis adapter (Phase 3); typing indicator, sửa/xoá tin.

**Đã chấp nhận ở phase này:**

1. **Không kiểm lại token giữa phiên WebSocket.** Bắt tay xong thì kết nối sống đến khi đóng, kể cả khi user bị thu hồi phiên.
2. **Ticket sống trong RAM của một process.** Nhiều instance ⇒ ticket cấp ở A không dùng được ở B; restart server mất mọi ticket chưa dùng (ảnh hưởng nhỏ — chỉ sống 30 giây). Ticket không ai dùng không bị dọn cho tới khi `consume`.
3. **`cors: true` ở `@WebSocketGateway`** cho mọi origin — ổn khi dev, production phải giới hạn.
4. **Cookie chưa đặt `maxAge`, `secure`, `sameSite`** — là cookie phiên, chưa phù hợp production (HTTPS).
5. **`/chat` (Server Component) không làm mới token được** vì không ghi được cookie khi render: sau 15 phút, tải lại `/chat` bị đưa về `/login` dù refresh token còn hạn. Hướng giải quyết tốt hơn là Next.js middleware làm mới token trước khi trang render (phương án C ở Task 12).
6. **Nhiều lời gọi BFF song song khi access token vừa hết hạn** (suy luận từ cơ chế, chưa tái hiện): mỗi lời gọi đều gửi cùng refresh token R1; lời gọi đến sau thấy R1 đã bị thu hồi ⇒ reuse detection. Phase 1 cũng ghi `refresh()` không nằm trong transaction.
7. **Danh sách tin trong `chat-client` chỉ nối thêm** `message:new`, không loại trùng nếu một tin vừa được tải qua REST lại tới thêm qua WebSocket cùng lúc.
8. **`room:subscribe` trả `err.message` cho mọi lỗi** (Task 5) và payload `room:subscribe` / `room:unsubscribe` chưa được kiểm hợp lệ kỹ như `message:send`. Hướng sửa chung: DTO + `ValidationPipe` hoặc `ExceptionFilter` cho gateway.
9. **Giao diện chưa có test tự động** (cần trình duyệt/React testing); luồng WebSocket được kiểm đầu-cuối bằng `socket.io-client` thật, và việc `ChatClient` đúng hình dạng được kiểm bằng `tsc` + `next build`.
10. **Hai lần `npm install`, hai lần typecheck** vì `web/` là project độc lập — cái giá của việc chưa chuyển sang monorepo.

---

## Tự kiểm tra

1. Vì sao WebSocket trình duyệt không dùng được header `Authorization`? Hai cách thay thế nào bị loại và vì sao?
2. Vì sao `consume` xoá ticket **trước** khi kiểm hợp lệ? Điều gì xảy ra nếu chỉ xoá khi thành công?
3. BFF giải quyết điều gì mà ticket không giải quyết, và ngược lại? Cookie `httpOnly` chống được loại tấn công nào?
4. Vì sao `room:subscribe` không tạo `RoomMember`? Ai chịu trách nhiệm việc đó?
5. Có hai khái niệm "room". Chúng khác nhau thế nào và vì sao dùng chung `roomId` làm tên?
6. Vì sao xác thực kết nối đặt ở middleware thay vì `handleConnection`? Client nhìn thấy gì khác nhau?
7. Vì sao lỗi nghiệp vụ trả qua ack thay vì ném exception? Điều gì xảy ra với ack khi handler ném?
8. Vì sao `message:new` phát cả cho người gửi? Lợi ích với giao diện là gì?
9. Giải thích lỗi "thu hồi dây chuyền": chuỗi sự kiện nào dẫn tới việc bị đăng xuất? Phase 1 đóng vai gì trong đó?
10. Vì sao `auth` của `io(...)` phải là hàm? Điều gì xảy ra với ticket cũ khi Socket.IO tự kết nối lại, và vì sao `socket.active` thành `false`?
11. Vì sao handler `message:new` đọc `activeRoomIdRef.current` thay vì state `activeRoomId`?
12. Vì sao gateway gọi lại `RoomsService.sendMessage` thay vì tự lưu tin? Lợi ích với phân quyền?
13. Vì sao phải loại `web/` ở **cả** `tsconfig.json` lẫn `tsconfig.build.json`?
14. Tạo socket **trước** `await` thay vì sau thì giải quyết được lỗi gì? Vì sao cờ `cancelled` chỉ là bản vá trung gian?
15. Vì sao `/chat` không dùng `nestFetch`, và hệ quả là gì?
