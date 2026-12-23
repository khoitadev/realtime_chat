# Phase 3 — Redis adapter (nhiều instance Socket.IO) + presence bằng Redis Set
<!-- replay: base=9fbe2bc end=ebe951a -->

> **Phase này làm gì.** Sau Phase 2 app chat chạy đúng **khi chỉ có một instance**. Phase 3 làm cho nó chạy đúng khi có **nhiều instance** sau một load balancer:
> tin nhắn realtime đi xuyên instance (Redis adapter), ticket WebSocket dùng được ở mọi instance (lưu trong Redis), và **presence** ("ai đang online") đúng cả khi một user mở nhiều tab / nhiều thiết bị / một instance bị chết (Redis Set + heartbeat). Thêm endpoint `GET /rooms/:roomId/presence`, chấm "Online now" trên web, và một bản vá cho web (làm mới access token trong middleware).
>
> - **Spec:** [`2026-11-03-phase3-redis-scale-readiness-design.md`](../specs/2026-11-03-phase3-redis-scale-readiness-design.md)
> - **Điều kiện đọc trước:** [Phase 2 — Realtime qua Socket.IO + BFF ticket](./2026-11-01-phase2-realtime-websocket-plan.md) (gateway, ticket, room). Bạn cần repo ở đúng trạng thái cuối Phase 2 (commit `9fbe2bc`).
> - **Trạng thái xác minh:** plan này được kiểm chứng bằng công cụ replay (`scripts/plan-replay`): áp dụng từng bước lên commit nền `9fbe2bc` (cuối Phase 2), chạy lệnh thật trên Postgres + Redis thật, rồi so cây file với commit cuối phase `ebe951a`. Lần replay xanh gần nhất: **2026-12-21**.
> - **Cách đọc:** làm lần lượt từ Task 1 đến hết. Mỗi task kết thúc bằng một commit và ở trạng thái xanh. Các hộp "⚠ Lỗi hay gặp" ghi lại những chỗ người đi trước đã vấp (hoặc những chỗ plan cũ viết sai), kèm lý do, các phương án và vì sao chọn cách sửa — đừng bỏ qua.

---

## 0. Bài toán

Sau Phase 2, chạy **hai** instance sau load balancer là vỡ ba thứ:

| # | Vấn đề khi có nhiều instance | Hậu quả | Cách giải ở Phase 3 | Task |
|---|---|---|---|---|
| 1 | Alice nối vào instance A, Bob nối vào B. `server.to(room).emit()` ở A chỉ thấy socket **của A** | Bob không nhận tin của Alice | **Redis adapter** của Socket.IO: instance phát qua pub/sub, mọi instance nhận và chuyển cho socket local của mình | 2 |
| 2 | Ticket WebSocket cấp ở A nằm trong `Map` trong RAM của A; client nối vào B | B không biết ticket → từ chối kết nối | Lưu ticket trong **Redis** (`SET … EX` + `GETDEL`) | 3 |
| 3 | "Ai đang online?" lưu trong RAM từng instance thì sai; lưu thành **một chuỗi** `online`/`offline` thì mở hai tab rồi đóng một tab → bị coi là offline | Hiển thị sai; user "online ảo" mãi nếu instance chết | **Redis Set** các `socketId` của mỗi user + **heartbeat** có TTL + **Lua** để thao tác nguyên tử | 4, 6, 7, 10 |

Thêm: endpoint REST `GET /rooms/:roomId/presence` (nguồn sự thật cho client, Task 8), chấm "Online now" trên web (Task 9), và một bản vá phía web để người dùng không bị đá về `/login` khi tải lại trang sau 15 phút (Task 11).

**Vì sao làm ngay bây giờ?** Phase 4–5 sẽ tách service và đặt gateway phía trước; mọi thứ đó giả định trạng thái chia sẻ (ticket, presence, phát tin) **không còn nằm trong RAM của một process**. Phase 3 là nơi các ý tưởng này ra đời; sau đó phần WebSocket/presence được chuyển sang `gateway/`.

**Phạm vi — không làm ở phase này:** tách auth-service (Phase 4), gateway (Phase 5), RabbitMQ (Phase 6), "reaper" phát `online:false` khi instance chết, Redis Cluster, `presence:update` đảm bảo thứ tự.

---

## 1. Khái niệm cần nắm

| Thuật ngữ | Nghĩa đơn giản | Liên hệ với code |
|---|---|---|
| **Horizontal scaling** | Chạy nhiều bản app giống nhau thay vì nâng cấu hình một máy | Hai app Nest cùng chạy, chung Postgres + Redis |
| **Load balancer (LB)** | Chia kết nối/request tới các instance | Chỉ cần hỗ trợ WebSocket upgrade nhờ `websocket`-only (Task 3) |
| **Sticky session** | LB luôn đưa một client về cùng một instance; cần khi dùng HTTP long-polling | Phase 3 **né** được nhờ chỉ dùng transport `websocket` |
| **Socket.IO adapter** | Lớp quyết định "emit tới room X thì gửi cho ai". Mặc định chỉ trong RAM một process | `RedisIoAdapter` (Task 2) thay bằng bản đi qua Redis |
| **Redis pub/sub** | Một bên `PUBLISH` lên kênh, mọi bên đã `SUBSCRIBE` đều nhận. **Fire-and-forget**: không lưu, bên nào không nghe lúc đó thì mất | Adapter dùng nó; vì thế `message:new` đang bay có thể mất nếu Redis sập |
| **Redis Set** | Tập hợp không trùng: `SADD`, `SREM`, `SMEMBERS`, `SCARD` | `presence:user:{userId}` chứa các `socketId` |
| **TTL / `EX`** | Key tự biến mất sau N giây | Ticket sống 30s; heartbeat sống 60s |
| **`GETDEL`** | Đọc **và** xoá key trong **một lệnh nguyên tử** (Redis ≥ 6.2) | `WsTicketService.consume` — ticket dùng đúng một lần |
| **Lua script trong Redis** | Nhiều lệnh chạy như một khối, không ai chen giữa → **nguyên tử** | `presenceConnect`, `presenceDisconnect`… (Task 4) |
| **Heartbeat** | Tín hiệu "tôi còn sống" gửi định kỳ; ngừng gửi → coi là chết | Key `presence:socket:{socketId}` có TTL, gateway gia hạn mỗi 20s |
| **Orphan socketId** | `socketId` còn trong Set nhưng instance sở hữu nó đã chết | Bị **prune** (xoá) khi đọc/ghi lần sau |
| **Lazy cleanup (prune)** | Không có tiến trình dọn riêng; mỗi lần đọc/ghi tiện tay dọn rác | `PRUNE_LUA` |
| **Transition** | Chuyển trạng thái offline→online hoặc online→offline | Chỉ phát `presence:update` ở thời điểm này, không phát mỗi tab |
| **Graceful shutdown** | Tắt êm khi nhận SIGTERM: dọn dẹp rồi mới thoát | `app.enableShutdownHooks()` + `onModuleDestroy` của gateway (Task 7, 9) |

### 1.1 Presence: vì sao phải là Set, không phải chuỗi

**Cách ngây thơ (lỗi gốc của hệ thống cũ):**

```
connect  → SET presence:alice "online"
close    → DEL presence:alice
```

Alice mở tab 1, tab 2. Đóng tab 1 → `DEL` → **offline**, dù tab 2 vẫn mở. Sai.

**Cách đúng:** mỗi user một **Set** các `socketId` đang sống, cộng một key heartbeat cho từng socket:

```
presence:user:alice   = { sockA, sockB }       ← "ai được tính" (nguồn sự thật)
presence:socket:sockA = "alice"   (TTL 60s)     ← "socket này còn sống"
presence:socket:sockB = "alice"   (TTL 60s)
```

| Sự kiện | Set sau đó | Phát `presence:update`? |
|---|---|---|
| Tab 1 mở | `{A}` (trước đó rỗng) | ✅ `online:true` |
| Tab 2 mở | `{A,B}` | ❌ (đã online rồi) |
| Đóng tab 1 | `{B}` | ❌ (vẫn online) |
| Đóng tab 2 | `{}` | ✅ `online:false` |

**Vì sao cần thêm key heartbeat?** Nếu instance A bị `kill -9`, không ai chạy `SREM`; `sockA` nằm mãi trong Set và Alice "online ảo" vĩnh viễn. Key heartbeat có TTL: không ai gia hạn thì tự biến mất sau 60s; lần đọc/ghi sau thấy `sockA` không còn heartbeat → loại khỏi Set. Tóm lại: **Set = ai được tính; heartbeat = người đó còn sống không.**

---

## 2. Bức tranh tổng thể

```
                    ┌─────────────── Load Balancer (chỉ cần WebSocket upgrade) ───────────────┐
                    │                                                                          │
              ┌─────▼──────┐                                                            ┌──────▼─────┐
 Alice ──ws──►│ Instance A │                                                            │ Instance B │◄──ws── Bob
              │ Gateway    │                                                            │ Gateway    │
              └─────┬──────┘                                                            └──────┬─────┘
                    │  emit('message:new') ──► adapter ──PUBLISH──┐        ┌──SUBSCRIBE──► adapter
                    │                                              ▼        ▼                  │
                    │                                         ┌──────────────────┐             │
                    └────── ticket / presence (lệnh thường) ─►│      Redis       │◄────────────┘
                                                              │ ws:ticket:*      │
                                                              │ presence:user:*  │
                                                              │ presence:socket:*│
                                                              └──────────────────┘
                              Postgres (chung): User, Room, RoomMember, Message
```

**Cây thư mục — những file Phase 3 thêm/sửa** (`web/` chỉ liệt kê phần đổi):

```
docker-compose.yml                      # + service redis
scripts/test-infra.sh                   # MỚI: dựng Postgres + Redis native (không cần Docker)
src/main.ts                             # gắn RedisIoAdapter + enableShutdownHooks
src/app.module.ts                       # + RedisModule
src/redis/
  redis.constants.ts                    # token REDIS
  redis.module.ts                       # 1 client ioredis dùng chung, đóng êm khi tắt
  redis-io.adapter.ts                   # Socket.IO adapter qua Redis pub/sub
src/realtime/
  ws-ticket.service.ts                  # ticket trong Redis (SET EX + GETDEL)
  presence.service.ts                   # presence Set + heartbeat, thao tác bằng Lua
  presence.controller.ts                # GET /rooms/:roomId/presence
  events.gateway.ts                     # + presence hooks, heartbeat timer, shutdown
  realtime.module.ts
src/rooms/rooms.service.ts              # + listMemberIds, listRoomIdsOf
test/
  redis-cleanup.ts  helpers.ts  instance.ts      # hạ tầng test (instance.ts = khởi động cả app thật)
web/app/api/rooms/[roomId]/presence/route.ts     # proxy BFF
web/app/chat/chat-client.tsx                     # websocket-only + "Online now"
web/middleware.ts                                # làm mới access token trước khi render /chat
```

**Nhịp TDD của plan:** Task 1 là hạ tầng (không có logic để test trước). Task 2–8 mỗi task viết test **trước** rồi mới code (RED → GREEN). Task 9 là nối dây production (`main.ts`, web) — không có test tự động, kiểm bằng typecheck và smoke test ở Task 12. Task 10 và 11 là hai bản vá phát sinh sau review/chạy thật (thành task riêng đúng như thứ tự lịch sử). Task 12 nghiệm thu.

---

## 3. Quy ước & ràng buộc (không được phá)

- **I/O thật, không mock:** Postgres thật, Redis thật, Socket.IO client thật. Test đa instance chạy **hai app Nest thật trong cùng một tiến trình test** (cổng ngẫu nhiên, chung một Postgres + một Redis) — mô phỏng sát hai server sau LB mà không cần điều phối nhiều tiến trình.
- **Redis test luôn là database số 1** (`redis://localhost:6379/1`); `cleanRedis` **từ chối** chạy nếu trỏ vào database 0 (nơi dev ghi dữ liệu thật). `flushdb` xoá sạch, nên cần lan can này.
- **Jest chạy tuần tự** (`maxWorkers: 1`, từ Phase 1): mọi spec dùng chung một Postgres và một Redis test.
- **Event format:** `presence:update` có payload `{ userId: string, online: boolean }`, chỉ phát khi **chuyển trạng thái**, tới mọi phòng mà user là **thành viên**.
- **Ticket:** key `ws:ticket:{ticket}`, TTL 30s, dùng **một lần** (`GETDEL`).
- **Presence:** key `presence:user:{userId}` (Set) và `presence:socket:{socketId}` (heartbeat, TTL 60s); chỉ thay đổi qua Lua script (nguyên tử).
- **WebSocket-only:** server (`transports: ['websocket']`) và mọi client (web, test) đều không dùng long-polling.
- Code, tên file, lệnh và comment trong code viết tiếng Anh ngắn gọn; giải thích bằng tiếng Việt.
- **Không** thêm dòng `Co-Authored-By` vào commit khi làm theo plan này.

---

## 4. Chuẩn bị môi trường

### 4.1 Công cụ

| Công cụ | Phiên bản | Ghi chú |
|---|---|---|
| Node.js | **20 LTS trở lên** (plan được replay trên Node 22) | |
| npm | 10.x | |
| PostgreSQL | **16** | Hai database riêng `chat_dev`, `chat_test` (như Phase 1) |
| Redis | **≥ 6.2** (plan dùng 7) | `GETDEL` chỉ có từ 6.2 |
| git | bất kỳ | Mỗi task kết thúc bằng một commit |

Bạn đang đứng ở **thư mục gốc repo, tại commit nền `9fbe2bc`** (cuối Phase 2). Mọi lệnh chạy từ thư mục gốc.

```bash run
node -e 'const [major] = process.versions.node.split(".").map(Number); if (major < 20) { console.error("need Node >= 20, got " + process.version); process.exit(1); }'
npm --version
git log -1 --format='base commit: %h %s'
```

### 4.2 Hạ tầng — hai đường

**Đường A — Docker (minh hoạ, máy của bạn nếu có Docker).** Phase 3 thêm service `redis` vào `docker-compose.yml` (Task 1). Sau đó:

```bash
docker compose up -d postgres-dev postgres-test redis
docker compose ps    # ba container phải running: Postgres dev 5434, Postgres test 5433, Redis 6379
```

`.env` / `.env.test` cho đường Docker (cổng 5434 / 5433, Redis 6379):

```bash
# .env
DATABASE_URL="postgresql://postgres:postgres@localhost:5434/chat_dev"
JWT_SECRET="dev-secret-change-me"
PORT=3000
REDIS_URL="redis://localhost:6379/0"

# .env.test
DATABASE_URL="postgresql://postgres:postgres@localhost:5433/chat_test"
JWT_SECRET="test-secret"
REDIS_URL="redis://localhost:6379/1"
```

**Đường B — native, không cần Docker (đường replay chạy thật).** Postgres 16 ở cổng 5432 với user/password `postgres`/`postgres`; hai database trên cùng server. **Redis** sẽ do `scripts/test-infra.sh` dựng ở Task 1, nên lúc này chưa cần.

Lệnh dưới **đặt lại hai database về trạng thái sạch** (xoá rồi tạo lại). Lý do: bước tiếp theo áp migration của Phase 1 bằng `prisma migrate deploy`; nếu database còn sót các migration của một nhánh/phase khác (ví dụ migration của Phase 4 đã chạy dở), Prisma dừng với lỗi `P3009` (*found failed migrations*) và không áp thêm gì. Hai database này chỉ chứa dữ liệu thử nên xoá là an toàn — **đừng chạy lệnh này nếu bạn để dữ liệu quan trọng trong `chat_dev`**.

```bash run match="chat_test"
pg_isready -h localhost -p 5432
for db in chat_dev chat_test; do
  su postgres -c "psql -p 5432 -qAtc \"DROP DATABASE IF EXISTS $db WITH (FORCE)\""
  su postgres -c "createdb -p 5432 $db"
done
su postgres -c "psql -p 5432 -Atc \"select datname from pg_database where datname in ('chat_dev','chat_test') order by 1\""
```

> Không có quyền `su postgres`? Dùng `psql "postgresql://postgres:postgres@localhost:5432/postgres" -c 'CREATE DATABASE chat_dev'` (và `chat_test`).

### 4.3 File môi trường (đường native)

`.env` và `.env.test` bị git bỏ qua nên không có trong repo ở commit nền; ghi lại như dưới (Task 1 sẽ thêm `REDIS_URL`).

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

### 4.4 Dependency của các project đã có và kiểm tra nền

Hai project đã có từ các phase trước: gốc repo (NestJS) và `web/` (Next.js). Dùng `npm ci` (đúng phiên bản trong lockfile của commit nền), sinh Prisma client, áp migration lên cả hai database, rồi chạy bộ test của Phase 2 để chắc chắn bạn xuất phát từ trạng thái **xanh**.

```bash run timeout=900
npm ci
npx prisma generate
npx prisma migrate deploy
npm run prisma:migrate:test
(cd web && npm ci)
```

```bash run timeout=900 match="Tests:\s+39 passed"
npx tsc --noEmit
npx jest
```

---

## Task 1: Dependency và hạ tầng test (Redis + native)

**Mục tiêu.** Cài `ioredis` và `@socket.io/redis-adapter`, thêm Redis vào hạ tầng (cả Docker lẫn native), và viết ba hàm hỗ trợ test (`cleanRedis`, `connectSocket`/`emitWithAck`/`waitFor`/`sleep`). **Vì sao ở lúc này:** mọi task sau cần Redis chạy được và cần những hàm test này; chưa có logic nên chưa có gì để TDD.

**File:** Sửa `package.json`, `docker-compose.yml`, `.gitignore`, `test/jest.env.ts`; Tạo `scripts/test-infra.sh`, `test/redis-cleanup.ts`, `test/helpers.ts`; ghi lại `.env`, `.env.test` (không commit).

**Hợp đồng tạo ra:** `cleanRedis(redis)`; `connectSocket(url, ticket)`, `emitWithAck<T>(socket, event, payload?)`, `waitFor(fn, timeoutMs?, intervalMs?)`, `sleep(ms)`; biến môi trường `REDIS_URL` (mặc định trong test `redis://localhost:6379/1`); lệnh `./scripts/test-infra.sh` dựng Postgres + Redis native.

### Bước 1 — `package.json`: thêm hai dependency, ghim phiên bản chính xác

Ở commit nền, `package.json` còn dùng khoảng `^`. Từ phase này ta **ghim chính xác** toàn bộ (số lấy từ lockfile của commit cuối phase) để người làm sau nhận đúng các bản đã kiểm chứng.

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
    "@socket.io/redis-adapter": "8.3.0",
    "bcrypt": "5.1.1",
    "class-transformer": "0.5.1",
    "class-validator": "0.14.4",
    "ioredis": "6.0.0",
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

1. *Nghĩa là gì:* hai dependency mới là `ioredis` (client Redis) và `@socket.io/redis-adapter` (adapter Socket.IO đi qua Redis pub/sub). Phần còn lại giữ nguyên, chỉ khác là mọi số đã được ghim.
2. *Vì sao cần:* `ioredis` là cổng nói chuyện với Redis cho ticket, presence và là nền của adapter; adapter là thứ làm `server.to(room).emit()` đi xuyên instance.
3. *Vì sao chọn cách này:* adapter hỗ trợ cả `node-redis` lẫn `ioredis`. Ta chọn `ioredis` vì phổ biến trong hệ Nest và có `defineCommand` (đăng ký Lua script thành một method của client) — dùng ở Task 4. Adapter `@socket.io/redis-adapter` (pub/sub) là loại đơn giản nhất, đủ cho một Redis; loại `redis-streams-adapter` nặng hơn, còn "sharded adapter" cần Redis Cluster.
4. *Hoạt động thế nào:* `npm install` đọc file này, tải đúng các bản trên và cập nhật `package-lock.json` (bạn **nên commit** nó).

> **Phiên bản ioredis.** `ioredis` đã ra bản **6.0.0** (plan cũ viết khoảng `^6.0.0`). Bản này mới hơn kiến thức thông thường về ioredis 5 nên các điểm sau đã được kiểm lại bằng cách chạy thật chứ không đoán: `getdel`, `defineCommand`, `duplicate()`, `pipeline` gọi được lệnh tuỳ biến đều có trong 6.0.0; còn hành vi **`quit()` resolve trước khi socket thật sự đóng** là một khác biệt gây lỗi — xem hộp lỗi ở Task 2. Nếu bạn nâng/hạ phiên bản, chạy lại toàn bộ test trước khi tin.

```bash run timeout=900
npm install
npm ls ioredis @socket.io/redis-adapter socket.io
```

> **Một dòng đáng chú ý trong `npm ls`:** bạn sẽ thấy `socket.io` xuất hiện **hai bản** — `socket.io@4.8.4` ở gốc và một bản `4.8.1` nằm riêng trong `node_modules/@nestjs/platform-socket.io/`. Lý do: `@nestjs/platform-socket.io@10.4.22` ghim cứng `socket.io@4.8.1` cho chính nó, còn `package.json` của ta khai `socket.io` riêng. Điều này **vô hại** với code của ta: server Socket.IO thật sự chạy là bản 4.8.1 do Nest tạo (`IoAdapter.createIOServer` trả về `any` nên TypeScript không phàn nàn), còn bản 4.8.4 ở gốc chỉ cung cấp *kiểu* (`Server`, `Socket`) và `socket.io-client` cho test. Vì thế ở Task 2 ta ép kiểu `as Server` để có type — đây là chủ ý, không phải lỗi. (Muốn gộp về một bản, bạn có thể bỏ `socket.io` khỏi dependency trực tiếp, nhưng phase này giữ nguyên như commit thật.)

### Bước 2 — Hạ tầng Docker và native

**Đường Docker** — thêm service `redis` vào `docker-compose.yml`:

**Sửa file** `docker-compose.yml`:

```edit file=docker-compose.yml
<<<<<<< SEARCH
      - "5433:5432"
    volumes:
      - pgdata_test:/var/lib/postgresql/data
volumes:
  pgdata_dev:
  pgdata_test:
=======
      - "5433:5432"
    volumes:
      - pgdata_test:/var/lib/postgresql/data
  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
volumes:
  pgdata_dev:
  pgdata_test:
>>>>>>> REPLACE
```

Redis 7 (`redis:7-alpine`) thoả yêu cầu ≥ 6.2 của `GETDEL`. Cổng host 6379 (mặc định của Redis). Không cần volume: dữ liệu Redis ở đây (ticket, presence) vốn tạm thời.

**Đường native** — script dựng Postgres + Redis khi **không có Docker** (môi trường CI/cloud). Nó **idempotent**: chỉ khởi động service khi `pg_isready`/`redis-cli ping` thất bại, tạo `chat_dev`/`chat_test` nếu thiếu, và tạo `.env.test` nếu chưa có.

**Tạo file** `scripts/test-infra.sh`:

```bash file=scripts/test-infra.sh exec
#!/usr/bin/env bash
# Start native Postgres + Redis for tests when Docker is unavailable.
# Idempotent. Creates .env.test if missing. Usage: ./scripts/test-infra.sh
set -euo pipefail

PG_PORT="${PG_PORT:-5432}"
REDIS_PORT="${REDIS_PORT:-6379}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

if ! pg_isready -q -p "$PG_PORT"; then
  service postgresql start >/dev/null 2>&1 || pg_ctlcluster "$(ls /usr/lib/postgresql | tail -1)" main start
  for _ in $(seq 1 20); do pg_isready -q -p "$PG_PORT" && break; sleep 0.5; done
fi

su postgres -c "psql -p $PG_PORT -qtc \"ALTER USER postgres PASSWORD 'postgres'\"" >/dev/null
for db in chat_dev chat_test; do
  su postgres -c "psql -p $PG_PORT -tAc \"SELECT 1 FROM pg_database WHERE datname='$db'\"" | grep -q 1 \
    || su postgres -c "createdb -p $PG_PORT $db"
done

if ! redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1; then
  redis-server --port "$REDIS_PORT" --daemonize yes --save "" --dir /tmp >/dev/null
  for _ in $(seq 1 20); do redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1 && break; sleep 0.25; done
fi

if [ ! -f "$ROOT/.env.test" ]; then
  cat > "$ROOT/.env.test" <<ENV
DATABASE_URL="postgresql://postgres:postgres@localhost:${PG_PORT}/chat_test"
JWT_SECRET="test-secret"
REDIS_URL="redis://localhost:${REDIS_PORT}/1"
ENV
fi

echo "postgres:${PG_PORT} redis:${REDIS_PORT} ready"
```

1. *Nghĩa là gì:* một script bash `set -euo pipefail` chạy được nhiều lần liên tiếp mà không đổi gì nếu hạ tầng đã lên.
2. *Vì sao cần:* không phải máy nào cũng có Docker; script cho cùng kết quả (Postgres 16 + Redis) trực tiếp trên Linux.
3. *Vì sao chọn cách này:* idempotent để dùng được cả "lần đầu" lẫn "chạy lại cho chắc" mà không lo; mật khẩu `postgres` được đặt để khớp `DATABASE_URL`.
4. *Hoạt động thế nào:* kiểm Postgres → (nếu chưa lên) khởi động → đặt mật khẩu và tạo hai DB → kiểm Redis → (nếu chưa lên) khởi động `redis-server` → tạo `.env.test` nếu thiếu → in `postgres:… redis:… ready`.

#### ⚠ Lỗi hay gặp: Redis tự ghi `dump.rdb` vào thư mục repo

- **Triệu chứng.** Sau vài lần chạy test, `git status` hiện một file lạ `dump.rdb` (nhị phân) ở gốc repo. Nếu bạn `git add -A` mà không để ý, nó bị commit.
- **Nguyên nhân gốc.** Phiên bản đầu của script khởi động Redis bằng `redis-server --port … --daemonize yes` và **không nói gì thêm**. Redis mặc định bật *snapshot* (`save 3600 1 300 100 60 10000`) và ghi `dump.rdb` vào **thư mục làm việc hiện tại** — tức gốc repo vì script được chạy từ đó. Nguồn: commit `6e87218` ("keep Redis dump out of the repo (ignore dump.rdb, no persistence in test infra)").
- **Các phương án.**
  - **A. Chỉ thêm `dump.rdb` vào `.gitignore`.** Một dòng, nhưng Redis vẫn ghi file rác và còn nạp lại dữ liệu cũ khi khởi động lần sau (test khởi đầu không sạch).
  - **B. Tắt snapshot và đổi thư mục làm việc của Redis:** `--save "" --dir /tmp`. Redis test là dữ liệu bỏ đi; không ghi gì vào repo và không nạp lại gì.
  - **C. Chạy Redis với `--appendonly no` và `--dir` tuỳ ý, không đụng `.gitignore`.** Giống B nhưng nếu ai đó chạy `redis-server` tay vẫn đẻ file vào repo.
- **Chọn gì & vì sao.** **A + B cùng lúc.** B chữa tận gốc cho Redis do script dựng (không persistence — đúng bản chất hạ tầng test); A là lưới an toàn cho người chạy `redis-server` tay hay trên Docker mount thư mục repo.
- **Cách sửa.** Script ở trên đã chứa `--save "" --dir /tmp`; thêm `dump.rdb` vào `.gitignore` (khối `edit` ở Bước 3).
- **Cách kiểm chứng.** Mô phỏng đúng lỗi trong một thư mục tạm: khởi động Redis **không** có cờ, ghi một key, tắt (Redis lưu snapshot khi tắt) → thấy `dump.rdb` xuất hiện trong thư mục hiện hành.

```bash run match="dump.rdb"
tmp="$(mktemp -d)" && cd "$tmp"
redis-server --port 6391 --daemonize yes --pidfile "$tmp/r.pid" --logfile "$tmp/r.log" >/dev/null
for _ in $(seq 1 20); do redis-cli -p 6391 ping >/dev/null 2>&1 && break; sleep 0.25; done
redis-cli -p 6391 set k v >/dev/null
redis-cli -p 6391 shutdown save >/dev/null 2>&1 || true
sleep 0.5
ls "$tmp"
cd / && rm -rf "$tmp"
```

### Bước 3 — `.gitignore`

**Sửa file** `.gitignore`:

```edit file=.gitignore
<<<<<<< SEARCH
.claude/worktrees/
node_modules/
dist/
.env
.env.test
*.log
=======
.claude/worktrees/
.superpowers/
node_modules/
dist/
.env
.env.test
*.log
dump.rdb
>>>>>>> REPLACE
```

- `dump.rdb`: xem hộp lỗi ở trên.
- `.superpowers/`: thư mục nháp cục bộ của công cụ lập kế hoạch/ledger mà tác giả dùng (xem commit `396954f`). Không ảnh hưởng chức năng; ta giữ dòng này để cây file khớp đúng commit cuối phase.

### Bước 4 — Biến môi trường `REDIS_URL` và Redis database 1 cho test

`.env` (dev) trỏ Redis **database 0**; `.env.test` trỏ **database 1**. Redis có 16 database đánh số 0–15; tách dev/test bằng số database là cách rẻ nhất để test không đụng dữ liệu dev.

**Ghi đè file** `.env`:

```text file=.env
DATABASE_URL="postgresql://postgres:postgres@localhost:5432/chat_dev"
JWT_SECRET="dev-secret-change-me"
PORT=3000
REDIS_URL="redis://localhost:6379/0"
```

**Ghi đè file** `.env.test`:

```text file=.env.test
DATABASE_URL="postgresql://postgres:postgres@localhost:5432/chat_test"
JWT_SECRET="test-secret"
REDIS_URL="redis://localhost:6379/1"
```

`test/jest.env.ts` thêm một **lưới an toàn**: nếu ai đó quên `REDIS_URL` trong `.env.test`, test vẫn dùng database 1.

**Sửa file** `test/jest.env.ts`:

```edit file=test/jest.env.ts
<<<<<<< SEARCH
import { resolve } from 'path';

config({ path: resolve(__dirname, '../.env.test') });
=======
import { resolve } from 'path';

config({ path: resolve(__dirname, '../.env.test') });

// Tests always use Redis database 1 so they can never touch dev data in db 0.
process.env.REDIS_URL ??= 'redis://localhost:6379/1';
>>>>>>> REPLACE
```

`??=` nghĩa là "chỉ gán nếu chưa có giá trị". Lưu ý: `dotenv` (đã nạp ngay phía trên) **không ghi đè** biến đã có sẵn, nên `.env.test` vẫn thắng nếu nó khai báo `REDIS_URL`.

### Bước 5 — `cleanRedis`: lan can trước `flushdb`

**Tạo file** `test/redis-cleanup.ts`:

```typescript file=test/redis-cleanup.ts
import Redis from 'ioredis';

/** Flushes the test Redis database. Refuses to run against db 0. */
export async function cleanRedis(redis: Redis): Promise<void> {
  if ((redis.options.db ?? 0) === 0) {
    throw new Error('Refusing to flush Redis db 0; tests must use REDIS_URL with /1');
  }
  await redis.flushdb();
}
```

1. *Nghĩa là gì:* hàm xoá sạch database Redis hiện tại của client, nhưng **ném lỗi** nếu client đang trỏ vào database 0.
2. *Vì sao cần:* mỗi test phải bắt đầu từ Redis rỗng (ticket/presence còn sót làm test sau sai). Nhưng `flushdb` xoá **mọi** key của database — nếu `REDIS_URL` bị trỏ nhầm vào database 0 của dev, bạn mất sạch dữ liệu dev.
3. *Vì sao chọn cách này:* kiểm `redis.options.db` ngay trước khi xoá — một dòng `throw` rẻ hơn rất nhiều so với một vụ mất dữ liệu.
4. *Hoạt động thế nào:* `redis.options.db` là số database parse từ URL (`/1` → 1; không có `/n` → `undefined` → coi như 0).

### Bước 6 — `test/helpers.ts`

**Tạo file** `test/helpers.ts`:

```typescript file=test/helpers.ts
import { io, Socket as ClientSocket } from 'socket.io-client';

export const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

export function connectSocket(url: string, ticket: string): Promise<ClientSocket> {
  return new Promise((resolve, reject) => {
    const socket = io(url, {
      auth: { ticket },
      transports: ['websocket'],
      reconnection: false,
      forceNew: true,
    });
    socket.on('connect', () => resolve(socket));
    socket.on('connect_error', (err) => reject(err));
  });
}

export function emitWithAck<T>(socket: ClientSocket, event: string, payload?: unknown): Promise<T> {
  return new Promise((resolve) => socket.emit(event, payload, resolve));
}

/** Polls until fn() is truthy; throws on timeout. */
export async function waitFor(
  fn: () => boolean | Promise<boolean>,
  timeoutMs = 3000,
  intervalMs = 25,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return;
    await sleep(intervalMs);
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}
```

| Hàm | Làm gì | Vì sao cần |
|---|---|---|
| `connectSocket(url, ticket)` | Tạo client Socket.IO, resolve khi `connect`, reject khi `connect_error` | `forceNew` + `reconnection: false` + `transports: ['websocket']`: mỗi test một kết nối sạch, không tự nối lại làm nhiễu, khớp server websocket-only |
| `emitWithAck` | Bọc `emit` + callback thành Promise | Dùng được `await` |
| `waitFor(fn, timeout)` | Poll mỗi 25ms đến khi `fn()` đúng | Test bất đồng bộ **không dùng `sleep` cứng** để chờ một điều kiện sẽ xảy ra — nhanh hơn và ít flaky hơn |
| `sleep` | Chờ cố định | Chỉ dùng khi **chứng minh điều gì KHÔNG xảy ra** (ví dụ "không có event thứ hai") hoặc khi test thật sự phụ thuộc thời gian (TTL) |

### Bước 7 — Chạy hạ tầng, kiểm tra không vỡ gì

```bash run match="redis:6379 ready"
./scripts/test-infra.sh
```

```bash run timeout=900 match="Tests:\s+39 passed"
npx tsc --noEmit
npx jest
```

### Bước 8 — Commit

```bash run
git add -A && git commit -qm "chore: add ioredis + redis adapter deps and Redis/native test infra"
```

---

## Task 2: `RedisModule` và `RedisIoAdapter` (TDD)

**Mục tiêu.** Có **một** client ioredis dùng chung cho cả app (`REDIS`), đóng êm khi tắt app; và một Socket.IO adapter đi qua Redis pub/sub để `server.to(room).emit()` ở instance A tới được client đang nối vào instance B. **Vì sao ở lúc này:** Task 1 đã có Redis và `ioredis`; ticket (Task 3), presence (Task 4) và adapter đều dùng chung client này.

**File:** Tạo `src/redis/redis.constants.ts`, `src/redis/redis.module.ts`, `src/redis/redis-io.adapter.ts`, `src/redis/redis.module.spec.ts`, `src/redis/redis-io.adapter.spec.ts`.

**Hợp đồng tạo ra:**
- `REDIS` — `Symbol` làm token để Nest inject client ioredis.
- `RedisModule` — `@Global()`, đọc `process.env.REDIS_URL` (mặc định `redis://localhost:6379`), `export` token `REDIS`, đóng kết nối khi app tắt.
- `new RedisIoAdapter(app, redis)` — kế thừa `IoAdapter`; `createIOServer` gắn Redis adapter; `dispose()` đóng hai kết nối pub/sub (Nest tự gọi khi `app.close()`).

### Bước 1 — Viết test trước (RED)

Hai file test:

1. `redis.module.spec.ts`: module cung cấp một client **đã kết nối** (`ping` → `PONG`), và **sau khi đóng app thì client ở trạng thái `end`**.
2. `redis-io.adapter.spec.ts`: dựng hai app Nest nhỏ chỉ có một gateway giả (`EchoGateway`: `join` vào room, `say` phát `said` tới room). Test chính: client nối vào A, client nối vào B, cả hai `join`; `say` ở A → client B nhận được. Kèm một test **đối chứng (control)**: *không* gắn adapter thì client B **không** nhận (chờ 300ms).

Test đối chứng là phần đáng chú ý nhất: nó chứng minh test "có adapter" xanh **vì adapter**, chứ không phải ngẫu nhiên (ví dụ hai app vô tình dùng chung một server). Đây là cách kiểm tra "tính năng này thật sự có tác dụng".

**Tạo file** `src/redis/redis.module.spec.ts`:

```typescript file=src/redis/redis.module.spec.ts
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';

describe('RedisModule', () => {
  it('provides a connected ioredis client', async () => {
    const moduleRef = await Test.createTestingModule({ imports: [RedisModule] }).compile();
    const redis = moduleRef.get<Redis>(REDIS);

    expect(await redis.ping()).toBe('PONG');

    await moduleRef.close();
  });

  it('closes the connection on application shutdown', async () => {
    const moduleRef = await Test.createTestingModule({ imports: [RedisModule] }).compile();
    const redis = moduleRef.get<Redis>(REDIS);
    await redis.ping();

    await moduleRef.close();

    expect(redis.status).toBe('end');
  });
});
```

**Tạo file** `src/redis/redis-io.adapter.spec.ts`:

```typescript file=src/redis/redis-io.adapter.spec.ts
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import {
  ConnectedSocket,
  SubscribeMessage,
  WebSocketGateway,
  WebSocketServer,
} from '@nestjs/websockets';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { Server, Socket } from 'socket.io';
import { io, Socket as ClientSocket } from 'socket.io-client';
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';
import { RedisIoAdapter } from './redis-io.adapter';
import { sleep } from '../../test/helpers';

@WebSocketGateway({ transports: ['websocket'] })
class EchoGateway {
  @WebSocketServer()
  server!: Server;

  @SubscribeMessage('join')
  async join(@ConnectedSocket() client: Socket) {
    await client.join('room');
    return { ok: true };
  }

  @SubscribeMessage('say')
  say() {
    this.server.to('room').emit('said', 'hello');
    return { ok: true };
  }
}

async function boot(useAdapter: boolean) {
  const moduleRef = await Test.createTestingModule({
    imports: [RedisModule],
    providers: [EchoGateway],
  }).compile();
  const app = moduleRef.createNestApplication();
  if (useAdapter) {
    app.useWebSocketAdapter(new RedisIoAdapter(app, moduleRef.get<Redis>(REDIS)));
  }
  await app.listen(0);
  const port = (app.getHttpServer().address() as AddressInfo).port;
  return { app, url: `http://localhost:${port}` };
}

function connect(url: string): Promise<ClientSocket> {
  return new Promise((resolve, reject) => {
    const socket = io(url, { transports: ['websocket'], forceNew: true, reconnection: false });
    socket.on('connect', () => resolve(socket));
    socket.on('connect_error', reject);
  });
}

describe('RedisIoAdapter', () => {
  const apps: INestApplication[] = [];
  const clients: ClientSocket[] = [];

  afterEach(async () => {
    clients.splice(0).forEach((c) => c.disconnect());
    await Promise.all(apps.splice(0).map((a) => a.close()));
  });

  it('delivers a room broadcast emitted on instance A to a client on instance B', async () => {
    const a = await boot(true);
    const b = await boot(true);
    apps.push(a.app, b.app);
    const ca = await connect(a.url);
    const cb = await connect(b.url);
    clients.push(ca, cb);
    await ca.emitWithAck('join');
    await cb.emitWithAck('join');

    const received = new Promise<string>((resolve) => cb.once('said', resolve));
    await ca.emitWithAck('say');

    expect(await received).toBe('hello');
  });

  it('control: without the adapter a broadcast does NOT cross instances', async () => {
    const a = await boot(false);
    const b = await boot(false);
    apps.push(a.app, b.app);
    const ca = await connect(a.url);
    const cb = await connect(b.url);
    clients.push(ca, cb);
    await ca.emitWithAck('join');
    await cb.emitWithAck('join');

    let receivedOnB = false;
    cb.on('said', () => {
      receivedOnB = true;
    });
    await ca.emitWithAck('say');
    await sleep(300);

    expect(receivedOnB).toBe(false);
  });
});
```

```bash run expect=fail match="Cannot find module"
npx jest src/redis
```

**Vì sao đỏ.** Cả hai spec import `./redis.module`, `./redis.constants`, `./redis-io.adapter` — những file chưa tồn tại. TypeScript báo `TS2307: Cannot find module './redis.module'…`. Đây là cái đỏ **đúng lý do** (thiếu code), không phải đỏ vì test sai.

### Bước 2 — Viết code (GREEN), lần thử đầu

Token trước:

**Tạo file** `src/redis/redis.constants.ts`:

```typescript file=src/redis/redis.constants.ts
export const REDIS = Symbol('REDIS');
```

Dùng `Symbol` thay vì class vì `Redis` (ioredis) không phải provider của Nest; `Symbol` đảm bảo token không trùng tên với token khác.

Bây giờ là `RedisModule`. Đây là bản mà **plan cũ viết** — nhìn có vẻ hoàn toàn đúng ("đóng kết nối khi tắt app = gọi `quit()`"):

**Tạo file** `src/redis/redis.module.ts`:

```typescript file=src/redis/redis.module.ts
import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { REDIS } from './redis.constants';

@Global()
@Module({
  providers: [
    {
      provide: REDIS,
      useFactory: (): Redis =>
        new Redis(process.env.REDIS_URL ?? 'redis://localhost:6379', {
          maxRetriesPerRequest: 3,
        }),
    },
  ],
  exports: [REDIS],
})
export class RedisModule implements OnApplicationShutdown {
  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  async onApplicationShutdown(): Promise<void> {
    await this.redis.quit();
  }
}
```

Giải thích:

1. *Nghĩa là gì:* `@Global()` + `exports: [REDIS]` → module nào cũng `@Inject(REDIS)` được mà không phải import lại. Factory tạo **một** client duy nhất.
2. *Vì sao `maxRetriesPerRequest: 3`:* khi Redis sập, lệnh **báo lỗi sau 3 lần thử** thay vì treo vô hạn (mặc định ioredis thử lại mãi → request treo, rất khó phát hiện).
3. *Vì sao `quit()` mà không `disconnect()`:* `quit()` gửi lệnh `QUIT` và đóng **êm** (chờ các lệnh đang bay xong); `disconnect()` cắt ngang.
4. *Hoạt động thế nào:* khi `app.close()` (hoặc SIGTERM nếu bật shutdown hooks), Nest gọi `onApplicationShutdown` của module.

Rồi adapter:

**Tạo file** `src/redis/redis-io.adapter.ts`:

```typescript file=src/redis/redis-io.adapter.ts
import { INestApplicationContext } from '@nestjs/common';
import { IoAdapter } from '@nestjs/platform-socket.io';
import { createAdapter } from '@socket.io/redis-adapter';
import Redis from 'ioredis';
import { Server, ServerOptions } from 'socket.io';

/**
 * Socket.IO adapter backed by Redis pub/sub so that `server.to(room).emit()`
 * reaches sockets connected to any instance. pub/sub need their own
 * connections (a subscriber-mode connection cannot run normal commands).
 */
export class RedisIoAdapter extends IoAdapter {
  private readonly clients: Redis[] = [];

  constructor(
    app: INestApplicationContext,
    private readonly redis: Redis,
  ) {
    super(app);
  }

  createIOServer(port: number, options?: ServerOptions): Server {
    const server = super.createIOServer(port, options) as Server;
    const pub = this.redis.duplicate();
    const sub = this.redis.duplicate();
    this.clients.push(pub, sub);
    server.adapter(createAdapter(pub, sub));
    return server;
  }

  /** Called by Nest's SocketModule.close() after the servers are closed. */
  async dispose(): Promise<void> {
    await Promise.all(this.clients.splice(0).map((c) => c.quit().catch(() => undefined)));
  }
}
```

1. *Nghĩa là gì:* thay "bộ phân phối trong RAM" của Socket.IO bằng bộ phân phối qua Redis. `server.to(room).emit(...)` ở A → adapter `PUBLISH` lên Redis → adapter ở B nhận → B phát cho socket **local** của B trong room đó.
2. *Vì sao `duplicate()` hai lần:* một kết nối Redis đã `SUBSCRIBE` rơi vào *subscriber mode* — **không chạy được lệnh thường** nữa. Nên cần ba kết nối riêng: client gốc (SET/GET/Lua), `pub` (publish) và `sub` (subscribe). `duplicate()` tạo kết nối mới với cùng cấu hình.
3. *Vì sao có `dispose()`:* hai kết nối do adapter tự tạo, Nest không biết để đóng. Không `quit()` chúng thì Jest báo "open handle" và process không thoát. Nest gọi `dispose()` tự động khi `app.close()` (xem `SocketModule.close()`), sau khi đã đóng các server.
4. *Vì sao `as Server`:* `IoAdapter.createIOServer` trả `any`; ép về `Server` để có type. (Xem ghi chú về hai bản `socket.io` ở Task 1 — vô hại.)
5. *Hệ quả quan trọng:* code gateway `this.server.to(roomId).emit('message:new', …)` **không phải sửa gì**. `socket.join/leave` vẫn là local (mỗi instance chỉ biết socket của mình); adapter lo phần liên-instance.

Chạy test với `RedisModule` bản trên:

```bash run expect=fail match="Received: .ready"
npx jest src/redis
```

#### ⚠ Lỗi hay gặp: `redis.quit()` xong nhưng kết nối chưa thật sự đóng

- **Triệu chứng.** Ba test xanh, riêng một test đỏ:

  ```
  ● RedisModule › closes the connection on application shutdown
    expect(received).toBe(expected) // Object.is equality
    Expected: "end"
    Received: "ready"
  ```

  Ngoài đời, lỗi này thể hiện kín đáo hơn: process thoát chậm, hoặc Jest báo "open handle" vì socket Redis vẫn còn mở ngay sau khi `app.close()` trả về.
- **Nguyên nhân gốc.** Với ioredis 6, `quit()` trả Promise **resolve ngay khi nhận được `+OK` từ Redis** — tức là lúc server *đồng ý* đóng — chứ không phải lúc socket TCP đã thật sự đóng. Ledger của tác giả đo được: ngay sau `await redis.quit()`, `redis.status` vẫn là `ready`; khoảng 50ms sau mới thành `end`. Plan cũ giả định "`quit()` resolve = đã đóng xong" nên mã nguyên văn của nó **không qua nổi test của chính nó** (ledger ghi: "the plan's verbatim code failed its own test"). Đối tượng cần chờ là sự kiện `end` của client.
- **Các phương án.**
  - **A. Chờ sự kiện `end`:** đăng ký `once('end')` **trước** khi gọi `quit()`, rồi `await` cả hai. Chính xác, không đoán thời gian. Phải đăng ký *trước* để không lỡ sự kiện nếu `end` bắn rất nhanh.
  - **B. `sleep(100)` sau `quit()`.** Một dòng, nhưng là phỏng đoán thời gian: máy chậm thì vẫn lỗi, máy nhanh thì chờ thừa.
  - **C. Dùng `disconnect()` thay `quit()`.** Đóng ngay, đồng bộ hơn, nhưng cắt ngang các lệnh đang bay (ví dụ lệnh dọn presence ở Task 7 vừa gửi) — mất tính "đóng êm".
  - **D. Chỉ bỏ khẳng định `status === 'end'` khỏi test.** Làm test xanh bằng cách bỏ kiểm tra — che lỗi chứ không sửa.
- **Chọn gì & vì sao.** **A.** Chờ đúng sự kiện mà ta thật sự quan tâm ("kết nối đã đóng"), vẫn giữ `quit()` êm. Cũng thêm `if (this.redis.status === 'end') return;` để gọi `onApplicationShutdown` lần hai (hoặc khi client đã đóng) không treo mãi chờ một sự kiện không bao giờ tới.
- **Cách sửa.**

**Sửa file** `src/redis/redis.module.ts`:

```edit file=src/redis/redis.module.ts
<<<<<<< SEARCH
  async onApplicationShutdown(): Promise<void> {
    await this.redis.quit();
  }
=======
  async onApplicationShutdown(): Promise<void> {
    if (this.redis.status === 'end') return;
    const ended = new Promise<void>((resolve) => this.redis.once('end', () => resolve()));
    await this.redis.quit();
    // quit() resolves on the +OK reply, before the socket is actually closed.
    await ended;
  }
>>>>>>> REPLACE
```

- **Cách kiểm chứng.** Test `closes the connection on application shutdown` (đỏ ở trên) chuyển xanh.

```bash run match="Tests:\s+4 passed"
npx jest src/redis && npx tsc --noEmit
```

Cả **4** test xanh: 2 của `RedisModule` + 2 của adapter (có adapter / đối chứng không adapter).

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add RedisModule and RedisIoAdapter (multi-instance Socket.IO)"
```

> **Thời gian trong test adapter.** Test đối chứng dùng `sleep(300)` thật để *chứng minh điều KHÔNG xảy ra* ("B không nhận event"). 300ms là đủ cho một round-trip Redis trên máy cục bộ; nếu bạn chạy qua mạng chậm, tăng giá trị này — còn test dương (có adapter) dùng `Promise` chờ sự kiện thật nên không phụ thuộc thời gian.

---

## Task 3: Ticket WebSocket chuyển sang Redis + transport chỉ `websocket` (TDD)

**Mục tiêu.** `WsTicketService` lưu ticket trong **Redis** (`SET … EX` + `GETDEL`) thay vì `Map` trong RAM, để ticket cấp ở instance A dùng được ở instance B, đúng **một lần**. Đồng thời gateway chỉ nhận transport `websocket` (không long-polling). **Vì sao ở lúc này:** Task 2 đã có client `REDIS`; chưa sửa ticket thì hai instance không thể cùng tồn tại (B không biết ticket của A).

**File:** Sửa `src/realtime/ws-ticket.service.ts` (+ `.spec.ts`), `src/realtime/events.gateway.ts` (+ `.spec.ts`), `src/auth/auth.controller.ts` (+ `.spec.ts`), `src/app.module.ts`.

**Hợp đồng:** `new WsTicketService(redis)`; `issue(userId, ttlSec = 30): Promise<string>` ghi `ws:ticket:{ticket}` = `userId` với TTL; `consume(ticket): Promise<string | null>` dùng `GETDEL` (đọc và xoá trong một lệnh). `@WebSocketGateway({ cors: true, transports: ['websocket'] })`. `AppModule` import `RedisModule`.

### Bước 1 — Viết test trước (RED)

Bản test mới của `WsTicketService` chạy trên **Redis thật** (database 1, xoá sạch trước mỗi case). So với bản dùng `Map` ở Phase 2:

- bỏ test "hết hạn" kiểu `issue('user-1', -1)` (TTL âm) — Redis từ chối TTL không hợp lệ; thay bằng test **hết hạn thật**: `issue('user-1', 1)` rồi `sleep(1200)` (TTL 1 giây + 200ms dư, vì Redis đếm hết hạn theo giây) → `consume` trả `null`;
- thêm test `sets a 30 second TTL by default` (đọc `redis.ttl` ∈ (25, 30]);
- thêm test **tranh chấp**: hai `consume` cùng lúc trên cùng một ticket → đúng một bên nhận `user-1`, bên kia `null`.

**Ghi đè file** `src/realtime/ws-ticket.service.spec.ts`:

```typescript file=src/realtime/ws-ticket.service.spec.ts
import Redis from 'ioredis';
import { WsTicketService } from './ws-ticket.service';
import { cleanRedis } from '../../test/redis-cleanup';
import { sleep } from '../../test/helpers';

describe('WsTicketService (Redis)', () => {
  let redis: Redis;
  let service: WsTicketService;

  beforeAll(() => {
    redis = new Redis(process.env.REDIS_URL!);
    service = new WsTicketService(redis);
  });

  afterAll(async () => {
    await redis.quit();
  });

  beforeEach(async () => {
    await cleanRedis(redis);
  });

  it('issues a different ticket each time', async () => {
    const a = await service.issue('user-1');
    const b = await service.issue('user-1');
    expect(a).not.toBe(b);
  });

  it('consumes a freshly issued ticket and returns the userId', async () => {
    const ticket = await service.issue('user-1');
    expect(await service.consume(ticket)).toBe('user-1');
  });

  it('returns null when consuming the same ticket twice (one-time use)', async () => {
    const ticket = await service.issue('user-1');
    await service.consume(ticket);
    expect(await service.consume(ticket)).toBeNull();
  });

  it('returns null for an unknown ticket', async () => {
    expect(await service.consume('does-not-exist')).toBeNull();
  });

  it('returns null for an expired ticket (Redis TTL)', async () => {
    const ticket = await service.issue('user-1', 1);
    await sleep(1200);
    expect(await service.consume(ticket)).toBeNull();
  });

  it('sets a 30 second TTL by default', async () => {
    const ticket = await service.issue('user-1');
    const ttl = await redis.ttl(`ws:ticket:${ticket}`);
    expect(ttl).toBeGreaterThan(25);
    expect(ttl).toBeLessThanOrEqual(30);
  });

  it('lets exactly one of two concurrent consumers win', async () => {
    const ticket = await service.issue('user-1');
    const results = await Promise.all([service.consume(ticket), service.consume(ticket)]);
    expect(results.filter((r) => r === 'user-1')).toHaveLength(1);
    expect(results.filter((r) => r === null)).toHaveLength(1);
  });
});
```

```bash run expect=fail match="TS2554"
npx jest src/realtime/ws-ticket
```

**Vì sao đỏ.** `WsTicketService` hiện chưa nhận tham số nào; TypeScript báo `TS2554: Expected 0 arguments, but got 1` ở `new WsTicketService(redis)`. Đỏ đúng lý do (chữ ký constructor chưa đổi).

### Bước 2 — Viết `WsTicketService` bằng Redis (GREEN)

**Ghi đè file** `src/realtime/ws-ticket.service.ts`:

```typescript file=src/realtime/ws-ticket.service.ts
import { Inject, Injectable } from '@nestjs/common';
import { randomBytes } from 'crypto';
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';

export const WS_TICKET_TTL_SEC = 30;

@Injectable()
export class WsTicketService {
  constructor(@Inject(REDIS) private readonly redis: Redis) {}

  async issue(userId: string, ttlSec = WS_TICKET_TTL_SEC): Promise<string> {
    const ticket = randomBytes(24).toString('hex');
    await this.redis.set(`ws:ticket:${ticket}`, userId, 'EX', ttlSec);
    return ticket;
  }

  /** One-time: GETDEL reads and deletes atomically, so only one caller can win. */
  async consume(ticket: string): Promise<string | null> {
    return this.redis.getdel(`ws:ticket:${ticket}`);
  }
}
```

1. *Nghĩa là gì:* `issue` sinh 24 byte ngẫu nhiên (**48 ký tự hex** — không phải 64) và ghi `ws:ticket:{ticket} = userId` với TTL (mặc định 30s). `consume` đọc rồi **xoá ngay** key đó và trả `userId` (hoặc `null` nếu không có/đã hết hạn).
2. *Vì sao cần:* so với `Map` trong RAM: ticket dùng được ở **mọi** instance; không phải tự quét xoá ticket hết hạn (Redis tự xoá nhờ `EX`); "dùng một lần" đúng cả khi **hai instance cùng consume một lúc**.
3. *Vì sao `GETDEL` mà không `GET` rồi `DEL`:* hai lệnh rời nhau có kẽ hở — hai instance cùng `GET` thấy ticket, cả hai cho vào, ticket bị dùng hai lần. `GETDEL` là **một** lệnh nên Redis chỉ trao giá trị cho đúng một bên, bên kia nhận `null`. Test "hai consume đồng thời" kiểm chứng điều này. (`GETDEL` cần Redis ≥ 6.2.)
4. *Hoạt động thế nào:* BFF của web gọi `POST /auth/ws-ticket` → `issue`; trình duyệt mở WebSocket kèm ticket; middleware của gateway gọi `consume`.

```bash run match="Tests:\s+7 passed"
npx jest src/realtime/ws-ticket
```

### Bước 3 — Nối dây: bẫy "quên `await`" mà TypeScript không bắt hết

`issue`/`consume` giờ trả `Promise`. Mọi chỗ gọi chúng phải `await`. Tin vui: TypeScript sẽ phàn nàn. Tin xấu: **chỉ phàn nàn một nửa**.

```bash run expect=fail match="TS2345"
npx tsc --noEmit
```

`tsc` chỉ báo lỗi (`TS2345: Argument of type 'Promise<string>' is not assignable to parameter of type 'string'`) ở **file test** `events.gateway.spec.ts`, nơi ticket được truyền vào hàm nhận `string`. Nó **không** báo gì ở `events.gateway.ts` và `auth.controller.ts` — hai nơi quên `await` nguy hiểm nhất. Hãy xem chuyện gì xảy ra nếu bạn chỉ sửa file test (thêm `await`, import `RedisModule` cho test module) mà chưa sửa mã sản phẩm:

**Sửa file** `src/realtime/events.gateway.spec.ts`:

```edit file=src/realtime/events.gateway.spec.ts
<<<<<<< SEARCH
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import { io, Socket as ClientSocket } from 'socket.io-client';
import { EventsGateway } from './events.gateway';
import { WsTicketService } from './ws-ticket.service';
import { RoomsService } from '../rooms/rooms.service';
=======
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import { io, Socket as ClientSocket } from 'socket.io-client';
import { RedisModule } from '../redis/redis.module';
import { EventsGateway } from './events.gateway';
import { WsTicketService } from './ws-ticket.service';
import { RoomsService } from '../rooms/rooms.service';
>>>>>>> REPLACE
<<<<<<< SEARCH

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      providers: [EventsGateway, WsTicketService, RoomsService, PrismaService],
    }).compile();

=======

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [RedisModule],
      providers: [EventsGateway, WsTicketService, RoomsService, PrismaService],
    }).compile();

>>>>>>> REPLACE
<<<<<<< SEARCH

  function connectWithTicket(ticket: string): Promise<ClientSocket> {
    return new Promise((resolve, reject) => {
      const socket = io(baseUrl, { auth: { ticket }, reconnection: false, forceNew: true });
      socket.on('connect', () => resolve(socket));
      socket.on('connect_error', (err) => reject(err));
    });
=======

  function connectWithTicket(ticket: string): Promise<ClientSocket> {
    return new Promise((resolve, reject) => {
      const socket = io(baseUrl, {
        auth: { ticket },
        transports: ['websocket'],
        reconnection: false,
        forceNew: true,
      });
      socket.on('connect', () => resolve(socket));
      socket.on('connect_error', (err) => reject(err));
    });
>>>>>>> REPLACE
<<<<<<< SEARCH
  describe('handleConnection', () => {
    it('accepts a connection with a valid ticket', async () => {
      const user = await createUser('wsuser@example.com');
      const ticket = wsTicketService.issue(user.id);

      const socket = await connectWithTicket(ticket);
      expect(socket.connected).toBe(true);
=======
  describe('handleConnection', () => {
    it('accepts a connection with a valid ticket', async () => {
      const user = await createUser('wsuser@example.com');
      const ticket = await wsTicketService.issue(user.id);

      const socket = await connectWithTicket(ticket);
      expect(socket.connected).toBe(true);
>>>>>>> REPLACE
<<<<<<< SEARCH

    it('rejects a connection when the ticket is reused', async () => {
      const user = await createUser('wsuser2@example.com');
      const ticket = wsTicketService.issue(user.id);

      const first = await connectWithTicket(ticket);
      first.disconnect();
=======

    it('rejects a connection when the ticket is reused', async () => {
      const user = await createUser('wsuser2@example.com');
      const ticket = await wsTicketService.issue(user.id);

      const first = await connectWithTicket(ticket);
      first.disconnect();
>>>>>>> REPLACE
<<<<<<< SEARCH
    it('allows a member to subscribe to a room', async () => {
      const user = await createUser('subuser@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Sub' });
      const ticket = wsTicketService.issue(user.id);
      const socket = await connectWithTicket(ticket);

      const ack = await emitWithAck<{ success: boolean }>(socket, 'room:subscribe', {
=======
    it('allows a member to subscribe to a room', async () => {
      const user = await createUser('subuser@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Sub' });
      const ticket = await wsTicketService.issue(user.id);
      const socket = await connectWithTicket(ticket);

      const ack = await emitWithAck<{ success: boolean }>(socket, 'room:subscribe', {
>>>>>>> REPLACE
<<<<<<< SEARCH
      const owner = await createUser('subowner@example.com');
      const outsider = await createUser('suboutsider@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'SubPrivate' });
      const ticket = wsTicketService.issue(outsider.id);
      const socket = await connectWithTicket(ticket);

      const ack = await emitWithAck<{ success: boolean; error?: string }>(
=======
      const owner = await createUser('subowner@example.com');
      const outsider = await createUser('suboutsider@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'SubPrivate' });
      const ticket = await wsTicketService.issue(outsider.id);
      const socket = await connectWithTicket(ticket);

      const ack = await emitWithAck<{ success: boolean; error?: string }>(
>>>>>>> REPLACE
<<<<<<< SEARCH
    it('allows unsubscribing without a membership check', async () => {
      const user = await createUser('unsubuser@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Unsub' });
      const ticket = wsTicketService.issue(user.id);
      const socket = await connectWithTicket(ticket);

      const ack = await emitWithAck<{ success: boolean }>(socket, 'room:unsubscribe', {
=======
    it('allows unsubscribing without a membership check', async () => {
      const user = await createUser('unsubuser@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Unsub' });
      const ticket = await wsTicketService.issue(user.id);
      const socket = await connectWithTicket(ticket);

      const ack = await emitWithAck<{ success: boolean }>(socket, 'room:unsubscribe', {
>>>>>>> REPLACE
<<<<<<< SEARCH
      const user = await createUser('sender-ws@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Broadcast' });

      const socketA = await connectWithTicket(wsTicketService.issue(user.id)); // sender
      const socketB = await connectWithTicket(wsTicketService.issue(user.id)); // second tab

      await emitWithAck(socketA, 'room:subscribe', { roomId: room.id });
      await emitWithAck(socketB, 'room:subscribe', { roomId: room.id });
=======
      const user = await createUser('sender-ws@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Broadcast' });

      const socketA = await connectWithTicket(await wsTicketService.issue(user.id)); // sender
      const socketB = await connectWithTicket(await wsTicketService.issue(user.id)); // second tab

      await emitWithAck(socketA, 'room:subscribe', { roomId: room.id });
      await emitWithAck(socketB, 'room:subscribe', { roomId: room.id });
>>>>>>> REPLACE
<<<<<<< SEARCH
    it('rejects an empty message with an ack error', async () => {
      const user = await createUser('emptysender@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'EmptyMsg' });
      const socket = await connectWithTicket(wsTicketService.issue(user.id));
      await emitWithAck(socket, 'room:subscribe', { roomId: room.id });

      const ack = await emitWithAck<{ success: boolean; error?: string }>(socket, 'message:send', {
=======
    it('rejects an empty message with an ack error', async () => {
      const user = await createUser('emptysender@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'EmptyMsg' });
      const socket = await connectWithTicket(await wsTicketService.issue(user.id));
      await emitWithAck(socket, 'room:subscribe', { roomId: room.id });

      const ack = await emitWithAck<{ success: boolean; error?: string }>(socket, 'message:send', {
>>>>>>> REPLACE
<<<<<<< SEARCH
      const owner = await createUser('msgowner-ws@example.com');
      const outsider = await createUser('msgoutsider-ws@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'PrivateWs' });
      const socket = await connectWithTicket(wsTicketService.issue(outsider.id));

      const ack = await emitWithAck<{ success: boolean; error?: string }>(socket, 'message:send', {
        roomId: room.id,
=======
      const owner = await createUser('msgowner-ws@example.com');
      const outsider = await createUser('msgoutsider-ws@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'PrivateWs' });
      const socket = await connectWithTicket(await wsTicketService.issue(outsider.id));

      const ack = await emitWithAck<{ success: boolean; error?: string }>(socket, 'message:send', {
        roomId: room.id,
>>>>>>> REPLACE
```

**Sửa file** `src/auth/auth.controller.spec.ts`:

```edit file=src/auth/auth.controller.spec.ts
<<<<<<< SEARCH
import { JwtStrategy } from './jwt.strategy';
import { PrismaService } from '../prisma/prisma.service';
import { WsTicketService } from '../realtime/ws-ticket.service';
import { cleanDatabase } from '../../test/db-cleanup';

describe('AuthController (POST /auth/ws-ticket)', () => {
=======
import { JwtStrategy } from './jwt.strategy';
import { PrismaService } from '../prisma/prisma.service';
import { WsTicketService } from '../realtime/ws-ticket.service';
import { RedisModule } from '../redis/redis.module';
import { cleanDatabase } from '../../test/db-cleanup';

describe('AuthController (POST /auth/ws-ticket)', () => {
>>>>>>> REPLACE
<<<<<<< SEARCH
    const moduleRef = await Test.createTestingModule({
      imports: [
        ConfigModule.forRoot({ isGlobal: true }),
        PassportModule,
        JwtModule.registerAsync({
          imports: [ConfigModule],
=======
    const moduleRef = await Test.createTestingModule({
      imports: [
        ConfigModule.forRoot({ isGlobal: true }),
        RedisModule,
        PassportModule,
        JwtModule.registerAsync({
          imports: [ConfigModule],
>>>>>>> REPLACE
```

```bash run expect=fail match="Received promise resolved instead of rejected"
npx jest src/realtime/events.gateway src/auth/auth.controller
```

Kết quả (rút gọn): test `rejects a connection with an unknown ticket` đỏ với `Received promise resolved instead of rejected` — **gateway chấp nhận một ticket bịa**; test `returns a 48-char hex ticket…` đỏ với `Expected: "string" / Received: "object"` — endpoint trả `{ ticket: {} }`.

#### ⚠ Lỗi hay gặp: hàm đổi sang `async` mà chỗ gọi quên `await` — kiểm tra "truthy" lặng lẽ cho qua

- **Triệu chứng.** Ngay sau khi đổi `WsTicketService` sang `async`: (1) **mọi** ticket — kể cả ticket bịa hoặc đã dùng — được gateway chấp nhận (client `connect` thành công); (2) `POST /auth/ws-ticket` trả `{"ticket":{}}` thay vì chuỗi hex. `tsc --noEmit` **không** báo lỗi nào ở mã sản phẩm.
- **Nguyên nhân gốc.** Hai chỗ gọi nằm trong ngữ cảnh mà TypeScript không ép kiểu về `string`:
  - `const userId = ticket ? this.wsTicketService.consume(ticket) : null; if (!userId) { … }` — `userId` giờ là `Promise<string | null>`; **một Promise luôn truthy**, nên nhánh từ chối không bao giờ chạy. Đây là lỗi **bảo mật**: ai cũng nối được vào gateway.
  - `return { ticket: this.wsTicketService.issue(req.user.id), … }` — đặt Promise *bên trong* object; Nest chỉ tự `await` giá trị trả về ở **mức ngoài cùng**, nên JSON hoá một Promise ra `{}`.
  Plan/explain cũ ghi rằng "TypeScript chỉ đường — compiler báo lỗi chỗ nào quên `await`"; điều đó chỉ đúng với chỗ truyền thẳng vào tham số kiểu `string` (file test). *(Cái bẫy này không nằm trong lịch sử git — plan cũ viết đúng `await` ở cả hai nơi; nó được dựng lại bằng cách chạy thật khi viết plan này, để bạn biết vì sao các test phía trên là hàng rào quan trọng.)*
- **Các phương án.**
  - **A. Chỉ dựa vào `tsc`.** Như thấy ở trên, bỏ sót đúng hai chỗ nguy hiểm nhất.
  - **B. Bật lint `@typescript-eslint/no-floating-promises` và `no-misused-promises`** — bắt được cả hai trường hợp, nhưng cần thêm ESLint (dự án này chưa có) và không thay thế được test.
  - **C. Giữ test chạy qua tầng thật** (gateway spec nối socket thật, controller spec gọi HTTP thật) — hỏng thì đỏ ngay, đúng hành vi người dùng thấy. Không cần công cụ mới.
- **Chọn gì & vì sao.** **C** (và các phase sau có thể thêm B). Dự án theo nguyên tắc I/O thật: test `rejects … unknown ticket`/`ticket is reused` chính là hàng rào bảo vệ, và đã đỏ đúng lý do ở bước trên. Bài học: khi đổi một hàm sang async, **tìm mọi chỗ gọi bằng `grep`** chứ đừng tin compiler.
- **Cách sửa.** `await` ở middleware xác thực (kèm `try/catch` để Redis lỗi cũng thành `Unauthorized` thay vì treo kết nối — từ chối an toàn), `async`/`await` ở controller, `transports: ['websocket']` ở gateway, và `RedisModule` vào `AppModule`:

**Sửa file** `src/realtime/events.gateway.ts`:

```edit file=src/realtime/events.gateway.ts
<<<<<<< SEARCH
}

@Injectable()
@WebSocketGateway({ cors: true })
export class EventsGateway implements OnGatewayInit {
  @WebSocketServer()
  server!: Server;
=======
}

@Injectable()
@WebSocketGateway({ cors: true, transports: ['websocket'] })
export class EventsGateway implements OnGatewayInit {
  @WebSocketServer()
  server!: Server;
>>>>>>> REPLACE
<<<<<<< SEARCH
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

=======
  ) {}

  afterInit(server: Server): void {
    server.use(async (socket: Socket, next: (err?: Error) => void) => {
      try {
        const ticket = socket.handshake.auth?.ticket as string | undefined;
        const userId = ticket ? await this.wsTicketService.consume(ticket) : null;

        if (!userId) {
          next(new Error('Unauthorized'));
          return;
        }

        socket.data.userId = userId;
        next();
      } catch {
        next(new Error('Unauthorized'));
      }
    });
  }

>>>>>>> REPLACE
```

**Sửa file** `src/auth/auth.controller.ts`:

```edit file=src/auth/auth.controller.ts
<<<<<<< SEARCH

  @Post('ws-ticket')
  @UseGuards(JwtAuthGuard)
  wsTicket(@Req() req: { user: { id: string } }) {
    return { ticket: this.wsTicketService.issue(req.user.id), expiresIn: 30 };
  }
}
=======

  @Post('ws-ticket')
  @UseGuards(JwtAuthGuard)
  async wsTicket(@Req() req: { user: { id: string } }) {
    return { ticket: await this.wsTicketService.issue(req.user.id), expiresIn: 30 };
  }
}
>>>>>>> REPLACE
```

**Sửa file** `src/app.module.ts`:

```edit file=src/app.module.ts
<<<<<<< SEARCH
import { AuthModule } from './auth/auth.module';
import { RoomsModule } from './rooms/rooms.module';
import { RealtimeModule } from './realtime/realtime.module';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true }),
    PrismaModule,
    AuthModule,
    RoomsModule,
=======
import { AuthModule } from './auth/auth.module';
import { RoomsModule } from './rooms/rooms.module';
import { RealtimeModule } from './realtime/realtime.module';
import { RedisModule } from './redis/redis.module';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true }),
    RedisModule,
    PrismaModule,
    AuthModule,
    RoomsModule,
>>>>>>> REPLACE
```

- **Cách kiểm chứng.** Hai lệnh đỏ ở trên chuyển xanh:

```bash run timeout=300 match="Tests:\s+\d+ passed"
npx jest src/realtime/events.gateway src/auth/auth.controller && npx tsc --noEmit
```

**Giải thích hai thay đổi trong gateway.**

1. *Middleware `async` + `try/catch`:* nghĩa là xác thực ticket là việc bất đồng bộ (gọi Redis); mọi lỗi — kể cả Redis sập — đều dẫn tới `next(new Error('Unauthorized'))` chứ không để lộ lỗi nội bộ hay treo kết nối. Chọn *từ chối an toàn* thay vì cho qua.
2. *`transports: ['websocket']`:* mặc định Socket.IO bắt đầu bằng **HTTP long-polling** rồi mới nâng lên WebSocket. Long-polling gồm **nhiều request HTTP độc lập** thuộc cùng một "session": nếu LB đưa request 1 tới A và request 2 tới B thì B không biết session → lỗi; cách chữa thường là *sticky session*. Chỉ dùng `websocket` thì mỗi client có **một kết nối TCP** tới đúng một instance suốt đời → LB chỉ cần hỗ trợ WebSocket upgrade, không cần sticky. **Đánh đổi:** client/mạng không hỗ trợ WebSocket sẽ không kết nối được (hiếm ngày nay). Test và web client cũng phải đặt `transports: ['websocket']` (đã có trong `test/helpers.ts` và bản sửa gateway spec).

### Bước 4 — Toàn bộ test, rồi commit

```bash run timeout=900 match="Tests:\s+45 passed"
npx tsc --noEmit
npx jest
```

(39 test của Phase 2 − 5 test ticket cũ + 7 test ticket mới + 4 test Task 2 = **45**.)

```bash run
git add -A && git commit -qm "feat: store WS tickets in Redis (atomic GETDEL) and make WS transport websocket-only"
```

---

## Task 4: `PresenceService` — presence bằng Redis Set + heartbeat + Lua (TDD)

**Mục tiêu.** Một service theo dõi "user nào đang online" đúng khi user mở nhiều tab, và tự lành khi một instance chết đột ngột. Mọi thao tác ghi đi qua **Lua script** để nguyên tử. **Vì sao ở lúc này:** Task 1–3 đã có Redis và client dùng chung; service này là lõi của phase, các task 6–8 chỉ là "cắm" nó vào gateway và REST.

**File:** Tạo `src/realtime/presence.service.ts`, `src/realtime/presence.service.spec.ts`.

**Hợp đồng tạo ra:**
- `PRESENCE_OPTIONS` (token), `PresenceOptions { heartbeatTtlSec; refreshIntervalMs }`, `DEFAULT_PRESENCE_OPTIONS = { heartbeatTtlSec: 60, refreshIntervalMs: 20_000 }`.
- `new PresenceService(redis, options)`; gọi `onModuleInit()` để đăng ký 4 lệnh Lua (Nest tự gọi khi chạy thật; test gọi tay vì dựng service bằng `new`).
- `connect(userId, socketId): Promise<boolean>` — `true` khi đây là socket sống **đầu tiên** của user (offline → online).
- `disconnect(userId, socketId): Promise<boolean>` — `true` khi user **hết** socket sống (online → offline).
- `touch(userId, socketId): Promise<void>` — heartbeat: gia hạn và tự chữa lành.
- `isOnline(userId)`, `onlineAmong(userIds): Promise<string[]>`.

### Bước 1 — Viết test trước (RED)

Mười hai case, đọc theo nhóm:

| Nhóm | Chứng minh |
|---|---|
| connect đầu `true`, connect thứ hai `false` | Chỉ **chuyển trạng thái** mới trả `true` |
| "đóng 1 trong 2 tab vẫn online" | Lỗi gốc của cách lưu một chuỗi đã hết |
| "chỉ offline khi socket cuối đi", disconnect socket lạ/đã xoá → `false` | Không có chuyển trạng thái giả (cơ sở để không phát `online:false` hai lần ở Task 7) |
| orphan bị prune; chỉ có orphan thì `connect` vẫn là transition | An toàn khi instance chết |
| TTL 1s: im lặng thì offline; `touch` giữ online; `touch` hồi sinh | Heartbeat đúng |
| `onlineAmong` + danh sách rỗng | Pipeline đúng, biên rỗng không nổ |

Service được tạo với `heartbeatTtlSec: 1` — **ngắn có chủ đích** để test không phải chờ 60 giây thật. Vì vậy options phải **tiêm vào** qua constructor/token chứ không hard-code.

**Tạo file** `src/realtime/presence.service.spec.ts`:

```typescript file=src/realtime/presence.service.spec.ts
import Redis from 'ioredis';
import { PresenceService } from './presence.service';
import { cleanRedis } from '../../test/redis-cleanup';
import { sleep } from '../../test/helpers';

describe('PresenceService (Redis Set)', () => {
  let redis: Redis;
  let service: PresenceService;

  beforeAll(() => {
    redis = new Redis(process.env.REDIS_URL!);
    service = new PresenceService(redis, { heartbeatTtlSec: 1, refreshIntervalMs: 1000 });
    service.onModuleInit();
  });

  afterAll(async () => {
    await redis.quit();
  });

  beforeEach(async () => {
    await cleanRedis(redis);
  });

  it('reports offline for a user nobody connected', async () => {
    expect(await service.isOnline('u1')).toBe(false);
  });

  it('first connect is an offline->online transition, second connect is not', async () => {
    expect(await service.connect('u1', 'sock-a')).toBe(true);
    expect(await service.connect('u1', 'sock-b')).toBe(false);
    expect(await redis.scard('presence:user:u1')).toBe(2);
  });

  it('keeps the user online after closing one of two tabs (the single-string bug)', async () => {
    await service.connect('u1', 'sock-a');
    await service.connect('u1', 'sock-b');

    expect(await service.disconnect('u1', 'sock-a')).toBe(false);

    expect(await service.isOnline('u1')).toBe(true);
  });

  it('goes offline only when the last socket disconnects', async () => {
    await service.connect('u1', 'sock-a');
    await service.connect('u1', 'sock-b');
    await service.disconnect('u1', 'sock-a');

    expect(await service.disconnect('u1', 'sock-b')).toBe(true);

    expect(await service.isOnline('u1')).toBe(false);
    expect(await redis.exists('presence:socket:sock-b')).toBe(0);
  });

  it('disconnecting an unknown or already-removed socket is not a transition', async () => {
    await service.connect('u1', 'sock-a');
    await service.disconnect('u1', 'sock-a');

    expect(await service.disconnect('u1', 'sock-a')).toBe(false);
    expect(await service.disconnect('never-seen', 'sock-x')).toBe(false);
  });

  it('tracks users independently', async () => {
    await service.connect('u1', 'sock-a');
    await service.connect('u2', 'sock-b');
    await service.disconnect('u1', 'sock-a');

    expect(await service.isOnline('u1')).toBe(false);
    expect(await service.isOnline('u2')).toBe(true);
  });

  it('ignores an orphaned socketId (no heartbeat key) so the user is not "online" forever', async () => {
    await redis.sadd('presence:user:u1', 'ghost-socket'); // instance crashed, key never removed

    expect(await service.isOnline('u1')).toBe(false);
    expect(await redis.scard('presence:user:u1')).toBe(0); // lazily pruned
  });

  it('treats a user with only orphaned sockets as offline when a new socket connects', async () => {
    await redis.sadd('presence:user:u1', 'ghost-socket');

    expect(await service.connect('u1', 'sock-a')).toBe(true);
    expect(await redis.smembers('presence:user:u1')).toEqual(['sock-a']);
  });

  it('expires the heartbeat so a silent socket stops counting as online', async () => {
    await service.connect('u1', 'sock-a');
    await sleep(1200); // heartbeat TTL is 1s and nobody refreshes it

    expect(await service.isOnline('u1')).toBe(false);
  });

  it('touch keeps a socket alive past the original TTL', async () => {
    await service.connect('u1', 'sock-a');
    await sleep(700);
    await service.touch('u1', 'sock-a');
    await sleep(700); // 1.4s since connect, but only 0.7s since touch

    expect(await service.isOnline('u1')).toBe(true);
  });

  it('touch re-registers a socket whose heartbeat expired but is still connected', async () => {
    await service.connect('u1', 'sock-a');
    await sleep(1200);
    await service.touch('u1', 'sock-a');

    expect(await service.isOnline('u1')).toBe(true);
  });

  it('onlineAmong returns only online users and handles an empty list', async () => {
    await service.connect('u1', 'sock-a');
    await service.connect('u3', 'sock-c');

    expect((await service.onlineAmong(['u1', 'u2', 'u3'])).sort()).toEqual(['u1', 'u3']);
    expect(await service.onlineAmong([])).toEqual([]);
  });
});
```

```bash run expect=fail match="Cannot find module"
npx jest src/realtime/presence.service
```

**Vì sao đỏ.** Spec import `./presence.service` chưa tồn tại → `Cannot find module './presence.service'` (TS2307). Đỏ đúng lý do.

### Bước 2 — Viết `PresenceService` (GREEN)

**Tạo file** `src/realtime/presence.service.ts`:

```typescript file=src/realtime/presence.service.ts
import { Inject, Injectable, OnModuleInit } from '@nestjs/common';
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';

export const PRESENCE_OPTIONS = Symbol('PRESENCE_OPTIONS');

export interface PresenceOptions {
  /** TTL of the per-socket heartbeat key, in seconds. */
  heartbeatTtlSec: number;
  /** How often an instance refreshes heartbeats of its own sockets. */
  refreshIntervalMs: number;
}

export const DEFAULT_PRESENCE_OPTIONS: PresenceOptions = {
  heartbeatTtlSec: 60,
  refreshIntervalMs: 20_000,
};

// Shared Lua helper: drop socketIds whose heartbeat key is gone (orphans left
// by a crashed instance), then return the remaining set size.
const PRUNE_LUA = `
local function prune(userKey)
  local members = redis.call('SMEMBERS', userKey)
  for _, id in ipairs(members) do
    if redis.call('EXISTS', 'presence:socket:' .. id) == 0 then
      redis.call('SREM', userKey, id)
    end
  end
  return redis.call('SCARD', userKey)
end
`;

interface PresenceRedis extends Redis {
  presenceConnect(userKey: string, socketId: string, userId: string, ttl: number): Promise<number>;
  presenceDisconnect(userKey: string, socketId: string): Promise<number>;
  presenceTouch(userKey: string, socketId: string, userId: string, ttl: number): Promise<number>;
  presenceIsOnline(userKey: string): Promise<number>;
}

const userKey = (userId: string) => `presence:user:${userId}`;

@Injectable()
export class PresenceService implements OnModuleInit {
  private readonly client: PresenceRedis;

  constructor(
    @Inject(REDIS) redis: Redis,
    @Inject(PRESENCE_OPTIONS) private readonly options: PresenceOptions,
  ) {
    this.client = redis as PresenceRedis;
  }

  onModuleInit(): void {
    // Re-defining the same command on the shared client is idempotent.
    this.client.defineCommand('presenceConnect', {
      numberOfKeys: 1,
      lua: `${PRUNE_LUA}
local before = prune(KEYS[1])
redis.call('SADD', KEYS[1], ARGV[1])
redis.call('SET', 'presence:socket:' .. ARGV[1], ARGV[2], 'EX', ARGV[3])
if before == 0 then return 1 else return 0 end`,
    });
    this.client.defineCommand('presenceDisconnect', {
      numberOfKeys: 1,
      lua: `${PRUNE_LUA}
local removed = redis.call('SREM', KEYS[1], ARGV[1])
redis.call('DEL', 'presence:socket:' .. ARGV[1])
local left = prune(KEYS[1])
if removed == 1 and left == 0 then return 1 else return 0 end`,
    });
    this.client.defineCommand('presenceTouch', {
      numberOfKeys: 1,
      lua: `redis.call('SADD', KEYS[1], ARGV[1])
redis.call('SET', 'presence:socket:' .. ARGV[1], ARGV[2], 'EX', ARGV[3])
return 1`,
    });
    this.client.defineCommand('presenceIsOnline', {
      numberOfKeys: 1,
      lua: `${PRUNE_LUA}
if prune(KEYS[1]) > 0 then return 1 else return 0 end`,
    });
  }

  /** Returns true when this is the user's first live socket (offline -> online). */
  async connect(userId: string, socketId: string): Promise<boolean> {
    const r = await this.client.presenceConnect(
      userKey(userId),
      socketId,
      userId,
      this.options.heartbeatTtlSec,
    );
    return r === 1;
  }

  /** Returns true when the user has no live socket left (online -> offline). */
  async disconnect(userId: string, socketId: string): Promise<boolean> {
    const r = await this.client.presenceDisconnect(userKey(userId), socketId);
    return r === 1;
  }

  /** Heartbeat: keeps the socket alive and self-heals an expired heartbeat. */
  async touch(userId: string, socketId: string): Promise<void> {
    await this.client.presenceTouch(
      userKey(userId),
      socketId,
      userId,
      this.options.heartbeatTtlSec,
    );
  }

  async isOnline(userId: string): Promise<boolean> {
    return (await this.client.presenceIsOnline(userKey(userId))) === 1;
  }

  /** Returns the subset of userIds that are currently online. */
  async onlineAmong(userIds: string[]): Promise<string[]> {
    if (userIds.length === 0) return [];
    const pipeline = this.client.pipeline();
    for (const id of userIds) {
      (pipeline as unknown as PresenceRedis).presenceIsOnline(userKey(id));
    }
    const results = (await pipeline.exec()) ?? [];
    return userIds.filter((_, i) => results[i]?.[1] === 1);
  }
}
```

**Đọc code theo 4 câu hỏi.**

**(a) Mô hình dữ liệu và `PRUNE_LUA`.**

1. *Nghĩa là gì:* hai loại key — `presence:user:{userId}` là **Set** các `socketId` được tính; `presence:socket:{socketId}` là key **heartbeat** (giá trị = `userId`, TTL = `heartbeatTtlSec`). `prune` duyệt Set, `SREM` mọi `socketId` không còn key heartbeat, rồi trả số socket sống còn lại.
2. *Vì sao cần:* nếu instance bị `kill -9` thì không ai chạy `SREM`; heartbeat tự hết hạn (TTL) và `prune` loại phần mồ côi ở lần đọc/ghi kế tiếp — không cần tiến trình dọn riêng.
3. *Vì sao chọn cách này:* "lazy prune" tận dụng việc mỗi thao tác đều đã chạm tới Set; tránh `SCAN` toàn bộ keyspace và tránh một cron riêng. Độ phức tạp O(số tab của một user) — nhỏ.
4. *Hoạt động thế nào:* `connect` gọi `prune` **trước** khi đếm `before` — nếu Set chỉ chứa orphan thì sau prune là rỗng, nên `connect` vẫn được tính là chuyển offline→online (test "chỉ có orphan").

**(b) Vì sao Lua.**

1. *Nghĩa là gì:* mỗi thao tác presence gồm nhiều lệnh (đọc Set, xoá socket chết, thêm socket, đặt heartbeat…); Lua gói chúng thành **một** khối Redis chạy trọn vẹn, không ai chen giữa.
2. *Vì sao cần:* gửi từng lệnh rời thì hai instance chạy xen kẽ → cả hai cùng thấy Set rỗng → cả hai tưởng mình là "người đầu tiên" → phát `online:true` hai lần.
3. *Vì sao chọn cách này:* thay thế là `WATCH`/`MULTI` (phải thử lại khi xung đột, khó đọc hơn nhiều) hoặc khoá phân tán (thêm một hệ thống). Lua là đơn giản nhất cho một node Redis.
4. *Hoạt động thế nào:* `defineCommand(name, { numberOfKeys: 1, lua })` đăng ký script thành method của client; tham số đầu là `KEYS[1]`, phần còn lại là `ARGV[…]`. ioredis 6 gửi mã script (`EVAL`) ở lần đầu trên mỗi socket rồi dùng `EVALSHA` — bạn không phải tự quản lý (đã đọc `node_modules/ioredis/built/Script.js` để xác nhận). Định nghĩa lại cùng tên là vô hại nên `onModuleInit` gọi nhiều lần vẫn an toàn.

**(c) Bốn lệnh.**

| Lệnh | Các bước | Trả về |
|---|---|---|
| `presenceConnect` | `prune` → ghi `before` → `SADD` → `SET heartbeat EX` | `1` nếu `before == 0` (offline→online) |
| `presenceDisconnect` | `SREM` (ghi `removed`) → `DEL heartbeat` → `prune` | `1` nếu `removed == 1` **và** Set rỗng (online→offline) |
| `presenceTouch` | `SADD` + `SET heartbeat EX` | luôn `1` |
| `presenceIsOnline` | `prune` → `SCARD > 0` | `1` / `0` |

- `disconnect` trả `removed == 1 and left == 0` chứ **không** chỉ `left == 0`: ngắt một socket vốn không có trong Set (đã bị gỡ trước đó) không phải là chuyển trạng thái → không phát `online:false` trùng. Đây là cơ chế chống trùng ở graceful shutdown (Task 7).
- `touch` = `SADD` + `SET` (idempotent): nếu event-loop bị đứng làm heartbeat hết hạn dù socket vẫn thật sự nối, lần `touch` kế tiếp **tự chữa lành**.
- `onlineAmong` dùng **pipeline**: N script trong một round-trip thay vì N; mỗi script vẫn nguyên tử riêng.

**(d) Một giới hạn cố ý.** Script tự ghép tên key thứ hai (`'presence:socket:' .. id`) thay vì nhận qua `KEYS`. Trên **một** node Redis chạy tốt; trên **Redis Cluster** thì không (key phải khai báo trước để định tuyến slot). Phase này không hỗ trợ cluster — ghi ở mục "Giới hạn đã biết".

```bash run timeout=300 match="Tests:\s+12 passed"
npx jest src/realtime/presence.service && npx tsc --noEmit
```

> **Test dùng `sleep` thật.** Ba case TTL chờ 700–1200ms vì Redis hết hạn key theo giây thật. Ngưỡng 1200ms (TTL 1s + 200ms dư) tránh đỏ nhầm do Redis kiểm hết hạn hơi trễ. Nếu máy bạn rất chậm, tăng 200ms này.
>
> Số test: file có **12** case `it(...)` (bảng nhóm ở trên gộp vài case lại); Task 10 sẽ thêm case thứ 13 (TTL cho Set).

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add PresenceService backed by a Redis Set per user with heartbeat keys"
```

---

## Task 5: `RoomsService.listMemberIds` và `listRoomIdsOf` (TDD)

**Mục tiêu.** Hai hàm tra cứu quan hệ phòng–thành viên mà presence cần: "ai là thành viên phòng X" (cho REST presence, Task 8) và "user Y thuộc những phòng nào" (để phát `presence:update` tới đúng các phòng, Task 6). **Vì sao ở lúc này:** gateway (Task 6) và controller (Task 8) gọi chúng; phải có trước.

**File:** Sửa `src/rooms/rooms.service.ts`, `src/rooms/rooms.service.spec.ts`.

**Hợp đồng tạo ra:** `listMemberIds(roomId): Promise<string[]>`, `listRoomIdsOf(userId): Promise<string[]>`.

### Bước 1 — Test trước (RED)

**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
      );
    });
  });
});
=======
      );
    });
  });

  describe('member lookups', () => {
    it('listMemberIds returns the userIds of every member of the room', async () => {
      const a = await createUser('lm-a@example.com');
      const b = await createUser('lm-b@example.com');
      const c = await createUser('lm-c@example.com');
      const room = await roomsService.createRoom(a.id, { name: 'LM' });
      await roomsService.joinRoom(b.id, room.id);

      const ids = await roomsService.listMemberIds(room.id);

      expect(ids.sort()).toEqual([a.id, b.id].sort());
      expect(ids).not.toContain(c.id);
    });

    it('listRoomIdsOf returns the ids of every room the user belongs to', async () => {
      const a = await createUser('lr-a@example.com');
      const b = await createUser('lr-b@example.com');
      const r1 = await roomsService.createRoom(a.id, { name: 'R1' });
      const r2 = await roomsService.createRoom(a.id, { name: 'R2' });
      await roomsService.createRoom(b.id, { name: 'Other' });

      const ids = await roomsService.listRoomIdsOf(a.id);

      expect(ids.sort()).toEqual([r1.id, r2.id].sort());
    });

    it('returns empty arrays for unknown ids', async () => {
      expect(await roomsService.listMemberIds('00000000-0000-0000-0000-000000000000')).toEqual([]);
      expect(await roomsService.listRoomIdsOf('00000000-0000-0000-0000-000000000000')).toEqual([]);
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="TS2339"
npx jest src/rooms/rooms.service
```

**Vì sao đỏ.** `Property 'listMemberIds' does not exist on type 'RoomsService'` (TS2339) — hàm chưa có.

### Bước 2 — Code (GREEN)

**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
    return memberships.map((m) => m.room);
  }

  async assertMember(userId: string, roomId: string): Promise<void> {
    const membership = await this.prisma.roomMember.findUnique({
      where: { roomId_userId: { roomId, userId } },
=======
    return memberships.map((m) => m.room);
  }

  async listMemberIds(roomId: string): Promise<string[]> {
    const rows = await this.prisma.roomMember.findMany({
      where: { roomId },
      select: { userId: true },
    });
    return rows.map((r) => r.userId);
  }

  async listRoomIdsOf(userId: string): Promise<string[]> {
    const rows = await this.prisma.roomMember.findMany({
      where: { userId },
      select: { roomId: true },
    });
    return rows.map((r) => r.roomId);
  }

  async assertMember(userId: string, roomId: string): Promise<void> {
    const membership = await this.prisma.roomMember.findUnique({
      where: { roomId_userId: { roomId, userId } },
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* hai truy vấn Prisma chỉ đọc bảng `RoomMember`, `select` đúng một cột rồi `map` ra mảng chuỗi.
2. *Vì sao cần:* `presence:update` phải tới **mọi phòng mà user là thành viên** (không phải phòng đã `subscribe` — lúc vừa kết nối socket chưa subscribe phòng nào, người khác sẽ không bao giờ thấy user online); REST presence cần danh sách thành viên để hỏi Redis ai trong số đó đang online.
3. *Vì sao chọn cách này:* presence lưu **toàn cục theo user** (một Set mỗi user), còn "phòng nào" suy ra từ DB — ghi ít key hơn nhiều so với một Set mỗi phòng. Đánh đổi: mỗi lần phát event phải một truy vấn DB (xem "Giới hạn đã biết").
4. *Hoạt động thế nào:* `select: { userId: true }` chỉ lấy một cột nên rẻ; không có phân trang vì số thành viên/phòng ở quy mô này nhỏ.

```bash run timeout=300 match="Tests:\s+\d+ passed"
npx jest src/rooms/rooms.service && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add RoomsService.listMemberIds and listRoomIdsOf"
```

---

## Task 6: Gateway phát `presence:update` + harness nhiều instance (TDD)

**Mục tiêu.** Khi user chuyển **offline → online** hoặc **online → offline**, mọi người trong các phòng của user (kể cả đang nối vào instance khác) nhận `presence:update`. Đồng thời dựng **harness test đa instance**: hai app Nest thật trong cùng một tiến trình test. **Vì sao ở lúc này:** Task 3 đã có ticket trên Redis (để một instance chấp nhận ticket của instance kia), Task 4 có `PresenceService`, Task 5 có tra cứu phòng của user — đủ ba mảnh để nối vào gateway.

**File:** Tạo `test/instance.ts`, `src/realtime/multi-instance.spec.ts`; Sửa `src/realtime/events.gateway.ts`, `src/realtime/events.gateway.spec.ts`, `src/realtime/realtime.module.ts`.

**Hợp đồng tạo ra:**
- `createInstance(presence?)` → `{ app, url, redis, get(token), close() }`: dựng **nguyên** `AppModule` + `RedisIoAdapter` trên cổng ngẫu nhiên (`listen(0)`).
- Event `presence:update` với payload `{ userId: string; online: boolean }`, phát tới `server.to(roomIds)` (mọi phòng mà user là **thành viên**), **chỉ** khi chuyển trạng thái.
- `RealtimeModule` đăng ký `PresenceService` và token `PRESENCE_OPTIONS` (= `DEFAULT_PRESENCE_OPTIONS`).

### Bước 1 — Harness và test trước (RED)

**Harness `test/instance.ts`.**

1. *Nghĩa là gì:* hàm dựng một app Nest **đầy đủ** (Postgres + Redis thật, Redis adapter) nghe cổng ngẫu nhiên; gọi hai lần được hai "server" độc lập.
2. *Vì sao cần:* để chứng minh "Alice ở A, Bob ở B vẫn thấy nhau" cần hai server thật, không giả lập.
3. *Vì sao chọn cách này:* hai app **trong cùng một tiến trình Jest** (mỗi app có Prisma/Redis connection riêng nhưng chung một Postgres và một Redis) mô phỏng sát hai server sau load balancer mà không phải điều phối nhiều tiến trình/cổng cố định. `overrideProvider(PRESENCE_OPTIONS)` cho mỗi instance dùng TTL/chu kỳ refresh riêng — Task 7 cần để mô phỏng instance "chết".
4. *Hoạt động thế nào:* `Test.createTestingModule({ imports: [AppModule] })` → `createNestApplication()` → gắn `RedisIoAdapter` (giống `main.ts` sẽ làm ở Task 9) → `listen(0)` rồi đọc cổng thật từ `address()`.

**Tạo file** `test/instance.ts`:

```typescript file=test/instance.ts
import { INestApplication, ValidationPipe } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { AppModule } from '../src/app.module';
import { REDIS } from '../src/redis/redis.constants';
import { RedisIoAdapter } from '../src/redis/redis-io.adapter';
import {
  DEFAULT_PRESENCE_OPTIONS,
  PRESENCE_OPTIONS,
  PresenceOptions,
} from '../src/realtime/presence.service';

export interface TestInstance {
  app: INestApplication;
  url: string;
  redis: Redis;
  get<T>(token: unknown): T;
  close(): Promise<void>;
}

/** Boots a full app instance (real Postgres + real Redis + Redis adapter) on a random port. */
export async function createInstance(presence: Partial<PresenceOptions> = {}): Promise<TestInstance> {
  const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(PRESENCE_OPTIONS)
    .useValue({ ...DEFAULT_PRESENCE_OPTIONS, ...presence })
    .compile();

  const app = moduleRef.createNestApplication();
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
  const redis = app.get<Redis>(REDIS);
  app.useWebSocketAdapter(new RedisIoAdapter(app, redis));
  await app.listen(0);

  const port = (app.getHttpServer().address() as AddressInfo).port;
  return {
    app,
    url: `http://localhost:${port}`,
    redis,
    get: <T>(token: unknown) => app.get<T>(token as never),
    close: () => app.close(),
  };
}
```

**Test `multi-instance.spec.ts`** (5 case):

| Case | Chứng minh |
|---|---|
| `message:new` gửi ở A tới subscriber ở B | Redis adapter chạy end-to-end |
| ticket cấp ở A dùng được ở B, **một lần** (lần hai bị từ chối) | Ticket trên Redis (Task 3) |
| `online:true` xuyên instance | Presence broadcast đi qua adapter |
| 2 tab (khác instance) → không phát lần hai; đóng tab 1 → không offline; đóng tab 2 → `online:false` | Lỗi "chuỗi đơn" đã hết, kể cả đa instance |
| user không phải thành viên phòng → không nhận presence | Không rò thông tin sang phòng lạ |

Cách viết đáng học: để khẳng định "**không** có event thứ hai", test `sleep(250)` rồi mới kiểm mảng (chờ đủ lâu để event — nếu có lỗi — kịp tới); để khẳng định "**có** event" thì dùng `waitFor` (nhanh, không chờ thừa).

**Tạo file** `src/realtime/multi-instance.spec.ts`:

```typescript file=src/realtime/multi-instance.spec.ts
import { Socket as ClientSocket } from 'socket.io-client';
import { createInstance, TestInstance } from '../../test/instance';
import { cleanDatabase } from '../../test/db-cleanup';
import { cleanRedis } from '../../test/redis-cleanup';
import { connectSocket, emitWithAck, sleep, waitFor } from '../../test/helpers';
import { PrismaService } from '../prisma/prisma.service';
import { RoomsService } from '../rooms/rooms.service';
import { WsTicketService } from './ws-ticket.service';
import { PresenceService } from './presence.service';

interface PresenceEvent {
  userId: string;
  online: boolean;
}

describe('multi-instance realtime (2 app instances, 1 Redis, 1 Postgres)', () => {
  let a: TestInstance;
  let b: TestInstance;
  let prisma: PrismaService;
  let rooms: RoomsService;
  let sockets: ClientSocket[] = [];

  beforeAll(async () => {
    a = await createInstance();
    b = await createInstance();
    prisma = a.get(PrismaService);
    rooms = a.get(RoomsService);
  });

  afterAll(async () => {
    await a.close();
    await b.close();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
    await cleanRedis(a.redis);
    sockets = [];
  });

  afterEach(() => {
    sockets.forEach((s) => s.disconnect());
  });

  async function createUser(email: string) {
    return prisma.user.create({ data: { email, passwordHash: 'x', displayName: email } });
  }

  async function connectTo(instance: TestInstance, userId: string): Promise<ClientSocket> {
    const ticket = await instance.get<WsTicketService>(WsTicketService).issue(userId);
    const socket = await connectSocket(instance.url, ticket);
    sockets.push(socket);
    return socket;
  }

  function presenceEvents(socket: ClientSocket, userId: string): PresenceEvent[] {
    const events: PresenceEvent[] = [];
    socket.on('presence:update', (e: PresenceEvent) => {
      if (e.userId === userId) events.push(e);
    });
    return events;
  }

  describe('messaging and tickets', () => {
    it('delivers message:new sent via instance A to a subscriber connected to instance B', async () => {
      const sender = await createUser('x-sender@example.com');
      const receiver = await createUser('x-receiver@example.com');
      const room = await rooms.createRoom(sender.id, { name: 'Cross' });
      await rooms.joinRoom(receiver.id, room.id);

      const onA = await connectTo(a, sender.id);
      const onB = await connectTo(b, receiver.id);
      await emitWithAck(onA, 'room:subscribe', { roomId: room.id });
      await emitWithAck(onB, 'room:subscribe', { roomId: room.id });

      const received = new Promise<{ content: string }>((resolve) => onB.once('message:new', resolve));
      const ack = await emitWithAck<{ success: boolean }>(onA, 'message:send', {
        roomId: room.id,
        content: 'hello across instances',
      });

      expect(ack.success).toBe(true);
      expect((await received).content).toBe('hello across instances');
    });

    it('accepts on instance B a ticket that was issued by instance A, once only', async () => {
      const user = await createUser('x-ticket@example.com');
      const ticket = await a.get<WsTicketService>(WsTicketService).issue(user.id);

      const first = await connectSocket(b.url, ticket);
      sockets.push(first);
      expect(first.connected).toBe(true);

      await expect(connectSocket(a.url, ticket)).rejects.toBeDefined();
    });
  });

  describe('presence', () => {
    async function setup() {
      const subject = await createUser('p-subject@example.com');
      const observer = await createUser('p-observer@example.com');
      const room = await rooms.createRoom(subject.id, { name: 'Presence' });
      await rooms.joinRoom(observer.id, room.id);

      const observerSocket = await connectTo(b, observer.id);
      await emitWithAck(observerSocket, 'room:subscribe', { roomId: room.id });
      const events = presenceEvents(observerSocket, subject.id);
      return { subject, observer, room, observerSocket, events };
    }

    it('broadcasts online:true across instances when a user connects', async () => {
      const { subject, events } = await setup();

      await connectTo(a, subject.id);

      await waitFor(() => events.some((e) => e.online));
      expect(events).toEqual([{ userId: subject.id, online: true }]);
    });

    it('does not announce extra tabs, and only announces offline when the last tab closes', async () => {
      const { subject, events } = await setup();
      const redisKey = `presence:user:${subject.id}`;

      const tab1 = await connectTo(a, subject.id);
      await waitFor(() => events.length === 1);
      const tab2 = await connectTo(b, subject.id); // second device, other instance
      await waitFor(async () => (await a.redis.scard(redisKey)) === 2);
      await sleep(250);
      expect(events).toEqual([{ userId: subject.id, online: true }]); // no second online event

      tab1.disconnect();
      await waitFor(async () => (await a.redis.scard(redisKey)) === 1);
      await sleep(250);
      expect(events).toHaveLength(1); // still online: no offline event yet
      expect(await a.get<PresenceService>(PresenceService).isOnline(subject.id)).toBe(true);

      tab2.disconnect();
      await waitFor(() => events.length === 2);
      expect(events[1]).toEqual({ userId: subject.id, online: false });
    });

    it('does not send presence updates for rooms the user is not a member of', async () => {
      const subject = await createUser('p-subj2@example.com');
      const stranger = await createUser('p-stranger@example.com');
      const strangerRoom = await rooms.createRoom(stranger.id, { name: 'Elsewhere' });
      const strangerSocket = await connectTo(b, stranger.id);
      await emitWithAck(strangerSocket, 'room:subscribe', { roomId: strangerRoom.id });
      const events = presenceEvents(strangerSocket, subject.id);

      await connectTo(a, subject.id);
      await sleep(400);

      expect(events).toEqual([]);
    });
  });
});
```

Gateway giờ sẽ phụ thuộc `PresenceService`, nên spec cũ của gateway (dựng module tay) phải cung cấp nó:

**Sửa file** `src/realtime/events.gateway.spec.ts`:

```edit file=src/realtime/events.gateway.spec.ts
<<<<<<< SEARCH
import { RedisModule } from '../redis/redis.module';
import { EventsGateway } from './events.gateway';
import { WsTicketService } from './ws-ticket.service';
import { RoomsService } from '../rooms/rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
=======
import { RedisModule } from '../redis/redis.module';
import { EventsGateway } from './events.gateway';
import { WsTicketService } from './ws-ticket.service';
import {
  DEFAULT_PRESENCE_OPTIONS,
  PRESENCE_OPTIONS,
  PresenceService,
} from './presence.service';
import { RoomsService } from '../rooms/rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
>>>>>>> REPLACE
<<<<<<< SEARCH
  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [RedisModule],
      providers: [EventsGateway, WsTicketService, RoomsService, PrismaService],
    }).compile();

    app = moduleRef.createNestApplication();
=======
  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [RedisModule],
      providers: [
        EventsGateway,
        WsTicketService,
        RoomsService,
        PrismaService,
        PresenceService,
        { provide: PRESENCE_OPTIONS, useValue: DEFAULT_PRESENCE_OPTIONS },
      ],
    }).compile();

    app = moduleRef.createNestApplication();
>>>>>>> REPLACE
```

```bash run expect=fail match="waitFor timed out"
npx jest src/realtime/multi-instance
```

**Vì sao đỏ.** Hai case đầu (tin nhắn, ticket) đã xanh vì Task 2–3 xong rồi; ba case presence đỏ với `waitFor timed out after 3000ms` / `Nest could not find PresenceService` vì `RealtimeModule` chưa đăng ký `PresenceService` và gateway chưa phát gì. Đỏ **đúng lý do** (thiếu hành vi), và việc hai case đầu xanh là chủ ý: chúng khoá lại những gì đã làm.

### Bước 2 — Nối `PresenceService` vào gateway và module (GREEN)

**Sửa file** `src/realtime/events.gateway.ts`:

```edit file=src/realtime/events.gateway.ts
<<<<<<< SEARCH
import { HttpException, Injectable } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
  OnGatewayInit,
  SubscribeMessage,
  WebSocketGateway,
=======
import { HttpException, Injectable, Logger } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
  OnGatewayConnection,
  OnGatewayDisconnect,
  OnGatewayInit,
  SubscribeMessage,
  WebSocketGateway,
>>>>>>> REPLACE
<<<<<<< SEARCH
} from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
import { RoomsService } from '../rooms/rooms.service';

interface AckResponse {
=======
} from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
import { PresenceService } from './presence.service';
import { RoomsService } from '../rooms/rooms.service';

interface AckResponse {
>>>>>>> REPLACE
<<<<<<< SEARCH

@Injectable()
@WebSocketGateway({ cors: true, transports: ['websocket'] })
export class EventsGateway implements OnGatewayInit {
  @WebSocketServer()
  server!: Server;

  constructor(
    private readonly wsTicketService: WsTicketService,
    private readonly roomsService: RoomsService,
  ) {}

  afterInit(server: Server): void {
=======

@Injectable()
@WebSocketGateway({ cors: true, transports: ['websocket'] })
export class EventsGateway implements OnGatewayInit, OnGatewayConnection, OnGatewayDisconnect {
  private readonly logger = new Logger(EventsGateway.name);

  @WebSocketServer()
  server!: Server;

  constructor(
    private readonly wsTicketService: WsTicketService,
    private readonly roomsService: RoomsService,
    private readonly presenceService: PresenceService,
  ) {}

  afterInit(server: Server): void {
>>>>>>> REPLACE
<<<<<<< SEARCH
    });
  }

  @SubscribeMessage('room:subscribe')
  async handleSubscribe(
    @ConnectedSocket() client: Socket,
=======
    });
  }

  async handleConnection(client: Socket): Promise<void> {
    try {
      const userId = client.data.userId as string;
      const cameOnline = await this.presenceService.connect(userId, client.id);
      if (cameOnline) await this.broadcastPresence(userId, true);
    } catch (err) {
      this.logger.error(`presence connect failed: ${(err as Error).message}`);
    }
  }

  async handleDisconnect(client: Socket): Promise<void> {
    const userId = client.data.userId as string | undefined;
    if (!userId) return;
    try {
      const wentOffline = await this.presenceService.disconnect(userId, client.id);
      if (wentOffline) await this.broadcastPresence(userId, false);
    } catch (err) {
      this.logger.error(`presence disconnect failed: ${(err as Error).message}`);
    }
  }

  /** Tells every room the user belongs to (on any instance, via the adapter). */
  private async broadcastPresence(userId: string, online: boolean): Promise<void> {
    const roomIds = await this.roomsService.listRoomIdsOf(userId);
    if (roomIds.length === 0) return;
    this.server.to(roomIds).emit('presence:update', { userId, online });
  }

  @SubscribeMessage('room:subscribe')
  async handleSubscribe(
    @ConnectedSocket() client: Socket,
>>>>>>> REPLACE
```

**Sửa file** `src/realtime/realtime.module.ts`:

```edit file=src/realtime/realtime.module.ts
<<<<<<< SEARCH
import { RoomsModule } from '../rooms/rooms.module';
import { WsTicketService } from './ws-ticket.service';
import { EventsGateway } from './events.gateway';

@Module({
  imports: [RoomsModule],
  providers: [WsTicketService, EventsGateway],
  exports: [WsTicketService],
})
export class RealtimeModule {}
=======
import { RoomsModule } from '../rooms/rooms.module';
import { WsTicketService } from './ws-ticket.service';
import { EventsGateway } from './events.gateway';
import {
  DEFAULT_PRESENCE_OPTIONS,
  PRESENCE_OPTIONS,
  PresenceService,
} from './presence.service';

@Module({
  imports: [RoomsModule],
  providers: [
    WsTicketService,
    EventsGateway,
    PresenceService,
    { provide: PRESENCE_OPTIONS, useValue: DEFAULT_PRESENCE_OPTIONS },
  ],
  exports: [WsTicketService, PresenceService],
})
export class RealtimeModule {}
>>>>>>> REPLACE
```

**Đọc các hook theo 4 câu hỏi.**

**(a) `handleConnection` / `handleDisconnect` gọi presence, chỉ phát khi có chuyển trạng thái.**

1. *Nghĩa là gì:* kết nối được chấp nhận → `presenceService.connect`; nếu trả `true` (socket đầu tiên của user) thì phát `online:true`. Ngắt kết nối → `disconnect`; nếu trả `true` (socket cuối) thì phát `online:false`.
2. *Vì sao cần:* mở 5 tab không được spam 5 event; đóng một tab trong hai không được báo offline.
3. *Vì sao chọn cách này:* tận dụng đúng giá trị trả về boolean của Lua (Task 4) — gateway **không tự đếm**, nên đúng cả khi các tab nằm ở instance khác nhau.
4. *Hoạt động thế nào:* `client.data.userId` đã được middleware xác thực gắn từ trước (Task 3).

**(b) Phát tới phòng mà user là *thành viên*, không phải phòng đã *subscribe*.**

1. *Nghĩa là gì:* `broadcastPresence` lấy `listRoomIdsOf(userId)` từ DB rồi `this.server.to(roomIds).emit(...)`.
2. *Vì sao cần:* lúc vừa kết nối, socket **chưa subscribe phòng nào**. Nếu phát theo "phòng đã subscribe" thì người khác không bao giờ thấy user vừa online.
3. *Vì sao chọn cách này:* `server.to([a, b, c])` nhận **mảng** phòng và Socket.IO tự khử trùng (một socket ở nhiều phòng chỉ nhận **một** lần). Nhờ adapter (Task 2), lệnh này tới socket ở mọi instance.
4. *Đánh đổi:* mỗi lần chuyển trạng thái tốn một truy vấn DB — ghi ở "Giới hạn đã biết".

**(c) `try/catch` + log, không ném lỗi.**

Lỗi Redis lúc ghi presence **không được** làm rớt kết nối chat; presence là tính năng phụ. Khác với middleware ở Task 3 (ở đó lỗi → từ chối, vì xác thực là bắt buộc).

**(d) Vì sao lần này dùng `handleConnection` được trong khi xác thực phải ở middleware?** Từ chối kết nối để client nhận `connect_error` thì phải làm trong middleware. Còn đây chỉ **ghi nhận** một kết nối **đã được chấp nhận** nên `handleConnection` đúng chỗ.

```bash run timeout=300 match="Tests:\s+5 passed"
npx jest src/realtime/multi-instance
```

### Bước 3 — Toàn bộ test, rồi commit

```bash run timeout=900 match="Tests:\s+\d+ passed"
npx tsc --noEmit
npx jest
```

```bash run
git add -A && git commit -qm "feat: broadcast presence:update on online/offline transitions across instances"
```

---

## Task 7: Heartbeat định kỳ và dọn presence khi tắt êm (TDD)

**Mục tiêu.** (1) Mỗi instance định kỳ **gia hạn** heartbeat của các socket **của chính nó**, để socket sống không bị coi là chết sau 60s. (2) Khi instance tắt êm (SIGTERM), gỡ mọi socket của nó khỏi presence và phát `online:false` **ngay**, không phải chờ heartbeat hết hạn. **Vì sao ở lúc này:** Task 4 đã có `touch`/`disconnect`; Task 6 có harness hai instance và cách quan sát `presence:update` từ instance khác.

**File:** Tạo `src/realtime/presence.lifecycle.spec.ts`; Sửa `src/realtime/events.gateway.ts`.

**Hợp đồng tạo ra:** gateway chạy `setInterval` mỗi `refreshIntervalMs` gọi `presenceService.touch` cho từng socket **local**; `onModuleDestroy()` dừng timer rồi `handleDisconnect` cho mọi socket local.

### Bước 1 — Test trước (RED)

Ba kịch bản, mỗi cái ứng với một câu hỏi "chuyện gì xảy ra khi…":

| Test | Cách mô phỏng | Chứng minh |
|---|---|---|
| Sống qua TTL | TTL 1s, refresh 200ms, chờ 1.6s | Timer gia hạn đúng — nếu không có timer, user sẽ offline sau 1s |
| **Crash** | TTL 1s, refresh **600 000ms** (không bao giờ kịp) | Khi một instance "im lặng", các socket mồ côi bị prune, Set về 0 |
| Tắt êm | `leaving.close()` | `online:false` được phát **đúng một lần**, Set rỗng |

Mẹo hay ở test thứ hai: **không cần `kill -9` thật** — chọn `refreshIntervalMs ≫ heartbeatTtlSec` là tạo đúng hiện tượng mà instance khác quan sát khi một instance bị giết: heartbeat không còn được gia hạn.

**Tạo file** `src/realtime/presence.lifecycle.spec.ts`:

```typescript file=src/realtime/presence.lifecycle.spec.ts
import { Socket as ClientSocket } from 'socket.io-client';
import { createInstance, TestInstance } from '../../test/instance';
import { cleanDatabase } from '../../test/db-cleanup';
import { cleanRedis } from '../../test/redis-cleanup';
import { connectSocket, emitWithAck, sleep, waitFor } from '../../test/helpers';
import { PrismaService } from '../prisma/prisma.service';
import { RoomsService } from '../rooms/rooms.service';
import { WsTicketService } from './ws-ticket.service';
import { PresenceService } from './presence.service';

describe('presence lifecycle (heartbeat, crash, shutdown)', () => {
  const instances: TestInstance[] = [];
  let sockets: ClientSocket[] = [];
  let observerInstance: TestInstance;
  let prisma: PrismaService;
  let rooms: RoomsService;

  async function boot(presence: { heartbeatTtlSec: number; refreshIntervalMs: number }) {
    const instance = await createInstance(presence);
    instances.push(instance);
    return instance;
  }

  async function connectTo(instance: TestInstance, userId: string) {
    const ticket = await instance.get<WsTicketService>(WsTicketService).issue(userId);
    const socket = await connectSocket(instance.url, ticket);
    sockets.push(socket);
    return socket;
  }

  async function createUser(email: string) {
    return prisma.user.create({ data: { email, passwordHash: 'x', displayName: email } });
  }

  beforeAll(async () => {
    observerInstance = await boot({ heartbeatTtlSec: 60, refreshIntervalMs: 20_000 });
    prisma = observerInstance.get(PrismaService);
    rooms = observerInstance.get(RoomsService);
  });

  afterAll(async () => {
    await Promise.all(instances.map((i) => i.close().catch(() => undefined)));
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
    await cleanRedis(observerInstance.redis);
    sockets = [];
  });

  afterEach(() => {
    sockets.forEach((s) => s.disconnect());
  });

  it('keeps a live socket online past the heartbeat TTL because the gateway refreshes it', async () => {
    const instance = await boot({ heartbeatTtlSec: 1, refreshIntervalMs: 200 });
    const user = await createUser('hb-live@example.com');
    await connectTo(instance, user.id);

    await sleep(1600); // > 1.5x TTL; would be offline without the refresh timer

    expect(await observerInstance.get<PresenceService>(PresenceService).isOnline(user.id)).toBe(true);
  });

  it('drops a user whose instance stopped heartbeating (simulated crash)', async () => {
    // refresh interval far longer than the TTL => this instance never refreshes in time,
    // exactly what other instances observe when it is killed with SIGKILL.
    const dying = await boot({ heartbeatTtlSec: 1, refreshIntervalMs: 600_000 });
    const user = await createUser('hb-dead@example.com');
    await connectTo(dying, user.id);
    expect(await observerInstance.get<PresenceService>(PresenceService).isOnline(user.id)).toBe(true);

    await sleep(1300);

    expect(await observerInstance.get<PresenceService>(PresenceService).isOnline(user.id)).toBe(false);
    expect(await observerInstance.redis.scard(`presence:user:${user.id}`)).toBe(0);
  });

  it('on graceful shutdown removes the instance sockets and announces online:false', async () => {
    const leaving = await boot({ heartbeatTtlSec: 60, refreshIntervalMs: 20_000 });
    const subject = await createUser('sd-subject@example.com');
    const observer = await createUser('sd-observer@example.com');
    const room = await rooms.createRoom(subject.id, { name: 'Shutdown' });
    await rooms.joinRoom(observer.id, room.id);

    const observerSocket = await connectTo(observerInstance, observer.id);
    await emitWithAck(observerSocket, 'room:subscribe', { roomId: room.id });
    const events: Array<{ userId: string; online: boolean }> = [];
    observerSocket.on('presence:update', (e) => {
      if (e.userId === subject.id) events.push(e);
    });

    await connectTo(leaving, subject.id);
    await waitFor(() => events.some((e) => e.online));

    await leaving.close();

    await waitFor(() => events.some((e) => !e.online));
    expect(await observerInstance.redis.scard(`presence:user:${subject.id}`)).toBe(0);
    expect(events.filter((e) => !e.online)).toHaveLength(1); // not duplicated by socket close handlers
  });
});
```

```bash run expect=fail match="Expected: true|waitFor timed out"
npx jest src/realtime/presence.lifecycle
```

**Vì sao đỏ.** Case "sống qua TTL" đỏ với `Expected: true / Received: false`: chưa có timer nên heartbeat 1s hết hạn rồi user bị prune thành offline. Case tắt êm: `online:false` chưa được đảm bảo. (Case crash đã xanh vì `prune` có từ Task 4 — nó khoá lại hành vi đó.)

### Bước 2 — Heartbeat timer và `onModuleDestroy` (GREEN)

**Sửa file** `src/realtime/events.gateway.ts`:

```edit file=src/realtime/events.gateway.ts
<<<<<<< SEARCH
import { HttpException, Injectable, Logger } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
=======
import { HttpException, Inject, Injectable, Logger, OnModuleDestroy } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
>>>>>>> REPLACE
<<<<<<< SEARCH
} from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
import { PresenceService } from './presence.service';
import { RoomsService } from '../rooms/rooms.service';

interface AckResponse {
=======
} from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
import { PRESENCE_OPTIONS, PresenceOptions, PresenceService } from './presence.service';
import { RoomsService } from '../rooms/rooms.service';

interface AckResponse {
>>>>>>> REPLACE
<<<<<<< SEARCH

@Injectable()
@WebSocketGateway({ cors: true, transports: ['websocket'] })
export class EventsGateway implements OnGatewayInit, OnGatewayConnection, OnGatewayDisconnect {
  private readonly logger = new Logger(EventsGateway.name);

  @WebSocketServer()
  server!: Server;
=======

@Injectable()
@WebSocketGateway({ cors: true, transports: ['websocket'] })
export class EventsGateway
  implements OnGatewayInit, OnGatewayConnection, OnGatewayDisconnect, OnModuleDestroy
{
  private readonly logger = new Logger(EventsGateway.name);
  private heartbeatTimer?: NodeJS.Timeout;

  @WebSocketServer()
  server!: Server;
>>>>>>> REPLACE
<<<<<<< SEARCH
    private readonly wsTicketService: WsTicketService,
    private readonly roomsService: RoomsService,
    private readonly presenceService: PresenceService,
  ) {}

  afterInit(server: Server): void {
=======
    private readonly wsTicketService: WsTicketService,
    private readonly roomsService: RoomsService,
    private readonly presenceService: PresenceService,
    @Inject(PRESENCE_OPTIONS) private readonly presenceOptions: PresenceOptions,
  ) {}

  afterInit(server: Server): void {
>>>>>>> REPLACE
<<<<<<< SEARCH
        next(new Error('Unauthorized'));
      }
    });
  }

  async handleConnection(client: Socket): Promise<void> {
=======
        next(new Error('Unauthorized'));
      }
    });

    this.heartbeatTimer = setInterval(
      () => void this.refreshHeartbeats(),
      this.presenceOptions.refreshIntervalMs,
    );
    this.heartbeatTimer.unref();
  }

  /** Refreshes heartbeats of the sockets connected to THIS instance only. */
  private async refreshHeartbeats(): Promise<void> {
    const local = [...this.server.sockets.sockets.values()].filter((s) => s.data.userId);
    const results = await Promise.allSettled(
      local.map((s) => this.presenceService.touch(s.data.userId as string, s.id)),
    );
    for (const r of results) {
      if (r.status === 'rejected') {
        this.logger.error(`presence heartbeat failed: ${(r.reason as Error).message}`);
      }
    }
  }

  /** Graceful shutdown: stop heartbeating and remove this instance's sockets from presence. */
  async onModuleDestroy(): Promise<void> {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    const local = [...(this.server?.sockets?.sockets.values() ?? [])];
    await Promise.all(local.map((s) => this.handleDisconnect(s)));
  }

  async handleConnection(client: Socket): Promise<void> {
>>>>>>> REPLACE
```

**Heartbeat timer.**

1. *Nghĩa là gì:* trong `afterInit`, `setInterval` gọi `refreshHeartbeats()`; hàm này lấy `this.server.sockets.sockets` — các socket **đang nối vào chính instance này** — và `touch` từng cái.
2. *Vì sao cần:* heartbeat có TTL; không ai gia hạn thì hết hạn. Gia hạn là cách một instance nói "các socket của tôi còn sống".
3. *Vì sao chỉ socket **local**:* instance A **không** gia hạn socket của B. Vì thế khi A chết, socket của A không còn ai gia hạn → hết TTL → bị prune. Đó chính là cơ chế phát hiện crash; nếu mỗi instance gia hạn tất cả socket trong Redis thì một instance chết không bao giờ bị phát hiện.
4. *Chi tiết:* `.unref()` để timer **không giữ tiến trình sống** (nếu không Jest/app không thoát được); `Promise.allSettled` + log từng lỗi để một socket lỗi không làm hỏng cả lượt; `void this.refreshHeartbeats()` cố ý không `await` trong callback timer. Quy tắc chọn chu kỳ: `refreshIntervalMs` (20s) = TTL (60s) / 3 → bỏ lỡ được hai lượt mà heartbeat chưa hết hạn.

**Graceful shutdown `onModuleDestroy`.**

1. *Nghĩa là gì:* khi app tắt, dừng timer rồi chạy đường `disconnect` cho **mọi socket local** → `SREM` và phát `online:false` nếu đó là socket cuối của user.
2. *Vì sao cần:* khi tắt êm, ta *biết* các socket sắp chết, nên báo offline ngay thay vì để người khác chờ tối đa 60s.
3. *Vì sao không phát `online:false` hai lần:* sau đó Nest đóng socket → `handleDisconnect` chạy **lần nữa** cho cùng socket, nhưng `presenceDisconnect` trả `0` vì `removed == 0` (đã gỡ rồi). Đây là lý do `disconnect` trả `removed == 1 and left == 0` (Task 4). Test khẳng định `events.filter(!online)` có **đúng 1** phần tử.
4. *Dấu `?.` / `?? []`:* phòng khi module bị huỷ trước khi gateway kịp khởi tạo (`server` còn `undefined`).

> **Thứ tự các hook tắt máy của Nest — vì sao mọi thứ vẫn chạy đúng.** Đã đọc `node_modules/@nestjs/core/nest-application-context.js` (Nest 10.4.22): `close()` chạy lần lượt `onModuleDestroy` → `beforeApplicationShutdown` → `dispose()` (đóng server Socket.IO và HTTP) → `onApplicationShutdown`. Hệ quả: (1) gateway dọn presence ở `onModuleDestroy` **khi Redis còn mở**; (2) sau đó `dispose()` đóng socket nên `handleDisconnect` chạy lần hai, **vẫn còn Redis** để trả `0`; (3) `RedisModule` chỉ đóng client ở `onApplicationShutdown` (Task 2) — **sau cùng**. Nếu bạn dời việc `quit()` Redis sang `onModuleDestroy`, thứ tự giữa các module không được đảm bảo và gateway có thể gọi Redis đã đóng. Đó là lý do Task 2 dùng `onApplicationShutdown`.

`main.ts` phải gọi `enableShutdownHooks()` thì Nest mới chạy chuỗi hook này khi nhận SIGTERM/SIGINT (Task 9).

```bash run timeout=300 match="Tests:\s+3 passed"
npx jest src/realtime/presence.lifecycle
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: heartbeat refresh timer and graceful-shutdown presence cleanup"
```

---

## Task 8: `GET /rooms/:roomId/presence` (TDD)

**Mục tiêu.** Endpoint REST trả danh sách thành viên **đang online** của một phòng: `{ onlineUserIds: string[] }`. **Vì sao ở lúc này:** có `PresenceService.onlineAmong` (Task 4) và `RoomsService.listMemberIds` (Task 5); gateway đã phát delta (Task 6) nên giờ cần "nguồn sự thật" để client đọc trạng thái hiện tại.

**File:** Tạo `src/realtime/presence.controller.ts`, `src/realtime/presence.controller.spec.ts`; Sửa `src/realtime/realtime.module.ts`.

**Hợp đồng tạo ra:** `GET /rooms/:roomId/presence` (JWT bắt buộc) → `200 { onlineUserIds }`; `401` không token; `403` nếu không phải thành viên phòng.

**Vì sao cần REST khi đã có `presence:update`?** Event chỉ là **delta** (thay đổi). Client mới mở phòng, vừa kết nối lại, hoặc lỡ event (pub/sub không lưu, xem Task 2) thì **không biết trạng thái hiện tại**. REST là nguồn sự thật; event chỉ để cập nhật nhanh. Vì thế web (Task 9) tải REST khi mở phòng và khi kết nối lại.

### Bước 1 — Test trước (RED)

Bốn case chạy qua **HTTP thật** trên một instance thật (harness Task 6): `401` không token · `403` không phải thành viên · chỉ liệt kê thành viên **đang online** (không liệt kê người offline) · user mở hai tab được tính **một** lần và hết online sau khi đóng cả hai (kiểm ở tầng HTTP).

**Tạo file** `src/realtime/presence.controller.spec.ts`:

```typescript file=src/realtime/presence.controller.spec.ts
import { Socket as ClientSocket } from 'socket.io-client';
import { createInstance, TestInstance } from '../../test/instance';
import { cleanDatabase } from '../../test/db-cleanup';
import { cleanRedis } from '../../test/redis-cleanup';
import { connectSocket } from '../../test/helpers';
import { AuthService } from '../auth/auth.service';
import { PrismaService } from '../prisma/prisma.service';
import { RoomsService } from '../rooms/rooms.service';
import { WsTicketService } from './ws-ticket.service';
import { PresenceService } from './presence.service';

describe('GET /rooms/:roomId/presence', () => {
  let app: TestInstance;
  let prisma: PrismaService;
  let rooms: RoomsService;
  let sockets: ClientSocket[] = [];

  beforeAll(async () => {
    app = await createInstance();
    prisma = app.get(PrismaService);
    rooms = app.get(RoomsService);
  });

  afterAll(async () => {
    await app.close();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
    await cleanRedis(app.redis);
    sockets = [];
  });

  afterEach(() => {
    sockets.forEach((s) => s.disconnect());
  });

  async function registerUser(email: string) {
    const { accessToken } = await app
      .get<AuthService>(AuthService)
      .register({ email, password: 'password123', displayName: email });
    const user = await prisma.user.findUniqueOrThrow({ where: { email } });
    return { id: user.id, accessToken };
  }

  async function goOnline(userId: string) {
    const ticket = await app.get<WsTicketService>(WsTicketService).issue(userId);
    const socket = await connectSocket(app.url, ticket);
    sockets.push(socket);
    await app.get<PresenceService>(PresenceService).isOnline(userId); // ensure round-trip
    return socket;
  }

  function get(roomId: string, token?: string) {
    return fetch(`${app.url}/rooms/${roomId}/presence`, {
      headers: token ? { Authorization: `Bearer ${token}` } : {},
    });
  }

  it('returns 401 without a token', async () => {
    const res = await get('any-room');
    expect(res.status).toBe(401);
  });

  it('returns 403 when the caller is not a member of the room', async () => {
    const owner = await registerUser('pc-owner@example.com');
    const outsider = await registerUser('pc-outsider@example.com');
    const room = await rooms.createRoom(owner.id, { name: 'Private' });

    const res = await get(room.id, outsider.accessToken);

    expect(res.status).toBe(403);
  });

  it('lists only the members that are currently online', async () => {
    const me = await registerUser('pc-me@example.com');
    const online = await registerUser('pc-online@example.com');
    const offline = await registerUser('pc-offline@example.com');
    const room = await rooms.createRoom(me.id, { name: 'Team' });
    await rooms.joinRoom(online.id, room.id);
    await rooms.joinRoom(offline.id, room.id);
    await goOnline(online.id);

    const res = await get(room.id, me.accessToken);

    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ onlineUserIds: [online.id] });
  });

  it('counts a user online with two tabs once, and offline after both close', async () => {
    const me = await registerUser('pc-me2@example.com');
    const peer = await registerUser('pc-peer@example.com');
    const room = await rooms.createRoom(me.id, { name: 'Tabs' });
    await rooms.joinRoom(peer.id, room.id);
    const tab1 = await goOnline(peer.id);
    const tab2 = await goOnline(peer.id);

    tab1.disconnect();
    await new Promise((r) => setTimeout(r, 300));
    expect(await (await get(room.id, me.accessToken)).json()).toEqual({ onlineUserIds: [peer.id] });

    tab2.disconnect();
    await new Promise((r) => setTimeout(r, 300));
    expect(await (await get(room.id, me.accessToken)).json()).toEqual({ onlineUserIds: [] });
  });
});
```

```bash run expect=fail match="Cannot find module|404"
npx jest src/realtime/presence.controller
```

**Vì sao đỏ.** Chưa có route nên Nest trả `404` thay vì `401/403/200` — các khẳng định `toBe(401)`… đỏ với `Expected: 401 / Received: 404`.

### Bước 2 — Controller và đăng ký module (GREEN)

**Tạo file** `src/realtime/presence.controller.ts`:

```typescript file=src/realtime/presence.controller.ts
import { Controller, Get, Param, Req, UseGuards } from '@nestjs/common';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { RoomsService } from '../rooms/rooms.service';
import { PresenceService } from './presence.service';

@Controller('rooms')
@UseGuards(JwtAuthGuard)
export class PresenceController {
  constructor(
    private readonly roomsService: RoomsService,
    private readonly presenceService: PresenceService,
  ) {}

  @Get(':roomId/presence')
  async getPresence(
    @Req() req: { user: { id: string } },
    @Param('roomId') roomId: string,
  ): Promise<{ onlineUserIds: string[] }> {
    await this.roomsService.assertMember(req.user.id, roomId);
    const memberIds = await this.roomsService.listMemberIds(roomId);
    return { onlineUserIds: await this.presenceService.onlineAmong(memberIds) };
  }
}
```

**Sửa file** `src/realtime/realtime.module.ts`:

```edit file=src/realtime/realtime.module.ts
<<<<<<< SEARCH
import { Module } from '@nestjs/common';
import { RoomsModule } from '../rooms/rooms.module';
import { WsTicketService } from './ws-ticket.service';
import { EventsGateway } from './events.gateway';
import {
  DEFAULT_PRESENCE_OPTIONS,
  PRESENCE_OPTIONS,
=======
import { Module } from '@nestjs/common';
import { PassportModule } from '@nestjs/passport';
import { RoomsModule } from '../rooms/rooms.module';
import { WsTicketService } from './ws-ticket.service';
import { EventsGateway } from './events.gateway';
import { PresenceController } from './presence.controller';
import {
  DEFAULT_PRESENCE_OPTIONS,
  PRESENCE_OPTIONS,
>>>>>>> REPLACE
<<<<<<< SEARCH
} from './presence.service';

@Module({
  imports: [RoomsModule],
  providers: [
    WsTicketService,
    EventsGateway,
=======
} from './presence.service';

@Module({
  imports: [RoomsModule, PassportModule],
  controllers: [PresenceController],
  providers: [
    WsTicketService,
    EventsGateway,
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* controller kiểm user là thành viên (`assertMember` → `403` nếu không), lấy mọi `memberId`, rồi hỏi presence ai trong số đó đang online.
2. *Vì sao `assertMember`:* không cho người ngoài dò ai đang online trong phòng riêng; tái dùng hàm của Phase 1.
3. *Vì sao `onlineAmong` thay vì N lần `isOnline`:* một pipeline = một round-trip Redis cho cả phòng.
4. *Hoạt động thế nào:* `JwtAuthGuard` (Phase 1) gắn `req.user`; `RealtimeModule` thêm `controllers` và import `PassportModule` để guard JWT hoạt động trong ngữ cảnh module này.

```bash run timeout=300 match="Tests:\s+4 passed"
npx jest src/realtime/presence.controller && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add GET /rooms/:roomId/presence"
```

---

## Task 9: Nối dây production (`main.ts`) và hiển thị "Online now" trên web

**Mục tiêu.** (1) `main.ts` gắn `RedisIoAdapter` và bật shutdown hooks — nếu thiếu, **app thật** không chạy đa instance dù test xanh. (2) Web có route proxy `presence`, client dùng `transports: ['websocket']` và hiển thị `Online now: N`. **Vì sao ở lúc này:** toàn bộ phía server đã xong và đã được test; còn lại chỉ là "dây" khởi động và giao diện.

**File:** Sửa `src/main.ts`, `web/app/chat/chat-client.tsx`; Tạo `web/app/api/rooms/[roomId]/presence/route.ts`.

**Không có test tự động cho task này** (spec đã miễn): `main.ts` chỉ chạy khi khởi động thật, giao diện web không có test. Ta kiểm bằng **typecheck** ngay sau đây và bằng **smoke test hai tiến trình thật** ở Task 12.

### Bước 1 — `main.ts`

**Sửa file** `src/main.ts`:

```edit file=src/main.ts
<<<<<<< SEARCH
import { NestFactory } from '@nestjs/core';
import { ValidationPipe } from '@nestjs/common';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
  await app.listen(process.env.PORT ?? 3000);
}
bootstrap();
=======
import { NestFactory } from '@nestjs/core';
import { ValidationPipe } from '@nestjs/common';
import Redis from 'ioredis';
import { AppModule } from './app.module';
import { REDIS } from './redis/redis.constants';
import { RedisIoAdapter } from './redis/redis-io.adapter';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
  app.useWebSocketAdapter(new RedisIoAdapter(app, app.get<Redis>(REDIS)));
  app.enableShutdownHooks(); // SIGTERM/SIGINT => gateway cleans presence, then Redis quits
  await app.listen(process.env.PORT ?? 3000);
}
bootstrap();
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* `useWebSocketAdapter(new RedisIoAdapter(app, app.get(REDIS)))` thay adapter mặc định của Nest; `enableShutdownHooks()` bật việc Nest lắng nghe SIGTERM/SIGINT.
2. *Vì sao cần:* `createInstance` trong test tự gắn adapter nên test xanh, nhưng `main.ts` thì phải làm bằng tay — quên dòng này thì hai instance thật **không** thấy nhau. Thiếu `enableShutdownHooks()` thì `onModuleDestroy` của gateway (Task 7) không chạy khi nhận SIGTERM, tức dọn presence tắt êm chỉ có trong test.
3. *Vì sao chọn cách này:* lấy **cùng** client `REDIS` từ container (`app.get`) để adapter `duplicate()` từ đó (Task 2), không tạo cấu hình kết nối thứ hai.
4. *Hoạt động thế nào:* SIGTERM → Nest chạy `onModuleDestroy` (gateway dọn presence) → … → `onApplicationShutdown` (Redis `quit`) — đúng thứ tự đã nêu ở Task 7.

### Bước 2 — Proxy BFF và `chat-client.tsx`

Cùng mô hình BFF của Phase 2: trình duyệt gọi Next.js, Next.js dùng `nestFetch` đính token từ cookie httpOnly rồi gọi NestJS; trình duyệt không bao giờ thấy JWT.

**Tạo file** `web/app/api/rooms/[roomId]/presence/route.ts`:

```typescript file=web/app/api/rooms/[roomId]/presence/route.ts
import { NextResponse } from 'next/server';
import { nestFetch } from '../../../../../lib/nest-fetch';

export async function GET(_request: Request, { params }: { params: { roomId: string } }) {
  const nestResponse = await nestFetch(`/rooms/${params.roomId}/presence`);
  return NextResponse.json(await nestResponse.json(), { status: nestResponse.status });
}
```

Bản đầu của `chat-client.tsx` (đúng như plan cũ viết): nhận `presence:update` thì **vá cục bộ** danh sách online (thêm/bớt `userId`).

**Sửa file** `web/app/chat/chat-client.tsx`:

```edit file=web/app/chat/chat-client.tsx
<<<<<<< SEARCH
  const [newRoomName, setNewRoomName] = useState('');
  const [joinRoomId, setJoinRoomId] = useState('');
  const [draft, setDraft] = useState('');
  const socketRef = useRef<Socket | null>(null);
  const activeRoomIdRef = useRef<string | null>(null);

=======
  const [newRoomName, setNewRoomName] = useState('');
  const [joinRoomId, setJoinRoomId] = useState('');
  const [draft, setDraft] = useState('');
  const [onlineUserIds, setOnlineUserIds] = useState<string[]>([]);
  const socketRef = useRef<Socket | null>(null);
  const activeRoomIdRef = useRef<string | null>(null);

>>>>>>> REPLACE
<<<<<<< SEARCH
    // fast unmount is handled entirely by calling socket.disconnect() in the
    // cleanup below, which is safe to call regardless of connection state.
    const socket = io(process.env.NEXT_PUBLIC_NEST_URL ?? 'http://localhost:3000', {
      auth: (cb) => {
        fetch('/api/ws-ticket')
          .then((res) => res.json())
=======
    // fast unmount is handled entirely by calling socket.disconnect() in the
    // cleanup below, which is safe to call regardless of connection state.
    const socket = io(process.env.NEXT_PUBLIC_NEST_URL ?? 'http://localhost:3000', {
      transports: ['websocket'], // no sticky sessions needed behind a load balancer
      auth: (cb) => {
        fetch('/api/ws-ticket')
          .then((res) => res.json())
>>>>>>> REPLACE
<<<<<<< SEARCH
      }
    });

    socket.on('connect', () => {
      if (activeRoomIdRef.current) {
        socket.emit('room:subscribe', { roomId: activeRoomIdRef.current });
      }
    });

=======
      }
    });

    socket.on('presence:update', ({ userId, online }: { userId: string; online: boolean }) => {
      setOnlineUserIds((prev) => {
        const without = prev.filter((id) => id !== userId);
        return online ? [...without, userId] : without;
      });
    });

    socket.on('connect', () => {
      const roomId = activeRoomIdRef.current;
      if (roomId) {
        socket.emit('room:subscribe', { roomId });
        void loadPresence(roomId); // deltas may have been missed while disconnected
      }
    });

>>>>>>> REPLACE
<<<<<<< SEARCH
    };
  }, []);

  async function selectRoom(roomId: string) {
    setActiveRoomId(roomId);
    socketRef.current?.emit('room:subscribe', { roomId });

    const res = await fetch(`/api/rooms/${roomId}/messages`);
    const { items } = await res.json();
=======
    };
  }, []);

  async function loadPresence(roomId: string) {
    const res = await fetch(`/api/rooms/${roomId}/presence`);
    if (!res.ok) return;
    const { onlineUserIds: ids } = await res.json();
    if (roomId === activeRoomIdRef.current) setOnlineUserIds(ids);
  }

  async function selectRoom(roomId: string) {
    setActiveRoomId(roomId);
    activeRoomIdRef.current = roomId;
    socketRef.current?.emit('room:subscribe', { roomId });
    void loadPresence(roomId);

    const res = await fetch(`/api/rooms/${roomId}/messages`);
    const { items } = await res.json();
>>>>>>> REPLACE
<<<<<<< SEARCH
            <li key={m.id}>{m.content}</li>
          ))}
        </ul>
        {activeRoomId && (
          <div>
            <input value={draft} onChange={(e) => setDraft(e.target.value)} />
=======
            <li key={m.id}>{m.content}</li>
          ))}
        </ul>
        {activeRoomId && <p>Online now: {onlineUserIds.length}</p>}
        {activeRoomId && (
          <div>
            <input value={draft} onChange={(e) => setDraft(e.target.value)} />
>>>>>>> REPLACE
```

- `transports: ['websocket']` — khớp với server (Task 3).
- `socket.on('connect')`: subscribe phòng đang mở **và** `loadPresence` vì khi mất kết nối có thể đã lỡ delta.
- `selectRoom` đặt `activeRoomIdRef.current = roomId` **ngay** (không chờ effect) rồi mới `loadPresence`; `loadPresence` chỉ `setState` khi `roomId === activeRoomIdRef.current` — chống **kết quả cũ về muộn** (chuyển phòng nhanh A→B, phản hồi của A đến sau B không được ghi đè).

```bash run timeout=300
npx tsc --noEmit
(cd web && npx tsc --noEmit)
```

#### ⚠ Lỗi hay gặp: vá cục bộ danh sách online theo `presence:update` làm đếm sai

- **Triệu chứng.** Đang xem phòng A (3 người). Một người **chỉ ở phòng B** online/offline → "Online now" ở phòng A **tăng/giảm** dù người đó không thuộc phòng A. Khi chuyển từ phòng A sang B, con số của A còn hiện một lúc trước khi dữ liệu của B về.
- **Nguyên nhân gốc.** Socket của client **đã subscribe mọi phòng từng mở** (`room:subscribe` chưa bao giờ được huỷ khi đổi phòng), nên nó nhận `presence:update` của người thuộc các phòng đó, không riêng phòng đang xem. Callback ở bản đầu thêm/bớt mọi `userId` nhận được vào `onlineUserIds` → danh sách chứa user lạ. Ngoài ra `onlineUserIds` không được xoá khi đổi phòng. (Nguồn: commit `e5a1a3e`; lý do trong thân commit.)
- **Các phương án.**
  - **A. Lọc cục bộ:** giữ vá nhưng chỉ nhận nếu `userId` thuộc danh sách thành viên phòng đang xem. Cần client giữ danh sách thành viên (thêm một API/state) và vẫn sai nếu event đến lệch thứ tự giữa các instance.
  - **B. Re-fetch từ API:** khi có `presence:update` bất kỳ, gọi lại `GET …/presence` của phòng đang xem. Dùng đúng nguồn sự thật của Task 8; luôn đúng kể cả event lệch thứ tự hay bị mất. Tốn thêm một request mỗi lần có chuyển trạng thái.
  - **C. Hủy `room:subscribe` phòng cũ khi đổi phòng.** Giảm event thừa nhưng đổi hành vi nhắn tin (mất tin nhắn realtime ở phòng cũ) — ngoài phạm vi, và không chữa được event lệch thứ tự.
- **Chọn gì & vì sao.** **B.** `presence:update` chỉ mang tính **gợi ý (advisory)** — spec đã ghi nó có thể đến lệch thứ tự giữa các instance — nên client coi REST là nguồn sự thật. Chi phí một request nhỏ là chấp nhận được. Thêm `setOnlineUserIds([])` khi đổi phòng để không hiện số của phòng trước.
- **Cách sửa.**

**Sửa file** `web/app/chat/chat-client.tsx`:

```edit file=web/app/chat/chat-client.tsx
<<<<<<< SEARCH
      }
    });

    socket.on('presence:update', ({ userId, online }: { userId: string; online: boolean }) => {
      setOnlineUserIds((prev) => {
        const without = prev.filter((id) => id !== userId);
        return online ? [...without, userId] : without;
      });
    });

    socket.on('connect', () => {
=======
      }
    });

    // The event may concern a user outside the active room (sockets stay subscribed
    // to every room they opened), so re-sync from the API instead of patching locally.
    socket.on('presence:update', () => {
      const roomId = activeRoomIdRef.current;
      if (roomId) void loadPresence(roomId);
    });

    socket.on('connect', () => {
>>>>>>> REPLACE
<<<<<<< SEARCH

  async function selectRoom(roomId: string) {
    setActiveRoomId(roomId);
    activeRoomIdRef.current = roomId;
    socketRef.current?.emit('room:subscribe', { roomId });
    void loadPresence(roomId);
=======

  async function selectRoom(roomId: string) {
    setActiveRoomId(roomId);
    setOnlineUserIds([]);
    activeRoomIdRef.current = roomId;
    socketRef.current?.emit('room:subscribe', { roomId });
    void loadPresence(roomId);
>>>>>>> REPLACE
```

- **Cách kiểm chứng.** Không có test giao diện tự động (xem đầu task). Kiểm bằng typecheck dưới đây; kiểm hành vi bằng tay: mở hai trình duyệt, xem phòng A trong khi một người chỉ thuộc phòng B online/offline → con số của A không đổi.

```bash run timeout=300
(cd web && npx tsc --noEmit)
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: wire RedisIoAdapter + shutdown hooks and show room presence in web client"
```

---

## Task 10: Củng cố sau review — Set presence phải có TTL, và test race connect/disconnect

**Mục tiêu.** Hai việc nhỏ phát sinh sau khi review code đã chạy: (1) key `presence:user:{userId}` phải **tự hết hạn** — bản đầu để nó sống vĩnh viễn nếu instance chết; (2) khoá lại bằng test một race dễ bị bỏ sót: client **kết nối rồi ngắt ngay**. **Vì sao là task riêng:** đây là bước thật mà người đi trước phải làm *sau* khi mọi tính năng chạy xanh (commit `9845b81`), không phải lỗi gõ nhầm trong code mẫu — theo README §5 cách (b).

**File:** Sửa `src/realtime/presence.service.ts`, `src/realtime/presence.service.spec.ts`, `src/realtime/multi-instance.spec.ts`.

**Hợp đồng:** sau mỗi `connect`/`touch`, key Set của user có TTL = `3 × heartbeatTtlSec`.

### 10a. Set presence rò rỉ vĩnh viễn nếu instance chết

- **Triệu chứng.** Alice chỉ có socket trên instance A; A bị `kill -9`. Heartbeat của Alice hết hạn sau 60s (đúng thiết kế) và Alice được coi là offline — **nhưng** key `presence:user:alice` (một Set chỉ chứa `socketId` mồ côi) vẫn nằm trong Redis. Nếu Alice không bao giờ quay lại thì **không có thao tác nào chạm vào key đó** để `prune` dọn → nó tồn tại mãi. Kiểm: `redis-cli TTL presence:user:alice` trả `-1` (không hết hạn).
- **Nguyên nhân gốc.** Cơ chế dọn của Task 4 là **lười (lazy)**: `prune` chỉ chạy khi có `connect`/`disconnect`/`isOnline` cho *đúng user đó*. Heartbeat có TTL nên "sống/chết" đúng, nhưng chính cái **Set** (nguồn "ai được tính") không có TTL nào. Hậu quả là một rò rỉ bộ nhớ chậm: mỗi user từng gặp instance chết để lại một key. Spec ban đầu có ghi "Set có TTL 3 × `HEARTBEAT_TTL`" nhưng plan/code đầu quên làm (xem explain cũ, mục "Điều chỉnh", #1).
- **Các phương án.**
  - **A. `EXPIRE` ngay trong hai script ghi (`presenceConnect`, `presenceTouch`):** mỗi lần user hoạt động, Set được đặt hạn `3 × TTL`; không hoạt động nữa thì Set tự biến mất. Một dòng Lua, vẫn nguyên tử, không thêm thành phần nào.
  - **B. Một "reaper" định kỳ `SCAN` mọi `presence:user:*` rồi `prune`:** dọn triệt để và còn có thể phát `online:false` cho user mà instance chết (hiện chưa ai làm). Nhưng thêm một tiến trình/khoá phân tán để chọn ai chạy reaper, `SCAN` tốn trên keyspace lớn — quá nặng cho phase này.
  - **C. Đặt TTL của Set bằng đúng `heartbeatTtlSec` (1×).** Về lý thuyết đủ vì cả hai được gia hạn cùng lúc; nhưng không có lề: một lượt `touch` trễ vài giây có thể làm Set biến mất trước khi heartbeat được gia hạn.
- **Chọn gì & vì sao.** **A với hệ số 3.** Nhẹ nhất, nằm trong script đã nguyên tử. Hệ số 3 là lề an toàn (spec chọn 3×; lý do cụ thể *suy luận từ spec*, không có ghi chép riêng): Set luôn sống lâu hơn mọi heartbeat còn hiệu lực nên không bao giờ "mất Set" khi socket còn sống. Không thêm `EXPIRE` vào `presenceDisconnect`: lúc đó Set chỉ co lại, và Redis tự xoá key khi Set rỗng. Reaper (B) để dành cho phase sau nếu cần.
- **Cách sửa.** Test trước (RED), rồi thêm `EXPIRE` vào hai script.
- **Cách kiểm chứng.** Test mới `puts a TTL on the user Set…` (đỏ rồi xanh).

**Sửa file** `src/realtime/presence.service.spec.ts`:

```edit file=src/realtime/presence.service.spec.ts
<<<<<<< SEARCH
    expect(await service.isOnline('u1')).toBe(true);
  });

  it('onlineAmong returns only online users and handles an empty list', async () => {
    await service.connect('u1', 'sock-a');
    await service.connect('u3', 'sock-c');
=======
    expect(await service.isOnline('u1')).toBe(true);
  });

  it('puts a TTL on the user Set so a crashed instance cannot leak it forever', async () => {
    await service.connect('u1', 'sock-a');
    const ttl = await redis.ttl('presence:user:u1');
    expect(ttl).toBeGreaterThan(0);
    expect(ttl).toBeLessThanOrEqual(3);
  });

  it('onlineAmong returns only online users and handles an empty list', async () => {
    await service.connect('u1', 'sock-a');
    await service.connect('u3', 'sock-c');
>>>>>>> REPLACE
```

```bash run expect=fail match="Received:\s+-1"
npx jest src/realtime/presence.service
```

**Vì sao đỏ.** Không có `EXPIRE` nên `redis.ttl(...)` trả `-1` (key tồn tại nhưng không hết hạn): `Expected: > 0, Received: -1`. Đỏ đúng lý do.

**Sửa file** `src/realtime/presence.service.ts`:

```edit file=src/realtime/presence.service.ts
<<<<<<< SEARCH
local before = prune(KEYS[1])
redis.call('SADD', KEYS[1], ARGV[1])
redis.call('SET', 'presence:socket:' .. ARGV[1], ARGV[2], 'EX', ARGV[3])
if before == 0 then return 1 else return 0 end`,
    });
    this.client.defineCommand('presenceDisconnect', {
=======
local before = prune(KEYS[1])
redis.call('SADD', KEYS[1], ARGV[1])
redis.call('SET', 'presence:socket:' .. ARGV[1], ARGV[2], 'EX', ARGV[3])
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]) * 3)
if before == 0 then return 1 else return 0 end`,
    });
    this.client.defineCommand('presenceDisconnect', {
>>>>>>> REPLACE
<<<<<<< SEARCH
      numberOfKeys: 1,
      lua: `redis.call('SADD', KEYS[1], ARGV[1])
redis.call('SET', 'presence:socket:' .. ARGV[1], ARGV[2], 'EX', ARGV[3])
return 1`,
    });
    this.client.defineCommand('presenceIsOnline', {
=======
      numberOfKeys: 1,
      lua: `redis.call('SADD', KEYS[1], ARGV[1])
redis.call('SET', 'presence:socket:' .. ARGV[1], ARGV[2], 'EX', ARGV[3])
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]) * 3)
return 1`,
    });
    this.client.defineCommand('presenceIsOnline', {
>>>>>>> REPLACE
```

```bash run timeout=300 match="Tests:\s+13 passed"
npx jest src/realtime/presence.service
```

### 10b. Race: client kết nối rồi ngắt ngay — chỉ thêm test, không đổi code

- **Triệu chứng cần loại trừ.** Client mở kết nối rồi đóng gần như tức thì, khi `handleConnection` (đang `await` Lua `connect`) chưa xong. Nếu lệnh `disconnect` chạy **trước** lệnh `connect` trên Redis, Set sẽ chứa một `socketId` mà không ai gỡ → user "online ảo" cho tới khi heartbeat hết hạn.
- **Nguyên nhân (vì sao đây là câu hỏi đáng hỏi).** Hai handler chạy bất đồng bộ và độc lập; thứ tự thực thi trên Redis chỉ đúng nếu hai lệnh đi **cùng một kết nối ioredis theo đúng thứ tự gửi**. Ta đã đọc `node_modules/ioredis/built/Script.js` (ioredis 6.0.0): lệnh Lua tuỳ biến được chuyển thành `EVAL` ở lần đầu trên mỗi socket rồi `EVALSHA`, và các lệnh trên một socket được Redis xử lý tuần tự đúng thứ tự gửi. `handleConnection` gửi lệnh `connect` **đồng bộ** (trước mọi `await`) nên luôn đi trước `disconnect` của cùng socket.
- **Các phương án.**
  - **A. Chỉ thêm test hồi quy** vì đảm bảo thứ tự đã có sẵn nhờ một kết nối ioredis. Rẻ; nhược: nếu sau này ai đó chuyển `connect` sang kết nối khác hoặc thêm `await` trước lệnh gửi thì test mới cứu.
  - **B. Thêm cờ "đã disconnect" trong gateway** để bỏ qua `connect` muộn. Thêm trạng thái, thêm đường code, không cần thiết khi (A) đúng.
  - **C. Dùng khoá/`WATCH` giữa connect và disconnect.** Quá nặng.
- **Chọn gì & vì sao.** **A** — commit thật (`9845b81`) chỉ thêm test, không đổi `events.gateway.ts`. Test lặp 15 vòng (xen kẽ A/B) rồi khẳng định Set rỗng và user offline.
- **Cách kiểm chứng.** Test dưới đây. Lưu ý: nó **xanh ngay lần đầu** (không có bước RED) vì nó khoá một hành vi đã đúng — đó là chủ ý của loại test hồi quy này.

**Sửa file** `src/realtime/multi-instance.spec.ts`:

```edit file=src/realtime/multi-instance.spec.ts
<<<<<<< SEARCH
      expect(events[1]).toEqual({ userId: subject.id, online: false });
    });

    it('does not send presence updates for rooms the user is not a member of', async () => {
      const subject = await createUser('p-subj2@example.com');
      const stranger = await createUser('p-stranger@example.com');
=======
      expect(events[1]).toEqual({ userId: subject.id, online: false });
    });

    it('leaves no orphan socket when clients connect and disconnect immediately', async () => {
      const user = await createUser('p-race@example.com');

      for (let i = 0; i < 15; i++) {
        const socket = await connectTo(i % 2 === 0 ? a : b, user.id);
        socket.disconnect(); // closes while the server's connect handler may still be running
      }

      await waitFor(async () => (await a.redis.scard(`presence:user:${user.id}`)) === 0, 5000);
      expect(await a.get<PresenceService>(PresenceService).isOnline(user.id)).toBe(false);
    });

    it('does not send presence updates for rooms the user is not a member of', async () => {
      const subject = await createUser('p-subj2@example.com');
      const stranger = await createUser('p-stranger@example.com');
>>>>>>> REPLACE
```

```bash run timeout=300 match="Tests:\s+6 passed"
npx jest src/realtime/multi-instance
```

### Commit

```bash run timeout=900 match="Tests:\s+\d+ passed"
npx tsc --noEmit
npx jest
```

```bash run
git add -A && git commit -qm "fix: expire presence user Set, add connect/disconnect race guard test"
```

---

## Task 11: Hotfix web — làm mới access token trong middleware trước khi render `/chat`

**Mục tiêu.** Tải lại trang `/chat` sau khi access token (15 phút) hết hạn **không** bị đá về `/login` khi refresh token còn hạn. **Vì sao là task riêng:** commit `ebe951a` là một bản vá **sau** khi phase đã xong (Phase 2 đã gắn cờ lỗi này và hoãn lại); plan cũ bỏ sót hoàn toàn. Người làm theo plan cũ sẽ có một trang chat hỏng sau 15 phút.

**File:** Tạo `web/middleware.ts`.

**Hợp đồng:** middleware chạy cho `/chat/:path*`; nếu access token thiếu/hết hạn **và** có refresh token → gọi `POST /auth/refresh`, ghi cặp token mới vào **request đang xử lý** (để Server Component thấy ngay) và vào **response** (để trình duyệt lưu).

### 11a. Reload sau 15 phút bị đá về `/login`

- **Triệu chứng.** Đăng nhập, đợi quá 15 phút (hoặc xoá/làm hỏng `access_token` nhưng giữ `refresh_token`), bấm F5 ở `/chat` → bị chuyển sang `/login`, dù phiên (refresh token) vẫn hợp lệ.
- **Nguyên nhân gốc.** `web/app/chat/page.tsx` là **Server Component**: nó đọc `cookies().get('access_token')` rồi gọi Nest `/rooms`; khi Nest trả `401` (token hết hạn) nó `redirect('/login')`. Cơ chế làm mới token của dự án (`nestFetch`) chỉ nằm trong **Route Handler** (`app/api/**/route.ts`), nơi ghi cookie được. Server Component **không thể ghi cookie lúc render**, nên không có chỗ nào để làm mới → không bao giờ làm mới được. (Nguồn: thân commit `ebe951a`.)
- **Các phương án.**
  - **A. Middleware của Next.js.** Chạy **trước** khi Server Component render và được phép ghi cookie; có thể chuyển token mới vào chính request đó. Cần giải mã `exp` của JWT ở Edge runtime (không có `Buffer`/thư viện nặng).
  - **B. Chuyển việc tải danh sách phòng sang client** (`useEffect` gọi `/api/rooms` qua `nestFetch`). Dùng lại cơ chế có sẵn nhưng đổi kiến trúc trang (mất server-side render lần đầu, nhấp nháy giao diện), và vẫn phải xử lý trạng thái chưa đăng nhập ở client.
  - **C. Tăng thời hạn access token (vd. 24h).** Một dòng cấu hình nhưng phá mục đích token ngắn hạn; chỉ che lỗi.
- **Chọn gì & vì sao.** **A.** Giữ nguyên mô hình "trang render ở server, token ở cookie httpOnly" và vá đúng chỗ thiếu. Đánh đổi: thêm một file middleware và một lần gọi `/auth/refresh` ở request đầu sau khi hết hạn.
- **Cách sửa.** Xem file dưới. Điểm mấu chốt:
  1. `isExpired`: giải mã phần payload của JWT bằng `atob` (Edge runtime có `atob`, không có `Buffer`), đọc `exp`; thiếu/hỏng/hết hạn đều coi là hết hạn.
  2. Chỉ làm mới khi **có** `refresh_token`; không có thì `NextResponse.next()` để trang tự chuyển về `/login` như cũ. Refresh thất bại (token bị thu hồi/hết hạn) cũng cho đi tiếp.
  3. `request.cookies.set(...)` rồi `NextResponse.next({ request })`: **chuyển cặp token mới vào chính request này** nên `cookies().get('access_token')` trong `page.tsx` thấy token mới ngay; `response.cookies.set(..., { httpOnly: true, path: '/' })` lưu về trình duyệt cho các request sau.
  4. Cả **hai** token được ghi lại vì backend **xoay vòng** refresh token (Phase 1): dùng lại refresh token cũ sẽ bị coi là bị đánh cắp và thu hồi toàn bộ phiên — cùng lý do `nestFetch` luôn lưu cặp token mới.
- **Cách kiểm chứng.** Không có test tự động cho phần web (không có hạ tầng test giao diện). Ta tái hiện đúng kịch bản của commit: chạy Nest và Next thật, đăng nhập lấy `refresh_token`, tạo một `access_token` giả **đã hết hạn**, rồi `GET /chat`. Trước khi có middleware → `307` về `/login`; sau khi có → `200` kèm `Set-Cookie` mới.

Script kiểm tra (ghi ra thư mục tạm, không nằm trong repo). Nó tự dựng và tự **tắt** Nest (cổng 3300) và Next (cổng 3310):

```bash run
cat > "${TMPDIR:-/tmp}/p3-chat-reload-check.sh" <<'SCRIPT'
#!/usr/bin/env bash
# Prints "status=<http code> location=<redirect target>" for GET /chat with an expired access token.
set -euo pipefail
ROOT="$(pwd)"
LOGDIR="$(mktemp -d)"
cleanup() {
  for pg in "${NEST_PID:-}" "${WEB_PID:-}"; do
    [ -n "$pg" ] && kill -- "-$pg" 2>/dev/null || true
  done
  wait 2>/dev/null || true
}
trap cleanup EXIT

npm run build >"$LOGDIR/build.log" 2>&1
(set -a; . ./.env; set +a; PORT=3300 setsid node dist/main.js >"$LOGDIR/nest.log" 2>&1 & echo $! >"$LOGDIR/nest.pid")
NEST_PID="$(cat "$LOGDIR/nest.pid")"
(cd web && NEST_URL=http://localhost:3300 setsid node node_modules/next/dist/bin/next dev -p 3310 >"$LOGDIR/web.log" 2>&1 & echo $! >"$LOGDIR/web.pid")
WEB_PID="$(cat "$LOGDIR/web.pid")"

for _ in $(seq 1 120); do
  curl -s --max-time 30 -o /dev/null localhost:3300/auth/me && break; sleep 0.5
done

EMAIL="reload-$(date +%s%N)@example.com"
TOKENS="$(curl -s --max-time 30 -X POST localhost:3300/auth/register -H 'Content-Type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"password123\",\"displayName\":\"Reload\"}")"
REFRESH="$(printf '%s' "$TOKENS" | node -e 'process.stdin.on("data",d=>console.log(JSON.parse(d).refreshToken))')"
# A JWT-shaped token whose exp is in the past; the middleware only decodes exp.
EXPIRED="$(node -e '
const b=(o)=>Buffer.from(JSON.stringify(o)).toString("base64url");
console.log(b({alg:"HS256",typ:"JWT"})+"."+b({sub:"x",exp:1})+".sig")')"

for _ in $(seq 1 120); do
  curl -s --max-time 30 -o /dev/null localhost:3310/login && break; sleep 0.5
done

curl -s --max-time 120 -o /dev/null -D "$LOGDIR/headers.txt" -w 'status=%{http_code} location=%{redirect_url}\n' \
  -H "Cookie: access_token=$EXPIRED; refresh_token=$REFRESH" localhost:3310/chat
{ grep -ci '^set-cookie: access_token=' "$LOGDIR/headers.txt" || true; } | sed 's/^/new_access_cookies=/'
SCRIPT
chmod +x "${TMPDIR:-/tmp}/p3-chat-reload-check.sh"
```

Chạy trước khi có middleware (chưa có `web/middleware.ts`):

```bash run timeout=600 match="status=307 location=http://localhost:3310/login"
"${TMPDIR:-/tmp}/p3-chat-reload-check.sh"
```

**Vì sao "đỏ" (đúng lý do).** Không có middleware, `page.tsx` thấy access token đã hết hạn → Nest trả `401` → `redirect('/login')` ⇒ `status=307 location=http://localhost:3310/login` và `new_access_cookies=0`. Script vẫn thoát mã 0 (nó chỉ *in* kết quả); "đỏ" ở đây nghĩa là **kết quả in ra là hành vi lỗi**, và `match` kiểm đúng dòng đó.

Giờ thêm middleware:

**Tạo file** `web/middleware.ts`:

```typescript file=web/middleware.ts
import { NextRequest, NextResponse } from 'next/server';
import { NEST_URL } from './lib/nest';

// Protects routes that render via a Server Component reading cookies()
// directly (e.g. app/chat/page.tsx). Server Components cannot write cookies
// during render, so they cannot refresh an expired access token themselves
// — a reload past the 15-minute access-token lifetime would otherwise bounce
// the user to /login even though their refresh_token is still valid.
// Middleware runs before that render and CAN write cookies, so it refreshes
// here and forwards the new token into the same request.
export const config = {
  matcher: ['/chat/:path*'],
};

function isExpired(accessToken: string | undefined): boolean {
  if (!accessToken) return true;
  const payload = accessToken.split('.')[1];
  if (!payload) return true;
  try {
    const json = atob(payload.replace(/-/g, '+').replace(/_/g, '/'));
    const { exp } = JSON.parse(json) as { exp?: number };
    return typeof exp !== 'number' || exp * 1000 <= Date.now();
  } catch {
    return true;
  }
}

export async function middleware(request: NextRequest) {
  const accessToken = request.cookies.get('access_token')?.value;
  const refreshToken = request.cookies.get('refresh_token')?.value;

  if (!isExpired(accessToken)) {
    return NextResponse.next();
  }

  // No access token and nothing to refresh with — let the page's own check
  // redirect to /login as before.
  if (!refreshToken) {
    return NextResponse.next();
  }

  const refreshRes = await fetch(`${NEST_URL}/auth/refresh`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ refreshToken }),
  });

  // Refresh token itself invalid/expired/revoked — let the page redirect.
  if (!refreshRes.ok) {
    return NextResponse.next();
  }

  const tokens = await refreshRes.json();

  // Forward the refreshed token into THIS request so the Server Component
  // render that follows sees it via cookies().get(...).
  request.cookies.set('access_token', tokens.accessToken);
  request.cookies.set('refresh_token', tokens.refreshToken);

  const response = NextResponse.next({ request });

  // Persist it back to the browser for future requests.
  response.cookies.set('access_token', tokens.accessToken, { httpOnly: true, path: '/' });
  response.cookies.set('refresh_token', tokens.refreshToken, { httpOnly: true, path: '/' });

  return response;
}
```

```bash run timeout=600 match="status=200"
"${TMPDIR:-/tmp}/p3-chat-reload-check.sh"
```

Kết quả mong đợi: `status=200 location=` và `new_access_cookies=1` — trang render được và trình duyệt nhận `access_token` mới.

### Commit

```bash run
(cd web && npx tsc --noEmit)
git add -A && git commit -qm "fix(web): refresh expired access token in middleware before /chat renders"
```

---

## Task 12: Nghiệm thu

**Mục tiêu.** Chứng minh toàn bộ phase hoạt động: typecheck cả hai project, build, toàn bộ test (chạy **hai lần** để bắt lỗi phụ thuộc thứ tự), và một **smoke test hai tiến trình thật** kiểm cả phần `main.ts` mà test tự động không chạm tới.

### 12.1 Typecheck, build và toàn bộ test — hai lần

Tất cả spec dùng chung **một** Postgres và **một** Redis nên Jest chạy tuần tự (`maxWorkers: 1`). Chạy hai lần liên tiếp để lộ lỗi phụ thuộc thứ tự hoặc test chập chờn (flaky).

```bash run timeout=900
npx tsc --noEmit
(cd web && npx tsc --noEmit)
npm run build
```

```bash run timeout=900 match="Tests:\s+74 passed"
npx jest
```

```bash run timeout=900 match="Tests:\s+74 passed"
npx jest
```

(Kết quả đo được khi replay: **11 suite, 74 test**, khớp commit cuối phase. Chạy hai lần liên tiếp để bắt test chập chờn; con số chỉ là mốc đối chiếu — nếu bạn thêm/bớt test thì nó đổi, điều bắt buộc là toàn bộ xanh.)

### 12.2 Smoke test hai tiến trình thật

Test tự động dựng app qua `createInstance` nên **không** chạy `main.ts`. Hai dòng quan trọng của Task 9 (gắn `RedisIoAdapter`, `enableShutdownHooks`) chỉ được kiểm ở đây. Script khởi động **hai** tiến trình `dist/main.js` (cổng 3300 và 3302), rồi:

1. cả hai trả `401` ở `/auth/me` (app lên, guard chạy);
2. đăng ký hai user, tạo phòng, user 2 vào phòng; user 1 nối WebSocket vào **A**, user 2 vào **B** (ticket cấp ở A dùng ở A, ticket cấp ở B dùng ở B — vẫn là hai instance thật);
3. user 1 gửi `message:send` ở A → user 2 (ở B) nhận `message:new` → **adapter trong `main.ts` đang chạy**;
4. gửi `SIGTERM` cho cả hai, cả hai thoát với mã `0` và không còn `presence:user:*` trong Redis → **shutdown hook dọn presence**.

```bash run timeout=300 match="smoke OK"
cat > "${TMPDIR:-/tmp}/p3-smoke.mjs" <<'SCRIPT'
import { io } from 'socket.io-client';
const [A, B] = ['http://localhost:3300', 'http://localhost:3302'];
const j = (url, method, body, token) =>
  fetch(url, { method, headers: { 'Content-Type': 'application/json', ...(token ? { Authorization: `Bearer ${token}` } : {}) }, body: body ? JSON.stringify(body) : undefined }).then((r) => r.json());
const stamp = Date.now();
const reg = (n) => j(`${A}/auth/register`, 'POST', { email: `smoke-${n}-${stamp}@example.com`, password: 'password123', displayName: n });
const connect = (base, ticket) => new Promise((resolve, reject) => {
  const s = io(base, { auth: { ticket }, transports: ['websocket'], reconnection: false, forceNew: true });
  s.on('connect', () => resolve(s)); s.on('connect_error', reject);
});
const ack = (s, ev, p) => new Promise((r) => s.emit(ev, p, r));

const u1 = await reg('one'); const u2 = await reg('two');
const room = await j(`${A}/rooms`, 'POST', { name: 'Smoke' }, u1.accessToken);
await j(`${A}/rooms/${room.id}/join`, 'POST', {}, u2.accessToken);
const t1 = (await j(`${A}/auth/ws-ticket`, 'POST', {}, u1.accessToken)).ticket;
const t2 = (await j(`${B}/auth/ws-ticket`, 'POST', {}, u2.accessToken)).ticket;
const s1 = await connect(A, t1); const s2 = await connect(B, t2);
await ack(s1, 'room:subscribe', { roomId: room.id }); await ack(s2, 'room:subscribe', { roomId: room.id });
const got = new Promise((res, rej) => { s2.once('message:new', res); setTimeout(() => rej(new Error('no cross-instance message')), 5000); });
await ack(s1, 'message:send', { roomId: room.id, content: 'hello from A' });
const msg = await got;
if (msg.content !== 'hello from A') throw new Error('wrong message');
s1.disconnect(); s2.disconnect();
console.log('cross-instance message OK');
SCRIPT
set -a; . ./.env.test; set +a
PORT=3300 setsid node dist/main.js >"${TMPDIR:-/tmp}/p3-smoke-a.log" 2>&1 & P1=$!
PORT=3302 setsid node dist/main.js >"${TMPDIR:-/tmp}/p3-smoke-b.log" 2>&1 & P2=$!
trap 'kill -- -$P1 -$P2 2>/dev/null || true' EXIT
for p in 3300 3302; do
  for _ in $(seq 1 60); do
    code="$(curl -s --max-time 10 -o /dev/null -w '%{http_code}' localhost:$p/auth/me || true)"
    [ "$code" = 401 ] && break; sleep 0.5
  done
  echo "port $p /auth/me -> $code"; [ "$code" = 401 ]
done
cp "${TMPDIR:-/tmp}/p3-smoke.mjs" ./p3-smoke.tmp.mjs
node ./p3-smoke.tmp.mjs
rm -f ./p3-smoke.tmp.mjs
kill -TERM $P1 $P2
set +e; wait $P1; e1=$?; wait $P2; e2=$?; set -e
echo "exit codes: A=$e1 B=$e2"; [ "$e1" = 0 ] && [ "$e2" = 0 ]
if grep -qi 'error\|    at ' "${TMPDIR:-/tmp}/p3-smoke-a.log" "${TMPDIR:-/tmp}/p3-smoke-b.log"; then echo "unexpected error output in logs"; exit 1; fi
left="$(redis-cli -n 1 --scan --pattern 'presence:user:*' | wc -l)"
echo "presence keys left: $left"; [ "$left" = 0 ]
echo "smoke OK"
```

> **Ghi chú về script.** Script `.mjs` được copy tạm vào thư mục repo (để `import 'socket.io-client'` tìm thấy `node_modules` của project) rồi xoá ngay. Hai tiến trình dùng `setsid` + `kill -- -PID` để khi script kết thúc (kể cả khi lỗi) **không bỏ sót tiến trình/cổng thừa**. `redis-cli -n 1` là database của `.env.test`.

### 12.3 Checklist tiêu chí hoàn thành

- [ ] Hai instance sau LB: `message:new` đi xuyên instance (test `multi-instance` + smoke).
- [ ] Ticket cấp ở instance này dùng được ở instance kia, **đúng một lần** (`GETDEL`).
- [ ] Mở nhiều tab: chỉ phát `online:true` ở tab đầu và `online:false` ở tab cuối, kể cả khác instance.
- [ ] Instance chết đột ngột (heartbeat không được gia hạn) → user hết online sau ≤ TTL; Set tự hết hạn.
- [ ] Tắt êm (SIGTERM) → presence dọn ngay, `online:false` đúng một lần.
- [ ] `GET /rooms/:roomId/presence` đúng 401/403/200.
- [ ] Reload `/chat` khi access token hết hạn không bị đá về `/login`.
- [ ] `tsc` (gốc + `web/`), `npm run build`, `jest` hai lần đều xanh; không còn tiến trình/cổng/`dump.rdb` thừa.

```bash run
git status --short
git log --oneline 9fbe2bc..HEAD
```

---

## Bảng quyết định thiết kế

| Quyết định | Lựa chọn | Lý do | Đã loại |
|---|---|---|---|
| Adapter Socket.IO | `@socket.io/redis-adapter` (pub/sub) | Đơn giản, đủ cho một Redis | `redis-streams-adapter` (nặng hơn); sharded adapter (cần Redis Cluster) |
| Transport | `websocket`-only | LB không cần sticky session | Giữ long-polling + sticky LB |
| Ticket WS | `SET EX` + `GETDEL` trong Redis | Nguyên tử, dùng một lần, TTL do Redis lo | `Map` trong RAM; `GET`+`DEL` rời |
| Redis client | `ioredis` | Phổ biến + `defineCommand` cho Lua | `node-redis` |
| Đóng Redis khi tắt | `quit()` rồi chờ sự kiện `end`, ở `onApplicationShutdown` | `quit()` resolve trước khi socket đóng; `onApplicationShutdown` chạy sau mọi hook dọn dẹp | `sleep`; `disconnect()`; đóng ở `onModuleDestroy` |
| Presence | Redis **Set** `socketId` mỗi user + heartbeat key | Đúng với nhiều tab/thiết bị | Một chuỗi `online/offline` (lỗi gốc) |
| An toàn khi instance chết | Heartbeat có TTL + prune lười + TTL cho Set | Không cần tiến trình dọn, không `SCAN` | Set theo instance + `SCAN`; reaper (để phase sau) |
| Tính nguyên tử | Lua script | Không race giữa instance | `WATCH`/`MULTI`; khoá phân tán |
| Phạm vi presence | Toàn cục theo user + truy vấn theo phòng (thành viên từ DB) | Ghi ít key | Một Set mỗi phòng |
| Khi nào phát event | Chỉ khi **chuyển trạng thái**, tới **mọi phòng user là thành viên** | Không spam; thấy ngay khi vừa kết nối | Phát mỗi tab; phát theo phòng đã subscribe |
| Web nhận `presence:update` | Re-fetch REST (nguồn sự thật) | Event chỉ là gợi ý, có thể lệch thứ tự | Vá cục bộ danh sách |
| Làm mới token ở web | Middleware Next.js | Ghi được cookie trước khi render | Làm mới trong Server Component (không ghi được); tăng hạn token |
| Test | Redis thật, hai app thật trong một tiến trình | Bắt lỗi thật của adapter/Lua/TTL | Mock Redis (không bắt được lỗi Lua) |
| Hạ tầng | Docker (minh hoạ) + `scripts/test-infra.sh` (native) | Chạy được cả khi không có Docker | Chỉ Docker |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Kịch bản | Kết quả |
|---|---|
| Alice mở 3 tab, đóng 2 | Vẫn online, không có event. Đóng tab cuối → `online:false` |
| Instance A bị `kill -9`, Alice chỉ có socket ở A | Không có event offline. Sau ≤ 60s heartbeat hết hạn → `GET …/presence` thấy Alice offline; Set của Alice hết hạn sau ≤ 180s. Client chỉ biết khi **gọi lại REST** |
| Instance A nhận SIGTERM | Gateway dọn socket → `online:false` **ngay**, đúng một lần |
| Redis sập vài giây | `message:new`/`presence:update` đang bay **mất** (pub/sub không lưu); lịch sử vẫn đọc lại qua REST; lỗi ghi presence chỉ được log, chat không rớt; middleware xác thực ticket → `Unauthorized` (từ chối an toàn) |
| Event cũ tới sau event mới (lệch thứ tự giữa instance) | Web re-fetch REST → luôn thấy trạng thái hiện tại |
| Hai instance `consume` cùng một ticket | `GETDEL` → đúng một bên thành công |
| Event loop của instance đứng > 60s | Heartbeat hết hạn dù socket vẫn sống → lần `touch` kế **tự chữa lành** |
| User đóng tab ngay khi `handleConnection` còn chạy | Lệnh `connect` và `disconnect` đi tuần tự trên một kết nối ioredis → không để lại socket mồ côi (có test race) |
| Reload `/chat` sau 15 phút | Middleware làm mới token trước khi render; không bị đá về `/login` |
| Refresh token hết hạn/bị thu hồi | Middleware cho đi tiếp, trang chuyển về `/login` như bình thường |

---

## Giới hạn đã biết

- `presence:update` chỉ mang tính **gợi ý**: có thể lệch thứ tự giữa các instance; client coi REST là nguồn sự thật.
- Instance **crash không phát** `online:false` (không có ai chạy handler). Người khác chỉ thấy khi gọi lại REST. Một "reaper" định kỳ có thể thêm sau; phase này không làm.
- Pub/sub của Redis là fire-and-forget: instance mất kết nối Redis tạm thời sẽ lỡ event đang bay.
- Lua tự ghép tên key thứ hai (`presence:socket:…`) → **không dùng được với Redis Cluster** (ngoài phạm vi).
- Mỗi `broadcastPresence` truy vấn DB (`listRoomIdsOf`): user có nhiều phòng và chuyển trạng thái dồn dập sẽ tạo tải DB; chấp nhận ở quy mô hiện tại.
- `onlineAmong` chạy N script cho N thành viên: phòng rất lớn (hàng nghìn người) nên phân trang hoặc cache.
- Chỉ dùng transport `websocket`: môi trường chặn WebSocket sẽ không kết nối được.
- Web không có test tự động; kiểm bằng typecheck và script tái hiện (Task 11).

---

## Tự kiểm tra

1. Vì sao `server.to(room).emit()` không cần sửa dù chạy nhiều instance?
2. Vì sao cần **ba** kết nối Redis (gốc, pub, sub)?
3. Test đối chứng "không adapter" chứng minh điều gì mà test có adapter không chứng minh được?
4. `GETDEL` giải quyết race nào mà `GET` + `DEL` không giải quyết được?
5. Vì sao cần cả Set **và** key heartbeat? Bỏ một trong hai thì hỏng ở tình huống nào?
6. `disconnect` trả `removed == 1 and left == 0` — nếu chỉ `left == 0` thì tắt êm gặp lỗi gì?
7. Vì sao `touch` chỉ duyệt socket **local** mà không duyệt toàn bộ Redis?
8. Vì sao `refreshIntervalMs` phải nhỏ hơn `heartbeatTtlSec` đáng kể?
9. Vì sao phát `presence:update` theo phòng user là *thành viên* chứ không theo phòng đã *subscribe*?
10. Vì sao web chuyển từ "vá cục bộ" sang "re-fetch" khi nhận `presence:update`?
11. Vì sao `RedisModule` đóng client ở `onApplicationShutdown` chứ không ở `onModuleDestroy`, và vì sao phải chờ sự kiện `end` sau `quit()`?
12. Test crash dùng `refreshIntervalMs = 600000` — vì sao không cần `kill -9` thật?
13. Đổi một hàm sang `async` mà quên `await` ở chỗ gọi: vì sao `tsc` không báo ở `events.gateway.ts` nhưng lại báo ở file test?
14. Vì sao cần middleware để làm mới token ở `/chat` mà không làm được trong Server Component?
