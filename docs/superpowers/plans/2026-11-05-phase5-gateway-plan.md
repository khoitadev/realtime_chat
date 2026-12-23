# Phase 5 — Tách gateway: WebSocket + reverse proxy, chat-service chỉ còn rooms/messages
<!-- replay: base=335796e end=c3d3bb5 -->

> **Phase này làm gì.** Tách **toàn bộ lớp realtime** (Socket.IO, ws-ticket, presence ghi) ra khỏi chat-service thành một service mới tên **gateway** (cổng 3020), đồng thời để gateway làm **reverse proxy "ngu"** cho REST (`/auth/*` → auth-service, `/rooms*` → chat-service). Web (Next.js) từ nay chỉ biết **một** địa chỉ: `GATEWAY_URL`. Vì chat-service không còn giữ socket, nó báo tin mới cho gateway qua **Redis pub/sub** (`chat:message:new`), và hai service nói chuyện với nhau bằng một **API nội bộ** bảo vệ bằng `INTERNAL_SECRET`.
>
> - **Spec:** [`2026-11-05-phase5-gateway-design.md`](../specs/2026-11-05-phase5-gateway-design.md)
> - **Điều kiện đọc trước:** Phase 2 (WebSocket + ticket), Phase 3 (Redis adapter + presence), Phase 4 (auth-service, JWKS). Plan này giả định bạn đang đứng ở code **cuối Phase 4** (commit `335796e`).
> - **Trạng thái xác minh:** plan được kiểm chứng bằng công cụ replay (`scripts/plan-replay`): áp từng bước lên commit nền `335796e`, chạy lệnh thật trên Postgres + Redis thật (không mock), rồi so cây file với commit cuối phase `c3d3bb5`. Lần replay xanh gần nhất: **2026-12-22**.
> - **Cách đọc:** làm lần lượt từ Task 1 đến hết. Mỗi task kết thúc bằng một commit và ở trạng thái xanh. Phase này có **8 lỗi thật** (lỗ hổng bảo mật, guard bị AND, tin nhắn tới 2 lần, ack treo, path injection…) — mỗi lỗi nằm ở một **Task riêng** hoặc hộp "⚠ Lỗi hay gặp" với đủ: triệu chứng, nguyên nhân gốc, các phương án, vì sao chọn, cách sửa, cách kiểm chứng. Đừng bỏ qua các hộp này: đó chính là phần plan cũ đã thiếu.

---

## 0. Bài toán

Sau Phase 4, chat-service vẫn là một "cục" làm hai việc rất khác nhau:

1. **REST + DB**: rooms, messages, membership (cần Postgres, scale theo tải ghi).
2. **Realtime**: giữ hàng nghìn kết nối WebSocket, presence, ticket (cần RAM/connection, scale theo số kết nối, *không đụng DB*).

Hai việc này scale khác nhau và hỏng khác nhau, nhưng đang dính chung một process. Ngoài ra `web/` phải biết **hai** backend (`AUTH_URL`, `NEST_URL`) cộng thêm WebSocket nối thẳng vào chat-service. Phase 5 giải bằng cách:

| # | Vấn đề | Hậu quả nếu để nguyên | Cách giải ở Phase 5 | Task |
|---|---|---|---|---|
| 1 | Socket và DB cùng process | Muốn scale số kết nối phải nhân bản cả service giữ DB | Gateway giữ **mọi socket**, không có DB; chat-service là HTTP thuần | 8, 9–21 |
| 2 | Web phải biết 2–3 địa chỉ backend | Mỗi service mới ⇒ sửa web; không có chỗ chung để gắn rate limit/log | **Một điểm vào**: gateway; web chỉ dùng `GATEWAY_URL` | 20, 22 |
| 3 | chat-service lưu tin xong nhưng **không còn socket** để phát | Client WS không thấy tin mới | chat-service `PUBLISH chat:message:new`; gateway `SUBSCRIBE` rồi `emit('message:new')` | 6, 19 |
| 4 | Gửi tin bằng REST (`curl`) không ai nhận realtime (lỗ hổng cũ) | Chỉ tin gửi qua WS mới realtime | **Mọi** đường gửi tin đi qua `RoomsService.sendMessage()` ⇒ đều publish | 6, 19 |
| 5 | Gateway không có DB nhưng cần biết "user này có trong room này không?" | Phải copy DB hoặc tin client | **API nội bộ** của chat-service (`/internal/...`), bảo vệ bằng `INTERNAL_SECRET` | 1, 2, 5, 16 |
| 6 | Gateway gọi chat-service hộ user WS nhưng **không có JWT** của user | Không gửi tin được | `JwtOrInternalAuthGuard`: chấp nhận JWT **hoặc** (secret + user id nội bộ) | 3, 4, 7 |

**Các lỗi thật gặp trên đường đi** (mỗi lỗi có hộp 6 mục tại task ghi bên phải):

| Lỗi | Hậu quả | Task |
|---|---|---|
| `undefined === undefined` trong guard khi thiếu secret | **Bypass xác thực**, giả danh user bất kỳ | 4 |
| Guard cấp class + guard cấp method bị **AND** | Gateway luôn bị `401` khi gửi tin | 7 |
| Helper test thiếu hàm giả mạo JWT | Test không biên dịch | 10 |
| Test fixture quên cấp quyền member cho "watcher" | Test presence đỏ dù code đúng | 18 |
| Hai decorator `@All` chồng trên một method | `/rooms/*` trả 404 âm thầm | 20 |
| Mọi gateway instance đều emit qua Redis adapter | **Mỗi client nhận N bản** tin khi có N instance | 23 |
| Không `try/catch`, không kiểm `res.ok`, không timeout | Client treo mãi; lỗi cấu hình bị đọc thành "không phải member" | 24 |
| Ghép `roomId`/`userId` thẳng vào đường dẫn | **Path injection** vào API nội bộ (confused deputy) | 25 |

**Phạm vi — không làm ở phase này:** message broker bền vững (RabbitMQ — Phase 6), notification-service, cách ly mạng cho `INTERNAL_SECRET` (hạ tầng — Phase 9), retry/circuit breaker ở gateway.

---

## 1. Khái niệm cần nắm

| Thuật ngữ | Nghĩa đơn giản | Liên hệ với code |
|---|---|---|
| **API Gateway** | Một điểm vào duy nhất đứng trước các service | `gateway/` (cổng 3020) |
| **Reverse proxy** | Nhận request rồi chuyển tiếp tới server phía sau, trả kết quả về | `ProxyController` |
| **Proxy "ngu" (dumb proxy)** | Chỉ chuyển tiếp, **không xác thực**, không biến đổi nghiệp vụ; service đích vẫn tự bảo vệ | gateway chỉ chuyển header `Authorization`, auth-service/chat-service tự verify JWT |
| **Redis pub/sub** | `PUBLISH kênh nội-dung` ⇒ mọi connection đang `SUBSCRIBE kênh` nhận được. *Fire-and-forget*: không lưu, ai không nghe lúc đó thì mất | kênh `chat:message:new` |
| **Subscriber connection** | Connection Redis ở chế độ subscribe **không chạy được lệnh thường** ⇒ phải tạo connection riêng (`duplicate()`) | `MessageSubscriberService` |
| **API nội bộ (internal API)** | Endpoint chỉ dành cho service gọi nhau, không dành cho người dùng cuối | `GET /internal/...` của chat-service |
| **Shared secret** | Chuỗi bí mật hai service cùng biết, gửi kèm request để chứng minh "tôi là service của nhà" | header `X-Internal-Secret` = `INTERNAL_SECRET` |
| **Confused deputy** | Service đáng tin bị lừa làm việc *thay* kẻ tấn công. Ở đây: gateway tự gắn secret vào request, nên nếu client chèn được đường dẫn tuỳ ý, gateway sẽ "gọi hộ" với quyền của mình | lỗi ở Task 25 |
| **Guard (NestJS)** | Class quyết định request có được vào route không. **Nhiều guard xếp chồng theo AND** (phải qua hết) | lỗi ở Task 7 |
| **`server.local`** | Phát tới socket của **instance gateway hiện tại** thôi, *không* đi qua Redis adapter | Task 23 |
| **Ack (acknowledgement)** | Callback mà client truyền vào `emit`; server trả lời qua nó. Nếu server không bao giờ gọi ack thì client treo | Task 24 |
| **Stub HTTP thật** | Server HTTP tối giản đóng vai chat-service trong test của gateway. Không mock hàm: đi qua mạng thật | `gateway/test/chat-stub.ts` |
| **Path injection** | Đưa `/`, `#`, `..` vào tham số để thay đổi đường dẫn thực sự được gọi | Task 25 |

### 1.1 Vấn đề cốt lõi: ai `emit('message:new')`?

Trước Phase 5, handler WebSocket lưu DB rồi tự `server.to(room).emit('message:new')` — vì socket và DB nằm cùng process. Sau khi tách:

- chat-service lưu DB nhưng **không giữ socket nào**;
- gateway giữ socket nhưng **không biết có tin mới**.

Cần một kênh báo tin. Phase 5 chọn **Redis pub/sub**:

```
chat-service: lưu DB ──► redis.publish('chat:message:new', {roomId, message})
gateway     : subscribe 'chat:message:new' ──► server.local.to(roomId).emit('message:new', message)
```

**Quy tắc xuyên suốt:** gateway **không bao giờ** tự `emit('message:new')` từ handler WS; chỉ `MessageSubscriberService` làm việc đó. Nhờ vậy mọi đường gửi tin (WS, REST qua gateway, REST gọi thẳng chat-service bằng `curl`) đều đi qua `RoomsService.sendMessage()` ⇒ đều publish ⇒ đều realtime. Đây cũng là cách vá "lỗ hổng cũ": trước đây tin gửi bằng REST không ai nhận được realtime.

> **Vì sao pub/sub mà không để chat-service gọi ngược gateway?** chat-service không biết gateway có mấy instance, ở đâu. Pub/sub tách rời: chat-service chỉ "nói to" lên một kênh; bao nhiêu gateway lắng nghe cũng được.

---

## 2. Bức tranh tổng thể

```
                         ┌───────────────────────── gateway :3020 ─────────────────────────┐
 Trình duyệt ──REST──►   │ ProxyController: /auth/* ───────────────────────────► auth-service :3010
 (qua Next.js BFF)       │                  /rooms* ────────────────────────────► chat-service :3000
                         │ POST /ws-ticket (xử lý tại chỗ, verify JWT bằng JWKS)    ▲   ▲
                         │                                                          │   │
 Trình duyệt ──WebSocket►│ EventsGateway                                            │   │ X-Internal-Secret
                         │   room:subscribe  ──► InternalChatClient ── HTTP ────────┘   │ (+ X-Internal-User-Id)
                         │   message:send    ──►        │                               │
                         │   presence        ──► Redis (Set + heartbeat)                │
                         │                                                              │
                         │ MessageSubscriberService ◄── Redis pub/sub "chat:message:new" ◄── chat-service
                         └──────────────────────────────────────────────────────────────┘     (sau khi lưu DB)
```

Điểm quan trọng: **gateway không có DB và không import code từ `src/`** — nó chỉ nói chuyện với phần còn lại qua **HTTP** (API nội bộ) và **Redis** (pub/sub + ticket + presence). Vì thế gateway là một project npm độc lập (`gateway/package.json`, `node_modules` riêng, test helper riêng).

**Ba project cùng tồn tại sau phase này** (cộng `web/`):

| Project | Cổng | Vai trò | Có DB? |
|---|---|---|---|
| `/` (chat-service) | 3000 | rooms, messages, membership, API nội bộ, `GET /rooms/:id/presence` (đọc) | Postgres `chat_*` |
| `auth-service/` | 3010 | đăng ký/đăng nhập, phát JWT (RS256), JWKS | Postgres `auth_*` |
| `gateway/` | 3020 | reverse proxy REST + toàn bộ WebSocket + presence ghi + ws-ticket | **không** (chỉ Redis) |
| `web/` | 3001 | Next.js (BFF) — chỉ gọi gateway | không |

**Cây file thay đổi trong phase** (`+` mới, `−` xoá, `~` sửa):

```
chat-service (thư mục gốc)
  ~ package.json  ~ tsconfig.json  ~ tsconfig.build.json     # bỏ dependency WS; loại gateway/ khỏi build
  ~ src/app.module.ts   ~ src/main.ts
  + src/auth/internal-auth.guard.ts (+ .spec)
  + src/auth/jwt-or-internal-auth.guard.ts (+ .spec)
  + src/rooms/internal.controller.ts (+ .spec)   + src/rooms/rooms.controller.spec.ts
  ~ src/rooms/rooms.service.ts (+ .spec)   ~ src/rooms/rooms.controller.ts   ~ src/rooms/rooms.module.ts
  ~ src/realtime/presence.service.ts (+ .spec)   ~ src/realtime/presence.controller.spec.ts
  + src/realtime/presence.module.ts
  − src/realtime/{events.gateway, ws-ticket.service, ws-ticket.controller, realtime.module}.ts + các spec WS
  − src/redis/redis-io.adapter.ts (+ .spec)
  ~ test/helpers.ts   ~ test/instance.ts
gateway/                                                      # project mới (toàn bộ là +)
  package.json  tsconfig.json  tsconfig.build.json  nest-cli.json  jest.config.js
  test/{jest.env, helpers, jwt, redis-cleanup, chat-stub}.ts
  src/{main, app.module}.ts
  src/redis/{redis.constants, redis.module, redis-io.adapter}.ts (+ spec)
  src/auth/{auth.module, jwks.service, jwt.strategy, jwt-auth.guard}.ts (+ spec)
  src/realtime/{ws-ticket.service, ws-ticket.controller, presence.service, internal-chat.client,
                events.gateway, message-subscriber.service}.ts (+ spec)
  src/proxy/proxy.controller.ts (+ spec)
web/
  + lib/gateway.ts   − lib/nest.ts   − lib/auth.ts   ~ lib/nest-fetch.ts  ~ middleware.ts
  ~ app/api/{login,register}/route.ts  ~ app/chat/{page,chat-client}.tsx
```

**Nhịp làm việc của plan:**

| Task | Nội dung |
|---|---|
| 1–7 | chat-service: `isMember`, hai guard nội bộ (**+ hai lỗi bảo mật**), API nội bộ, publish Redis |
| 8 | chat-service: gỡ toàn bộ lớp WebSocket, `PresenceService` chỉ còn đọc |
| 9–16 | Dựng `gateway/`: scaffold, helper test, Redis, JWKS, ticket, presence, **stub chat-service**, `InternalChatClient` |
| 17–19 | `EventsGateway`: kết nối + presence, `room:subscribe`, `message:send` + subscriber |
| 20–22 | Reverse proxy, ráp module + biến môi trường, web dùng `GATEWAY_URL` |
| 23–25 | **Củng cố sau review**: `.local`, ack/timeout, path injection |
| 26 | Nghiệm thu: typecheck + toàn bộ test + smoke test 3 process |

---

## 3. Quy ước & ràng buộc (không được phá)

- **TDD với I/O thật**: Postgres, Redis, Socket.IO, HTTP đều thật. Không mock Prisma/Redis/socket. Hai ngoại lệ có chủ đích, đều ghi rõ: (1) `gateway/test/chat-stub.ts` là **server HTTP thật** đóng vai chat-service (hạ tầng test ở tầng mạng, giống `startJwksServer` của Phase 4); (2) unit test thuần logic của `JwtOrInternalAuthGuard` (Task 3–4) dùng một `JwtAuthGuard` giả (`jest.fn`) để kiểm *thứ tự quyết định* — còn hành vi đầu-cuối của hai guard ghép vào route được kiểm bằng HTTP thật trong `rooms.controller.spec.ts` (Task 7).
- **Gateway tự đủ**: không import gì từ `src/`; test helper của gateway nằm trong `gateway/test/`. Đánh đổi: lặp code (JWKS, Redis, presence) — chấp nhận được để mỗi service độc lập thật sự.
- **Gateway KHÔNG tự `emit('message:new')`** từ handler WS; chỉ `MessageSubscriberService` phát (mục 1.1).
- **Dữ liệu qua ranh giới service luôn bị coi là không tin cậy**: header "nội bộ" có thể thiếu, tham số đường dẫn do client điều khiển, phản hồi của service khác có thể lỗi (ba lỗi ở Task 4, 24, 25 đều thuộc nguyên tắc này).
- **Channel Redis**: `chat:message:new`, payload JSON `{ roomId, message }`. Tests luôn dùng Redis **db 1** (`REDIS_URL=…/1`); `cleanRedis` từ chối flush db 0.
- **Jest chạy tuần tự** (`maxWorkers: 1`) ở cả hai project: các spec dùng chung Postgres/Redis test và cổng.
- Code, tên file, lệnh và comment trong code viết tiếng Anh ngắn gọn; giải thích bằng tiếng Việt.
- **Không** thêm dòng `Co-Authored-By` vào commit khi làm theo plan này.

---
## 4. Chuẩn bị môi trường

### 4.1 Công cụ

| Công cụ | Phiên bản | Ghi chú |
|---|---|---|
| Node.js | **20 LTS trở lên** (plan được replay trên Node 22) | `fetch`, `AbortSignal.timeout` có sẵn từ Node 18+; gateway dùng chúng cho API nội bộ |
| npm | 10.x | |
| PostgreSQL | 16 | các database `chat_dev`, `chat_test`, `auth_dev`, `auth_test` (đã có từ Phase 4) |
| Redis | 7 | cổng 6379; test dùng **db 1** |
| git | bất kỳ | mỗi task kết thúc bằng một commit |

Bạn đang đứng ở **thư mục gốc repo, tại code cuối Phase 4** (commit `335796e`). Mọi lệnh dưới đây chạy từ thư mục gốc, trừ khi ghi `cwd=`.

```bash run
node -e 'const [major] = process.versions.node.split(".").map(Number); if (major < 20) { console.error("need Node >= 20, got " + process.version); process.exit(1); }'
npm --version
```

### 4.2 Hạ tầng — hai đường

Phase này cần **Postgres + Redis** (chưa cần RabbitMQ).

**Đường A — Docker (minh hoạ, máy của bạn nếu có Docker).** `docker-compose.yml` (từ Phase 4) đã khai báo đủ dịch vụ:

```bash
docker compose up -d postgres-dev postgres-test postgres-auth-dev postgres-auth-test redis
docker compose ps        # tất cả ở trạng thái running
```

Cổng map: chat dev `5434`, chat test `5433`, auth dev `5435`, auth test `5436`, Redis `6379`. Khi dùng đường Docker, sửa `DATABASE_URL` trong các `.env.test` cho đúng cổng (xem mục 4.2 của Phase 4).

**Đường B — Linux native (đường replay chạy thật).** Một Postgres 16 (cổng 5432, user/password `postgres`/`postgres`) và một Redis (6379) chạy sẵn trên máy. Script `scripts/test-infra.sh` (từ Phase 3–4) **idempotent**: bật Postgres/Redis nếu chưa chạy, tạo bốn database, và tạo `.env.test` cho chat-service (`chat_test`) và auth-service (`auth_test`) nếu chưa có.

```bash run match="postgres:5432 redis:6379 ready"
./scripts/test-infra.sh
```

**Đặt lại hai database test về trạng thái sạch (khuyến nghị).** Database test chỉ chứa dữ liệu vứt đi, nhưng nó có thể còn "rác" từ lần chạy phase trước (ví dụ bảng `User` còn dòng) khiến migration của Phase 4 từ chối chạy (`Refusing to drop "User": it still has rows`). Xoá và tạo lại là cách nhanh và an toàn nhất; **đừng làm điều này với `chat_dev`/`auth_dev`**.

```bash run
for db in chat_test auth_test; do
  su postgres -c "psql -p 5432 -qc 'DROP DATABASE IF EXISTS $db WITH (FORCE)'"
  su postgres -c "createdb -p 5432 $db"
done
redis-cli -n 1 flushdb
```

> Không có quyền `su postgres`? Tự tạo bốn database bằng `psql "postgresql://postgres:postgres@localhost:5432/postgres" -c 'CREATE DATABASE chat_test'` (…tương tự cho `chat_dev`, `auth_dev`, `auth_test`) và tự viết `.env.test` như Phase 4 mô tả.

### 4.3 Dependency của các project đã có

Gateway **chưa tồn tại** (sẽ tạo ở Task 9). Hai project cũ và `web/` cần có `node_modules` + Prisma Client + migration trên DB test. `npm ci` cài đúng phiên bản trong `package-lock.json` (khác `npm install` ở chỗ không tự nâng phiên bản).

```bash run timeout=900
npm ci
npx prisma generate
npm run prisma:migrate:test
(cd auth-service && npm ci && npx prisma generate && npm run prisma:migrate:test)
(cd web && npm ci)
```

### 4.4 Kiểm tra điểm xuất phát (đang xanh)

Trước khi sửa gì, chắc chắn chat-service và auth-service **đang xanh**. Nếu bước này đỏ thì lỗi nằm ở Phase 4/môi trường của bạn, không phải ở plan này.

```bash run timeout=900 match="Tests:.*passed"
npx tsc --noEmit && npx jest
(cd auth-service && npx tsc --noEmit && npx jest)
```

---
# Phần A — chat-service: mở "cửa nội bộ" cho gateway

Gateway không có DB, nên mọi câu hỏi kiểu "user này có trong phòng này không?" phải hỏi chat-service. Phần A dựng **mặt nội bộ** đó trước, vì gateway (Phần B–C) sẽ gọi vào nó. Thứ tự: hàm `isMember` → hai guard (kiểm tra "người gọi có phải gateway không") → hai endpoint nội bộ → publish Redis khi lưu tin → gỡ WebSocket khỏi chat-service.

## Task 1: `RoomsService.isMember()` — trả `boolean` thay vì ném 403

**Mục tiêu.** Thêm `isMember(userId, roomId): Promise<boolean>` và cho `assertMember` dùng lại nó. **Vì sao ở lúc này:** API nội bộ (Task 5) phải trả `{ isMember: true/false }` chứ **không** ném `403`; ta cần một hàm trả boolean làm nền trước khi làm endpoint.

**File:** Sửa `src/rooms/rooms.service.spec.ts`, `src/rooms/rooms.service.ts`.

**Hợp đồng (interface) tạo ra:** `RoomsService.isMember(userId, roomId): Promise<boolean>` — `true` nếu có dòng `RoomMember` tương ứng, `false` nếu không (kể cả phòng không tồn tại). `assertMember` giữ nguyên hành vi (ném `ForbiddenException('Not a member of this room')`).

### Bước 1 — Viết test trước (RED)

Hai case: (1) thành viên → `true`, người ngoài → `false`; (2) phòng không tồn tại → `false` (không ném lỗi — đây là điểm khác `assertMember`).

**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
    });
  });

  describe('member lookups', () => {
    it('listMemberIds returns the userIds of every member of the room', async () => {
      const a = await createUser('lm-a@example.com');
=======
    });
  });

  describe('isMember', () => {
    it('returns true for a member and false for a non-member', async () => {
      const owner = await createUser('im-owner@example.com');
      const outsider = await createUser('im-outsider@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'IsMember' });

      expect(await roomsService.isMember(owner.id, room.id)).toBe(true);
      expect(await roomsService.isMember(outsider.id, room.id)).toBe(false);
    });

    it('returns false for a non-existent room', async () => {
      const user = await createUser('im-lonely@example.com');

      expect(await roomsService.isMember(user.id, 'does-not-exist')).toBe(false);
    });
  });

  describe('member lookups', () => {
    it('listMemberIds returns the userIds of every member of the room', async () => {
      const a = await createUser('lm-a@example.com');
>>>>>>> REPLACE
```

```bash run expect=fail match="Property 'isMember' does not exist on type 'RoomsService'"
npx jest src/rooms/rooms.service
```

**Vì sao đỏ.** Hàm `isMember` chưa tồn tại nên ts-jest báo lỗi biên dịch `TS2339`. Đỏ vì *thiếu hàm*, đúng lý do ta muốn.

### Bước 2 — Viết `isMember` và cho `assertMember` dùng lại (GREEN)

**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
    return rows.map((r) => r.roomId);
  }

  async assertMember(userId: string, roomId: string): Promise<void> {
    const membership = await this.prisma.roomMember.findUnique({
      where: { roomId_userId: { roomId, userId } },
    });
    if (!membership) {
      throw new ForbiddenException('Not a member of this room');
    }
  }
=======
    return rows.map((r) => r.roomId);
  }

  async isMember(userId: string, roomId: string): Promise<boolean> {
    const membership = await this.prisma.roomMember.findUnique({
      where: { roomId_userId: { roomId, userId } },
    });
    return membership !== null;
  }

  async assertMember(userId: string, roomId: string): Promise<void> {
    if (!(await this.isMember(userId, roomId))) {
      throw new ForbiddenException('Not a member of this room');
    }
  }
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* `isMember` tìm đúng một dòng `RoomMember` theo khoá duy nhất ghép `roomId_userId` rồi trả `membership !== null`. `assertMember` gọi `isMember` và ném 403 nếu `false`.
2. *Vì sao cần:* endpoint nội bộ trả boolean, còn `sendMessage`/`getMessages` vẫn cần ném 403.
3. *Vì sao chọn cách này:* **một nguồn logic duy nhất** — nếu cách tính "là thành viên" đổi (ví dụ thêm role ở phase sau), chỉ sửa một chỗ. Dùng `findUnique` trên khoá ghép `@@unique([roomId, userId])` nên là một truy vấn có index.
4. *Hoạt động thế nào:* `findUnique` trả `null` nếu không có dòng ⇒ `false`; phòng không tồn tại cũng không có dòng ⇒ `false` (không cần kiểm phòng riêng).

```bash run match="Tests:.*passed"
npx jest src/rooms/rooms.service && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add RoomsService.isMember, reuse it inside assertMember"
```

---

## Task 2: `InternalAuthGuard` — chỉ cho request mang đúng secret

**Mục tiêu.** Một guard NestJS chỉ cho qua request có header `X-Internal-Secret` **đúng bằng** biến môi trường `INTERNAL_SECRET`. **Vì sao ở lúc này:** hai endpoint nội bộ (Task 5) cần được bảo vệ ngay từ lúc tạo ra; làm guard trước để endpoint có chỗ "treo" vào.

**File:** Tạo `src/auth/internal-auth.guard.ts`, `src/auth/internal-auth.guard.spec.ts`.

**Hợp đồng:** `new InternalAuthGuard().canActivate(ctx)` trả `true` nếu header `x-internal-secret` khớp `process.env.INTERNAL_SECRET`; ngược lại ném `UnauthorizedException('Invalid internal secret')`.

### Bước 1 — Test trước (RED)

Ba case: secret đúng → `true`; secret sai → 401; không có header → 401. Test đọc `process.env.INTERNAL_SECRET` mỗi lần (đặt `'test-internal-secret'` trong `beforeEach`).

**Tạo file** `src/auth/internal-auth.guard.spec.ts`:

```typescript file=src/auth/internal-auth.guard.spec.ts
import { ExecutionContext, UnauthorizedException } from '@nestjs/common';
import { InternalAuthGuard } from './internal-auth.guard';

function contextWith(headers: Record<string, string>): ExecutionContext {
  return {
    switchToHttp: () => ({
      getRequest: () => ({ headers }),
    }),
  } as unknown as ExecutionContext;
}

describe('InternalAuthGuard', () => {
  const guard = new InternalAuthGuard();
  const OLD_ENV = process.env.INTERNAL_SECRET;

  beforeEach(() => {
    process.env.INTERNAL_SECRET = 'test-internal-secret';
  });

  afterAll(() => {
    process.env.INTERNAL_SECRET = OLD_ENV;
  });

  it('allows a request with the correct secret', () => {
    expect(guard.canActivate(contextWith({ 'x-internal-secret': 'test-internal-secret' }))).toBe(
      true,
    );
  });

  it('rejects a request with the wrong secret', () => {
    expect(() => guard.canActivate(contextWith({ 'x-internal-secret': 'wrong' }))).toThrow(
      UnauthorizedException,
    );
  });

  it('rejects a request with no secret header', () => {
    expect(() => guard.canActivate(contextWith({}))).toThrow(UnauthorizedException);
  });
});
```

```bash run expect=fail match="Cannot find module './internal-auth.guard'"
npx jest src/auth/internal-auth
```

### Bước 2 — Viết guard (GREEN)

**Tạo file** `src/auth/internal-auth.guard.ts`:

```typescript file=src/auth/internal-auth.guard.ts
import { CanActivate, ExecutionContext, Injectable, UnauthorizedException } from '@nestjs/common';

@Injectable()
export class InternalAuthGuard implements CanActivate {
  canActivate(context: ExecutionContext): boolean {
    const req = context.switchToHttp().getRequest();
    const secret = req.headers['x-internal-secret'];
    if (!secret || secret !== process.env.INTERNAL_SECRET) {
      throw new UnauthorizedException('Invalid internal secret');
    }
    return true;
  }
}
```

1. *Nghĩa là gì:* đọc header, so với biến môi trường, không khớp thì ném 401.
2. *Vì sao cần:* gateway và chat-service là hai process; chat-service phải phân biệt "gateway gọi" với "ai đó trên mạng gọi". Ở Phase 5 chưa có cách ly mạng nên đây là **lớp phòng thủ duy nhất** của API nội bộ.
3. *Vì sao chọn cách này:* secret dùng chung là cách đơn giản nhất đủ cho phase này (phương án khác: mTLS, JWT service-to-service — nặng hơn nhiều, để dành khi có hạ tầng). **Chú ý dòng `!secret ||`**: nó chặn trường hợp *cả header lẫn biến môi trường cùng `undefined`* (xem hộp lỗi ở Task 4 — một lỗi bảo mật thật xảy ra với guard *thứ hai*, cùng gốc rễ).
4. *Hoạt động thế nào:* Nest gọi `canActivate` trước controller; trả `true` thì cho qua, ném exception thì trả `401`.

```bash run match="Tests:.*3 passed"
npx jest src/auth/internal-auth && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add InternalAuthGuard for gateway-only chat-service endpoints"
```

---

## Task 3: `JwtOrInternalAuthGuard` (bản đầu) — nhận JWT **hoặc** secret nội bộ

**Mục tiêu.** Một guard cho route `POST /rooms/:roomId/messages` chấp nhận **một trong hai**: (a) JWT hợp lệ như cũ (người dùng gọi REST), hoặc (b) `X-Internal-Secret` đúng + `X-Internal-User-Id` (gateway gọi hộ user đang kết nối WebSocket). **Vì sao ở lúc này:** user WS xác thực bằng *ticket*, **không có JWT**. Khi gateway chuyển tin của họ sang chat-service thì không có JWT để gửi — nó phải "khai báo" thay user và chứng minh bằng secret.

**File:** Tạo `src/auth/jwt-or-internal-auth.guard.ts`, `src/auth/jwt-or-internal-auth.guard.spec.ts`.

**Hợp đồng:**
- Có `x-internal-secret` khớp ⇒ yêu cầu thêm `x-internal-user-id` (chuỗi); đặt `req.user = { id: userId }`, trả `true`, **không** gọi JWT guard.
- Ngược lại ⇒ giao cho `JwtAuthGuard.canActivate(context)` (JWT thật).

> ⚠ **Task này cố ý viết bản "ngây thơ" như trực giác của đa số người làm (và như plan cũ), rồi Task 4 vá lỗ hổng của nó.** Lý do: đây là bài học bảo mật thật — bạn sẽ tự thấy test đỏ và hiểu *vì sao*. Đừng triển khai bản này lên môi trường thật khi chưa làm Task 4.

### Bước 1 — Test trước (RED)

Bốn case: secret + user id đúng ⇒ `req.user` đặt đúng; secret đúng nhưng thiếu user id ⇒ 401; không có secret ⇒ rơi xuống JWT guard; secret **sai** ⇒ rơi xuống JWT guard (và nhận lỗi của nó). Test dùng một `JwtAuthGuard` giả (`jest.fn`) chỉ để kiểm **thứ tự quyết định** của guard — đây là unit test thuần logic; đầu-cuối thật nằm ở Task 7.

**Tạo file** `src/auth/jwt-or-internal-auth.guard.spec.ts`:

```typescript file=src/auth/jwt-or-internal-auth.guard.spec.ts
import { ExecutionContext, UnauthorizedException } from '@nestjs/common';
import { JwtOrInternalAuthGuard } from './jwt-or-internal-auth.guard';
import { JwtAuthGuard } from './jwt-auth.guard';

function contextWith(headers: Record<string, string>): ExecutionContext {
  const req: { headers: Record<string, string>; user?: { id: string } } = { headers };
  return {
    switchToHttp: () => ({ getRequest: () => req }),
  } as unknown as ExecutionContext;
}

describe('JwtOrInternalAuthGuard', () => {
  const OLD_ENV = process.env.INTERNAL_SECRET;

  beforeEach(() => {
    process.env.INTERNAL_SECRET = 'test-internal-secret';
  });

  afterAll(() => {
    process.env.INTERNAL_SECRET = OLD_ENV;
  });

  it('accepts a valid internal secret + user id, and sets req.user', async () => {
    const jwtGuard = { canActivate: jest.fn() } as unknown as JwtAuthGuard;
    const guard = new JwtOrInternalAuthGuard(jwtGuard);
    const context = contextWith({
      'x-internal-secret': 'test-internal-secret',
      'x-internal-user-id': 'user-123',
    });

    expect(await guard.canActivate(context)).toBe(true);
    expect(context.switchToHttp().getRequest().user).toEqual({ id: 'user-123' });
    expect(jwtGuard.canActivate).not.toHaveBeenCalled();
  });

  it('rejects a valid internal secret with no X-Internal-User-Id', async () => {
    const jwtGuard = { canActivate: jest.fn() } as unknown as JwtAuthGuard;
    const guard = new JwtOrInternalAuthGuard(jwtGuard);
    const context = contextWith({ 'x-internal-secret': 'test-internal-secret' });

    await expect(guard.canActivate(context)).rejects.toThrow(UnauthorizedException);
  });

  it('falls back to the JWT guard when there is no internal secret', async () => {
    const jwtGuard = { canActivate: jest.fn().mockResolvedValue(true) } as unknown as JwtAuthGuard;
    const guard = new JwtOrInternalAuthGuard(jwtGuard);
    const context = contextWith({ authorization: 'Bearer some.jwt.token' });

    expect(await guard.canActivate(context)).toBe(true);
    expect(jwtGuard.canActivate).toHaveBeenCalledWith(context);
  });

  it('falls back to the JWT guard (and its rejection) on a wrong internal secret', async () => {
    const jwtGuard = {
      canActivate: jest.fn().mockRejectedValue(new UnauthorizedException()),
    } as unknown as JwtAuthGuard;
    const guard = new JwtOrInternalAuthGuard(jwtGuard);
    const context = contextWith({ 'x-internal-secret': 'wrong' });

    await expect(guard.canActivate(context)).rejects.toThrow(UnauthorizedException);
  });
});
```

```bash run expect=fail match="Cannot find module './jwt-or-internal-auth.guard'"
npx jest src/auth/jwt-or-internal
```

### Bước 2 — Viết guard bản đầu (GREEN)

**Tạo file** `src/auth/jwt-or-internal-auth.guard.ts`:

```typescript file=src/auth/jwt-or-internal-auth.guard.ts
import {
  CanActivate,
  ExecutionContext,
  Injectable,
  UnauthorizedException,
} from '@nestjs/common';
import { JwtAuthGuard } from './jwt-auth.guard';

@Injectable()
export class JwtOrInternalAuthGuard implements CanActivate {
  constructor(private readonly jwtGuard: JwtAuthGuard) {}

  async canActivate(context: ExecutionContext): Promise<boolean> {
    const req = context.switchToHttp().getRequest();
    const secret = req.headers['x-internal-secret'];

    if (secret === process.env.INTERNAL_SECRET) {
      const userId = req.headers['x-internal-user-id'];
      if (!userId || typeof userId !== 'string') {
        throw new UnauthorizedException('Missing X-Internal-User-Id');
      }
      req.user = { id: userId };
      return true;
    }

    return this.jwtGuard.canActivate(context) as Promise<boolean>;
  }
}
```

1. *Nghĩa là gì:* nếu header secret khớp biến môi trường thì **tin** `x-internal-user-id` và coi đó là user hiện tại; nếu không thì để JWT guard quyết.
2. *Vì sao cần:* xem phần Mục tiêu. Chat-service tin `X-Internal-User-Id` **chỉ vì** secret đúng.
3. *Vì sao chọn cách này:* thay vì để gateway tự ký JWT cho user (cần chia sẻ khoá ký), ta dùng một cơ chế riêng, hẹp: chỉ route gửi tin nhận được nó. `typeof userId !== 'string'` chặn trường hợp header lặp thành mảng.
4. *Hoạt động thế nào:* `JwtAuthGuard` được tiêm qua constructor nên test thay được; route thật sẽ cần module đăng ký cả hai guard (Task 6).

```bash run match="Tests:.*4 passed"
npx jest src/auth/jwt-or-internal && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add JwtOrInternalAuthGuard (dual JWT/internal auth for sendMessage)"
```

---

## Task 4: Vá lỗ hổng bypass khi thiếu secret (củng cố sau review)

**Mục tiêu.** Làm cho `JwtOrInternalAuthGuard` **không bao giờ** cho qua khi header secret thiếu, kể cả khi biến môi trường `INTERNAL_SECRET` chưa được đặt. **Vì sao ở lúc này:** guard bản đầu (Task 3) đã tồn tại và có test; review bảo mật chỉ ra lỗ hổng, và nó phải được vá **trước khi** guard được gắn vào route thật (Task 6).

**File:** Sửa `src/auth/jwt-or-internal-auth.guard.spec.ts`, `src/auth/jwt-or-internal-auth.guard.ts`.

**Hợp đồng:** nếu `x-internal-secret` thiếu/rỗng/sai, **không bao giờ** đặt `req.user` từ `x-internal-user-id`; luôn giao cho JWT guard.

### ⚠ Lỗi: `undefined === undefined` — bypass xác thực hoàn toàn

- **Triệu chứng.** Không có thông báo lỗi nào — đó là điều nguy hiểm. Kẻ tấn công gửi `POST /rooms/<id>/messages` **không có JWT, không có `X-Internal-Secret`**, chỉ kèm `X-Internal-User-Id: <id nạn nhân>`; server trả `201` và tin nhắn mang tên nạn nhân. Điều kiện: biến môi trường `INTERNAL_SECRET` **chưa được đặt** trên chat-service (quên cấu hình, container mới, `.env` thiếu dòng). Trong test hiện ra là `Received promise resolved instead of rejected`.
- **Nguyên nhân gốc.** Header không gửi ⇒ `req.headers['x-internal-secret']` là `undefined`. Biến môi trường chưa đặt ⇒ `process.env.INTERNAL_SECRET` cũng là `undefined`. Mà `undefined === undefined` là `true` ⇒ nhánh "internal" được vào, và `x-internal-user-id` do kẻ tấn công tự chọn được tin. Gốc rễ: **so sánh hai giá trị "không có" lại ra "bằng nhau"**; cấu hình thiếu (rất dễ xảy ra) biến thành lỗ hổng.
- **Các phương án.**
  - **A. Thêm điều kiện `secret &&` trước phép so sánh** (từ chối khi header thiếu/rỗng). Rất nhỏ, đóng đúng lỗ hổng, không đổi hợp đồng nào khác. Nhược: nếu env thiếu thì hệ thống chạy được nhưng *mọi* request nội bộ bị 401 — lỗi cấu hình lộ ra lúc chạy, không phải lúc khởi động.
  - **B. Kiểm biến môi trường lúc khởi động và từ chối khởi động nếu thiếu** (fail-fast, ví dụ validate bằng `ConfigModule`). Phát hiện sớm nhất; nhưng chỉ chặn *cấu hình sai*, không bảo vệ nếu sau này ai đó sửa phép so sánh sai lần nữa — và không nằm trong phạm vi commit này.
  - **C. So sánh bằng `crypto.timingSafeEqual`.** Chống tấn công đo thời gian; nhưng không giải quyết `undefined` (hàm này ném lỗi với đối số không phải Buffer) và là vấn đề khác.
- **Chọn gì & vì sao.** **A**, vì nó vá đúng nguyên nhân gốc bằng thay đổi tối thiểu, và **bất biến "không có secret ⇒ không bao giờ là internal"** giữ đúng bất kể cấu hình. B và C là lớp phòng thủ bổ sung hợp lý (ghi ở "Giới hạn đã biết"), không thay thế được A.
- **Cách sửa.** Một dòng trong guard (`if (secret && secret === process.env.INTERNAL_SECRET)`) cùng hai test mới.
- **Cách kiểm chứng.** Hai test hồi quy bên dưới. Test thứ nhất (thiếu header, env **có**) vốn đã xanh với bản cũ — nó chốt hành vi đúng; test thứ hai (**env bị xoá**) là test **đỏ thật** với bản cũ và xanh sau khi sửa.

### Bước 1 — Viết test hồi quy trước (RED)

Hai test: (1) thiếu header secret nhưng gửi `x-internal-user-id` giả ⇒ phải rơi xuống JWT guard và bị 401, `req.user` vẫn `undefined`; (2) `INTERNAL_SECRET` **không đặt** (`delete process.env.INTERNAL_SECRET`) + header giả ⇒ cũng phải 401.

**Sửa file** `src/auth/jwt-or-internal-auth.guard.spec.ts`:

```edit file=src/auth/jwt-or-internal-auth.guard.spec.ts
<<<<<<< SEARCH

    await expect(guard.canActivate(context)).rejects.toThrow(UnauthorizedException);
  });
});
=======

    await expect(guard.canActivate(context)).rejects.toThrow(UnauthorizedException);
  });

  it('does not bypass auth when x-internal-secret is missing but a crafted x-internal-user-id is sent', async () => {
    // INTERNAL_SECRET is correctly set in the environment (beforeEach), but the attacker
    // sends no x-internal-secret header at all while supplying a crafted user id. This must
    // fall through to the JWT guard, not short-circuit via `undefined === undefined`.
    const jwtGuard = {
      canActivate: jest.fn().mockRejectedValue(new UnauthorizedException()),
    } as unknown as JwtAuthGuard;
    const guard = new JwtOrInternalAuthGuard(jwtGuard);
    const context = contextWith({ 'x-internal-user-id': 'attacker-controlled-id' });

    await expect(guard.canActivate(context)).rejects.toThrow(UnauthorizedException);
    expect(jwtGuard.canActivate).toHaveBeenCalledWith(context);
    expect(context.switchToHttp().getRequest().user).toBeUndefined();
  });

  it('does not bypass auth when INTERNAL_SECRET is unset and a crafted x-internal-user-id is sent', async () => {
    // Simulates a misconfigured deployment where INTERNAL_SECRET was never set. Without the
    // `!secret` guard, `secret` (undefined) === process.env.INTERNAL_SECRET (undefined) would
    // be true, granting access as an arbitrary attacker-chosen user with no secret at all.
    delete process.env.INTERNAL_SECRET;
    const jwtGuard = {
      canActivate: jest.fn().mockRejectedValue(new UnauthorizedException()),
    } as unknown as JwtAuthGuard;
    const guard = new JwtOrInternalAuthGuard(jwtGuard);
    const context = contextWith({ 'x-internal-user-id': 'attacker-controlled-id' });

    await expect(guard.canActivate(context)).rejects.toThrow(UnauthorizedException);
    expect(jwtGuard.canActivate).toHaveBeenCalledWith(context);
    expect(context.switchToHttp().getRequest().user).toBeUndefined();
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="Received promise resolved instead of rejected"
npx jest src/auth/jwt-or-internal
```

**Vì sao đỏ.** Ở test thứ hai, `secret` (`undefined`) bằng `process.env.INTERNAL_SECRET` (`undefined`) nên guard vào nhánh internal, đặt `req.user` và trả `true` thay vì ném — jest báo "Received promise resolved instead of rejected".

### Bước 2 — Sửa guard (GREEN)

**Sửa file** `src/auth/jwt-or-internal-auth.guard.ts`:

```edit file=src/auth/jwt-or-internal-auth.guard.ts
<<<<<<< SEARCH
    const req = context.switchToHttp().getRequest();
    const secret = req.headers['x-internal-secret'];

    if (secret === process.env.INTERNAL_SECRET) {
      const userId = req.headers['x-internal-user-id'];
      if (!userId || typeof userId !== 'string') {
        throw new UnauthorizedException('Missing X-Internal-User-Id');
=======
    const req = context.switchToHttp().getRequest();
    const secret = req.headers['x-internal-secret'];

    if (secret && secret === process.env.INTERNAL_SECRET) {
      const userId = req.headers['x-internal-user-id'];
      if (!userId || typeof userId !== 'string') {
        throw new UnauthorizedException('Missing X-Internal-User-Id');
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* chỉ coi là "nội bộ" khi `secret` **truthy** (có và không rỗng) **và** bằng biến môi trường.
2. *Vì sao cần:* đóng lỗ hổng ở trên.
3. *Vì sao chọn cách này:* xem phương án A.
4. *Hoạt động thế nào:* header thiếu ⇒ `secret` là `undefined` ⇒ điều kiện sai ngay, rơi xuống `jwtGuard.canActivate` — nơi mọi request không có JWT hợp lệ bị 401. (Đây cũng là lý do `InternalAuthGuard` ở Task 2 viết `!secret ||` ngay từ đầu.)

```bash run match="Tests:.*6 passed"
npx jest src/auth/jwt-or-internal && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix: close auth bypass in JwtOrInternalAuthGuard when secret header missing"
```

---

## Task 5: Hai endpoint nội bộ — "user có trong phòng không?" và "user ở những phòng nào?"

**Mục tiêu.** Chat-service mở hai `GET` dưới tiền tố `/internal`, chỉ gateway (mang đúng secret) gọi được. **Vì sao ở lúc này:** guard (Task 2) và `isMember` (Task 1) đã có; gateway chưa tồn tại nhưng nó sẽ cần đúng hai câu trả lời này: (1) khi client gửi `room:subscribe` — "user này có phải thành viên phòng này?", (2) khi user online/offline — "user này thuộc những phòng nào để báo `presence:update`?".

**File:** Tạo `src/rooms/internal.controller.ts`, `src/rooms/internal.controller.spec.ts`; sửa `src/rooms/rooms.module.ts`.

**Hợp đồng (interface) tạo ra** — gateway (Task 16) sẽ gọi đúng các đường dẫn này, header `X-Internal-Secret`:

| Endpoint | Trả về | Khi sai secret |
|---|---|---|
| `GET /internal/rooms/:roomId/members/:userId` | `{ "isMember": true \| false }` | `401` |
| `GET /internal/users/:userId/room-ids` | `{ "roomIds": ["…", "…"] }` | `401` |

Hàm `RoomsService.listRoomIdsOf(userId)` dùng cho endpoint thứ hai **đã có từ Phase 3** (nên task này không phải viết thêm logic DB).

### Bước 1 — Viết test trước (RED)

Ba case: (1) cả hai endpoint trả `401` khi không có secret; (2) endpoint membership trả `true` cho chủ phòng và `false` cho người ngoài; (3) endpoint room-ids trả đủ hai phòng. Test dựng một Nest app **chỉ chứa `InternalController`** (không dựng cả `AppModule`) trên Postgres thật, nói chuyện với nó bằng `fetch` thật — nên kiểm được cả guard lẫn routing.

**Tạo file** `src/rooms/internal.controller.spec.ts`:

```typescript file=src/rooms/internal.controller.spec.ts
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { InternalController } from './internal.controller';
import { InternalAuthGuard } from '../auth/internal-auth.guard';
import { cleanDatabase } from '../../test/db-cleanup';

describe('InternalController', () => {
  let app: INestApplication;
  let prisma: PrismaService;
  let rooms: RoomsService;
  let baseUrl: string;
  const OLD_SECRET = process.env.INTERNAL_SECRET;

  beforeAll(async () => {
    process.env.INTERNAL_SECRET = 'test-internal-secret';
    const moduleRef = await Test.createTestingModule({
      controllers: [InternalController],
      providers: [RoomsService, PrismaService, InternalAuthGuard],
    }).compile();

    app = moduleRef.createNestApplication();
    await app.listen(0);
    baseUrl = `http://localhost:${(app.getHttpServer().address() as AddressInfo).port}`;

    prisma = moduleRef.get(PrismaService);
    rooms = moduleRef.get(RoomsService);
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await app.close();
    process.env.INTERNAL_SECRET = OLD_SECRET;
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });

  function get(path: string, secret?: string) {
    return fetch(`${baseUrl}${path}`, {
      headers: secret ? { 'x-internal-secret': secret } : {},
    });
  }

  it('rejects both endpoints without the internal secret', async () => {
    expect((await get('/internal/rooms/any/members/any')).status).toBe(401);
    expect((await get('/internal/users/any/room-ids')).status).toBe(401);
  });

  it('GET /internal/rooms/:roomId/members/:userId reports membership correctly', async () => {
    const owner = randomUUID();
    const outsider = randomUUID();
    const room = await rooms.createRoom(owner, { name: 'Internal' });

    const memberRes = await get(`/internal/rooms/${room.id}/members/${owner}`, 'test-internal-secret');
    expect(await memberRes.json()).toEqual({ isMember: true });

    const outsiderRes = await get(
      `/internal/rooms/${room.id}/members/${outsider}`,
      'test-internal-secret',
    );
    expect(await outsiderRes.json()).toEqual({ isMember: false });
  });

  it('GET /internal/users/:userId/room-ids returns every room the user belongs to', async () => {
    const user = randomUUID();
    const roomA = await rooms.createRoom(user, { name: 'A' });
    const roomB = await rooms.createRoom(user, { name: 'B' });

    const res = await get(`/internal/users/${user}/room-ids`, 'test-internal-secret');
    const body = (await res.json()) as { roomIds: string[] };
    expect(body.roomIds.sort()).toEqual([roomA.id, roomB.id].sort());
  });
});
```

```bash run expect=fail match="Cannot find module './internal.controller'"
npx jest src/rooms/internal.controller
```

**Vì sao đỏ.** File `internal.controller.ts` chưa tồn tại ⇒ ts-jest báo `Cannot find module './internal.controller'`. Đỏ vì *thiếu file*, đúng lý do ta muốn.

### Bước 2 — Viết controller và đăng ký vào module (GREEN)

**Tạo file** `src/rooms/internal.controller.ts`:

```typescript file=src/rooms/internal.controller.ts
import { Controller, Get, Param, UseGuards } from '@nestjs/common';
import { InternalAuthGuard } from '../auth/internal-auth.guard';
import { RoomsService } from './rooms.service';

@Controller('internal')
@UseGuards(InternalAuthGuard)
export class InternalController {
  constructor(private readonly roomsService: RoomsService) {}

  @Get('rooms/:roomId/members/:userId')
  async checkMembership(
    @Param('roomId') roomId: string,
    @Param('userId') userId: string,
  ): Promise<{ isMember: boolean }> {
    return { isMember: await this.roomsService.isMember(userId, roomId) };
  }

  @Get('users/:userId/room-ids')
  async roomIds(@Param('userId') userId: string): Promise<{ roomIds: string[] }> {
    return { roomIds: await this.roomsService.listRoomIdsOf(userId) };
  }
}
```

**Sửa file** `src/rooms/rooms.module.ts`:

```edit file=src/rooms/rooms.module.ts
<<<<<<< SEARCH
import { PassportModule } from '@nestjs/passport';
import { RoomsService } from './rooms.service';
import { RoomsController } from './rooms.controller';

@Module({
  imports: [PassportModule],
  controllers: [RoomsController],
  providers: [RoomsService],
  exports: [RoomsService],
})
=======
import { PassportModule } from '@nestjs/passport';
import { RoomsService } from './rooms.service';
import { RoomsController } from './rooms.controller';
import { InternalController } from './internal.controller';

@Module({
  imports: [PassportModule],
  controllers: [RoomsController, InternalController],
  providers: [RoomsService],
  exports: [RoomsService],
})
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* `@Controller('internal')` + `@UseGuards(InternalAuthGuard)` ở **cấp class** ⇒ mọi route của controller này đều đi qua guard secret. Hai handler chỉ gọi `RoomsService` rồi bọc kết quả vào object JSON.
2. *Vì sao cần:* xem Mục tiêu. Trả `{ isMember: false }` (HTTP 200) thay vì ném `403` là cố ý: với gateway, "không phải thành viên" là *một câu trả lời hợp lệ*, không phải lỗi; còn `401` chỉ dành cho "bạn không có quyền hỏi".
3. *Vì sao chọn cách này:* tách `InternalController` khỏi `RoomsController` (thay vì thêm route `/rooms/internal/...`) để **mặt nội bộ nằm ở một chỗ, một tiền tố, một guard** — sau này muốn chặn `/internal` ở tầng mạng (hạ tầng) chỉ cần một quy tắc theo tiền tố. Gateway **không** proxy `/internal/*` ra ngoài (Task 20 chỉ chuyển tiếp `/auth/*` và `/rooms*`), nên người dùng cuối không với tới được.
4. *Hoạt động thế nào:* request → `InternalAuthGuard` (so header với `INTERNAL_SECRET`) → handler → `RoomsService.isMember`/`listRoomIdsOf` → JSON. `InternalAuthGuard` không có dependency nên dùng được trực tiếp bằng `@UseGuards(Class)` mà không cần khai báo provider.

```bash run match="Tests:.*3 passed"
npx jest src/rooms/internal.controller && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add internal membership/room-ids endpoints for gateway"
```

---

## Task 6: `sendMessage` phát `chat:message:new` lên Redis và nhận cả hai kiểu xác thực

**Mục tiêu.** Hai việc cùng một ý đồ "cho gateway làm việc thay user": (1) sau khi lưu tin vào DB, `RoomsService.sendMessage` **`PUBLISH`** `{ roomId, message }` lên kênh Redis `chat:message:new`; (2) route `POST /rooms/:roomId/messages` dùng `JwtOrInternalAuthGuard` để gateway gọi hộ user WebSocket (không có JWT). **Vì sao ở lúc này:** guard đã được vá (Task 4) nên an toàn để gắn vào route thật; endpoint nội bộ (Task 5) đã xong. Từ đây mọi đường gửi tin đều đi qua một hàm duy nhất — đó chính là cách vá "lỗ hổng cũ" (REST gửi tin thì WS không nhận được realtime).

**File:** Sửa `src/rooms/rooms.service.ts`, `src/rooms/rooms.service.spec.ts`, `src/rooms/internal.controller.spec.ts`, `src/rooms/rooms.controller.ts`, `src/rooms/rooms.module.ts`.

**Hợp đồng tạo ra:**
- Kênh Redis `chat:message:new`, payload JSON `{ "roomId": string, "message": <Message của Prisma> }`; publish **sau** khi `INSERT` thành công, trong cùng `sendMessage`.
- `RoomsService` từ nay **cần `REDIS` được tiêm** (provider từ `RedisModule`, đã `@Global` từ Phase 3). Mọi test dựng `RoomsService` bằng tay phải cung cấp provider `REDIS`.
- `POST /rooms/:roomId/messages` chấp nhận JWT **hoặc** (secret + `X-Internal-User-Id`).

### Bước 1 — Viết test trước (RED)

Test mới: subscribe kênh bằng một connection Redis riêng, gọi `sendMessage`, rồi chờ nhận payload; kiểm `roomId`, `content`, `id`. Hai spec hiện có (`rooms.service.spec`, `internal.controller.spec`) cũng được sửa để **cung cấp provider `REDIS`** — vì sau task này `RoomsService` bắt buộc có nó.

**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { ForbiddenException, NotFoundException } from '@nestjs/common';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';

describe('RoomsService', () => {
  let roomsService: RoomsService;
  let prisma: PrismaService;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      providers: [RoomsService, PrismaService],
    }).compile();

    roomsService = moduleRef.get(RoomsService);
    prisma = moduleRef.get(PrismaService);
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
  });

  beforeEach(async () => {
=======
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { ForbiddenException, NotFoundException } from '@nestjs/common';
import Redis from 'ioredis';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { REDIS } from '../redis/redis.constants';
import { cleanDatabase } from '../../test/db-cleanup';

describe('RoomsService', () => {
  let roomsService: RoomsService;
  let prisma: PrismaService;
  let injectedRedis: Redis;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      providers: [
        RoomsService,
        PrismaService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
      ],
    }).compile();

    roomsService = moduleRef.get(RoomsService);
    prisma = moduleRef.get(PrismaService);
    injectedRedis = moduleRef.get(REDIS);
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await injectedRedis.quit();
  });

  beforeEach(async () => {
>>>>>>> REPLACE
<<<<<<< SEARCH
    });
  });
});
=======
    });
  });
});

describe('sendMessage Redis publish', () => {
  let service: RoomsService;
  let prisma: PrismaService;
  let injectedRedis: Redis;
  let redis: Redis;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      providers: [
        RoomsService,
        PrismaService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
      ],
    }).compile();

    service = moduleRef.get(RoomsService);
    prisma = moduleRef.get(PrismaService);
    injectedRedis = moduleRef.get(REDIS);
    await prisma.$connect();

    redis = new Redis(process.env.REDIS_URL!);
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await injectedRedis.quit();
    await redis.quit();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });

  it('publishes {roomId, message} on chat:message:new after persisting', async () => {
    const owner = randomUUID();
    const room = await service.createRoom(owner, { name: 'PubSub' });

    const sub = redis.duplicate();
    await sub.subscribe('chat:message:new');
    const received = new Promise<{ roomId: string; message: { content: string } }>((resolve) => {
      sub.on('message', (_channel, raw) => resolve(JSON.parse(raw)));
    });

    const message = await service.sendMessage(owner, room.id, { content: 'hello pubsub' });

    const payload = await received;
    expect(payload.roomId).toBe(room.id);
    expect(payload.message.content).toBe('hello pubsub');
    expect(payload.message).toMatchObject({ id: message.id });

    await sub.unsubscribe('chat:message:new');
    await sub.quit();
  });
});
>>>>>>> REPLACE
```

**Sửa file** `src/rooms/internal.controller.spec.ts`:

```edit file=src/rooms/internal.controller.spec.ts
<<<<<<< SEARCH
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { InternalController } from './internal.controller';
import { InternalAuthGuard } from '../auth/internal-auth.guard';
import { cleanDatabase } from '../../test/db-cleanup';

describe('InternalController', () => {
=======
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { InternalController } from './internal.controller';
import { InternalAuthGuard } from '../auth/internal-auth.guard';
import { REDIS } from '../redis/redis.constants';
import { cleanDatabase } from '../../test/db-cleanup';

describe('InternalController', () => {
>>>>>>> REPLACE
<<<<<<< SEARCH
  let prisma: PrismaService;
  let rooms: RoomsService;
  let baseUrl: string;
  const OLD_SECRET = process.env.INTERNAL_SECRET;

  beforeAll(async () => {
    process.env.INTERNAL_SECRET = 'test-internal-secret';
    const moduleRef = await Test.createTestingModule({
      controllers: [InternalController],
      providers: [RoomsService, PrismaService, InternalAuthGuard],
    }).compile();

    app = moduleRef.createNestApplication();
=======
  let prisma: PrismaService;
  let rooms: RoomsService;
  let baseUrl: string;
  let redis: Redis;
  const OLD_SECRET = process.env.INTERNAL_SECRET;

  beforeAll(async () => {
    process.env.INTERNAL_SECRET = 'test-internal-secret';
    const moduleRef = await Test.createTestingModule({
      controllers: [InternalController],
      providers: [
        RoomsService,
        PrismaService,
        InternalAuthGuard,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
      ],
    }).compile();

    app = moduleRef.createNestApplication();
>>>>>>> REPLACE
<<<<<<< SEARCH

    prisma = moduleRef.get(PrismaService);
    rooms = moduleRef.get(RoomsService);
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await app.close();
    process.env.INTERNAL_SECRET = OLD_SECRET;
  });
=======

    prisma = moduleRef.get(PrismaService);
    rooms = moduleRef.get(RoomsService);
    redis = moduleRef.get(REDIS);
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await redis.quit();
    await app.close();
    process.env.INTERNAL_SECRET = OLD_SECRET;
  });
>>>>>>> REPLACE
```

```bash run expect=fail match="Exceeded timeout of 15000 ms" timeout=300
npx jest src/rooms/rooms.service -t "Redis publish" --forceExit
```

**Vì sao đỏ.** `sendMessage` chưa publish gì nên promise `received` trong test **không bao giờ resolve** ⇒ Jest chờ hết `testTimeout` 15 giây và báo `Exceeded timeout of 15000 ms for a test`. (Đỏ vì *hành vi còn thiếu*, không phải lỗi biên dịch. Các test cũ trong file vẫn xanh; ta chỉ chạy riêng test mới bằng `-t "Redis publish"`. Cờ `--forceExit` cần thiết vì test đỏ bỏ dở nên **kết nối Redis subscribe của nó không bao giờ được đóng** — nếu không có cờ này Jest sẽ chờ mãi tiến trình thoát.)

### Bước 2 — Publish trong service, đổi guard của route, đăng ký provider (GREEN)

**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
import { ForbiddenException, Injectable, NotFoundException } from '@nestjs/common';
import { Message, Room, RoomMember } from '@prisma/client';
import { PrismaService } from '../prisma/prisma.service';
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';

@Injectable()
export class RoomsService {
  constructor(private readonly prisma: PrismaService) {}

  async createRoom(userId: string, dto: CreateRoomDto): Promise<Room> {
    return this.prisma.room.create({
=======
import { ForbiddenException, Inject, Injectable, NotFoundException } from '@nestjs/common';
import { Message, Room, RoomMember } from '@prisma/client';
import Redis from 'ioredis';
import { PrismaService } from '../prisma/prisma.service';
import { REDIS } from '../redis/redis.constants';
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';

@Injectable()
export class RoomsService {
  constructor(
    private readonly prisma: PrismaService,
    @Inject(REDIS) private readonly redis: Redis,
  ) {}

  async createRoom(userId: string, dto: CreateRoomDto): Promise<Room> {
    return this.prisma.room.create({
>>>>>>> REPLACE
<<<<<<< SEARCH

  async sendMessage(userId: string, roomId: string, dto: SendMessageDto): Promise<Message> {
    await this.assertMember(userId, roomId);
    return this.prisma.message.create({
      data: { roomId, senderId: userId, content: dto.content },
    });
  }

  async getMessages(
=======

  async sendMessage(userId: string, roomId: string, dto: SendMessageDto): Promise<Message> {
    await this.assertMember(userId, roomId);
    const message = await this.prisma.message.create({
      data: { roomId, senderId: userId, content: dto.content },
    });
    await this.redis.publish('chat:message:new', JSON.stringify({ roomId, message }));
    return message;
  }

  async getMessages(
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* `RoomsService` nhận thêm client Redis qua `@Inject(REDIS)`. Sau khi `prisma.message.create` xong, nó `publish` một chuỗi JSON lên kênh `chat:message:new` rồi mới trả tin về.
2. *Vì sao cần:* chat-service sắp **không còn socket** (Task 8) nên không thể tự `emit`. Nó "nói to" lên Redis; gateway nào đang nghe sẽ phát cho client của mình (Task 19).
3. *Vì sao chọn cách này:* đặt publish **trong `sendMessage`** (không phải trong controller hay handler WS) để *mọi* đường gửi tin — REST qua gateway, REST gọi thẳng chat-service bằng `curl`, tin do gateway gửi hộ user WS — đều tự động realtime, không thể quên. Phương án khác: để *gateway* tự phát sau khi gọi chat-service — nhưng khi đó tin gửi bằng `curl` thẳng vào chat-service sẽ không ai phát. Publish **sau** `INSERT` để không bao giờ báo một tin chưa được lưu.
4. *Hoạt động thế nào:* `PUBLISH` là *fire-and-forget*: ai đang `SUBSCRIBE` lúc đó nhận được, ai không nghe thì mất; không có lưu trữ. (Hệ quả và giới hạn: xem "Giới hạn đã biết".)

**Sửa file** `src/rooms/rooms.controller.ts`:

```edit file=src/rooms/rooms.controller.ts
<<<<<<< SEARCH
import { Body, Controller, Get, Param, Post, Query, Req, UseGuards } from '@nestjs/common';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { RoomsService } from './rooms.service';
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';
=======
import { Body, Controller, Get, Param, Post, Query, Req, UseGuards } from '@nestjs/common';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { JwtOrInternalAuthGuard } from '../auth/jwt-or-internal-auth.guard';
import { RoomsService } from './rooms.service';
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';
>>>>>>> REPLACE
<<<<<<< SEARCH
  }

  @Post(':roomId/messages')
  sendMessage(
    @Req() req: { user: { id: string } },
    @Param('roomId') roomId: string,
=======
  }

  @Post(':roomId/messages')
  @UseGuards(JwtOrInternalAuthGuard)
  sendMessage(
    @Req() req: { user: { id: string } },
    @Param('roomId') roomId: string,
>>>>>>> REPLACE
```

**Sửa file** `src/rooms/rooms.module.ts`:

```edit file=src/rooms/rooms.module.ts
<<<<<<< SEARCH
import { Module } from '@nestjs/common';
import { PassportModule } from '@nestjs/passport';
import { RoomsService } from './rooms.service';
import { RoomsController } from './rooms.controller';
import { InternalController } from './internal.controller';

@Module({
  imports: [PassportModule],
  controllers: [RoomsController, InternalController],
  providers: [RoomsService],
  exports: [RoomsService],
})
export class RoomsModule {}
=======
import { Module } from '@nestjs/common';
import { PassportModule } from '@nestjs/passport';
import { AuthModule } from '../auth/auth.module';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { JwtOrInternalAuthGuard } from '../auth/jwt-or-internal-auth.guard';
import { RoomsService } from './rooms.service';
import { RoomsController } from './rooms.controller';
import { InternalController } from './internal.controller';

@Module({
  imports: [PassportModule, AuthModule],
  controllers: [RoomsController, InternalController],
  providers: [RoomsService, JwtAuthGuard, JwtOrInternalAuthGuard],
  exports: [RoomsService],
})
export class RoomsModule {}
>>>>>>> REPLACE
```

- `JwtOrInternalAuthGuard` nhận `JwtAuthGuard` qua constructor (Task 3), nên `RoomsModule` phải có **cả hai** guard làm provider, và import `AuthModule` để `JwtStrategy` (Passport) tồn tại trong ngữ cảnh DI.

```bash run match="Tests:.*passed" timeout=300
npx jest src/rooms && npx tsc --noEmit
```

> ⚠ **Task này kết thúc "xanh" nhưng route `sendMessage` vẫn có một lỗi mà test hiện tại không bắt được** — vì chưa test nào gọi route qua HTTP với guard thật. Task 7 làm điều đó và phơi bày lỗi. Đây là bài học thật: *unit test từng guard xanh không chứng minh được hai guard ghép lại đúng*.

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: publish chat:message:new on send, accept internal auth for sendMessage"
```

---

## Task 7: Sửa lỗi guard bị "AND" — gateway luôn nhận 401 (củng cố sau review)

**Mục tiêu.** Làm cho request nội bộ (chỉ có `X-Internal-Secret` + `X-Internal-User-Id`, **không có JWT**) thật sự tới được `sendMessage`. **Vì sao ở lúc này:** guard (Task 3–4) và route (Task 6) đều đã có; giờ mới có đủ mảnh để viết **test HTTP đầu-cuối** ghép guard thật vào route thật — và test đó đỏ.

**File:** Tạo `src/rooms/rooms.controller.spec.ts`; sửa `src/rooms/rooms.controller.ts`.

**Hợp đồng:** `POST /rooms/:roomId/messages` chỉ chịu `JwtOrInternalAuthGuard`; bốn route còn lại (`POST /rooms`, `POST /rooms/:roomId/join`, `GET /rooms`, `GET /rooms/:roomId/messages`) **vẫn chỉ nhận JWT thật**, không bao giờ nhận header nội bộ.

### ⚠ Lỗi: guard cấp class và guard cấp method được AND với nhau

- **Triệu chứng.** Gateway gọi `POST /rooms/<id>/messages` với đúng secret + user id nhưng luôn nhận **`401 Unauthorized`**. Mọi tin gửi qua WebSocket đều thất bại (ack `{ success: false, error: 'Unauthorized' }`), dù từng guard chạy một mình đều xanh trong test. Trong test HTTP bên dưới, case "internal headers với không có JWT" đỏ với `Expected: < 300, Received: 401`.
- **Nguyên nhân gốc.** `RoomsController` có `@UseGuards(JwtAuthGuard)` ở **cấp class**, và `sendMessage` thêm `@UseGuards(JwtOrInternalAuthGuard)` ở **cấp method**. Trong NestJS các guard của một route **cộng dồn** (class → method) và **phải qua hết** (phép AND). Vì vậy `JwtAuthGuard` chạy *trước* và từ chối request không có JWT — `JwtOrInternalAuthGuard` còn không kịp chạy. Bản plan cũ mắc đúng lỗi này (đặt `@UseGuards(JwtAuthGuard)` ở class). Test unit của từng guard không thể bắt lỗi vì lỗi nằm ở **cách ghép**.
- **Các phương án.**
  - **A. Bỏ guard cấp class, gắn `@UseGuards(JwtAuthGuard)` riêng cho từng route cần JWT; `sendMessage` chỉ có `JwtOrInternalAuthGuard`.** Rõ ràng, tường minh, đúng ngữ nghĩa NestJS. Nhược: lặp 4 dòng decorator; thêm route mới mà quên guard thì **mở toang** (mặc định là không bảo vệ).
  - **B. Tách route gửi tin ra một controller riêng** (chung tiền tố `rooms`) để controller cũ giữ guard cấp class. Giữ được "mặc định an toàn" cho `RoomsController`; nhưng hai controller cùng tiền tố khiến người đọc khó theo dõi và tách một route khỏi chỗ nó thuộc về chỉ vì lý do kỹ thuật của guard.
  - **C. Làm `JwtAuthGuard` biết bỏ qua khi có header nội bộ** (hoặc dùng decorator `@Public()` + guard toàn cục). Linh hoạt nhất, nhưng thêm một cơ chế mới (metadata + reflector) cho đúng một route — quá nặng so với nhu cầu, và dồn logic nhận diện "nội bộ" vào hai nơi.
- **Chọn gì & vì sao.** **A.** Thay đổi nhỏ nhất, đọc code là thấy ngay route nào cần gì. Rủi ro "quên guard khi thêm route" được **chặn bằng test hồi quy**: spec mới kiểm cả bốn route còn lại phải trả `401` với header nội bộ (nếu ai đó làm route mới hở thì ít nhất mẫu test này nhắc nhở). B/C là hướng nâng cấp khi controller lớn dần (ghi ở "Giới hạn đã biết").
- **Cách sửa.** Xoá `@UseGuards(JwtAuthGuard)` khỏi class; thêm nó vào từng route cần JWT.
- **Cách kiểm chứng.** `rooms.controller.spec.ts` (bên dưới) boot **toàn bộ `AppModule`** thật với guard thật qua HTTP thật: JWT-only ⇒ 201; internal-headers-only ⇒ 201; không có gì ⇒ 401; và các route khác từ chối header nội bộ.

### Bước 1 — Viết test HTTP đầu-cuối trước (RED)

Spec dùng `createInstance()` (helper có từ Phase 2–3: dựng `AppModule` trên Postgres + Redis thật, cổng ngẫu nhiên) và `signToken` (ký JWT RS256 giả làm auth-service). Nó gọi route bằng `fetch`, nên đi qua đúng chuỗi guard như production.

**Tạo file** `src/rooms/rooms.controller.spec.ts`:

```typescript file=src/rooms/rooms.controller.spec.ts
import { randomUUID } from 'crypto';
import { createInstance, TestInstance } from '../../test/instance';
import { cleanDatabase } from '../../test/db-cleanup';
import { signToken } from '../../test/jwt';
import { PrismaService } from '../prisma/prisma.service';
import { RoomsService } from './rooms.service';

describe('POST /rooms/:roomId/messages (HTTP, real guards composed)', () => {
  let app: TestInstance;
  let prisma: PrismaService;
  let rooms: RoomsService;
  const OLD_SECRET = process.env.INTERNAL_SECRET;

  beforeAll(async () => {
    process.env.INTERNAL_SECRET = 'test-internal-secret';
    app = await createInstance();
    prisma = app.get(PrismaService);
    rooms = app.get(RoomsService);
  });

  afterAll(async () => {
    await app.close();
    process.env.INTERNAL_SECRET = OLD_SECRET;
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });

  function postMessage(
    roomId: string,
    body: { content: string },
    headers: Record<string, string> = {},
  ) {
    return fetch(`${app.url}/rooms/${roomId}/messages`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', ...headers },
      body: JSON.stringify(body),
    });
  }

  it('accepts a real signed JWT and creates the message', async () => {
    const owner = randomUUID();
    const room = await rooms.createRoom(owner, { name: 'JWT room' });
    const token = signToken(owner);

    const res = await postMessage(room.id, { content: 'hello from jwt' }, {
      Authorization: `Bearer ${token}`,
    });

    expect(res.status).toBeLessThan(300);
    const body = (await res.json()) as { content: string; senderId: string };
    expect(body.content).toBe('hello from jwt');
    expect(body.senderId).toBe(owner);
  });

  it('accepts real internal headers with no JWT/Authorization header at all', async () => {
    const owner = randomUUID();
    const room = await rooms.createRoom(owner, { name: 'Internal room' });

    const res = await postMessage(room.id, { content: 'hello from gateway' }, {
      'x-internal-secret': 'test-internal-secret',
      'x-internal-user-id': owner,
    });

    expect(res.status).toBeLessThan(300);
    const body = (await res.json()) as { content: string; senderId: string };
    expect(body.content).toBe('hello from gateway');
    expect(body.senderId).toBe(owner);
  });

  it('rejects the request when neither a JWT nor internal headers are present', async () => {
    const owner = randomUUID();
    const room = await rooms.createRoom(owner, { name: 'No auth room' });

    const res = await postMessage(room.id, { content: 'should not land' });

    expect(res.status).toBe(401);
  });

  describe('the other routes on this controller still require a real JWT only', () => {
    it('GET /rooms rejects internal headers (no JWT bypass) with 401', async () => {
      const owner = randomUUID();
      await rooms.createRoom(owner, { name: 'JWT-only room' });

      const res = await fetch(`${app.url}/rooms`, {
        headers: {
          'x-internal-secret': 'test-internal-secret',
          'x-internal-user-id': owner,
        },
      });

      expect(res.status).toBe(401);
    });

    it('GET /rooms returns 401 with no token', async () => {
      const res = await fetch(`${app.url}/rooms`);
      expect(res.status).toBe(401);
    });

    it('GET /rooms succeeds with a real JWT', async () => {
      const owner = randomUUID();
      const room = await rooms.createRoom(owner, { name: 'Listed room' });
      const token = signToken(owner);

      const res = await fetch(`${app.url}/rooms`, {
        headers: { Authorization: `Bearer ${token}` },
      });

      expect(res.status).toBe(200);
      const body = (await res.json()) as Array<{ id: string }>;
      expect(body.map((r) => r.id)).toContain(room.id);
    });

    it('POST /rooms (createRoom) rejects internal headers with 401', async () => {
      const res = await fetch(`${app.url}/rooms`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'x-internal-secret': 'test-internal-secret',
          'x-internal-user-id': randomUUID(),
        },
        body: JSON.stringify({ name: 'Should not be created' }),
      });

      expect(res.status).toBe(401);
    });

    it('POST /:roomId/join rejects internal headers with 401', async () => {
      const owner = randomUUID();
      const room = await rooms.createRoom(owner, { name: 'Join room' });

      const res = await fetch(`${app.url}/rooms/${room.id}/join`, {
        method: 'POST',
        headers: {
          'x-internal-secret': 'test-internal-secret',
          'x-internal-user-id': randomUUID(),
        },
      });

      expect(res.status).toBe(401);
    });

    it('GET /:roomId/messages rejects internal headers with 401', async () => {
      const owner = randomUUID();
      const room = await rooms.createRoom(owner, { name: 'Messages room' });

      const res = await fetch(`${app.url}/rooms/${room.id}/messages`, {
        headers: {
          'x-internal-secret': 'test-internal-secret',
          'x-internal-user-id': owner,
        },
      });

      expect(res.status).toBe(401);
    });
  });
});
```

```bash run expect=fail match="Received:\s+401"
npx jest src/rooms/rooms.controller
```

**Vì sao đỏ.** Case "accepts real internal headers with no JWT/Authorization header at all" nhận `401` từ `JwtAuthGuard` cấp class (Jest in `Expected: < 300`, `Received: 401`). Các case JWT-only và "không có gì ⇒ 401" vẫn xanh — chỉ đúng một hành vi sai, đúng lý do ta muốn.

### Bước 2 — Chuyển guard xuống từng route (GREEN)

**Sửa file** `src/rooms/rooms.controller.ts`:

```edit file=src/rooms/rooms.controller.ts
<<<<<<< SEARCH
import { SendMessageDto } from './dto/send-message.dto';

@Controller('rooms')
@UseGuards(JwtAuthGuard)
export class RoomsController {
  constructor(private readonly roomsService: RoomsService) {}

  @Post()
  createRoom(@Req() req: { user: { id: string } }, @Body() dto: CreateRoomDto) {
    return this.roomsService.createRoom(req.user.id, dto);
  }

  @Post(':roomId/join')
  joinRoom(@Req() req: { user: { id: string } }, @Param('roomId') roomId: string) {
    return this.roomsService.joinRoom(req.user.id, roomId);
  }

  @Get()
  listRooms(@Req() req: { user: { id: string } }) {
    return this.roomsService.listRooms(req.user.id);
  }

  @Get(':roomId/messages')
  getMessages(
    @Req() req: { user: { id: string } },
    @Param('roomId') roomId: string,
=======
import { SendMessageDto } from './dto/send-message.dto';

@Controller('rooms')
export class RoomsController {
  constructor(private readonly roomsService: RoomsService) {}

  @Post()
  @UseGuards(JwtAuthGuard)
  createRoom(@Req() req: { user: { id: string } }, @Body() dto: CreateRoomDto) {
    return this.roomsService.createRoom(req.user.id, dto);
  }

  @Post(':roomId/join')
  @UseGuards(JwtAuthGuard)
  joinRoom(@Req() req: { user: { id: string } }, @Param('roomId') roomId: string) {
    return this.roomsService.joinRoom(req.user.id, roomId);
  }

  @Get()
  @UseGuards(JwtAuthGuard)
  listRooms(@Req() req: { user: { id: string } }) {
    return this.roomsService.listRooms(req.user.id);
  }

  @Get(':roomId/messages')
  @UseGuards(JwtAuthGuard)
  getMessages(
    @Req() req: { user: { id: string } },
    @Param('roomId') roomId: string,
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* mỗi route có guard riêng; `sendMessage` chỉ có `JwtOrInternalAuthGuard` (nó tự gọi `JwtAuthGuard` bên trong khi không có header nội bộ).
2. *Vì sao cần:* xem lỗi ở trên — AND giữa hai guard làm nhánh nội bộ không bao giờ tới được.
3. *Vì sao chọn cách này:* phương án A ở trên.
4. *Hoạt động thế nào:* request có `X-Internal-Secret` đúng ⇒ `JwtOrInternalAuthGuard` đặt `req.user = { id }` và cho qua; request thường ⇒ nó chuyển cho `JwtAuthGuard`; request gọi các route khác ⇒ `JwtAuthGuard` (header nội bộ bị phớt lờ ⇒ 401).

```bash run match="Tests:.*passed" timeout=300
npx jest src/rooms src/auth && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix: stop AND-ing JwtAuthGuard with JwtOrInternalAuthGuard on sendMessage route"
```

---

## Task 8: Gỡ lớp WebSocket khỏi chat-service — chỉ còn HTTP + đọc presence

**Mục tiêu.** Chat-service không còn Socket.IO: xoá `EventsGateway`, ws-ticket, adapter Redis cho Socket.IO và các test dùng socket thật; `PresenceService` chỉ còn **đọc** (`isOnline`, `onlineAmong`); `PresenceController` (`GET /rooms/:roomId/presence`) vẫn sống. **Vì sao ở lúc này:** hai mặt nội bộ mà gateway cần (Task 5, 6) đã xong, nên có thể cắt phần realtime ra mà chat-service không mất chức năng nào ngoài socket. Gỡ ngay ở đây giúp chat-service về trạng thái "HTTP thuần" đúng như mục tiêu phase, trước khi dựng gateway.

**File:** Sửa `src/realtime/presence.controller.spec.ts`, `src/realtime/presence.service.ts`, `src/realtime/presence.service.spec.ts`, `src/app.module.ts`, `src/main.ts`, `test/helpers.ts`, `test/instance.ts`, `package.json`; tạo `src/realtime/presence.module.ts`; **xoá** 11 file (bảng dưới).

**Hợp đồng:** chat-service nghe một cổng HTTP, không còn đường WebSocket. `PresenceService` (chat-service) = `isOnline(userId)`, `onlineAmong(userIds)`; phía **ghi** presence (`connect/disconnect/touch`) chuyển hết sang gateway (Task 14).

> ⚠ **Thứ tự ở đây khác lịch sử git, vì một lý do kỹ thuật.** Lịch sử git làm ba commit liền nhau: cắt `PresenceService`, viết lại spec controller, rồi mới xoá WebSocket. Nhưng ngay sau commit đầu tiên, `events.gateway.ts` (vẫn còn) gọi `presenceService.connect(...)` — hàm vừa bị xoá — nên **`tsc` đỏ** cho tới commit thứ ba. README của bộ plan yêu cầu *mỗi task kết thúc ở trạng thái xanh*, nên plan gộp ba việc này thành **một task, một commit**, với một bước RED ở đầu.

### "Copy rồi xoá": số phận từng file

Phase này **di chuyển** code realtime từ chat-service sang `gateway/`. Bảng dưới là bản đồ để cây file cuối khớp. Với file "chép nguyên", plan ở task tương ứng đã ghi **đủ nội dung** nên bạn không cần giữ bản cũ; nhưng nếu thích làm đúng kiểu "copy rồi xoá" thì `git show 335796e:<đường dẫn>` lấy lại nguyên văn.

| File ở chat-service (trước Task 8) | Số phận | Ở đâu trong gateway |
|---|---|---|
| `src/realtime/events.gateway.ts` | **xoá** | viết lại, khác nhiều (không còn DB, gọi API nội bộ) — Task 17–19 |
| `src/realtime/events.gateway.spec.ts` | **xoá** | viết lại cho gateway với stub HTTP — Task 17–19 |
| `src/realtime/multi-instance.spec.ts` | **xoá** | ý tưởng "hai instance" sống tiếp ở `message-subscriber.multi-instance.spec.ts` — Task 23 |
| `src/realtime/presence.lifecycle.spec.ts` | **xoá** | thành case "presence" trong `events.gateway.spec.ts` — Task 17–18 |
| `src/realtime/realtime.module.ts` | **xoá** | thay bằng `presence.module.ts` (chat-service) và `app.module.ts` (gateway, Task 21) |
| `src/realtime/ws-ticket.service.ts`, `ws-ticket.service.spec.ts` | **xoá** | **chép nguyên văn** — Task 13 |
| `src/realtime/ws-ticket.controller.ts` | **xoá** | **chép nguyên văn** — Task 13 |
| `src/realtime/ws-ticket.controller.spec.ts` | **xoá** | viết lại (controller đứng độc lập, không `AppModule`) — Task 13 |
| `src/redis/redis-io.adapter.ts` | **xoá** | **chép nguyên văn** — Task 11 |
| `src/redis/redis-io.adapter.spec.ts` | **xoá** | viết lại (thêm room broadcast) — Task 11 |
| `src/realtime/presence.service.ts` (+spec) | **giữ, cắt còn đọc** | bản đầy đủ (có ghi) ở gateway — Task 14 |
| `src/realtime/presence.controller.ts` | giữ nguyên | — |
| `src/redis/redis.module.ts`, `redis.constants.ts` | giữ nguyên | gateway có bản riêng — Task 11 |

> **Triển khai thật thì làm ngược lại.** Ở production, quy tắc an toàn là *copy → chuyển traffic → rồi mới xoá* (Phase 4 đã làm vậy với auth). Plan này xoá trước vì đang phát triển trên máy bạn, không có người dùng; còn khi đưa lên môi trường thật, hãy bật gateway lên trước rồi mới gỡ WebSocket khỏi chat-service.

### Bước 1 — Viết lại spec của `PresenceController` không dùng socket thật (RED)

Test cũ tạo presence bằng cách **mở WebSocket thật** (qua `EventsGateway`). Sau Task 8 không còn gateway trong chat-service, nên test mới tạo trạng thái "đang online" bằng cách **ghi thẳng hai khoá Redis** mà `PresenceService` đọc (hàm `goOnline`): một phần tử trong Set `presence:user:<id>` và khoá heartbeat `presence:socket:<socketId>` có TTL. Đây vẫn là Redis thật; chỉ là ta đóng vai "gateway" bằng tay.

Test dựng `PresenceService` làm provider và **không** cung cấp `PRESENCE_OPTIONS` (tuỳ chọn heartbeat chỉ gateway cần).

**Ghi đè file** `src/realtime/presence.controller.spec.ts`:

```typescript file=src/realtime/presence.controller.spec.ts
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { PresenceController } from './presence.controller';
import { PresenceService } from './presence.service';
import { RoomsService } from '../rooms/rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { AuthModule } from '../auth/auth.module';
import { REDIS } from '../redis/redis.constants';
import { cleanDatabase } from '../../test/db-cleanup';
import { cleanRedis } from '../../test/redis-cleanup';
import { signToken, acquireJwksServer, releaseJwksServer } from '../../test/jwt';

describe('GET /rooms/:roomId/presence', () => {
  let app: INestApplication;
  let prisma: PrismaService;
  let rooms: RoomsService;
  let redis: Redis;
  let baseUrl: string;

  beforeAll(async () => {
    await acquireJwksServer();
    const moduleRef = await Test.createTestingModule({
      imports: [AuthModule],
      controllers: [PresenceController],
      providers: [
        RoomsService,
        PrismaService,
        PresenceService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
        JwtAuthGuard,
      ],
    }).compile();

    app = moduleRef.createNestApplication();
    await app.listen(0);
    baseUrl = `http://localhost:${(app.getHttpServer().address() as AddressInfo).port}`;

    prisma = moduleRef.get(PrismaService);
    rooms = moduleRef.get(RoomsService);
    redis = moduleRef.get(REDIS);
  });

  afterAll(async () => {
    await app.close();
    await redis.quit();
    await releaseJwksServer();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
    await cleanRedis(redis);
  });

  async function goOnline(userId: string) {
    const socketId = randomUUID();
    await redis.sadd(`presence:user:${userId}`, socketId);
    await redis.set(`presence:socket:${socketId}`, userId, 'EX', 60);
  }

  function get(roomId: string, token?: string) {
    return fetch(`${baseUrl}/rooms/${roomId}/presence`, {
      headers: token ? { Authorization: `Bearer ${token}` } : {},
    });
  }

  it('returns 401 without a token', async () => {
    expect((await get('any-room')).status).toBe(401);
  });

  it('returns 403 when the caller is not a member of the room', async () => {
    const owner = randomUUID();
    const outsider = randomUUID();
    const room = await rooms.createRoom(owner, { name: 'Private' });

    expect((await get(room.id, signToken(outsider))).status).toBe(403);
  });

  it('lists only the members that are currently online', async () => {
    const me = randomUUID();
    const online = randomUUID();
    const offline = randomUUID();
    const room = await rooms.createRoom(me, { name: 'Team' });
    await rooms.joinRoom(online, room.id);
    await rooms.joinRoom(offline, room.id);
    await goOnline(online);

    const res = await get(room.id, signToken(me));

    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ onlineUserIds: [online] });
  });
});
```

```bash run expect=fail match="Nest can't resolve dependencies of the PresenceService" timeout=300
npx jest src/realtime/presence.controller --forceExit
```

**Vì sao đỏ.** `PresenceService` hiện còn khai báo `@Inject(PRESENCE_OPTIONS)` trong constructor, nhưng module test không cung cấp nó ⇒ Nest không dựng được provider: `Nest can't resolve dependencies of the PresenceService (REDIS, ?)`. Đỏ đúng vì "service còn mang phần ghi không cần thiết". (`--forceExit`: `beforeAll` hỏng giữa chừng nên server JWKS giả mà nó đã bật không bao giờ được tắt; không có cờ này Jest sẽ chờ mãi tiến trình thoát.)

### Bước 2 — Cắt `PresenceService`, gỡ WebSocket, sửa module/main/test helper (GREEN)

**2a. `PresenceService` chỉ còn đọc.** Giữ lại Lua `PRUNE_LUA` + lệnh `presenceIsOnline`, `isOnline`, `onlineAmong`; bỏ `PRESENCE_OPTIONS`, `connect`, `disconnect`, `touch`. Spec được cắt tương ứng (3 case thay vì 13).

**Ghi đè file** `src/realtime/presence.service.ts`:

```typescript file=src/realtime/presence.service.ts
import { Inject, Injectable, OnModuleInit } from '@nestjs/common';
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';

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
  presenceIsOnline(userKey: string): Promise<number>;
}

const userKey = (userId: string) => `presence:user:${userId}`;

@Injectable()
export class PresenceService implements OnModuleInit {
  private readonly client: PresenceRedis;

  constructor(@Inject(REDIS) redis: Redis) {
    this.client = redis as PresenceRedis;
  }

  onModuleInit(): void {
    this.client.defineCommand('presenceIsOnline', {
      numberOfKeys: 1,
      lua: `${PRUNE_LUA}
if prune(KEYS[1]) > 0 then return 1 else return 0 end`,
    });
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

**Ghi đè file** `src/realtime/presence.service.spec.ts`:

```typescript file=src/realtime/presence.service.spec.ts
import Redis from 'ioredis';
import { PresenceService } from './presence.service';
import { cleanRedis } from '../../test/redis-cleanup';

describe('PresenceService (read-only, chat-service)', () => {
  let redis: Redis;
  let service: PresenceService;

  beforeAll(() => {
    redis = new Redis(process.env.REDIS_URL!);
    service = new PresenceService(redis);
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

  it('ignores an orphaned socketId (no heartbeat key) so the user is not "online" forever', async () => {
    await redis.sadd('presence:user:u1', 'ghost-socket'); // instance crashed, key never removed
    expect(await service.isOnline('u1')).toBe(false);
    expect(await redis.scard('presence:user:u1')).toBe(0); // lazily pruned
  });

  it('onlineAmong returns only online users and handles an empty list', async () => {
    await redis.sadd('presence:user:u1', 'sock-a');
    await redis.set('presence:socket:sock-a', 'u1', 'EX', 60);
    await redis.sadd('presence:user:u3', 'sock-c');
    await redis.set('presence:socket:sock-c', 'u3', 'EX', 60);

    expect((await service.onlineAmong(['u1', 'u2', 'u3'])).sort()).toEqual(['u1', 'u3']);
    expect(await service.onlineAmong([])).toEqual([]);
  });
});
```

1. *Nghĩa là gì:* `PresenceService` của chat-service chỉ trả lời "user X online không?" bằng cách đọc Redis; **không** ghi.
2. *Vì sao cần:* socket sống ở gateway nên gateway mới là bên biết "socket nào đang mở" và ghi presence; chat-service chỉ cần *đọc* để phục vụ `GET /rooms/:id/presence`.
3. *Vì sao chọn cách này:* chat-service và gateway **dùng chung cùng khoá Redis** (`presence:user:*`, `presence:socket:*`) làm "hợp đồng dữ liệu" giữa hai bên, nên không cần gọi API qua lại — đọc trực tiếp Redis rẻ và đơn giản hơn. Đánh đổi: hai service cùng biết cấu trúc khoá (ghi ở "Giới hạn đã biết").
4. *Hoạt động thế nào:* khoá `presence:user:<id>` là Set các `socketId`; mỗi `socketId` còn sống có khoá heartbeat `presence:socket:<socketId>` (có TTL). Script Lua `prune` xoá khỏi Set những `socketId` mà heartbeat đã hết hạn (do instance gateway sập) rồi trả kích thước Set — còn >0 tức là online.

**2b. `PresenceModule` thay `RealtimeModule`; `main.ts` bỏ adapter Redis.**

**Tạo file** `src/realtime/presence.module.ts`:

```typescript file=src/realtime/presence.module.ts
import { Module } from '@nestjs/common';
import { PassportModule } from '@nestjs/passport';
import { RoomsModule } from '../rooms/rooms.module';
import { PresenceController } from './presence.controller';
import { PresenceService } from './presence.service';

@Module({
  imports: [RoomsModule, PassportModule],
  controllers: [PresenceController],
  providers: [PresenceService],
})
export class PresenceModule {}
```

**Sửa file** `src/app.module.ts`:

```edit file=src/app.module.ts
<<<<<<< SEARCH
import { PrismaModule } from './prisma/prisma.module';
import { AuthModule } from './auth/auth.module';
import { RoomsModule } from './rooms/rooms.module';
import { RealtimeModule } from './realtime/realtime.module';
import { RedisModule } from './redis/redis.module';

@Module({
=======
import { PrismaModule } from './prisma/prisma.module';
import { AuthModule } from './auth/auth.module';
import { RoomsModule } from './rooms/rooms.module';
import { PresenceModule } from './realtime/presence.module';
import { RedisModule } from './redis/redis.module';

@Module({
>>>>>>> REPLACE
<<<<<<< SEARCH
    PrismaModule,
    AuthModule,
    RoomsModule,
    RealtimeModule,
  ],
})
export class AppModule {}
=======
    PrismaModule,
    AuthModule,
    RoomsModule,
    PresenceModule,
  ],
})
export class AppModule {}
>>>>>>> REPLACE
```

**Sửa file** `src/main.ts`:

```edit file=src/main.ts
<<<<<<< SEARCH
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
=======
import { NestFactory } from '@nestjs/core';
import { ValidationPipe } from '@nestjs/common';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
  app.enableShutdownHooks();
  await app.listen(process.env.PORT ?? 3000);
}
bootstrap();
>>>>>>> REPLACE
```

**2c. Test helper không còn gì liên quan đến socket.** `test/instance.ts` dựng `AppModule` (không còn `RedisIoAdapter`, không còn ghi đè `PRESENCE_OPTIONS`); `test/helpers.ts` bỏ `connectSocket`/`emitWithAck` (dùng `socket.io-client`).

**Ghi đè file** `test/instance.ts`:

```typescript file=test/instance.ts
import { INestApplication, ValidationPipe } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { acquireJwksServer, releaseJwksServer } from './jwt';
import { AppModule } from '../src/app.module';
import { REDIS } from '../src/redis/redis.constants';

export interface TestInstance {
  app: INestApplication;
  url: string;
  redis: Redis;
  get<T>(token: unknown): T;
  close(): Promise<void>;
}

/** Boots a full app instance (real Postgres + real Redis) on a random port. */
export async function createInstance(): Promise<TestInstance> {
  await acquireJwksServer();
  const moduleRef = await Test.createTestingModule({ imports: [AppModule] }).compile();

  const app = moduleRef.createNestApplication();
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
  const redis = app.get<Redis>(REDIS);
  await app.listen(0);

  const port = (app.getHttpServer().address() as AddressInfo).port;
  return {
    app,
    url: `http://localhost:${port}`,
    redis,
    get: <T>(token: unknown) => app.get<T>(token as never),
    close: async () => {
      await app.close();
      await releaseJwksServer();
    },
  };
}
```

**Ghi đè file** `test/helpers.ts`:

```typescript file=test/helpers.ts
export const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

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

> ### ⚠ Lỗi: spec/test-helper nằm **ngoài `src/`** bị quên — mọi spec dùng `createInstance()` vỡ biên dịch
>
> - **Triệu chứng.** Sau khi xoá `redis-io.adapter.ts` và `PRESENCE_OPTIONS`, `npx tsc --noEmit` (và Jest, cho *mọi* spec dùng `createInstance()`, như `rooms.controller.spec.ts`, `jwt-auth.spec.ts`) báo kiểu `Cannot find module '../src/redis/redis-io.adapter'` / `has no exported member 'PRESENCE_OPTIONS'` ở `test/instance.ts`. (Thông điệp chính xác suy ra từ commit `d110ec0`, nơi tác giả ghi: "left uncaught, both would break typecheck/test for every spec that goes through createInstance()".)
> - **Nguyên nhân gốc.** `test/instance.ts` và `test/helpers.ts` là **hạ tầng test dùng chung** nằm ở thư mục `test/`, không phải `src/`. Khi gỡ một module người ta thường tìm tham chiếu trong `src/`; hai file này vẫn import những thứ đã bị xoá, và `helpers.ts` còn giữ `connectSocket`/`emitWithAck` (kéo theo `socket.io-client` đã bị gỡ khỏi `package.json`).
> - **Các phương án.** **A.** Chạy `tsc --noEmit` ngay sau khi xoá và sửa từng lỗi import hỏng — trình biên dịch quét cả `test/`. **B.** `grep` thủ công tên các file đã xoá trong toàn repo. **C.** Để lại file cũ làm "vỏ rỗng" (re-export) cho khỏi sửa chỗ gọi. 
> - **Chọn gì & vì sao.** **A** (kèm B khi cần): trình biên dịch là nguồn sự thật, không bỏ sót; C để lại mã chết gây hiểu nhầm.
> - **Cách sửa.** Hai file ngay phía trên (đã bỏ adapter, `PRESENCE_OPTIONS` và hai hàm socket).
> - **Cách kiểm chứng.** `npx tsc --noEmit && npx jest` ở Bước 2e xanh toàn bộ.

**2d. Xoá 11 file WebSocket.**

```delete
src/realtime/events.gateway.ts
src/realtime/events.gateway.spec.ts
src/realtime/multi-instance.spec.ts
src/realtime/presence.lifecycle.spec.ts
src/realtime/realtime.module.ts
src/realtime/ws-ticket.controller.ts
src/realtime/ws-ticket.controller.spec.ts
src/realtime/ws-ticket.service.ts
src/realtime/ws-ticket.service.spec.ts
src/redis/redis-io.adapter.ts
src/redis/redis-io.adapter.spec.ts
```

(`realtime.module.ts` bị xoá và được thay bằng `presence.module.ts` ở 2b; `presence.service.ts`/`.spec.ts` không bị xoá mà đã được *cắt* ở 2a.)

**2e. Gỡ dependency WebSocket khỏi `package.json` của chat-service** — `@nestjs/platform-socket.io`, `@nestjs/websockets`, `@socket.io/redis-adapter`, `socket.io`, `socket.io-client` — đồng thời ghim phiên bản chính xác (README §6.1):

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
    "@nestjs/passport": "10.0.3",
    "@nestjs/platform-express": "10.4.22",
    "@prisma/client": "5.22.0",
    "class-transformer": "0.5.1",
    "class-validator": "0.14.4",
    "ioredis": "6.0.0",
    "passport": "0.7.0",
    "passport-jwt": "4.0.1",
    "reflect-metadata": "0.2.2",
    "rxjs": "7.8.2"
  },
  "devDependencies": {
    "@nestjs/cli": "10.4.9",
    "@nestjs/jwt": "10.2.0",
    "@nestjs/testing": "10.4.22",
    "@types/express": "4.17.25",
    "@types/jest": "29.5.14",
    "@types/node": "20.19.43",
    "@types/passport-jwt": "4.0.1",
    "dotenv": "16.6.1",
    "dotenv-cli": "7.4.4",
    "jest": "29.7.0",
    "prisma": "5.22.0",
    "ts-jest": "29.4.14",
    "ts-node": "10.9.2",
    "typescript": "5.9.3"
  }
}
```

Rồi cài lại để `node_modules` và lockfile khớp:

```bash run timeout=600
npm install --no-audit --no-fund
npx prisma generate
```

```bash run match="Tests:.*passed" timeout=900
npx tsc --noEmit && npx jest
```

> `tsc` và toàn bộ test của chat-service phải xanh. Nếu `tsc` báo thiếu module `socket.io` ở đâu đó, bạn còn sót một import tới file WebSocket đã xoá.

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "refactor: remove WebSocket layer from chat-service (moved to gateway/)"
```

---

# Phần B — Dựng `gateway/` từ con số 0

Từ đây ta làm việc trong thư mục **`gateway/`** — một project NestJS độc lập (không monorepo, giống `auth-service/` ở Phase 4): `package.json`, `tsconfig`, `node_modules`, test helper riêng. Gateway **không import gì từ `src/`**; mọi thứ nó cần từ chat-service (JWKS, Redis, presence, ws-ticket) được **sao chép** sang rồi chỉnh. Tới hết Task 22 mọi lệnh `npx …` trong `gateway/` phải chạy với `cwd=gateway` (các khối `bash run` bên dưới đã ghi sẵn).

## Task 9: Dựng khung `gateway/` (scaffold)

**Mục tiêu.** Một project NestJS **trống nhưng chạy được**: `npm run build`, `npx tsc --noEmit`, `npx jest` hoạt động, cổng mặc định 3020. **Vì sao ở lúc này:** mọi task sau đặt code vào `gateway/`; chưa có logic nên chưa có gì để TDD — kiểm bằng `tsc` và `build`.

**File:** Tạo `gateway/{package.json, tsconfig.json, tsconfig.build.json, nest-cli.json, jest.config.js, .env.test}`, `gateway/src/{main.ts, app.module.ts}`, `gateway/test/jest.env.ts`; sửa `tsconfig.json`, `tsconfig.build.json` ở thư mục gốc.

**Hợp đồng tạo ra:** project `gateway/` build/test độc lập; biến môi trường `PORT` (mặc định `3020`), `REDIS_URL` (test mặc định `redis://localhost:6379/1` — **db 1**, không đụng db 0 của dev).

### Bước 1 — Loại `gateway/` khỏi build của chat-service

`tsconfig.json` ở gốc **không có `include`**, nên `tsc` ở gốc sẽ quét *mọi* `.ts` bên dưới — kể cả `gateway/` (với `node_modules` riêng, kiểu riêng) và báo lỗi lung tung. Giống Phase 4 đã làm với `auth-service`, ta thêm `gateway` vào `exclude`.

**Sửa file** `tsconfig.json`:

```edit file=tsconfig.json
<<<<<<< SEARCH
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true
  },
  "exclude": ["node_modules", "dist", "web", "auth-service"]
}
=======
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true
  },
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway"]
}
>>>>>>> REPLACE
```

**Sửa file** `tsconfig.build.json`:

```edit file=tsconfig.build.json
<<<<<<< SEARCH
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "web", "auth-service", "**/*spec.ts", "test"]
}
=======
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "web", "auth-service", "gateway", "**/*spec.ts", "test"]
}
>>>>>>> REPLACE
```

### Bước 2 — `package.json` với phiên bản ghim chính xác

**Tạo file** `gateway/package.json`:

```json file=gateway/package.json
{
  "name": "realtime-chat-gateway",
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
    "@nestjs/axios": "3.1.3",
    "@nestjs/common": "10.4.22",
    "@nestjs/config": "3.3.0",
    "@nestjs/core": "10.4.22",
    "@nestjs/passport": "10.0.3",
    "@nestjs/platform-express": "10.4.22",
    "@nestjs/platform-socket.io": "10.4.22",
    "@nestjs/websockets": "10.4.22",
    "@socket.io/redis-adapter": "8.3.0",
    "axios": "1.21.0",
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
    "@nestjs/jwt": "10.2.0",
    "@nestjs/testing": "10.4.22",
    "@types/express": "4.17.25",
    "@types/jest": "29.5.14",
    "@types/node": "20.19.43",
    "@types/passport-jwt": "4.0.1",
    "dotenv": "16.6.1",
    "jest": "29.7.0",
    "socket.io-client": "4.8.4",
    "ts-jest": "29.4.15",
    "ts-node": "10.9.2",
    "typescript": "5.9.3"
  }
}
```

**Giải thích.**

1. *Nghĩa là gì:* các dependency của gateway theo nhóm — **NestJS** (`common`, `core`, `platform-express`, `config`, `passport`), **realtime** (`@nestjs/websockets`, `@nestjs/platform-socket.io`, `socket.io`, `@socket.io/redis-adapter`), **Redis** (`ioredis`), **xác thực** (`passport`, `passport-jwt`), **proxy** (`@nestjs/axios`, `axios`, dùng ở Task 20), và dev: `@nestjs/jwt` (chỉ để *ký JWT trong test*), `socket.io-client` (client trong test), Jest + ts-jest.
2. *Vì sao cần ngay từ đầu:* gom hết vào scaffold để các task sau chỉ viết code, không phải dừng lại cài thêm; mỗi dependency được dùng ở task nào đã ghi trong bảng ở các task tương ứng.
3. *Vì sao chọn cách này:* ghim số phiên bản **chính xác** (không `^`) lấy từ lockfile của commit cuối phase — bài học ở Phase 1: thư viện ra major mới phá API thì khoảng `^` sẽ lặng lẽ kéo bản hỏng về.
4. *Hoạt động thế nào:* gateway **không có Prisma** — đây là điểm khác lớn so với chat-service/auth-service: không DB nghĩa là nó có thể scale chỉ theo số kết nối.

### Bước 3 — Cấu hình TypeScript, Nest và Jest

Bốn file cấu hình gần như chép từ chat-service. Điểm đáng chú ý là `maxWorkers: 1` trong Jest: các spec của gateway **dùng chung một Redis (db 1)** và cùng gọi `cleanRedis`, nên chạy song song sẽ xoá dữ liệu của nhau — cùng lý do chat-service chạy tuần tự (Phase 1, Task 20).

**Tạo file** `gateway/tsconfig.json`:

```json file=gateway/tsconfig.json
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

**Tạo file** `gateway/tsconfig.build.json`:

```json file=gateway/tsconfig.build.json
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "**/*spec.ts", "test"]
}
```

**Tạo file** `gateway/nest-cli.json`:

```json file=gateway/nest-cli.json
{
  "$schema": "https://json.schemastore.org/nest-cli",
  "collection": "@nestjs/schematics",
  "sourceRoot": "src"
}
```

**Tạo file** `gateway/jest.config.js`:

```javascript file=gateway/jest.config.js
module.exports = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  rootDir: '.',
  roots: ['<rootDir>/src'],
  testRegex: '.*\\.spec\\.ts$',
  setupFiles: ['<rootDir>/test/jest.env.ts'],
  testTimeout: 15000,
  maxWorkers: 1,
};
```

`test/jest.env.ts` chạy **trước mỗi file spec** (`setupFiles`): nạp `gateway/.env.test` (nếu có), rồi đặt mặc định `REDIS_URL` trỏ **db 1**. Dùng `??=` để *không ghi đè* giá trị bạn đã đặt (ví dụ trong CI).

**Tạo file** `gateway/test/jest.env.ts`:

```typescript file=gateway/test/jest.env.ts
import { config } from 'dotenv';
import { resolve } from 'path';

config({ path: resolve(__dirname, '../.env.test') });

process.env.REDIS_URL ??= 'redis://localhost:6379/1';
```

`.env.test` (git bỏ qua) — đường **native** dùng Redis ở cổng 6379, db 1; đường **Docker** cũng là cổng 6379 (xem `docker-compose.yml`), nên hai đường giống nhau:

**Tạo file** `gateway/.env.test`:

```text file=gateway/.env.test
REDIS_URL="redis://localhost:6379/1"
```

### Bước 4 — Entry point tối thiểu

`AppModule` mới chỉ có `ConfigModule` (đọc `.env`); `main.ts` bật `ValidationPipe`, `enableShutdownHooks()` (để module nhận tín hiệu tắt và dọn Redis) và nghe cổng 3020. Hai file này sẽ được **mở rộng ở Task 21**.

**Tạo file** `gateway/src/app.module.ts`:

```typescript file=gateway/src/app.module.ts
import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';

@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true })],
})
export class AppModule {}
```

**Tạo file** `gateway/src/main.ts`:

```typescript file=gateway/src/main.ts
import { NestFactory } from '@nestjs/core';
import { ValidationPipe } from '@nestjs/common';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
  app.enableShutdownHooks();
  await app.listen(process.env.PORT ?? 3020);
}
bootstrap();
```

### Bước 5 — Cài đặt và kiểm tra

```bash run cwd=gateway timeout=900
npm install --no-audit --no-fund
```

`npm install` (không phải `npm ci`) vì gateway **chưa có** `package-lock.json`; lệnh này tạo nó từ các phiên bản đã ghim. Hãy commit lockfile.

```bash run cwd=gateway match="build ok"
npx tsc --noEmit && npm run build && echo "build ok"
npx jest --passWithNoTests
```

Chat-service ở gốc **vẫn phải xanh** và không "thấy" gateway:

```bash run
npx tsc --noEmit
```

### Bước 6 — Commit

```bash run
git add -A && git commit -qm "chore: scaffold gateway service"
```

---

## Task 10: Test helper tự chứa của gateway

**Mục tiêu.** Ba helper dùng chung cho mọi spec của gateway: `test/helpers.ts` (`sleep`, `waitFor`, `connectSocket`, `emitWithAck`), `test/redis-cleanup.ts` (dọn Redis test, **từ chối db 0**), `test/jwt.ts` (ký/giả mạo JWT, JWKS giả). **Vì sao ở lúc này:** các task 11–19 đều có spec cần chúng; làm trước một lần để khỏi lặp.

**File:** Tạo `gateway/test/helpers.ts`, `gateway/test/redis-cleanup.ts`, `gateway/test/jwt.ts`.

**Hợp đồng tạo ra:**
- `sleep(ms)`, `waitFor(fn, timeoutMs=3000, intervalMs=25)` — chờ điều kiện đúng, hết giờ thì ném lỗi.
- `connectSocket(url, ticket)`, `emitWithAck<T>(socket, event, payload)` — client Socket.IO cho test.
- `cleanRedis(redis)` — `flushdb()` nhưng ném lỗi nếu `redis.options.db` là 0 hoặc không đặt.
- `signToken`, `signHs256WithPublicKey`, `unsignedToken`, `startJwksServer`, `acquireJwksServer`/`releaseJwksServer`, `defaultKey` — dùng ở Task 12, 13.

**Vì sao chép mà không dùng chung với chat-service?** Hai project có `node_modules` riêng và **không được import chéo** (ranh giới service). Lặp ~170 dòng helper là cái giá chấp nhận được để gateway biên dịch và test **một mình**. Ba file này trùng nội dung với `test/` của chat-service (riêng `helpers.ts` giữ cả `connectSocket`/`emitWithAck` mà chat-service vừa bỏ ở Task 8).

### ⚠ Lỗi: helper thiếu hàm giả mạo JWT — spec ở Task 12 không biên dịch

- **Triệu chứng.** Ở Task 12, `jwt-auth.spec.ts` báo lỗi biên dịch kiểu `TS2305: Module '"../../test/jwt"' has no exported member 'signHs256WithPublicKey'` (và tương tự `unsignedToken`) — test chưa chạy được dòng nào. (Thông điệp chính xác suy ra từ commit sửa lỗi `41491f1` "add missing JWT forgery test helpers"; commit này không ghi lại output của trình biên dịch.)
- **Nguyên nhân gốc.** Khi sao chép `test/jwt.ts` sang gateway, bản đầu **bỏ sót hai hàm** `signHs256WithPublicKey` (token HS256 ký bằng *public key* — tấn công "algorithm confusion") và `unsignedToken` (token `alg: none`). Hai hàm này *chỉ* được dùng bởi test kiểm bảo mật của Task 12 nên thiếu chúng không lộ ra tới khi spec đó được viết. Gốc rễ là **sao chép từng phần** một file helper thay vì cả file.
- **Các phương án.**
  - **A. Chép trọn nguyên file `test/jwt.ts`** từ chat-service (và chép lại khi chat-service sửa). Đơn giản, không sót; nhược: lặp code, hai bản có thể lệch nhau theo thời gian.
  - **B. Chỉ chép những hàm gateway "hiện đang cần"**, thêm khi gặp lỗi biên dịch (cách đã làm, dẫn tới lỗi này). Ít code; nhưng *mỗi spec mới* có thể vấp lại.
  - **C. Dựng package dùng chung** (`@chat/test-utils`) cho cả hai project. Hết lặp, nhưng thêm cơ chế publish/link workspace — quá nặng cho vài helper test, và đi ngược quyết định "không monorepo".
- **Chọn gì & vì sao.** **A**: vì đây là code test, lệch nhau không gây hậu quả production, còn sót hàm thì làm hỏng build test của một task sau (khó truy nguồn). C hợp lý nếu có từ ba service dùng chung (ghi ở "Giới hạn đã biết").
- **Cách sửa.** `test/jwt.ts` dưới đây là bản **đầy đủ** (có cả hai hàm giả mạo).
- **Cách kiểm chứng.** `npx tsc --noEmit` trong `gateway/` sạch ngay (Bước 2), và `jwt-auth.spec.ts` ở Task 12 biên dịch được.

### Bước 1 — Ba file helper

**Tạo file** `gateway/test/helpers.ts`:

```typescript file=gateway/test/helpers.ts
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

**Tạo file** `gateway/test/redis-cleanup.ts`:

```typescript file=gateway/test/redis-cleanup.ts
import Redis from 'ioredis';

/** Flushes the test Redis database. Refuses to run against db 0. */
export async function cleanRedis(redis: Redis): Promise<void> {
  if ((redis.options.db ?? 0) === 0) {
    throw new Error('Refusing to flush Redis db 0; tests must use REDIS_URL with /1');
  }
  await redis.flushdb();
}
```

**Tạo file** `gateway/test/jwt.ts`:

```typescript file=gateway/test/jwt.ts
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

1. *Nghĩa là gì:* `jwt.ts` tự sinh một cặp khoá RSA (`defaultKey`), ký access token y như auth-service (RS256, `iss: auth-service`, `aud: realtime-chat`, 15 phút), và dựng một **server HTTP thật** phát JWKS (`startJwksServer`) để test "tải khoá" mà không cần chạy auth-service.
2. *Vì sao cần:* gateway cần xác minh JWT (Task 12) mà *không* gọi auth-service thật; server JWKS giả ở **tầng mạng** cho phép kiểm cả logic fetch/cache của `JwksService` (đây là ngoại lệ hợp lệ của quy tắc "không mock", giống Phase 4).
3. *Vì sao chọn cách này:* `acquireJwksServer`/`releaseJwksServer` đếm tham chiếu để nhiều spec cùng file dùng chung **một** server và tự đặt `AUTH_JWKS_URL`; spec cuối cùng đóng nó lại (không để cổng treo).
4. *Hoạt động thế nào:* `cleanRedis` nhìn `redis.options.db` — nếu `0` thì **ném lỗi** thay vì xoá, để một lần `REDIS_URL` trỏ nhầm không xoá mất dữ liệu dev.

### Bước 2 — Kiểm tra biên dịch

```bash run cwd=gateway
npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "chore: add gateway's self-contained test helpers"
```

---

## Task 11: `RedisModule` và `RedisIoAdapter` — nền để nhiều gateway chia sẻ socket

**Mục tiêu.** Hai thứ: (1) `RedisModule` (`@Global`) cung cấp một client `ioredis` dưới token `REDIS`, tự đóng khi app tắt; (2) `RedisIoAdapter` làm cho `server.to(room).emit()` của Socket.IO **vượt qua ranh giới process** nhờ Redis pub/sub (`@socket.io/redis-adapter`). **Vì sao ở lúc này:** ws-ticket, presence và subscriber (Task 13–19) đều tiêm `REDIS`; còn adapter là điều kiện để chạy *nhiều* instance gateway sau một load balancer.

**File:** Tạo `gateway/src/redis/{redis.constants.ts, redis.module.ts, redis.module.spec.ts, redis-io.adapter.ts, redis-io.adapter.spec.ts}`.

**Hợp đồng tạo ra:**
- `REDIS` (Symbol): client `ioredis` dùng chung — **chỉ cho lệnh thường**. Connection ở chế độ subscribe không chạy được lệnh thường, nên pub/sub luôn dùng `redis.duplicate()`.
- `new RedisIoAdapter(app, redis)`: gắn vào `app.useWebSocketAdapter(...)`; mọi `server.to(room).emit()` đến được socket ở **mọi** instance. `dispose()` đóng hai connection pub/sub của adapter.

Cả hai file `redis.constants.ts`, `redis.module.ts` và `redis-io.adapter.ts` **chép gần như nguyên văn** từ chat-service (xem bảng ở Task 8); spec được viết lại cho gateway.

### Bước 1 — Viết test trước (RED)

`redis.module.spec.ts`: module cung cấp client **đang sống** (`ping` trả `PONG`) và **đóng sạch** khi `app.close()`. `redis-io.adapter.spec.ts`: dựng **hai app độc lập** (hai "instance") trên hai cổng, mỗi app có một client Socket.IO; client B vào phòng, client A yêu cầu server phát tới phòng đó — B phải nhận được dù socket của A và B nằm ở hai instance khác nhau. Đây là bằng chứng adapter thật sự hoạt động (không mock).

**Tạo file** `gateway/src/redis/redis.module.spec.ts`:

```typescript file=gateway/src/redis/redis.module.spec.ts
import { Test } from '@nestjs/testing';
import Redis from 'ioredis';
import { RedisModule } from './redis.module';
import { REDIS } from './redis.constants';

describe('RedisModule', () => {
  it('provides a connected ioredis client and cleans it up on shutdown', async () => {
    const moduleRef = await Test.createTestingModule({ imports: [RedisModule] }).compile();
    const app = moduleRef.createNestApplication();
    app.enableShutdownHooks();
    await app.init();

    const redis = app.get<Redis>(REDIS);
    expect(await redis.ping()).toBe('PONG');

    await app.close();
    expect(redis.status).toBe('end');
  });
});
```

**Tạo file** `gateway/src/redis/redis-io.adapter.spec.ts`:

```typescript file=gateway/src/redis/redis-io.adapter.spec.ts
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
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

@WebSocketGateway({ cors: true, transports: ['websocket'] })
class EchoGateway {
  @WebSocketServer() server!: Server;

  @SubscribeMessage('join')
  join(@ConnectedSocket() client: Socket, @MessageBody() room: string) {
    client.join(room);
  }

  @SubscribeMessage('broadcast')
  broadcast(@MessageBody() payload: { room: string; text: string }) {
    this.server.to(payload.room).emit('echo', payload.text);
  }
}

async function boot() {
  const moduleRef = await Test.createTestingModule({
    imports: [RedisModule],
    providers: [EchoGateway],
  }).compile();
  const app = moduleRef.createNestApplication();
  const redis = app.get<Redis>(REDIS);
  app.useWebSocketAdapter(new RedisIoAdapter(app, redis));
  await app.listen(0);
  const port = (app.getHttpServer().address() as AddressInfo).port;
  return { app, url: `http://localhost:${port}` };
}

function connect(url: string): Promise<ClientSocket> {
  return new Promise((resolve, reject) => {
    const socket = io(url, { transports: ['websocket'], reconnection: false, forceNew: true });
    socket.on('connect', () => resolve(socket));
    socket.on('connect_error', reject);
  });
}

describe('RedisIoAdapter', () => {
  it('fans out .to(room).emit() across two separate app instances', async () => {
    const instanceA = await boot();
    const instanceB = await boot();

    const socketOnA = await connect(instanceA.url);
    const socketOnB = await connect(instanceB.url);
    socketOnB.emit('join', 'room-1');
    await sleep(100); // let the join propagate through the adapter

    const received = new Promise<string>((resolve) => socketOnB.once('echo', resolve));
    socketOnA.emit('broadcast', { room: 'room-1', text: 'hello cross-instance' });

    expect(await received).toBe('hello cross-instance');

    socketOnA.disconnect();
    socketOnB.disconnect();
    await instanceA.app.close();
    await instanceB.app.close();
  });
});
```

```bash run cwd=gateway expect=fail match="Cannot find module './redis.module'"
npx jest src/redis
```

**Vì sao đỏ.** `redis.module.ts` chưa tồn tại ⇒ `Cannot find module './redis.module'`.

### Bước 2 — Viết code (GREEN)

**Tạo file** `gateway/src/redis/redis.constants.ts`:

```typescript file=gateway/src/redis/redis.constants.ts
export const REDIS = Symbol('REDIS');
```

**Tạo file** `gateway/src/redis/redis.module.ts`:

```typescript file=gateway/src/redis/redis.module.ts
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
    if (this.redis.status === 'end') return;
    const ended = new Promise<void>((resolve) => this.redis.once('end', () => resolve()));
    await this.redis.quit();
    await ended;
  }
}
```

1. *Nghĩa là gì:* `RedisModule` tạo **một** client từ `REDIS_URL` (mặc định `redis://localhost:6379`), `maxRetriesPerRequest: 3` để lệnh không treo vô hạn khi Redis chết. `@Global()` ⇒ mọi module dùng được `REDIS` mà không phải import lại.
2. *Vì sao cần:* nhiều service của gateway cần Redis (ticket, presence, subscriber) — một client chung tiết kiệm connection.
3. *Vì sao chọn cách này:* tự đóng client trong `onApplicationShutdown` (cần `enableShutdownHooks()` ở `main.ts`, Task 9) và **chờ sự kiện `end`**: `quit()` trả về ngay khi Redis đáp `+OK`, *trước khi* socket thật sự đóng — nếu không chờ `end`, `app.close()` có thể trả về khi socket chưa đóng hẳn và `expect(redis.status).toBe('end')` trong spec sẽ không đảm bảo đúng.
4. *Hoạt động thế nào:* `if (status === 'end') return` làm hàm idempotent; còn lại: đăng ký `once('end')` *trước*, gọi `quit()`, rồi `await` promise đó.

**Tạo file** `gateway/src/redis/redis-io.adapter.ts`:

```typescript file=gateway/src/redis/redis-io.adapter.ts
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

1. *Nghĩa là gì:* kế thừa `IoAdapter` của Nest, mỗi lần Nest tạo `Server` Socket.IO thì gắn thêm adapter Redis với **hai connection riêng** (`pub`, `sub` = `redis.duplicate()`).
2. *Vì sao cần:* Socket.IO mặc định giữ danh sách phòng **trong RAM của từng process**; với hai instance, `emit` ở instance A không thấy socket nằm ở B. Adapter Redis chuyển các lệnh "phát tới phòng X" qua pub/sub để mọi instance cùng thực hiện.
3. *Vì sao chọn cách này:* một connection ở chế độ subscribe **chỉ chạy được lệnh pub/sub** nên không dùng được client chung `REDIS` — buộc phải `duplicate()`. `dispose()` được Nest gọi khi đóng để không rò connection.
4. *Hoạt động thế nào:* `server.to(room).emit(...)` ⇒ adapter vừa gửi cho socket cục bộ của room, vừa `PUBLISH` lên Redis; adapter của các instance khác nhận và gửi tới socket cục bộ của họ. **Hệ quả quan trọng** (gây lỗi ở Task 23): *mọi* `emit` qua `server.to()` đều lan ra toàn bộ instance.

```bash run cwd=gateway match="Tests:.*passed"
npx jest src/redis && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(gateway): add RedisModule and RedisIoAdapter"
```

---

## Task 12: Xác minh JWT trong gateway bằng JWKS

**Mục tiêu.** Gateway biết kiểm tra access token RS256 của auth-service: `JwksService` (tải & cache public key), `JwtStrategy` + `JwtAuthGuard` (Passport). **Vì sao ở lúc này:** gateway sẽ tự **phát ws-ticket** (Task 13) — để biết "người xin ticket là ai" nó phải xác minh JWT. (Với REST, gateway *không* xác minh: nó chỉ chuyển tiếp `Authorization` và để service đích tự kiểm — xem "proxy ngu" ở Task 20.)

**File:** Tạo `gateway/src/auth/{jwks.service.ts, jwks.service.spec.ts, jwt.strategy.ts, jwt-auth.guard.ts, auth.module.ts, jwt-auth.spec.ts}`.

**Hợp đồng tạo ra:** `AuthModule` xuất `JwksService` và đăng ký `JwtStrategy`; `JwtAuthGuard` đặt `req.user = { id: <sub> }`. Biến môi trường: `AUTH_JWKS_URL` (mặc định `http://localhost:3010/.well-known/jwks.json`), `JWT_ISSUER` (`auth-service`), `JWT_AUDIENCE` (`realtime-chat`).

Toàn bộ logic JWKS (cache TTL 10 phút, tối thiểu 10 giây giữa hai lần tải, dùng khoá cũ khi tải lỗi — *stale-on-error*, từ chối `kid` lạ) **đã được thiết kế và giải thích ở Phase 4**; gateway chỉ **chép nguyên văn** `jwks.service.ts`, `jwks.service.spec.ts`, `jwt.strategy.ts`, `auth.module.ts` từ chat-service. Điểm khác duy nhất là `jwt-auth.spec.ts`: gateway chưa có route nào để thử guard nên spec tự dựng một controller tạm `GET /ping`.

### Bước 1 — Viết test trước (RED)

Hai spec: `jwks.service.spec.ts` (tải khoá, cache, tải lại khi `kid` lạ, chịu lỗi mạng…) và `jwt-auth.spec.ts` (10 case qua HTTP thật: token hợp lệ ⇒ 200; thiếu/rác/`kid` lạ/ký sai khoá/hết hạn/sai issuer/sai audience ⇒ 401, và hai tấn công kinh điển: `alg: none` và **HS256 ký bằng public key** — *algorithm confusion*).

**Tạo file** `gateway/src/auth/jwks.service.spec.ts`:

```typescript file=gateway/src/auth/jwks.service.spec.ts
import { UnauthorizedException } from '@nestjs/common';
import { JwtService } from '@nestjs/jwt';
import { JwksService } from './jwks.service';
import { defaultKey, generateTestKey, JwksServer, signToken, startJwksServer } from '../../test/jwt';
import { sleep } from '../../test/helpers';

describe('JwksService', () => {
  let server: JwksServer;

  beforeEach(async () => {
    server = await startJwksServer();
  });

  afterEach(async () => {
    await server.close();
  });

  function service(overrides: Partial<{ ttlMs: number; minRefetchMs: number }> = {}) {
    return new JwksService({
      url: server.url,
      ttlMs: overrides.ttlMs ?? 60_000,
      minRefetchMs: overrides.minRefetchMs ?? 300,
    });
  }

  it('returns a PEM that verifies tokens signed by the published key', async () => {
    const pem = await service().getPublicKeyPem(defaultKey.kid);

    const payload = await new JwtService().verifyAsync(signToken('user-1'), {
      publicKey: pem,
      algorithms: ['RS256'],
    });
    expect(payload.sub).toBe('user-1');
  });

  it('caches keys: repeated lookups do not hit the server again', async () => {
    const jwks = service();

    await jwks.getPublicKeyPem(defaultKey.kid);
    await jwks.getPublicKeyPem(defaultKey.kid);
    await jwks.getPublicKeyPem(defaultKey.kid);

    expect(server.hits()).toBe(1);
  });

  it('shares one in-flight fetch between concurrent callers', async () => {
    const jwks = service();

    await Promise.all(Array.from({ length: 5 }, () => jwks.getPublicKeyPem(defaultKey.kid)));

    expect(server.hits()).toBe(1);
  });

  it('rejects a missing kid without calling the server', async () => {
    await expect(service().getPublicKeyPem(undefined)).rejects.toThrow(UnauthorizedException);
    expect(server.hits()).toBe(0);
  });

  it('rate-limits refetches triggered by unknown kids (at most one per minRefetchMs)', async () => {
    const jwks = service({ minRefetchMs: 400 });
    await jwks.getPublicKeyPem(defaultKey.kid); // hit #1

    await expect(jwks.getPublicKeyPem('unknown-1')).rejects.toThrow(UnauthorizedException);
    await expect(jwks.getPublicKeyPem('unknown-2')).rejects.toThrow(UnauthorizedException);
    expect(server.hits()).toBe(1); // still inside the window: no refetch

    await sleep(450);
    await expect(jwks.getPublicKeyPem('unknown-3')).rejects.toThrow(UnauthorizedException);
    expect(server.hits()).toBe(2); // window elapsed: exactly one refetch
  });

  it('picks up a rotated key after the rate-limit window', async () => {
    const jwks = service({ minRefetchMs: 300 });
    await jwks.getPublicKeyPem(defaultKey.kid);

    const rotated = generateTestKey();
    server.setKeys([rotated, defaultKey]);
    await sleep(350);

    const pem = await jwks.getPublicKeyPem(rotated.kid);
    const payload = await new JwtService().verifyAsync(signToken('user-2', { key: rotated }), {
      publicKey: pem,
      algorithms: ['RS256'],
    });
    expect(payload.sub).toBe('user-2');
  });

  it('refreshes after the TTL and drops keys that are no longer published', async () => {
    const jwks = service({ ttlMs: 250, minRefetchMs: 100 });
    await jwks.getPublicKeyPem(defaultKey.kid);

    const replacement = generateTestKey();
    server.setKeys([replacement]);
    await sleep(300);

    await jwks.getPublicKeyPem(replacement.kid);
    await expect(jwks.getPublicKeyPem(defaultKey.kid)).rejects.toThrow(UnauthorizedException);
  });

  it('keeps serving cached keys when the JWKS endpoint goes down (stale-on-error)', async () => {
    const jwks = service({ ttlMs: 200, minRefetchMs: 100 });
    await jwks.getPublicKeyPem(defaultKey.kid);

    server.setDown(true);
    await sleep(250); // cache is now stale and a refresh will fail

    await expect(jwks.getPublicKeyPem(defaultKey.kid)).resolves.toContain('BEGIN PUBLIC KEY');
  });

  it('rejects (instead of crashing) when the endpoint is down and nothing is cached', async () => {
    server.setDown(true);

    await expect(service().getPublicKeyPem(defaultKey.kid)).rejects.toThrow(UnauthorizedException);
  });

  it('recovers once the endpoint comes back', async () => {
    server.setDown(true);
    const jwks = service({ minRefetchMs: 200 });
    await expect(jwks.getPublicKeyPem(defaultKey.kid)).rejects.toThrow(UnauthorizedException);

    server.setDown(false);
    await sleep(250);

    await expect(jwks.getPublicKeyPem(defaultKey.kid)).resolves.toContain('BEGIN PUBLIC KEY');
  });
});
```

**Tạo file** `gateway/src/auth/jwt-auth.spec.ts`:

```typescript file=gateway/src/auth/jwt-auth.spec.ts
import { randomUUID } from 'crypto';
import { Controller, Get, INestApplication, Module, Req, UseGuards } from '@nestjs/common';
import { PassportModule } from '@nestjs/passport';
import { Test } from '@nestjs/testing';
import { AddressInfo } from 'net';
import {
  acquireJwksServer,
  defaultKey,
  generateTestKey,
  releaseJwksServer,
  signHs256WithPublicKey,
  signToken,
  unsignedToken,
} from '../../test/jwt';
import { AuthModule } from './auth.module';
import { JwtAuthGuard } from './jwt-auth.guard';

// Gateway has no app-level route yet to exercise the guard over, so this spec
// mounts a throwaway controller purely to drive JwtAuthGuard through real HTTP.
@Controller('ping')
class PingController {
  @Get()
  @UseGuards(JwtAuthGuard)
  ping(@Req() req: { user: { id: string } }) {
    return { userId: req.user.id };
  }
}

@Module({
  imports: [PassportModule, AuthModule],
  controllers: [PingController],
  providers: [JwtAuthGuard],
})
class PingModule {}

describe('JWT verification through JwtAuthGuard (GET /ping)', () => {
  let app: INestApplication;
  let url: string;

  beforeAll(async () => {
    await acquireJwksServer();
    const moduleRef = await Test.createTestingModule({ imports: [PingModule] }).compile();
    app = moduleRef.createNestApplication();
    await app.listen(0);
    const port = (app.getHttpServer().address() as AddressInfo).port;
    url = `http://localhost:${port}`;
  });

  afterAll(async () => {
    await app.close();
    await releaseJwksServer();
  });

  function get(token?: string) {
    return fetch(`${url}/ping`, {
      headers: token ? { Authorization: `Bearer ${token}` } : {},
    });
  }

  const userId = () => randomUUID();

  it('accepts a valid RS256 token signed by the published key', async () => {
    const id = userId();
    const res = await get(signToken(id));

    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ userId: id });
  });

  it('rejects a request without a token', async () => {
    expect((await get()).status).toBe(401);
  });

  it('rejects garbage', async () => {
    expect((await get('not.a.jwt')).status).toBe(401);
  });

  it('rejects a token whose kid is not published', async () => {
    const stranger = generateTestKey();
    expect((await get(signToken(userId(), { key: stranger }))).status).toBe(401);
  });

  it('rejects a token that claims a known kid but is signed with another private key', async () => {
    const forger = generateTestKey();
    expect((await get(signToken(userId(), { key: forger, kid: defaultKey.kid }))).status).toBe(401);
  });

  it('rejects an expired token', async () => {
    expect((await get(signToken(userId(), { expiresInSec: -60 }))).status).toBe(401);
  });

  it('rejects the wrong issuer', async () => {
    expect((await get(signToken(userId(), { issuer: 'evil-service' }))).status).toBe(401);
  });

  it('rejects the wrong audience', async () => {
    expect((await get(signToken(userId(), { audience: 'another-app' }))).status).toBe(401);
  });

  it('rejects alg:none', async () => {
    expect((await get(unsignedToken(userId()))).status).toBe(401);
  });

  it('rejects an HS256 token forged with the public key as secret (algorithm confusion)', async () => {
    expect((await get(signHs256WithPublicKey(userId()))).status).toBe(401);
  });
});
```

```bash run cwd=gateway expect=fail match="Cannot find module './jwks.service'"
npx jest src/auth
```

**Vì sao đỏ.** Chưa có `jwks.service.ts` ⇒ `Cannot find module './jwks.service'`. (Nếu bạn thấy lỗi `no exported member 'signHs256WithPublicKey'` thì `test/jwt.ts` của bạn thiếu hàm — xem hộp lỗi Task 10.)

### Bước 2 — Viết code (GREEN)

**Tạo file** `gateway/src/auth/jwks.service.ts`:

```typescript file=gateway/src/auth/jwks.service.ts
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

**Tạo file** `gateway/src/auth/jwt.strategy.ts`:

```typescript file=gateway/src/auth/jwt.strategy.ts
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

**Tạo file** `gateway/src/auth/jwt-auth.guard.ts`:

```typescript file=gateway/src/auth/jwt-auth.guard.ts
import { Injectable } from '@nestjs/common';
import { AuthGuard } from '@nestjs/passport';

@Injectable()
export class JwtAuthGuard extends AuthGuard('jwt') {}
```

**Tạo file** `gateway/src/auth/auth.module.ts`:

```typescript file=gateway/src/auth/auth.module.ts
import { Module } from '@nestjs/common';
import { PassportModule } from '@nestjs/passport';
import { JWKS_OPTIONS, JwksService } from './jwks.service';
import { JWT_VERIFY_OPTIONS, JwtStrategy } from './jwt.strategy';

@Module({
  imports: [PassportModule],
  providers: [
    {
      provide: JWKS_OPTIONS,
      useFactory: () => ({
        url: process.env.AUTH_JWKS_URL ?? 'http://localhost:3010/.well-known/jwks.json',
        ttlMs: 10 * 60_000,
        minRefetchMs: 10_000,
      }),
    },
    {
      provide: JWT_VERIFY_OPTIONS,
      useFactory: () => ({
        issuer: process.env.JWT_ISSUER ?? 'auth-service',
        audience: process.env.JWT_AUDIENCE ?? 'realtime-chat',
      }),
    },
    JwksService,
    JwtStrategy,
  ],
  exports: [JwksService],
})
export class AuthModule {}
```

1. *Nghĩa là gì:* `JwksService.getPublicKeyPem(kid)` trả public key (PEM) cho `kid` trong header JWT, tải từ endpoint JWKS của auth-service và cache. `JwtStrategy` bảo passport-jwt: lấy token từ `Authorization: Bearer`, chỉ chấp nhận thuật toán **`RS256`**, đúng `issuer`/`audience`, không bỏ qua hết hạn, và lấy khoá qua `JwksService` (`secretOrKeyProvider`).
2. *Vì sao cần:* gateway không giữ khoá bí mật nào — chỉ cần *public* key, nên cả gateway lẫn chat-service đều xác minh được token mà không thể *tạo* token.
3. *Vì sao chọn cách này:* khoá thuật toán ở `['RS256']` là chốt chặn chính chống "algorithm confusion" (kẻ tấn công ký HS256 bằng chính public key làm secret); không có dòng này thư viện sẽ tin trường `alg` trong token. `minRefetchMs` bảo vệ auth-service khỏi bị gọi dồn khi có người gửi hàng loạt token với `kid` bịa.
4. *Hoạt động thế nào:* request có Bearer ⇒ passport đọc `kid` ⇒ `JwksService` (cache hoặc fetch) ⇒ xác minh chữ ký + claim ⇒ `validate()` trả `{ id: sub }` gắn vào `req.user`.

```bash run cwd=gateway match="Tests:.*passed" timeout=300
npx jest src/auth && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(gateway): copy JWKS-based JWT verification from chat-service"
```

---

## Task 13: Ticket WebSocket do gateway tự phát

**Mục tiêu.** `POST /ws-ticket` (cần JWT) trả một **ticket một lần dùng**, sống 30 giây, lưu ở Redis; `WsTicketService.consume()` đổi ticket lấy `userId` rồi **xoá luôn**. **Vì sao ở lúc này:** `RedisModule` (Task 11) và `JwtAuthGuard` (Task 12) đã có; `EventsGateway` (Task 17) sẽ dùng `consume` để xác thực kết nối.

**File:** Tạo `gateway/src/realtime/{ws-ticket.service.ts, ws-ticket.service.spec.ts, ws-ticket.controller.ts, ws-ticket.controller.spec.ts}`.

**Hợp đồng tạo ra:** `WsTicketService.issue(userId, ttlSec = 30): Promise<string>` (48 ký tự hex), `consume(ticket): Promise<string | null>`; `POST /ws-ticket` → `{ ticket, expiresIn: 30 }` (401 nếu không có JWT hợp lệ). Khoá Redis: `ws:ticket:<ticket>` = `userId`, có TTL.

`ws-ticket.service.ts`, `ws-ticket.controller.ts` và `ws-ticket.service.spec.ts` là **chép nguyên văn** từ chat-service (giải thích đầy đủ ở Phase 2); `ws-ticket.controller.spec.ts` được viết lại cho gateway (dựng controller riêng với `AuthModule` thay vì cả `AppModule`).

### Bước 1 — Viết test trước (RED)

**Tạo file** `gateway/src/realtime/ws-ticket.service.spec.ts`:

```typescript file=gateway/src/realtime/ws-ticket.service.spec.ts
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

**Tạo file** `gateway/src/realtime/ws-ticket.controller.spec.ts`:

```typescript file=gateway/src/realtime/ws-ticket.controller.spec.ts
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { WsTicketController } from './ws-ticket.controller';
import { WsTicketService } from './ws-ticket.service';
import { REDIS } from '../redis/redis.constants';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { AuthModule } from '../auth/auth.module';
import { cleanRedis } from '../../test/redis-cleanup';
import { signToken, acquireJwksServer, releaseJwksServer } from '../../test/jwt';

describe('POST /ws-ticket', () => {
  let app: INestApplication;
  let redis: Redis;
  let baseUrl: string;

  beforeAll(async () => {
    await acquireJwksServer();
    const moduleRef = await Test.createTestingModule({
      imports: [AuthModule],
      controllers: [WsTicketController],
      providers: [
        WsTicketService,
        { provide: REDIS, useFactory: () => new Redis(process.env.REDIS_URL!) },
        JwtAuthGuard,
      ],
    }).compile();

    app = moduleRef.createNestApplication();
    await app.listen(0);
    baseUrl = `http://localhost:${(app.getHttpServer().address() as AddressInfo).port}`;
    redis = moduleRef.get(REDIS);
  });

  afterAll(async () => {
    await app.close();
    await redis.quit();
    await releaseJwksServer();
  });

  beforeEach(async () => {
    await cleanRedis(redis);
  });

  it('returns 401 without a token', async () => {
    const res = await fetch(`${baseUrl}/ws-ticket`, { method: 'POST' });
    expect(res.status).toBe(401);
  });

  it('returns a 48-char hex ticket with expiresIn 30 for a valid access token', async () => {
    const res = await fetch(`${baseUrl}/ws-ticket`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${signToken(randomUUID())}` },
    });

    expect(res.status).toBe(201);
    const body = await res.json();
    expect(body.expiresIn).toBe(30);
    expect(body.ticket).toMatch(/^[0-9a-f]{48}$/);
  });
});
```

```bash run cwd=gateway expect=fail match="Cannot find module './ws-ticket.service'"
npx jest src/realtime/ws-ticket
```

### Bước 2 — Viết code (GREEN)

**Tạo file** `gateway/src/realtime/ws-ticket.service.ts`:

```typescript file=gateway/src/realtime/ws-ticket.service.ts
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

**Tạo file** `gateway/src/realtime/ws-ticket.controller.ts`:

```typescript file=gateway/src/realtime/ws-ticket.controller.ts
import { Controller, Post, Req, UseGuards } from '@nestjs/common';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { WS_TICKET_TTL_SEC, WsTicketService } from './ws-ticket.service';

@Controller('ws-ticket')
@UseGuards(JwtAuthGuard)
export class WsTicketController {
  constructor(private readonly wsTicketService: WsTicketService) {}

  @Post()
  async issue(@Req() req: { user: { id: string } }) {
    return {
      ticket: await this.wsTicketService.issue(req.user.id),
      expiresIn: WS_TICKET_TTL_SEC,
    };
  }
}
```

1. *Nghĩa là gì:* `issue` sinh 24 byte ngẫu nhiên (=48 ký tự hex) và lưu `SET ws:ticket:<ticket> <userId> EX 30`. `consume` dùng `GETDEL` — đọc và xoá **trong một lệnh nguyên tử**.
2. *Vì sao cần:* trình duyệt không gắn được header `Authorization` vào kết nối WebSocket; đưa JWT dài hạn lên query string thì lộ trong log/lịch sử. Ticket ngắn hạn, dùng một lần giải quyết cả hai.
3. *Vì sao chọn cách này:* `GETDEL` nguyên tử nghĩa là **dù hai kết nối cùng tranh một ticket, chỉ một bên thắng** (không có khoảng hở giữa "đọc" và "xoá" như `GET` rồi `DEL`). Ticket nằm ở **Redis chung** nên instance gateway nào cấp, instance nào cũng kiểm được — cần thiết khi chạy nhiều instance.
4. *Hoạt động thế nào:* web (BFF) gọi `POST /ws-ticket` bằng JWT ⇒ nhận ticket ⇒ mở WebSocket với `auth: { ticket }` ⇒ gateway `consume` ⇒ có `userId` thì cho vào, `null` thì từ chối.

```bash run cwd=gateway match="Tests:.*passed" timeout=300
npx jest src/realtime/ws-ticket && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(gateway): add ws-ticket issuance (moved from chat-service)"
```

---

## Task 14: `PresenceService` đầy đủ (ghi + đọc) trong gateway

**Mục tiêu.** Gateway ghi trạng thái online/offline của user vào Redis: `connect`/`disconnect`/`touch` (heartbeat), cộng phần đọc `isOnline`/`onlineAmong` (bản đầy đủ — chat-service chỉ còn bản đọc từ Task 8). **Vì sao ở lúc này:** `EventsGateway` (Task 17) gọi `connect`/`disconnect` mỗi khi socket mở/đóng và `touch` định kỳ.

**File:** Tạo `gateway/src/realtime/presence.service.ts`, `gateway/src/realtime/presence.service.spec.ts`.

**Hợp đồng tạo ra:**
- `connect(userId, socketId): Promise<boolean>` — `true` **chỉ khi đây là socket sống đầu tiên** của user (offline → online).
- `disconnect(userId, socketId): Promise<boolean>` — `true` **chỉ khi user hết socket sống** (online → offline).
- `touch(userId, socketId)`, `isOnline(userId)`, `onlineAmong(userIds)`.
- Token `PRESENCE_OPTIONS` (`{ heartbeatTtlSec: 60, refreshIntervalMs: 20_000 }` mặc định).
- Khoá Redis (hợp đồng dữ liệu **dùng chung với chat-service**): Set `presence:user:<userId>` chứa các `socketId`; khoá heartbeat `presence:socket:<socketId>` có TTL.

Logic **chép nguyên văn** từ chat-service Phase 3 (bài toán "mở hai tab, đóng một tab, user vẫn online" và "instance sập để lại socket mồ côi" đã giải ở đó); bản gateway chỉ bỏ comment.

### Bước 1 — Viết test trước (RED)

13 case trên Redis thật. Vài case dùng `sleep` thật: heartbeat TTL đặt **1 giây** (`heartbeatTtlSec: 1`), test chờ **1,2 giây** để TTL hết (có dư 200 ms), và `touch` được kiểm sau **0,7 giây** (lúc đó đã 1,4 giây kể từ `connect` nhưng mới 0,7 giây kể từ `touch` ⇒ vẫn sống). Các ngưỡng này cần dư địa; nếu máy rất chậm có thể phải tăng.

**Tạo file** `gateway/src/realtime/presence.service.spec.ts`:

```typescript file=gateway/src/realtime/presence.service.spec.ts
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
    await redis.sadd('presence:user:u1', 'ghost-socket');

    expect(await service.isOnline('u1')).toBe(false);
    expect(await redis.scard('presence:user:u1')).toBe(0);
  });

  it('treats a user with only orphaned sockets as offline when a new socket connects', async () => {
    await redis.sadd('presence:user:u1', 'ghost-socket');

    expect(await service.connect('u1', 'sock-a')).toBe(true);
    expect(await redis.smembers('presence:user:u1')).toEqual(['sock-a']);
  });

  it('expires the heartbeat so a silent socket stops counting as online', async () => {
    await service.connect('u1', 'sock-a');
    await sleep(1200);

    expect(await service.isOnline('u1')).toBe(false);
  });

  it('touch keeps a socket alive past the original TTL', async () => {
    await service.connect('u1', 'sock-a');
    await sleep(700);
    await service.touch('u1', 'sock-a');
    await sleep(700);

    expect(await service.isOnline('u1')).toBe(true);
  });

  it('touch re-registers a socket whose heartbeat expired but is still connected', async () => {
    await service.connect('u1', 'sock-a');
    await sleep(1200);
    await service.touch('u1', 'sock-a');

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

    expect((await service.onlineAmong(['u1', 'u2', 'u3'])).sort()).toEqual(['u1', 'u3']);
    expect(await service.onlineAmong([])).toEqual([]);
  });
});
```

```bash run cwd=gateway expect=fail match="Cannot find module './presence.service'"
npx jest src/realtime/presence.service
```

### Bước 2 — Viết code (GREEN)

**Tạo file** `gateway/src/realtime/presence.service.ts`:

```typescript file=gateway/src/realtime/presence.service.ts
import { Inject, Injectable, OnModuleInit } from '@nestjs/common';
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';

export const PRESENCE_OPTIONS = Symbol('PRESENCE_OPTIONS');

export interface PresenceOptions {
  heartbeatTtlSec: number;
  refreshIntervalMs: number;
}

export const DEFAULT_PRESENCE_OPTIONS: PresenceOptions = {
  heartbeatTtlSec: 60,
  refreshIntervalMs: 20_000,
};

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
    this.client.defineCommand('presenceConnect', {
      numberOfKeys: 1,
      lua: `${PRUNE_LUA}
local before = prune(KEYS[1])
redis.call('SADD', KEYS[1], ARGV[1])
redis.call('SET', 'presence:socket:' .. ARGV[1], ARGV[2], 'EX', ARGV[3])
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]) * 3)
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
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]) * 3)
return 1`,
    });
    this.client.defineCommand('presenceIsOnline', {
      numberOfKeys: 1,
      lua: `${PRUNE_LUA}
if prune(KEYS[1]) > 0 then return 1 else return 0 end`,
    });
  }

  async connect(userId: string, socketId: string): Promise<boolean> {
    const r = await this.client.presenceConnect(
      userKey(userId),
      socketId,
      userId,
      this.options.heartbeatTtlSec,
    );
    return r === 1;
  }

  async disconnect(userId: string, socketId: string): Promise<boolean> {
    const r = await this.client.presenceDisconnect(userKey(userId), socketId);
    return r === 1;
  }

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

1. *Nghĩa là gì:* mỗi user có một **Set** các `socketId` đang mở; mỗi socket có một khoá heartbeat có TTL. User **online** ⇔ Set (sau khi dọn socket mồ côi) còn phần tử.
2. *Vì sao cần:* dùng **một chuỗi** `online=true` cho mỗi user sẽ sai khi user mở hai tab (đóng một tab → tưởng offline) — Set theo socket giải quyết việc đó. Heartbeat có TTL giải quyết "instance gateway sập, không kịp báo offline": khoá heartbeat tự hết hạn nên socket mồ côi bị dọn.
3. *Vì sao chọn cách này:* mỗi thao tác là **một script Lua** (`defineCommand`) để chạy nguyên tử trong Redis — dọn socket mồ côi → thêm/xoá → đếm — không có cửa sổ race giữa hai instance. Giá trị trả về (`connect` → "online lần đầu", `disconnect` → "offline hẳn") để gateway chỉ phát `presence:update` khi **trạng thái đổi**, không phát mỗi lần mở tab. Set cũng có TTL (`EXPIRE ttl×3`) để một instance sập không để lại khoá Set vĩnh viễn.
4. *Hoạt động thế nào:* `connect` = dọn mồ côi, nhớ kích thước Set trước đó, `SADD`, đặt heartbeat, trả `1` nếu trước đó rỗng. `disconnect` = `SREM`, xoá heartbeat, dọn mồ côi, trả `1` nếu **vừa xoá được** và Set rỗng. `touch` = làm mới TTL (và *tự chữa*: thêm lại vào Set nếu heartbeat từng hết hạn mà socket vẫn sống).

```bash run cwd=gateway match="Tests:.*13 passed" timeout=300
npx jest src/realtime/presence.service && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(gateway): add PresenceService (moved from chat-service)"
```

---

# Phần C — Lõi realtime của gateway

## Task 15: Stub HTTP thật đóng vai chat-service (hạ tầng test)

**Mục tiêu.** Một server HTTP **thật** (`test/chat-stub.ts`) nghe cổng ngẫu nhiên, trả lời đúng ba endpoint mà gateway sẽ gọi vào chat-service; test điều khiển câu trả lời qua `setMember`, `setRoomIds`, `setSendMessageBehavior`. **Vì sao ở lúc này:** `InternalChatClient` (Task 16) và `EventsGateway` (Task 17–19) cần "chat-service" để nói chuyện; không muốn dựng cả chat-service + Postgres chỉ để test gateway.

**File:** Tạo `gateway/test/chat-stub.ts`.

**Hợp đồng tạo ra:** `startChatStub(): Promise<ChatStub>` với

| Thành viên | Ý nghĩa |
|---|---|
| `url` | `http://127.0.0.1:<port>` — gán vào `process.env.CHAT_SERVICE_URL` |
| `setMember(roomId, userId, isMember)` | cấu hình `GET /internal/rooms/:roomId/members/:userId` |
| `setRoomIds(userId, roomIds)` | cấu hình `GET /internal/users/:userId/room-ids` |
| `setSendMessageBehavior(fn)` | cấu hình `POST /rooms/:roomId/messages`: `{ ok: true }` ⇒ 201 + message; `{ ok: false, status, error }` ⇒ status đó + `{ message: error }` |
| `lastInternalHeaders()` | `{ secret, userId }` của request gần nhất — để test khẳng định gateway *có gửi* header nội bộ |
| `close()` | đóng server (kể cả connection đang giữ) |

**Vì sao là server HTTP thật mà không mock `fetch`?** Quy tắc của dự án là *không mock I/O*. Mock `fetch` sẽ không bắt được lỗi ở chính chỗ gateway **dễ sai nhất**: dựng URL, header, xử lý mã trạng thái, timeout, kết nối bị từ chối. Server thật ở tầng mạng (giống server JWKS giả của Phase 4) cho phép test cả những điều đó. Đây là ngoại lệ có chủ đích của quy tắc "không mock", và chỉ dùng để **thay chat-service** — còn chat-service thật được kiểm ở smoke test (Task 26).

### Bước 1 — Viết stub

Đây là hạ tầng test, không có logic sản phẩm để RED. Ta kiểm bằng `tsc`.

**Tạo file** `gateway/test/chat-stub.ts`:

```typescript file=gateway/test/chat-stub.ts
import { createServer, IncomingMessage, ServerResponse } from 'http';
import { randomUUID } from 'crypto';
import { AddressInfo } from 'net';

export interface StubMessage {
  id: string;
  roomId: string;
  senderId: string;
  content: string;
  createdAt: string;
}

export type StubSendResult = { ok: true } | { ok: false; status: number; error: string };

export interface ChatStub {
  url: string;
  /** Configures the response for GET /internal/rooms/:roomId/members/:userId. */
  setMember(roomId: string, userId: string, isMember: boolean): void;
  /** Configures the response for GET /internal/users/:userId/room-ids. */
  setRoomIds(userId: string, roomIds: string[]): void;
  /** Configures how POST /rooms/:roomId/messages responds: accept, or a given status + error body. */
  setSendMessageBehavior(fn: (roomId: string, userId: string, content: string) => StubSendResult): void;
  lastInternalHeaders(): { secret?: string; userId?: string } | undefined;
  close(): Promise<void>;
}

function readBody(req: IncomingMessage): Promise<string> {
  return new Promise((resolve) => {
    let data = '';
    req.on('data', (chunk) => (data += chunk));
    req.on('end', () => resolve(data));
  });
}

export async function startChatStub(): Promise<ChatStub> {
  const members = new Map<string, boolean>(); // `${roomId}:${userId}` -> isMember
  const roomIdsByUser = new Map<string, string[]>();
  let sendBehavior: (roomId: string, userId: string, content: string) => StubSendResult = () => ({
    ok: true,
  });
  let lastHeaders: { secret?: string; userId?: string } | undefined;

  const server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const url = new URL(req.url ?? '/', 'http://stub');
    lastHeaders = {
      secret: req.headers['x-internal-secret'] as string | undefined,
      userId: req.headers['x-internal-user-id'] as string | undefined,
    };

    const membersMatch = url.pathname.match(/^\/internal\/rooms\/([^/]+)\/members\/([^/]+)$/);
    if (membersMatch) {
      const [, roomId, userId] = membersMatch;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ isMember: members.get(`${roomId}:${userId}`) ?? false }));
      return;
    }

    const roomIdsMatch = url.pathname.match(/^\/internal\/users\/([^/]+)\/room-ids$/);
    if (roomIdsMatch) {
      const [, userId] = roomIdsMatch;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ roomIds: roomIdsByUser.get(userId) ?? [] }));
      return;
    }

    const messagesMatch = url.pathname.match(/^\/rooms\/([^/]+)\/messages$/);
    if (messagesMatch && req.method === 'POST') {
      const [, roomId] = messagesMatch;
      const userId = req.headers['x-internal-user-id'] as string;
      const body = JSON.parse((await readBody(req)) || '{}') as { content: string };
      const result = sendBehavior(roomId, userId, body.content);
      res.setHeader('Content-Type', 'application/json');
      if (result.ok) {
        const message: StubMessage = {
          id: randomUUID(),
          roomId,
          senderId: userId,
          content: body.content,
          createdAt: new Date().toISOString(),
        };
        res.statusCode = 201;
        res.end(JSON.stringify(message));
      } else {
        res.statusCode = result.status;
        res.end(JSON.stringify({ message: result.error }));
      }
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
    setRoomIds: (userId, roomIds) => roomIdsByUser.set(userId, roomIds),
    setSendMessageBehavior: (fn) => {
      sendBehavior = fn;
    },
    lastInternalHeaders: () => lastHeaders,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}
```

1. *Nghĩa là gì:* stub khớp đường dẫn bằng regex (`/internal/rooms/([^/]+)/members/([^/]+)`, …) và đọc cấu hình từ hai `Map` + một hàm; mọi đường khác trả `404`.
2. *Vì sao cần:* để mô phỏng cả đường vui lẫn đường lỗi (chat-service trả 403, trả 500, **không chạy**) mà không phụ thuộc DB.
3. *Vì sao chọn cách này:* `close()` gọi `server.closeAllConnections()` trước `server.close()` — `fetch` của Node dùng keep-alive nên nếu chỉ `close()`, test phải chờ connection nhàn rỗi tự hết hạn (chậm, và để lại cổng treo). Khi cần mô phỏng "chat-service chết", test **khởi động rồi đóng stub**, giữ lại URL cũ: cổng đó từng nghe nên chắc chắn đang đóng ⇒ `ECONNREFUSED` (Task 24).
4. *Hoạt động thế nào:* mỗi request ghi lại `lastHeaders` (secret + user id) rồi mới định tuyến; endpoint `POST …/messages` đọc `x-internal-user-id` làm `senderId` và trả một `StubMessage` giống hình dạng tin thật.

```bash run cwd=gateway
npx tsc --noEmit
```

### Bước 2 — Commit

```bash run
git add -A && git commit -qm "chore(gateway): add real HTTP stub standing in for chat-service in tests"
```

---

## Task 16: `InternalChatClient` (bản đầu) — gateway gọi API nội bộ của chat-service

**Mục tiêu.** Một lớp `InternalChatClient` với ba hàm: `checkMembership(roomId, userId)`, `listRoomIds(userId)`, `sendMessage(roomId, userId, content)` — mỗi hàm là một `fetch` tới chat-service kèm header `X-Internal-Secret` (và `X-Internal-User-Id` khi gửi tin). **Vì sao ở lúc này:** stub (Task 15) đã có để test; `EventsGateway` (Task 17–19) sẽ dùng lớp này cho mọi việc cần DB.

**File:** Tạo `gateway/src/realtime/internal-chat.client.ts`, `gateway/src/realtime/internal-chat.client.spec.ts`.

**Hợp đồng tạo ra:**
- `checkMembership(roomId, userId): Promise<boolean>`
- `listRoomIds(userId): Promise<string[]>`
- `sendMessage(roomId, userId, content): Promise<{ success: true } | { success: false; error: string }>` — **không ném lỗi** khi chat-service từ chối (403, 400…): trả `{ success: false, error }` với `error` lấy từ `message` của body; ném lỗi chỉ khi *mạng* hỏng.
- Biến môi trường: `CHAT_SERVICE_URL` (mặc định `http://localhost:3000`), `INTERNAL_SECRET`. Đọc **mỗi lần gọi** (getter) chứ không đọc lúc khởi tạo, để test đổi được giá trị giữa các case.

> ⚠ **Task này cố ý viết bản "ngây thơ" — như plan cũ và như commit đầu tiên — rồi hai task củng cố sau vá nó:** Task 24 (không kiểm `res.ok`, không timeout, handler WS không bắt lỗi) và Task 25 (ghép `roomId`/`userId` thẳng vào đường dẫn ⇒ *path injection*). Lý do để bản đầu như vậy: cả hai lỗi này là **lỗi người đi trước đã vấp thật**, và bạn nên thấy test đỏ trước khi sửa. Đừng triển khai bản này lên môi trường thật khi chưa làm Task 24–25.

### Bước 1 — Viết test trước (RED)

Bốn case dùng stub thật: membership đúng/sai (và secret có được gửi), danh sách room, gửi tin thành công (và `X-Internal-User-Id` có được gửi), gửi tin bị từ chối (`403 Not a member of this room` ⇒ `{ success: false, error: 'Not a member of this room' }`).

**Tạo file** `gateway/src/realtime/internal-chat.client.spec.ts`:

```typescript file=gateway/src/realtime/internal-chat.client.spec.ts
import { randomUUID } from 'crypto';
import { InternalChatClient } from './internal-chat.client';
import { startChatStub, ChatStub } from '../../test/chat-stub';

describe('InternalChatClient', () => {
  let stub: ChatStub;
  let client: InternalChatClient;
  const OLD_URL = process.env.CHAT_SERVICE_URL;
  const OLD_SECRET = process.env.INTERNAL_SECRET;

  beforeAll(async () => {
    stub = await startChatStub();
    process.env.CHAT_SERVICE_URL = stub.url;
    process.env.INTERNAL_SECRET = 'test-internal-secret';
    client = new InternalChatClient();
  });

  afterAll(async () => {
    await stub.close();
    process.env.CHAT_SERVICE_URL = OLD_URL;
    process.env.INTERNAL_SECRET = OLD_SECRET;
  });

  it('checkMembership returns true/false per the stub and sends the internal secret', async () => {
    const roomId = randomUUID();
    const userId = randomUUID();
    stub.setMember(roomId, userId, true);

    expect(await client.checkMembership(roomId, userId)).toBe(true);
    expect(stub.lastInternalHeaders()?.secret).toBe('test-internal-secret');

    stub.setMember(roomId, userId, false);
    expect(await client.checkMembership(roomId, userId)).toBe(false);
  });

  it('listRoomIds returns the stub-configured list', async () => {
    const userId = randomUUID();
    stub.setRoomIds(userId, ['room-a', 'room-b']);

    expect(await client.listRoomIds(userId)).toEqual(['room-a', 'room-b']);
  });

  it('sendMessage succeeds and sends X-Internal-User-Id', async () => {
    const roomId = randomUUID();
    const userId = randomUUID();
    stub.setSendMessageBehavior(() => ({ ok: true }));

    const result = await client.sendMessage(roomId, userId, 'hello');

    expect(result).toEqual({ success: true });
    expect(stub.lastInternalHeaders()?.userId).toBe(userId);
  });

  it("sendMessage surfaces the stub's error message on failure", async () => {
    const roomId = randomUUID();
    const userId = randomUUID();
    stub.setSendMessageBehavior(() => ({
      ok: false,
      status: 403,
      error: 'Not a member of this room',
    }));

    const result = await client.sendMessage(roomId, userId, 'hello');

    expect(result).toEqual({ success: false, error: 'Not a member of this room' });
  });
});
```

```bash run cwd=gateway expect=fail match="Cannot find module './internal-chat.client'"
npx jest src/realtime/internal-chat.client
```

### Bước 2 — Viết client bản đầu (GREEN)

**Tạo file** `gateway/src/realtime/internal-chat.client.ts`:

```typescript file=gateway/src/realtime/internal-chat.client.ts
import { Injectable } from '@nestjs/common';

@Injectable()
export class InternalChatClient {
  private get baseUrl(): string {
    return process.env.CHAT_SERVICE_URL ?? 'http://localhost:3000';
  }

  private get secret(): string {
    return process.env.INTERNAL_SECRET ?? '';
  }

  async checkMembership(roomId: string, userId: string): Promise<boolean> {
    const res = await fetch(`${this.baseUrl}/internal/rooms/${roomId}/members/${userId}`, {
      headers: { 'x-internal-secret': this.secret },
    });
    const body = (await res.json()) as { isMember: boolean };
    return body.isMember;
  }

  async listRoomIds(userId: string): Promise<string[]> {
    const res = await fetch(`${this.baseUrl}/internal/users/${userId}/room-ids`, {
      headers: { 'x-internal-secret': this.secret },
    });
    const body = (await res.json()) as { roomIds: string[] };
    return body.roomIds;
  }

  async sendMessage(
    roomId: string,
    userId: string,
    content: string,
  ): Promise<{ success: true } | { success: false; error: string }> {
    const res = await fetch(`${this.baseUrl}/rooms/${roomId}/messages`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-internal-secret': this.secret,
        'x-internal-user-id': userId,
      },
      body: JSON.stringify({ content }),
    });

    if (res.ok) {
      return { success: true };
    }
    const body = (await res.json().catch(() => ({ message: 'Invalid request' }))) as {
      message?: string;
    };
    return { success: false, error: body.message ?? 'Invalid request' };
  }
}
```

1. *Nghĩa là gì:* ba hàm bao quanh `fetch` toàn cục của Node (không thêm thư viện HTTP). `sendMessage` đọc body lỗi của chat-service để trả thông điệp **gốc** cho client WS.
2. *Vì sao cần:* gateway không có DB; chat-service là nguồn sự thật duy nhất về "ai là thành viên" và là nơi duy nhất ghi tin vào DB.
3. *Vì sao chọn cách này:* dùng `fetch` có sẵn thay vì `@nestjs/axios` vì chỉ cần vài request đơn giản (axios dành cho proxy ở Task 20). Đọc env trong getter giúp test thay `CHAT_SERVICE_URL` bằng URL của stub.
4. *Hoạt động thế nào:* `sendMessage` gửi `POST /rooms/:roomId/messages` với `x-internal-secret` và `x-internal-user-id` — chat-service tin header thứ hai **vì** header thứ nhất đúng (Task 3–4).

```bash run cwd=gateway match="Tests:.*4 passed"
npx jest src/realtime/internal-chat.client && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(gateway): add InternalChatClient (membership/room-ids/sendMessage)"
```

---

## Task 17: `EventsGateway` — xác thực kết nối bằng ticket và vòng đời presence

**Mục tiêu.** Cổng WebSocket của gateway: (1) mỗi kết nối phải mang `auth: { ticket }` hợp lệ — gateway `consume` ticket để biết `userId`, sai thì từ chối; (2) khi socket mở/đóng, ghi presence và, nếu trạng thái *đổi* (online lần đầu / offline hẳn), phát `presence:update` cho mọi phòng của user; (3) mỗi 20 giây làm mới heartbeat của các socket cục bộ. **Vì sao ở lúc này:** `WsTicketService` (Task 13), `PresenceService` (Task 14), `InternalChatClient` (Task 16) đã có — `EventsGateway` là chỗ ghép chúng lại.

**File:** Tạo `gateway/src/realtime/events.gateway.ts`, `gateway/src/realtime/events.gateway.spec.ts`.

**Hợp đồng tạo ra:**
- Kết nối Socket.IO tại cổng của gateway, `transports: ['websocket']`, `auth: { ticket }`; ticket sai/thiếu/dùng lại ⇒ lỗi `connect_error` ("Unauthorized").
- Sau khi kết nối, `socket.data.userId` có sẵn cho các handler.
- Sự kiện phát ra: `presence:update` `{ userId, online }` tới các phòng của user (lấy qua `InternalChatClient.listRoomIds`).

### Bước 1 — Viết test trước (RED)

Ba case xác thực: ticket hợp lệ ⇒ kết nối được; ticket lạ ⇒ bị từ chối; **ticket dùng lại** ⇒ bị từ chối (một lần dùng). Test dựng Nest app với `EventsGateway` + Redis thật + stub chat-service; client là `socket.io-client` thật.

> **Test presence chưa nằm ở đây.** Kiểm `presence:update` cần một "người quan sát" đã `room:subscribe` — việc đó thuộc Task 18. Code presence vẫn được viết *ở task này* (vì nó là một phần của vòng đời kết nối), nhưng test của nó đến cùng `room:subscribe`.

**Tạo file** `gateway/src/realtime/events.gateway.spec.ts`:

```typescript file=gateway/src/realtime/events.gateway.spec.ts
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import { io, Socket as ClientSocket } from 'socket.io-client';
import { RedisModule } from '../redis/redis.module';
import { EventsGateway } from './events.gateway';
import { WsTicketService } from './ws-ticket.service';
import { PRESENCE_OPTIONS, DEFAULT_PRESENCE_OPTIONS, PresenceService } from './presence.service';
import { InternalChatClient } from './internal-chat.client';
import { startChatStub, ChatStub } from '../../test/chat-stub';

describe('EventsGateway', () => {
  let app: INestApplication;
  let wsTicketService: WsTicketService;
  let stub: ChatStub;
  let baseUrl: string;

  beforeAll(async () => {
    stub = await startChatStub();
    process.env.CHAT_SERVICE_URL = stub.url;
    process.env.INTERNAL_SECRET = 'test-internal-secret';

    const moduleRef = await Test.createTestingModule({
      imports: [RedisModule],
      providers: [
        EventsGateway,
        WsTicketService,
        PresenceService,
        { provide: PRESENCE_OPTIONS, useValue: DEFAULT_PRESENCE_OPTIONS },
        InternalChatClient,
      ],
    }).compile();

    app = moduleRef.createNestApplication();
    await app.listen(0);
    baseUrl = `http://localhost:${(app.getHttpServer().address() as AddressInfo).port}`;
    wsTicketService = moduleRef.get(WsTicketService);
  });

  afterAll(async () => {
    await app.close();
    await stub.close();
  });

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
  }

  describe('handleConnection', () => {
    it('accepts a connection with a valid ticket', async () => {
      const ticket = await wsTicketService.issue(randomUUID());
      const socket = await connectWithTicket(ticket);
      expect(socket.connected).toBe(true);
      socket.disconnect();
    });

    it('rejects a connection with an unknown ticket', async () => {
      await expect(connectWithTicket('not-a-real-ticket')).rejects.toBeDefined();
    });

    it('rejects a connection when the ticket is reused', async () => {
      const ticket = await wsTicketService.issue(randomUUID());
      const first = await connectWithTicket(ticket);
      first.disconnect();
      await expect(connectWithTicket(ticket)).rejects.toBeDefined();
    });
  });
});
```

```bash run cwd=gateway expect=fail match="Cannot find module './events.gateway'"
npx jest src/realtime/events.gateway
```

### Bước 2 — Viết gateway (GREEN)

**Tạo file** `gateway/src/realtime/events.gateway.ts`:

```typescript file=gateway/src/realtime/events.gateway.ts
import { Inject, Injectable, Logger, OnModuleDestroy } from '@nestjs/common';
import { OnGatewayInit, WebSocketGateway, WebSocketServer } from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
import { PRESENCE_OPTIONS, PresenceOptions, PresenceService } from './presence.service';
import { InternalChatClient } from './internal-chat.client';

@Injectable()
@WebSocketGateway({ cors: true, transports: ['websocket'] })
export class EventsGateway implements OnGatewayInit, OnModuleDestroy {
  private readonly logger = new Logger(EventsGateway.name);
  private heartbeatTimer?: NodeJS.Timeout;

  @WebSocketServer()
  server!: Server;

  constructor(
    private readonly wsTicketService: WsTicketService,
    private readonly presenceService: PresenceService,
    private readonly internalChatClient: InternalChatClient,
    @Inject(PRESENCE_OPTIONS) private readonly presenceOptions: PresenceOptions,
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

    server.on('connection', (socket: Socket) => void this.handleConnection(socket));
    server.on('connection', (socket: Socket) =>
      socket.on('disconnect', () => void this.handleDisconnect(socket)),
    );

    this.heartbeatTimer = setInterval(
      () => void this.refreshHeartbeats(),
      this.presenceOptions.refreshIntervalMs,
    );
    this.heartbeatTimer.unref();
  }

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

  async onModuleDestroy(): Promise<void> {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    const local = [...(this.server?.sockets?.sockets.values() ?? [])];
    await Promise.all(local.map((s) => this.handleDisconnect(s)));
  }

  private async handleConnection(client: Socket): Promise<void> {
    try {
      const userId = client.data.userId as string;
      const cameOnline = await this.presenceService.connect(userId, client.id);
      if (cameOnline) await this.broadcastPresence(userId, true);
    } catch (err) {
      this.logger.error(`presence connect failed: ${(err as Error).message}`);
    }
  }

  private async handleDisconnect(client: Socket): Promise<void> {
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
    const roomIds = await this.internalChatClient.listRoomIds(userId);
    if (roomIds.length === 0) return;
    this.server.to(roomIds).emit('presence:update', { userId, online });
  }
}
```

1. *Nghĩa là gì:* trong `afterInit`, `server.use(middleware)` chạy **trước** khi một kết nối được chấp nhận: lấy `handshake.auth.ticket`, `consume`, gán `socket.data.userId`, hoặc gọi `next(new Error('Unauthorized'))`. Hai listener `connection` ghi presence khi mở và khi đóng. Một `setInterval` (20 giây) gọi `touch` cho từng socket cục bộ. `onModuleDestroy` dừng timer và "đóng" presence của các socket còn lại.
2. *Vì sao cần:* ticket là cách duy nhất trình duyệt chứng minh danh tính trên WebSocket (Task 13); presence là tính năng "ai đang online" của Phase 3, nay do gateway nắm vì chỉ gateway biết socket.
3. *Vì sao chọn cách này:* xác thực bằng **middleware** (không phải trong `handleConnection`) để kết nối sai bị từ chối *ngay trong bắt tay*, client nhận `connect_error` thay vì được vào rồi bị đá. Bao `consume` trong `try/catch` ⇒ Redis lỗi cũng thành "Unauthorized" chứ không làm sập handshake. `heartbeatTimer.unref()` để timer không giữ process sống khi tắt. Dùng `Promise.allSettled` ở heartbeat để một socket lỗi không làm hỏng các socket khác. Lưu ý `broadcastPresence` dùng `this.server.to(roomIds)` — **cố ý** đi qua Redis adapter: người xem presence có thể đang ở instance khác (ngược với `message:new` ở Task 23).
4. *Hoạt động thế nào:* kết nối ⇒ `presenceService.connect` trả `true` nếu là socket sống đầu tiên ⇒ gọi chat-service lấy danh sách phòng ⇒ `server.to(roomIds).emit('presence:update', { userId, online: true })`. Đóng kết nối ⇒ `disconnect` trả `true` nếu hết socket ⇒ phát `online: false`. Mọi lỗi trong các nhánh này chỉ được **ghi log** (không ném), vì presence là phụ.

```bash run cwd=gateway match="Tests:.*3 passed" timeout=300
npx jest src/realtime/events.gateway && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(gateway): add EventsGateway connection auth + presence lifecycle"
```

---

## Task 18: `room:subscribe` / `room:unsubscribe` — chỉ thành viên mới vào được phòng

**Mục tiêu.** Client gửi `room:subscribe { roomId }`; gateway hỏi chat-service "user có phải thành viên?" rồi mới cho `client.join(roomId)`. `room:unsubscribe` thì rời phòng, không cần kiểm. Cả hai trả **ack** `{ success, error? }`. **Vì sao ở lúc này:** `InternalChatClient.checkMembership` (Task 16) và `EventsGateway` (Task 17) đã có; đây là cổng bảo vệ để user chỉ nhận tin của phòng mình thuộc về. Cũng ở task này, test presence (hoãn từ Task 17) được viết nốt.

**File:** Sửa `gateway/src/realtime/events.gateway.spec.ts`, `gateway/src/realtime/events.gateway.ts`.

**Hợp đồng tạo ra:** `room:subscribe` ack `{ success: true }` hoặc `{ success: false, error: 'Not a member of this room' }`; `room:unsubscribe` ack `{ success: true }`.

### ⚠ Lỗi: test presence luôn đỏ dù code đúng — "người quan sát" không phải thành viên

- **Triệu chứng.** Test `broadcasts presence:update to every room the user belongs to on connect/disconnect` **hết giờ** (`Exceeded timeout of 15000 ms`) mặc dù `room:subscribe` đã chạy đúng (ba test của chính nó xanh). Người quan sát (`watcher`) không bao giờ nhận `presence:update`.
- **Nguyên nhân gốc.** Test cũ chỉ cấp quyền thành viên cho **user online** (`stub.setMember(roomId, userId, true)`) mà **không** cho `watcher`. Khi `watcher` gửi `room:subscribe`, stub trả `isMember: false` ⇒ ack `{ success: false }` ⇒ `watcher` **không vào phòng** ⇒ không nhận được `presence:update` tới phòng đó. Lỗi nằm ở **dữ liệu test (fixture)**, không ở code. Bằng chứng: thông điệp commit `2e8519e` ghi rằng sửa tạm để cấp quyền cho `watcher` làm test xanh ngay; commit `410a1fc` sửa chính thức. Test này bị đẩy từ Task 17 sang đây chính vì nó phụ thuộc `room:subscribe`.
- **Các phương án.**
  - **A. Cấp quyền thành viên cho `watcher` trong stub** (`stub.setMember(roomId, watcherUserId, true)`). Đúng với thực tế: ai muốn nghe presence của phòng phải là thành viên phòng đó. Test phản ánh nghiệp vụ thật.
  - **B. Cho `watcher` `socket.join(roomId)` trực tiếp ở phía server trong test** (bỏ qua `room:subscribe`). Test xanh nhanh, nhưng **không còn chứng minh** presence chỉ tới được người đã đi qua cổng kiểm thành viên.
  - **C. Nới `room:subscribe` để không kiểm thành viên khi test.** Sai: sửa code sản phẩm cho vừa test, làm mất đúng thứ cần kiểm.
- **Chọn gì & vì sao.** **A**: sửa dữ liệu test cho đúng ngữ cảnh, không đụng code, và test vẫn đi qua `room:subscribe` thật. Bài học: khi test đỏ, **hỏi trước "fixture của mình có phản ánh thực tế không"** trước khi nghi code.
- **Cách sửa.** Thêm `watcherUserId`, cấp quyền cho nó, phát ticket cho đúng user đó (xem đoạn spec dưới).
- **Cách kiểm chứng.** Chính test presence: xanh sau khi có `room:subscribe` **và** fixture đúng.

### Bước 1 — Viết test trước (RED)

Spec được mở rộng (bản dưới đã gồm cả sửa fixture): ba case `room:subscribe`/`unsubscribe` (thành viên ⇒ `success: true`; người ngoài ⇒ lỗi `Not a member of this room`; `unsubscribe` không cần kiểm) và test presence.

**Sửa file** `gateway/src/realtime/events.gateway.spec.ts`:

```edit file=gateway/src/realtime/events.gateway.spec.ts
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
      const userId = randomUUID();
      const roomId = randomUUID();
      stub.setMember(roomId, userId, true);
      const socket = await connectWithTicket(await wsTicketService.issue(userId));

      const ack = await emitWithAck<{ success: boolean }>(socket, 'room:subscribe', { roomId });

      expect(ack.success).toBe(true);
      socket.disconnect();
    });

    it('rejects subscribe when the user is not a member', async () => {
      const userId = randomUUID();
      const roomId = randomUUID();
      stub.setMember(roomId, userId, false);
      const socket = await connectWithTicket(await wsTicketService.issue(userId));

      const ack = await emitWithAck<{ success: boolean; error?: string }>(socket, 'room:subscribe', {
        roomId,
      });

      expect(ack.success).toBe(false);
      expect(ack.error).toBe('Not a member of this room');
      socket.disconnect();
    });

    it('allows unsubscribing without a membership check', async () => {
      const socket = await connectWithTicket(await wsTicketService.issue(randomUUID()));

      const ack = await emitWithAck<{ success: boolean }>(socket, 'room:unsubscribe', {
        roomId: randomUUID(),
      });

      expect(ack.success).toBe(true);
      socket.disconnect();
    });
  });

  describe('presence', () => {
    function emitWithAck<T>(socket: ClientSocket, event: string, payload: unknown): Promise<T> {
      return new Promise((resolve) => socket.emit(event, payload, resolve));
    }

    it('broadcasts presence:update to every room the user belongs to on connect/disconnect', async () => {
      const userId = randomUUID();
      const roomId = randomUUID();
      stub.setRoomIds(userId, [roomId]);
      stub.setMember(roomId, userId, true);

      const watcherUserId = randomUUID();
      stub.setMember(roomId, watcherUserId, true);
      const watcherTicket = await wsTicketService.issue(watcherUserId);
      const watcher = await connectWithTicket(watcherTicket);
      await emitWithAck(watcher, 'room:subscribe', { roomId });

      const onlineUpdate = new Promise((resolve) => watcher.once('presence:update', resolve));
      const ticket = await wsTicketService.issue(userId);
      const socket = await connectWithTicket(ticket);

      expect(await onlineUpdate).toEqual({ userId, online: true });

      const offlineUpdate = new Promise((resolve) => watcher.once('presence:update', resolve));
      socket.disconnect();

      expect(await offlineUpdate).toEqual({ userId, online: false });

      watcher.disconnect();
    });
  });
});
>>>>>>> REPLACE
```

```bash run cwd=gateway expect=fail match="Exceeded timeout of 15000 ms" timeout=300
npx jest src/realtime/events.gateway -t "allows a member to subscribe to a room" --forceExit
```

**Vì sao đỏ.** Chưa có handler cho `room:subscribe`: Socket.IO nhận sự kiện không có handler thì **không bao giờ gọi ack**, nên `emitWithAck` treo và Jest báo `Exceeded timeout of 15000 ms`. (Hai case còn lại và test presence đỏ cùng lý do; ta chỉ chạy một case để khỏi chờ 15 giây nhiều lần.)

### Bước 2 — Thêm handler (GREEN)

**Sửa file** `gateway/src/realtime/events.gateway.ts`:

```edit file=gateway/src/realtime/events.gateway.ts
<<<<<<< SEARCH
import { Inject, Injectable, Logger, OnModuleDestroy } from '@nestjs/common';
import { OnGatewayInit, WebSocketGateway, WebSocketServer } from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
import { PRESENCE_OPTIONS, PresenceOptions, PresenceService } from './presence.service';
import { InternalChatClient } from './internal-chat.client';

@Injectable()
@WebSocketGateway({ cors: true, transports: ['websocket'] })
export class EventsGateway implements OnGatewayInit, OnModuleDestroy {
=======
import { Inject, Injectable, Logger, OnModuleDestroy } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
  OnGatewayInit,
  SubscribeMessage,
  WebSocketGateway,
  WebSocketServer,
} from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { WsTicketService } from './ws-ticket.service';
import { PRESENCE_OPTIONS, PresenceOptions, PresenceService } from './presence.service';
import { InternalChatClient } from './internal-chat.client';

interface AckResponse {
  success: boolean;
  error?: string;
}

@Injectable()
@WebSocketGateway({ cors: true, transports: ['websocket'] })
export class EventsGateway implements OnGatewayInit, OnModuleDestroy {
>>>>>>> REPLACE
<<<<<<< SEARCH
    if (roomIds.length === 0) return;
    this.server.to(roomIds).emit('presence:update', { userId, online });
  }
}
=======
    if (roomIds.length === 0) return;
    this.server.to(roomIds).emit('presence:update', { userId, online });
  }

  @SubscribeMessage('room:subscribe')
  async handleSubscribe(
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { roomId: string },
  ): Promise<AckResponse> {
    const isMember = await this.internalChatClient.checkMembership(body.roomId, client.data.userId);
    if (!isMember) {
      return { success: false, error: 'Not a member of this room' };
    }
    await client.join(body.roomId);
    return { success: true };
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

1. *Nghĩa là gì:* `@SubscribeMessage('room:subscribe')` — hỏi `checkMembership(roomId, userId)`; nếu đúng thì `client.join(roomId)` (đưa socket vào phòng Socket.IO tên `roomId`) và ack `success: true`. `room:unsubscribe` chỉ `client.leave`.
2. *Vì sao cần:* đây là **ranh giới bảo mật của realtime**: phòng Socket.IO là nơi `message:new` được phát tới; ai vào được phòng là nhận được tin. Kiểm thành viên ở chat-service (nguồn sự thật) chứ không tin client.
3. *Vì sao chọn cách này:* gọi API nội bộ **mỗi lần subscribe** (không cache membership trong gateway) để thay đổi thành viên có hiệu lực ngay; đánh đổi là một HTTP nhỏ cho mỗi lần vào phòng (chấp nhận được, subscribe không phải đường nóng). `unsubscribe` không kiểm vì rời một phòng chưa vào cũng vô hại.
4. *Hoạt động thế nào:* giá trị trả về của handler chính là **ack** gửi lại client (cơ chế của `@nestjs/websockets` khi client truyền callback). `client.join` qua Redis adapter nên các instance khác cũng biết socket này thuộc phòng.

```bash run cwd=gateway match="Tests:.*7 passed" timeout=300
npx jest src/realtime/events.gateway && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(gateway): add room:subscribe/unsubscribe via internal membership check"
```

---

## Task 19: `message:send` và `MessageSubscriberService` — tin mới tới client qua Redis

**Mục tiêu.** Hai nửa của một vòng: (1) handler `message:send` kiểm nội dung rồi nhờ chat-service lưu tin (qua `InternalChatClient.sendMessage`) và ack kết quả; (2) `MessageSubscriberService` **subscribe** kênh `chat:message:new` và `emit('message:new', message)` tới phòng — **đây là nơi duy nhất** phát `message:new`. **Vì sao ở lúc này:** chat-service đã publish (Task 6), gateway đã có phòng (Task 18); giờ khép vòng.

**File:** Tạo `gateway/src/realtime/message-subscriber.service.ts`, `gateway/src/realtime/message-subscriber.service.spec.ts`; sửa `gateway/src/realtime/events.gateway.ts`, `gateway/src/realtime/events.gateway.spec.ts`.

**Hợp đồng tạo ra:**
- `message:send { roomId, content }` → ack `{ success: true }` (tin được gửi; **bản tin thật đến qua `message:new`**, kể cả với chính người gửi), hoặc `{ success: false, error }` (nội dung rỗng: `content must not be empty`; chat-service từ chối: thông điệp của nó).
- `MessageSubscriberService` — kết nối Redis **riêng** (`redis.duplicate()`) subscribe `chat:message:new`; nhận `{ roomId, message }` ⇒ phát `message:new` với `message` tới phòng `roomId`.

**Vì sao gateway không tự `emit` sau khi gửi?** Xem mục 1.1: nếu handler WS tự phát thì tin gửi bằng REST (không qua WS) sẽ không realtime. Một đường duy nhất — chat-service lưu ⇒ publish ⇒ subscriber phát — đảm bảo *mọi* nguồn tin đều nhất quán. Hệ quả: ack của `message:send` chỉ nói "đã nhờ chat-service lưu", không mang tin.

### Bước 1 — Viết test trước (RED)

Spec subscriber: một client vào phòng, test `PUBLISH` thẳng lên Redis (giả vờ là chat-service), client phải nhận `message:new` đúng nội dung. Spec của gateway thêm ba case `message:send`: stub chấp nhận ⇒ ack thành công; nội dung rỗng ⇒ lỗi **và không gọi chat-service**; stub từ chối (403) ⇒ ack mang thông điệp lỗi của stub.

**Tạo file** `gateway/src/realtime/message-subscriber.service.spec.ts`:

```typescript file=gateway/src/realtime/message-subscriber.service.spec.ts
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { io, Socket as ClientSocket } from 'socket.io-client';
import { RedisModule } from '../redis/redis.module';
import { REDIS } from '../redis/redis.constants';
import { RedisIoAdapter } from '../redis/redis-io.adapter';
import { EventsGateway } from './events.gateway';
import { WsTicketService } from './ws-ticket.service';
import { PRESENCE_OPTIONS, DEFAULT_PRESENCE_OPTIONS, PresenceService } from './presence.service';
import { InternalChatClient } from './internal-chat.client';
import { MessageSubscriberService } from './message-subscriber.service';
import { startChatStub, ChatStub } from '../../test/chat-stub';

describe('MessageSubscriberService', () => {
  let app: INestApplication;
  let redis: Redis;
  let wsTicketService: WsTicketService;
  let stub: ChatStub;
  let baseUrl: string;

  beforeAll(async () => {
    stub = await startChatStub();
    process.env.CHAT_SERVICE_URL = stub.url;
    process.env.INTERNAL_SECRET = 'test-internal-secret';

    const moduleRef = await Test.createTestingModule({
      imports: [RedisModule],
      providers: [
        EventsGateway,
        WsTicketService,
        PresenceService,
        { provide: PRESENCE_OPTIONS, useValue: DEFAULT_PRESENCE_OPTIONS },
        InternalChatClient,
        MessageSubscriberService,
      ],
    }).compile();

    app = moduleRef.createNestApplication();
    redis = app.get<Redis>(REDIS);
    app.useWebSocketAdapter(new RedisIoAdapter(app, redis));
    await app.init();
    await app.listen(0);
    baseUrl = `http://localhost:${(app.getHttpServer().address() as AddressInfo).port}`;
    wsTicketService = moduleRef.get(WsTicketService);
  });

  afterAll(async () => {
    await app.close();
    await stub.close();
  });

  function connectWithTicket(ticket: string): Promise<ClientSocket> {
    return new Promise((resolve, reject) => {
      const socket = io(baseUrl, {
        auth: { ticket },
        transports: ['websocket'],
        reconnection: false,
        forceNew: true,
      });
      socket.on('connect', () => resolve(socket));
      socket.on('connect_error', reject);
    });
  }

  it('emits message:new to every socket in the room when chat:message:new is published', async () => {
    const userId = randomUUID();
    const roomId = randomUUID();
    stub.setMember(roomId, userId, true);

    const socket = await connectWithTicket(await wsTicketService.issue(userId));
    await new Promise<void>((resolve) => socket.emit('room:subscribe', { roomId }, () => resolve()));

    const received = new Promise((resolve) => socket.once('message:new', resolve));

    const message = {
      id: randomUUID(),
      roomId,
      senderId: randomUUID(),
      content: 'pub/sub hello',
      createdAt: new Date().toISOString(),
    };
    await redis.publish('chat:message:new', JSON.stringify({ roomId, message }));

    expect(await received).toEqual(message);
    socket.disconnect();
  });
});
```

**Sửa file** `gateway/src/realtime/events.gateway.spec.ts`:

```edit file=gateway/src/realtime/events.gateway.spec.ts
<<<<<<< SEARCH
    });
  });

  describe('presence', () => {
    function emitWithAck<T>(socket: ClientSocket, event: string, payload: unknown): Promise<T> {
      return new Promise((resolve) => socket.emit(event, payload, resolve));
=======
    });
  });

  describe('message:send', () => {
    function emitWithAck<T>(socket: ClientSocket, event: string, payload: unknown): Promise<T> {
      return new Promise((resolve) => socket.emit(event, payload, resolve));
    }

    it('acks success when the stub accepts the send', async () => {
      const userId = randomUUID();
      const roomId = randomUUID();
      stub.setSendMessageBehavior(() => ({ ok: true }));
      const socket = await connectWithTicket(await wsTicketService.issue(userId));

      const ack = await emitWithAck<{ success: boolean }>(socket, 'message:send', {
        roomId,
        content: 'hello',
      });

      expect(ack.success).toBe(true);
      socket.disconnect();
    });

    it('rejects empty content without calling the internal client', async () => {
      const socket = await connectWithTicket(await wsTicketService.issue(randomUUID()));

      const ack = await emitWithAck<{ success: boolean; error?: string }>(socket, 'message:send', {
        roomId: randomUUID(),
        content: '   ',
      });

      expect(ack.success).toBe(false);
      expect(ack.error).toBe('content must not be empty');
      socket.disconnect();
    });

    it("surfaces the stub's rejection as an ack error", async () => {
      stub.setSendMessageBehavior(() => ({
        ok: false,
        status: 403,
        error: 'Not a member of this room',
      }));
      const socket = await connectWithTicket(await wsTicketService.issue(randomUUID()));

      const ack = await emitWithAck<{ success: boolean; error?: string }>(socket, 'message:send', {
        roomId: randomUUID(),
        content: 'intruder',
      });

      expect(ack.success).toBe(false);
      expect(ack.error).toBe('Not a member of this room');
      socket.disconnect();
    });
  });

  describe('presence', () => {
    function emitWithAck<T>(socket: ClientSocket, event: string, payload: unknown): Promise<T> {
      return new Promise((resolve) => socket.emit(event, payload, resolve));
>>>>>>> REPLACE
```

```bash run cwd=gateway expect=fail match="Cannot find module './message-subscriber.service'"
npx jest src/realtime/message-subscriber.service
```

### Bước 2 — Viết code (GREEN)

**Tạo file** `gateway/src/realtime/message-subscriber.service.ts`:

```typescript file=gateway/src/realtime/message-subscriber.service.ts
import { Inject, Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import Redis from 'ioredis';
import { REDIS } from '../redis/redis.constants';
import { EventsGateway } from './events.gateway';

const CHANNEL = 'chat:message:new';

interface ChatMessagePayload {
  roomId: string;
  message: unknown;
}

/**
 * Sole emitter of `message:new`. Chat-service publishes here after persisting
 * (RoomsService.sendMessage), so this also covers REST-only sends with no WS
 * connection involved in the send itself.
 */
@Injectable()
export class MessageSubscriberService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(MessageSubscriberService.name);
  private readonly sub: Redis;

  constructor(
    @Inject(REDIS) redis: Redis,
    private readonly gateway: EventsGateway,
  ) {
    // Subscribe mode locks the connection to pub/sub commands only, so this
    // must never be the shared REDIS client used elsewhere for normal commands.
    this.sub = redis.duplicate();
  }

  async onModuleInit(): Promise<void> {
    await this.sub.subscribe(CHANNEL);
    this.sub.on('message', (_channel: string, raw: string) => {
      try {
        const { roomId, message } = JSON.parse(raw) as ChatMessagePayload;
        this.gateway.server.to(roomId).emit('message:new', message);
      } catch (err) {
        this.logger.error(`failed to handle ${CHANNEL} payload: ${(err as Error).message}`);
      }
    });
  }

  async onModuleDestroy(): Promise<void> {
    await this.sub.unsubscribe(CHANNEL).catch(() => undefined);
    await this.sub.quit().catch(() => undefined);
  }
}
```

**Sửa file** `gateway/src/realtime/events.gateway.ts`:

```edit file=gateway/src/realtime/events.gateway.ts
<<<<<<< SEARCH
    return { success: true };
  }

  @SubscribeMessage('room:unsubscribe')
  async handleUnsubscribe(
    @ConnectedSocket() client: Socket,
=======
    return { success: true };
  }

  @SubscribeMessage('message:send')
  async handleMessageSend(
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { roomId: string; content: string },
  ): Promise<AckResponse> {
    if (!body?.content || typeof body.content !== 'string' || !body.content.trim()) {
      return { success: false, error: 'content must not be empty' };
    }

    const result = await this.internalChatClient.sendMessage(body.roomId, client.data.userId, body.content);
    return result;
  }

  @SubscribeMessage('room:unsubscribe')
  async handleUnsubscribe(
    @ConnectedSocket() client: Socket,
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* `message:send` chặn nội dung rỗng/không phải chuỗi ngay tại gateway rồi uỷ quyền cho chat-service. `MessageSubscriberService` mở một connection Redis riêng, `SUBSCRIBE chat:message:new`, và với mỗi payload JSON gọi `server.to(roomId).emit('message:new', message)`.
2. *Vì sao cần:* nửa còn lại của việc chat-service đã làm ở Task 6 — không có subscriber thì tin được lưu và publish nhưng không ai phát cho client.
3. *Vì sao chọn cách này:* connection ở chế độ subscribe **không chạy được lệnh thường**, nên phải `redis.duplicate()` thay vì dùng client chung `REDIS`. Bao parse JSON trong `try/catch` để một payload hỏng không làm sập subscriber. Kiểm nội dung rỗng ở gateway *và* chat-service (DTO) là phòng thủ hai lớp; lớp ở gateway tránh gọi mạng vô ích.
4. *Hoạt động thế nào:* chat-service `PUBLISH` ⇒ Redis gửi tới **mọi** subscriber (mọi instance gateway) ⇒ mỗi instance `emit` tới phòng ⇒ client nhận. ⚠ Với **nhiều instance** dòng `server.to(roomId).emit(...)` có một lỗi tinh vi (tin tới 2 lần) — test ở bước này chỉ chạy **một** instance nên chưa thấy; Task 23 phơi bày và sửa.

```bash run cwd=gateway match="Tests:.*passed" timeout=300
npx jest src/realtime && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(gateway): add message:send + Redis pub/sub message:new broadcast"
```

---

# Phần D — Reverse proxy, ráp module, web

## Task 20: `ProxyController` — reverse proxy "ngu" cho `/auth/*` và `/rooms*`

**Mục tiêu.** Gateway chuyển tiếp mọi request `/auth/*` tới auth-service và `/rooms`, `/rooms/*` tới chat-service, rồi trả nguyên **status + body** về cho client. **Vì sao ở lúc này:** phần WebSocket đã đủ; còn lại là "một điểm vào" cho REST để web chỉ cần biết một địa chỉ.

**File:** Tạo `gateway/src/proxy/proxy.controller.ts`, `gateway/src/proxy/proxy.controller.spec.ts`.

**Hợp đồng tạo ra:**
- `/auth/*` → `AUTH_SERVICE_URL` (mặc định `http://localhost:3010`); `/rooms` và `/rooms/*` → `CHAT_SERVICE_URL` (mặc định `http://localhost:3000`). Mọi phương thức HTTP (`@All`).
- Chuyển tiếp **đúng một header**: `Authorization` (nếu có). Mã trạng thái và body của dịch vụ đích được trả lại nguyên (kể cả 4xx/5xx).
- **Không** xác thực, không biến đổi nghiệp vụ ("proxy ngu"): auth-service và chat-service tự kiểm JWT như trước.
- `/internal/*` **không được** proxy (ngoài hai tiền tố trên).

**Vì sao "ngu" mà không xác thực ở gateway?** Nếu gateway xác thực thì logic quyền bị tách làm hai chỗ (gateway và service) và mỗi thay đổi quy tắc phải sửa cả hai. Để service đích tự xác thực giữ **một nguồn sự thật**; gateway chỉ làm "ống dẫn". Hệ quả bảo mật hay: vì chỉ `Authorization` được chuyển tiếp, một client **không thể** nhồi `X-Internal-Secret`/`X-Internal-User-Id` qua gateway để giả làm "nội bộ" — hai header đó bị bỏ giữa đường.

### ⚠ Lỗi: hai decorator `@All` chồng lên một method — `/rooms` trả 404 âm thầm

- **Triệu chứng.** `GET /rooms` (danh sách phòng, **không** có phần đuôi) qua gateway trả `404 Cannot GET /rooms`, trong khi `/rooms/<id>/messages` chạy bình thường. Test của plan cũ không phát hiện vì chỉ gọi `/rooms/some-room/messages`; lỗi chỉ hiện khi web mở trang `/chat` (gọi `GET /rooms`).
- **Nguyên nhân gốc.** Plan cũ viết
  ```typescript
  @All('rooms')
  @All('rooms/*')
  proxyRooms(@Req() req: Request, @Res() res: Response) {
    return this.forward(req, res, process.env.CHAT_SERVICE_URL ?? 'http://localhost:3000');
  }
  ```
  Mỗi `@All(path)` ghi metadata `path` của method — decorator thứ hai **ghi đè** cái thứ nhất, nên chỉ `rooms/*` còn lại; đường `rooms` (không đuôi) không bao giờ được đăng ký. Không có lỗi biên dịch hay cảnh báo nào. (Đây là kết luận từ việc so plan cũ với commit thật — commit dùng dạng mảng — và từ thí nghiệm bên dưới, không phải từ ghi chú của tác giả.)
- **Các phương án.**
  - **A. Một decorator nhận mảng đường dẫn:** `@All(['rooms', 'rooms/*'])`. Nest hỗ trợ sẵn; một method, hai đường; không thêm code.
  - **B. Hai method riêng** (`proxyRoomsRoot`, `proxyRoomsWildcard`) cùng gọi `forward`. Rõ ràng, nhưng lặp.
  - **C. Một pattern duy nhất** (`rooms{/*path}` / regex). Gọn, nhưng cú pháp pattern phụ thuộc phiên bản Express/`path-to-regexp` — dễ vỡ khi nâng cấp.
- **Chọn gì & vì sao.** **A**: ít code nhất, ý đồ lộ rõ ("hai đường này đều thuộc method này"), không phụ thuộc cú pháp pattern.
- **Cách sửa.** Dùng dạng mảng ở code bên dưới.
- **Cách kiểm chứng.** Thí nghiệm dưới đây gọi hai decorator **như hàm** rồi in metadata `path` mà Nest sẽ đọc — dạng chồng chỉ giữ `rooms/*`, dạng mảng giữ cả hai. (Hộp này chỉ là minh hoạ, không tạo file trong repo.)

```bash run cwd=gateway match='stacked="rooms/\*" array=\["rooms","rooms/\*"\]'
node -e "
require('reflect-metadata');
const { All } = require('@nestjs/common');
const stacked = { value: function () {} };
All('rooms')({}, 'm', stacked);
All('rooms/*')({}, 'm', stacked);
const array = { value: function () {} };
All(['rooms', 'rooms/*'])({}, 'm', array);
console.log('stacked=' + JSON.stringify(Reflect.getMetadata('path', stacked.value)) + ' array=' + JSON.stringify(Reflect.getMetadata('path', array.value)));
"
```

> Test của task này (bản trong git) **vẫn không** kiểm `GET /rooms` trần — nó chỉ kiểm `/rooms/some-room/messages`. Ta giữ nguyên spec để cây file khớp commit cuối; thí nghiệm ở trên và smoke test (Task 26, bước gọi `GET /rooms` qua gateway) mới là bằng chứng cho đường `rooms` trần.

### Bước 1 — Viết test trước (RED)

Hai backend giả (server HTTP thật) đóng vai auth-service và chat-service: test kiểm (1) `/auth/login` được chuyển tới backend auth, trả đúng body/status, **và** header `Authorization` được giữ; (2) `/rooms/some-room/messages` được chuyển tới backend chat, backend trả `403` thì client nhận `403` + body y nguyên (proxy không "làm đẹp" lỗi).

**Tạo file** `gateway/src/proxy/proxy.controller.spec.ts`:

```typescript file=gateway/src/proxy/proxy.controller.spec.ts
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { HttpModule } from '@nestjs/axios';
import { AddressInfo } from 'net';
import { createServer, Server as HttpServer } from 'http';
import { ProxyController } from './proxy.controller';

interface FakeBackend {
  url: string;
  lastAuth?: string;
  server: HttpServer;
}

function startFakeBackend(statusCode: number, body: unknown): Promise<FakeBackend> {
  const backend: FakeBackend = { url: '', server: null as unknown as HttpServer };
  const server = createServer((req, res) => {
    backend.lastAuth = req.headers.authorization;
    res.statusCode = statusCode;
    res.setHeader('Content-Type', 'application/json');
    res.end(JSON.stringify(body));
  });
  backend.server = server;
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const port = (server.address() as AddressInfo).port;
      backend.url = `http://127.0.0.1:${port}`;
      resolve(backend);
    });
  });
}

describe('ProxyController', () => {
  let app: INestApplication;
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
      controllers: [ProxyController],
    }).compile();

    app = moduleRef.createNestApplication();
    await app.listen(0);
    baseUrl = `http://localhost:${(app.getHttpServer().address() as AddressInfo).port}`;
  });

  afterAll(async () => {
    await app.close();
    await new Promise((r) => authBackend.server.close(r));
    await new Promise((r) => chatBackend.server.close(r));
  });

  it('forwards /auth/* to AUTH_SERVICE_URL and returns its body/status', async () => {
    const res = await fetch(`${baseUrl}/auth/login`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: 'Bearer abc' },
      body: JSON.stringify({ email: 'a@b.com', password: 'x' }),
    });

    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ ok: 'from-auth' });
    expect(authBackend.lastAuth).toBe('Bearer abc');
  });

  it('forwards /rooms* to CHAT_SERVICE_URL, preserving a non-2xx status and body', async () => {
    const res = await fetch(`${baseUrl}/rooms/some-room/messages`, {
      headers: { Authorization: 'Bearer xyz' },
    });

    expect(res.status).toBe(403);
    expect(await res.json()).toEqual({ message: 'Not a member of this room' });
    expect(chatBackend.lastAuth).toBe('Bearer xyz');
  });
});
```

```bash run cwd=gateway expect=fail match="Cannot find module './proxy.controller'"
npx jest src/proxy
```

### Bước 2 — Viết controller (GREEN)

**Tạo file** `gateway/src/proxy/proxy.controller.ts`:

```typescript file=gateway/src/proxy/proxy.controller.ts
import { All, Controller, Req, Res } from '@nestjs/common';
import { HttpService } from '@nestjs/axios';
import { Request, Response } from 'express';
import { firstValueFrom } from 'rxjs';
import { AxiosRequestConfig } from 'axios';

@Controller()
export class ProxyController {
  constructor(private readonly http: HttpService) {}

  @All('auth/*')
  proxyAuth(@Req() req: Request, @Res() res: Response) {
    return this.forward(req, res, process.env.AUTH_SERVICE_URL ?? 'http://localhost:3010');
  }

  @All(['rooms', 'rooms/*'])
  proxyRooms(@Req() req: Request, @Res() res: Response) {
    return this.forward(req, res, process.env.CHAT_SERVICE_URL ?? 'http://localhost:3000');
  }

  private async forward(req: Request, res: Response, target: string): Promise<void> {
    const config: AxiosRequestConfig = {
      method: req.method,
      url: `${target}${req.originalUrl}`,
      data: req.body,
      headers: req.headers.authorization ? { authorization: req.headers.authorization } : {},
      validateStatus: () => true,
    };
    const response = await firstValueFrom(this.http.request(config));
    res.status(response.status).json(response.data);
  }
}
```

1. *Nghĩa là gì:* `forward` dựng một request axios tới `<đích><originalUrl>` (giữ cả query string), cùng phương thức, cùng body (`req.body` đã được Nest parse JSON), chỉ kèm `authorization`. `validateStatus: () => true` bảo axios **không ném lỗi** với 4xx/5xx — ta muốn chuyển chúng nguyên vẹn. Rồi `res.status(...).json(...)`.
2. *Vì sao cần:* web (và bất kỳ client nào) chỉ cần nói chuyện với một địa chỉ; sau này thêm rate limit/log/CORS tập trung ở đây mà không đụng service.
3. *Vì sao chọn cách này:* dùng `@nestjs/axios` + `firstValueFrom` (axios trả Observable) thay vì thư viện proxy tổng quát (`http-proxy-middleware`) vì nhu cầu hẹp — hai tiền tố, một header — và muốn kiểm soát chính xác header nào đi qua. Đánh đổi: đáp luôn bằng JSON (`res.json`), nên phản hồi không-phải-JSON của service đích sẽ bị bọc lại (ghi ở "Giới hạn đã biết").
4. *Hoạt động thế nào:* `@All('auth/*')` và `@All(['rooms','rooms/*'])` bắt mọi phương thức; handler gọi `forward(req, res, <env URL>)`. Biến môi trường được đọc **mỗi request** (không đọc lúc khởi tạo) để test đổi URL giữa các case.

```bash run cwd=gateway match="Tests:.*2 passed" timeout=300
npx jest src/proxy && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(gateway): add dumb reverse-proxy for /auth/* and /rooms*"
```

---

## Task 21: Ráp `AppModule` + `main.ts`, và biến môi trường

**Mục tiêu.** Đăng ký mọi thứ vào `AppModule` của gateway (Redis, HTTP client, Passport, Auth, hai controller, các service) và gắn `RedisIoAdapter` vào `main.ts` để Socket.IO chạy đa-instance. Thêm file `.env` cho dev. **Vì sao ở lúc này:** mọi mảnh (Task 11–20) đã có test riêng; giờ ghép lại thành app chạy được.

**File:** Sửa `gateway/src/app.module.ts`, `gateway/src/main.ts`; tạo `gateway/.env`.

**Hợp đồng tạo ra — biến môi trường của gateway:**

| Biến | Mặc định (nếu thiếu) | Ý nghĩa |
|---|---|---|
| `PORT` | `3020` | cổng HTTP + WebSocket |
| `REDIS_URL` | `redis://localhost:6379` | Redis dùng cho ticket, presence, pub/sub, adapter |
| `AUTH_JWKS_URL` | `http://localhost:3010/.well-known/jwks.json` | nơi lấy public key |
| `JWT_ISSUER` / `JWT_AUDIENCE` | `auth-service` / `realtime-chat` | claim bắt buộc |
| `AUTH_SERVICE_URL` | `http://localhost:3010` | đích của `/auth/*` |
| `CHAT_SERVICE_URL` | `http://localhost:3000` | đích của `/rooms*` và API nội bộ |
| `INTERNAL_SECRET` | *(rỗng — **bắt buộc đặt**)* | secret dùng chung với chat-service |

**`INTERNAL_SECRET` phải giống hệt ở hai bên.** Chat-service đọc nó từ `.env` ở thư mục gốc (Nest `ConfigModule`); gateway đọc từ `gateway/.env`. Nếu **thiếu ở chat-service** thì (nhờ Task 4) mọi request nội bộ bị `401` — an toàn nhưng gateway không làm được gì; nếu **khác nhau** cũng `401`. Sinh một secret ngẫu nhiên:

```bash
node -e "console.log(require('crypto').randomBytes(32).toString('hex'))"
```

và thêm **cùng một giá trị** vào hai nơi: dòng `INTERNAL_SECRET="<giá trị>"` ở `.env` của chat-service (thư mục gốc, nối thêm vào file đang có — **đừng ghi đè**) và trong `gateway/.env` dưới đây.

### Bước 1 — Ráp module

**Sửa file** `gateway/src/app.module.ts`:

```edit file=gateway/src/app.module.ts
<<<<<<< SEARCH
import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';

@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true })],
})
export class AppModule {}
=======
import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { HttpModule } from '@nestjs/axios';
import { PassportModule } from '@nestjs/passport';
import { RedisModule } from './redis/redis.module';
import { AuthModule } from './auth/auth.module';
import { ProxyController } from './proxy/proxy.controller';
import { WsTicketController } from './realtime/ws-ticket.controller';
import { WsTicketService } from './realtime/ws-ticket.service';
import { EventsGateway } from './realtime/events.gateway';
import { MessageSubscriberService } from './realtime/message-subscriber.service';
import { InternalChatClient } from './realtime/internal-chat.client';
import {
  DEFAULT_PRESENCE_OPTIONS,
  PRESENCE_OPTIONS,
  PresenceService,
} from './realtime/presence.service';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true }),
    RedisModule,
    HttpModule,
    PassportModule,
    AuthModule,
  ],
  controllers: [ProxyController, WsTicketController],
  providers: [
    WsTicketService,
    EventsGateway,
    MessageSubscriberService,
    InternalChatClient,
    PresenceService,
    { provide: PRESENCE_OPTIONS, useValue: DEFAULT_PRESENCE_OPTIONS },
  ],
})
export class AppModule {}
>>>>>>> REPLACE
```

**Sửa file** `gateway/src/main.ts`:

```edit file=gateway/src/main.ts
<<<<<<< SEARCH
import { NestFactory } from '@nestjs/core';
import { ValidationPipe } from '@nestjs/common';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
  app.enableShutdownHooks();
  await app.listen(process.env.PORT ?? 3020);
}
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
  app.enableShutdownHooks();
  await app.listen(process.env.PORT ?? 3020);
}
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* `app.module.ts` liệt kê: `RedisModule` (token `REDIS`), `HttpModule` (axios cho proxy), `PassportModule` + `AuthModule` (xác minh JWT), hai controller (`ProxyController`, `WsTicketController`) và các provider (`WsTicketService`, `EventsGateway`, `MessageSubscriberService`, `InternalChatClient`, `PresenceService`, `PRESENCE_OPTIONS`). `main.ts` thêm `useWebSocketAdapter(new RedisIoAdapter(...))`.
2. *Vì sao cần:* từng mảnh đã có test riêng với module riêng; chưa có gì chứng minh chúng **ghép được** cho tới khi ta dựng app thật.
3. *Vì sao chọn cách này:* `PRESENCE_OPTIONS` được cấp bằng `useValue: DEFAULT_PRESENCE_OPTIONS` để test có thể ghi đè (TTL 1 giây) còn production dùng 60 giây/20 giây. Gắn adapter **trong `main.ts`** (không phải module) vì `useWebSocketAdapter` là API của `app`, chạy trước `listen`.
4. *Hoạt động thế nào:* `app.get(REDIS)` lấy client chung từ DI; adapter `duplicate()` ra hai connection pub/sub riêng.

### Bước 2 — File `.env` cho dev

`gateway/.env` (git bỏ qua). Giá trị `INTERNAL_SECRET` dưới đây chỉ để chạy trên máy dev — thay bằng giá trị ngẫu nhiên của bạn và dùng **cùng** giá trị ở chat-service:

**Tạo file** `gateway/.env`:

```text file=gateway/.env
PORT=3020
REDIS_URL="redis://localhost:6379"
AUTH_JWKS_URL="http://localhost:3010/.well-known/jwks.json"
JWT_ISSUER="auth-service"
JWT_AUDIENCE="realtime-chat"
AUTH_SERVICE_URL="http://localhost:3010"
CHAT_SERVICE_URL="http://localhost:3000"
INTERNAL_SECRET="dev-internal-secret-change-me"
```

### Bước 3 — Biên dịch và khởi động thử

```bash run cwd=gateway match="build ok"
npx tsc --noEmit && npm run build && echo "build ok"
```

Khởi động thử gateway **thật** (cần Redis đang chạy) để bắt lỗi DI mà `tsc` không thấy (ví dụ thiếu provider). Lệnh dưới bật server nền, chờ cổng mở, gọi `POST /ws-ticket` không token (phải `401`) và `GET /internal/users/x/room-ids` (phải `404` — gateway **không** proxy đường nội bộ), rồi tắt server.

```bash run cwd=gateway timeout=120 match="gateway boot ok"
PORT=3020 INTERNAL_SECRET=x REDIS_URL=redis://localhost:6379/1 node dist/main.js > /tmp/gateway-boot.log 2>&1 &
GW=$!
trap 'kill $GW 2>/dev/null || true; wait $GW 2>/dev/null || true' EXIT
for i in $(seq 1 40); do
  curl -s -o /dev/null http://localhost:3020/ws-ticket -X POST && break
  sleep 0.5
done
test "$(curl -s -o /dev/null -w '%{http_code}' -X POST http://localhost:3020/ws-ticket)" = 401
test "$(curl -s -o /dev/null -w '%{http_code}' http://localhost:3020/internal/users/x/room-ids)" = 404
echo "gateway boot ok"
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "feat(gateway): wire full AppModule, Redis Socket.IO adapter, shutdown hooks"
```

---

## Task 22: Web chỉ biết một địa chỉ — `GATEWAY_URL`

**Mục tiêu.** Toàn bộ web (Next.js, đóng vai BFF + trình duyệt) gọi REST **và** mở WebSocket tới gateway; xoá `AUTH_URL`/`NEST_URL`. **Vì sao ở lúc này:** gateway đã chạy được và proxy `/auth/*`, `/rooms*`, phát `/ws-ticket` và WebSocket — web chuyển sang dùng nó mà không mất tính năng nào.

**File:** Tạo `web/lib/gateway.ts`; sửa `web/lib/nest-fetch.ts`, `web/middleware.ts`, `web/app/api/login/route.ts`, `web/app/api/register/route.ts`, `web/app/chat/page.tsx`, `web/app/chat/chat-client.tsx`; xoá `web/lib/auth.ts`, `web/lib/nest.ts`.

**Hợp đồng tạo ra:** `GATEWAY_URL` (server-side, mặc định `http://localhost:3020`) và `NEXT_PUBLIC_GATEWAY_URL` (trình duyệt, cho Socket.IO, mặc định `http://localhost:3020`). Không còn `AUTH_URL`, `NEST_URL`, `NEXT_PUBLIC_NEST_URL`.

> Lưu ý Next.js: biến `NEXT_PUBLIC_*` được **nhúng vào bundle lúc build**; đổi giá trị thì phải build lại web.

### Bước 1 — Một module địa chỉ duy nhất

**Tạo file** `web/lib/gateway.ts`:

```typescript file=web/lib/gateway.ts
export const GATEWAY_URL = process.env.GATEWAY_URL ?? 'http://localhost:3020';
```

### Bước 2 — Thay mọi chỗ dùng địa chỉ cũ

**Sửa file** `web/lib/nest-fetch.ts`:

```edit file=web/lib/nest-fetch.ts
<<<<<<< SEARCH
import { cookies } from 'next/headers';
import { NEST_URL } from './nest';
import { AUTH_URL } from './auth';

// nestFetch is only ever called from inside Next.js Route Handlers
// (web/app/api/.../route.ts), where cookies() from next/headers is writable:
=======
import { cookies } from 'next/headers';
import { GATEWAY_URL } from './gateway';

// nestFetch is only ever called from inside Next.js Route Handlers
// (web/app/api/.../route.ts), where cookies() from next/headers is writable:
>>>>>>> REPLACE
<<<<<<< SEARCH
  const refreshToken = cookieStore.get('refresh_token')?.value;

  const doFetch = (token?: string) =>
    fetch(`${NEST_URL}${path}`, {
      ...init,
      headers: { ...init.headers, Authorization: `Bearer ${token ?? ''}` },
    });
=======
  const refreshToken = cookieStore.get('refresh_token')?.value;

  const doFetch = (token?: string) =>
    fetch(`${GATEWAY_URL}${path}`, {
      ...init,
      headers: { ...init.headers, Authorization: `Bearer ${token ?? ''}` },
    });
>>>>>>> REPLACE
<<<<<<< SEARCH
  let response = await doFetch(accessToken);

  if (response.status === 401 && refreshToken) {
    const refreshRes = await fetch(`${AUTH_URL}/auth/refresh`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ refreshToken }),
=======
  let response = await doFetch(accessToken);

  if (response.status === 401 && refreshToken) {
    const refreshRes = await fetch(`${GATEWAY_URL}/auth/refresh`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ refreshToken }),
>>>>>>> REPLACE
```

**Sửa file** `web/middleware.ts`:

```edit file=web/middleware.ts
<<<<<<< SEARCH
import { NextRequest, NextResponse } from 'next/server';
import { AUTH_URL } from './lib/auth';

// Protects routes that render via a Server Component reading cookies()
// directly (e.g. app/chat/page.tsx). Server Components cannot write cookies
=======
import { NextRequest, NextResponse } from 'next/server';
import { GATEWAY_URL } from './lib/gateway';

// Protects routes that render via a Server Component reading cookies()
// directly (e.g. app/chat/page.tsx). Server Components cannot write cookies
>>>>>>> REPLACE
<<<<<<< SEARCH
    return NextResponse.next();
  }

  const refreshRes = await fetch(`${AUTH_URL}/auth/refresh`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ refreshToken }),
=======
    return NextResponse.next();
  }

  const refreshRes = await fetch(`${GATEWAY_URL}/auth/refresh`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ refreshToken }),
>>>>>>> REPLACE
```

**Sửa file** `web/app/api/login/route.ts`:

```edit file=web/app/api/login/route.ts
<<<<<<< SEARCH
import { NextRequest, NextResponse } from 'next/server';
import { AUTH_URL } from '../../../lib/auth';

export async function POST(request: NextRequest) {
  const body = await request.json();
  const nestResponse = await fetch(`${AUTH_URL}/auth/login`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
=======
import { NextRequest, NextResponse } from 'next/server';
import { GATEWAY_URL } from '../../../lib/gateway';

export async function POST(request: NextRequest) {
  const body = await request.json();
  const nestResponse = await fetch(`${GATEWAY_URL}/auth/login`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
>>>>>>> REPLACE
```

**Sửa file** `web/app/api/register/route.ts`:

```edit file=web/app/api/register/route.ts
<<<<<<< SEARCH
import { NextRequest, NextResponse } from 'next/server';
import { AUTH_URL } from '../../../lib/auth';

export async function POST(request: NextRequest) {
  const body = await request.json();
  const nestResponse = await fetch(`${AUTH_URL}/auth/register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
=======
import { NextRequest, NextResponse } from 'next/server';
import { GATEWAY_URL } from '../../../lib/gateway';

export async function POST(request: NextRequest) {
  const body = await request.json();
  const nestResponse = await fetch(`${GATEWAY_URL}/auth/register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
>>>>>>> REPLACE
```

**Sửa file** `web/app/chat/page.tsx`:

```edit file=web/app/chat/page.tsx
<<<<<<< SEARCH
import { cookies } from 'next/headers';
import { redirect } from 'next/navigation';
import { NEST_URL } from '../../lib/nest';
import { ChatClient } from './chat-client';

interface Room {
=======
import { cookies } from 'next/headers';
import { redirect } from 'next/navigation';
import { GATEWAY_URL } from '../../lib/gateway';
import { ChatClient } from './chat-client';

interface Room {
>>>>>>> REPLACE
<<<<<<< SEARCH
    redirect('/login');
  }

  const res = await fetch(`${NEST_URL}/rooms`, {
    headers: { Authorization: `Bearer ${accessToken}` },
    cache: 'no-store',
  });
=======
    redirect('/login');
  }

  const res = await fetch(`${GATEWAY_URL}/rooms`, {
    headers: { Authorization: `Bearer ${accessToken}` },
    cache: 'no-store',
  });
>>>>>>> REPLACE
```

**Sửa file** `web/app/chat/chat-client.tsx`:

```edit file=web/app/chat/chat-client.tsx
<<<<<<< SEARCH
    // callback below. There's no async gap before the socket exists, so a
    // fast unmount is handled entirely by calling socket.disconnect() in the
    // cleanup below, which is safe to call regardless of connection state.
    const socket = io(process.env.NEXT_PUBLIC_NEST_URL ?? 'http://localhost:3000', {
      transports: ['websocket'], // no sticky sessions needed behind a load balancer
      auth: (cb) => {
        fetch('/api/ws-ticket')
=======
    // callback below. There's no async gap before the socket exists, so a
    // fast unmount is handled entirely by calling socket.disconnect() in the
    // cleanup below, which is safe to call regardless of connection state.
    const socket = io(process.env.NEXT_PUBLIC_GATEWAY_URL ?? 'http://localhost:3020', {
      transports: ['websocket'], // no sticky sessions needed behind a load balancer
      auth: (cb) => {
        fetch('/api/ws-ticket')
>>>>>>> REPLACE
```

```delete
web/lib/auth.ts
web/lib/nest.ts
```

1. *Nghĩa là gì:* mọi `fetch` của BFF đi tới `${GATEWAY_URL}/…`; việc đổi token khi hết hạn (`/auth/refresh`) cũng qua gateway; Socket.IO trong trình duyệt nối `NEXT_PUBLIC_GATEWAY_URL`.
2. *Vì sao cần:* trước phase này web phải biết 3 địa chỉ (auth, chat, và chat cho WebSocket); thêm một service là sửa web.
3. *Vì sao chọn cách này:* giữ nguyên các route BFF (`/api/...`) và `nestFetch` — chỉ đổi *đích* — để thay đổi nhỏ và dễ rollback. Không đổi hợp đồng giữa trình duyệt và BFF.
4. *Hoạt động thế nào:* ví dụ đăng nhập: trình duyệt → `POST /api/login` (Next) → `POST ${GATEWAY_URL}/auth/login` → gateway chuyển tới auth-service → trả token → BFF đặt cookie. Chat: trình duyệt xin ticket qua `/api/ws-ticket` → gateway `POST /ws-ticket` → rồi mở WebSocket thẳng tới gateway.

### Bước 3 — Kiểm tra

```bash run cwd=web match="web typecheck ok" timeout=300
npx tsc --noEmit
if grep -rn "AUTH_URL\|NEST_URL\|lib/nest'\|lib/auth'" app lib middleware.ts; then echo "stale reference to the old URLs"; exit 1; fi
echo "web typecheck ok"
```

(Khối `if grep …` bảo đảm không còn tham chiếu nào tới địa chỉ cũ; `typecheck` đã bắt phần import hỏng.)

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "feat(web): route everything through a single GATEWAY_URL"
```

---

# Phần E — Củng cố sau review (ba lỗi chỉ lộ khi chạy thật hoặc khi đọc kỹ)

Ba task sau đây là các bước **người làm đi trước đã phải thêm** sau khi code "xanh": một lỗi hành vi chỉ lộ ra khi có **hai** gateway, một lỗi treo client khi chat-service chết, và một lỗ hổng bảo mật. Plan cũ không có chúng — nên ai làm theo plan cũ sẽ ra một gateway chạy được ở demo nhưng sai khi triển khai.

## Task 23: Mỗi gateway chỉ phát cho socket **của chính nó** (`server.local`) — hết tin tới hai lần

**Mục tiêu.** Khi chạy N instance gateway, mỗi client nhận **đúng một** bản `message:new` cho mỗi tin, không phải N bản. **Vì sao ở lúc này:** `MessageSubscriberService` (Task 19) và `RedisIoAdapter` (Task 11, gắn vào app ở Task 21) đã có; lỗi chỉ xuất hiện khi hai thứ này **cùng chạy trên nhiều instance** — thứ mà test một-instance của Task 19 không thể thấy.

**File:** Tạo `gateway/src/realtime/message-subscriber.multi-instance.spec.ts`; sửa `gateway/src/realtime/message-subscriber.service.ts`.

**Hợp đồng:** với `chat:message:new` được publish **một** lần, mỗi socket trong phòng — ở bất kỳ instance nào — nhận `message:new` **đúng một** lần.

### ⚠ Lỗi: mọi instance đều `emit` qua Redis adapter ⇒ mỗi client nhận N bản

- **Triệu chứng.** Chạy hai gateway; client A kết nối instance 1, client B kết nối instance 2, cả hai vào cùng phòng. Gửi *một* tin ⇒ **mỗi client nhận `message:new` hai lần** (cùng nội dung, cùng id). Với N instance: N lần. Không có lỗi nào trong log. Trong test hồi quy: `Expected length: 1`, `Received length: 2`.
- **Nguyên nhân gốc.** Hai cơ chế "phát tin tới mọi instance" chạy **chồng nhau**:
  1. *Redis pub/sub của ta:* chat-service `PUBLISH` một lần, **mọi** instance đều `SUBSCRIBE` nên *mỗi instance* tự phát `message:new` tới phòng.
  2. *Redis adapter của Socket.IO:* `server.to(room).emit()` **không chỉ** phát cho socket cục bộ mà còn `PUBLISH` lệnh đó cho **mọi instance khác** để chúng phát cho socket của họ.

  Instance 1 phát: socket cục bộ của nó nhận (1) **và** adapter báo instance 2 phát cho socket của 2. Instance 2 cũng nhận pub/sub của ta nên tự phát (2): socket của 2 nhận **lần nữa**. Tổng: mỗi socket nhận 2 lần. Tức là tin được "fan-out" hai lần, bằng hai đường độc lập.
- **Các phương án.**
  - **A. Subscriber chỉ phát cho socket cục bộ: `server.local.to(room).emit(...)`.** Vì *mọi* instance đã tự nhận pub/sub, mỗi instance chỉ cần phục vụ socket của chính nó; adapter không cần (và không được) lan thêm. Đổi đúng một từ khoá.
  - **B. Chỉ một instance subscribe** (bầu leader) rồi để adapter fan-out. Mong manh: phải bầu/bầu lại leader, nếu leader chết thì tin mất cho tới khi có leader mới.
  - **C. Bỏ subscriber riêng; để chat-service dùng `@socket.io/redis-emitter` phát thẳng vào kênh của adapter.** Hết trùng, nhưng chat-service **phải biết định dạng nội bộ** của Socket.IO adapter và buộc dính vào Socket.IO — đi ngược mục tiêu tách chat-service khỏi lớp realtime.
  - **D. Khử trùng ở client theo `message.id`.** Che triệu chứng chứ không sửa nguyên nhân; vẫn tốn băng thông N lần và mọi client đều phải làm.
- **Chọn gì & vì sao.** **A**: một thay đổi nhỏ, không thêm thành phần, giữ chat-service ngây thơ về Socket.IO. Nó đúng vì pub/sub của ta **đã là cơ chế phân phối đa-instance** cho `message:new`; adapter vẫn cần cho những chỗ *không có* pub/sub riêng (ví dụ `presence:update` ở Task 17 dùng `server.to()` đúng vì nó không có kênh pub/sub nào khác; và việc `join` phòng để các instance biết socket thuộc phòng nào).
- **Cách sửa.** Thay `this.gateway.server.to(roomId)` bằng `this.gateway.server.local.to(roomId)`.
- **Cách kiểm chứng.** Test hai-instance bên dưới: dựng **hai app đầy đủ**, mỗi app một client Socket.IO vào cùng phòng, publish **một** tin lên Redis, chờ 300 ms rồi khẳng định mỗi client nhận đúng một lần. (Ngưỡng 300 ms: đủ để cả hai subscriber *và* adapter kịp phát; nếu bản lỗi còn thì bản thứ hai chắc chắn đã tới trong khoảng đó. Test có `sleep(100)` đợi lệnh `join` lan qua adapter.)

### Bước 1 — Viết test hồi quy trước (RED)

**Tạo file** `gateway/src/realtime/message-subscriber.multi-instance.spec.ts`:

```typescript file=gateway/src/realtime/message-subscriber.multi-instance.spec.ts
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { io, Socket as ClientSocket } from 'socket.io-client';
import { RedisModule } from '../redis/redis.module';
import { REDIS } from '../redis/redis.constants';
import { RedisIoAdapter } from '../redis/redis-io.adapter';
import { EventsGateway } from './events.gateway';
import { WsTicketService } from './ws-ticket.service';
import { PRESENCE_OPTIONS, DEFAULT_PRESENCE_OPTIONS, PresenceService } from './presence.service';
import { InternalChatClient } from './internal-chat.client';
import { MessageSubscriberService } from './message-subscriber.service';
import { startChatStub, ChatStub } from '../../test/chat-stub';
import { sleep } from '../../test/helpers';

interface Instance {
  app: INestApplication;
  redis: Redis;
  wsTicketService: WsTicketService;
  url: string;
}

async function boot(): Promise<Instance> {
  const moduleRef = await Test.createTestingModule({
    imports: [RedisModule],
    providers: [
      EventsGateway,
      WsTicketService,
      PresenceService,
      { provide: PRESENCE_OPTIONS, useValue: DEFAULT_PRESENCE_OPTIONS },
      InternalChatClient,
      MessageSubscriberService,
    ],
  }).compile();

  const app = moduleRef.createNestApplication();
  const redis = app.get<Redis>(REDIS);
  app.useWebSocketAdapter(new RedisIoAdapter(app, redis));
  await app.init();
  await app.listen(0);
  const url = `http://localhost:${(app.getHttpServer().address() as AddressInfo).port}`;
  const wsTicketService = moduleRef.get(WsTicketService);
  return { app, redis, wsTicketService, url };
}

function connectWithTicket(url: string, ticket: string): Promise<ClientSocket> {
  return new Promise((resolve, reject) => {
    const socket = io(url, {
      auth: { ticket },
      transports: ['websocket'],
      reconnection: false,
      forceNew: true,
    });
    socket.on('connect', () => resolve(socket));
    socket.on('connect_error', reject);
  });
}

describe('MessageSubscriberService (multi-instance)', () => {
  let stub: ChatStub;
  let instanceA: Instance;
  let instanceB: Instance;

  beforeAll(async () => {
    stub = await startChatStub();
    process.env.CHAT_SERVICE_URL = stub.url;
    process.env.INTERNAL_SECRET = 'test-internal-secret';

    instanceA = await boot();
    instanceB = await boot();
  });

  afterAll(async () => {
    await instanceA.app.close();
    await instanceB.app.close();
    await stub.close();
  });

  it('delivers a single chat:message:new publish to each client exactly once, not once per instance', async () => {
    const roomId = randomUUID();
    const userOnA = randomUUID();
    const userOnB = randomUUID();
    stub.setMember(roomId, userOnA, true);
    stub.setMember(roomId, userOnB, true);

    const socketOnA = await connectWithTicket(instanceA.url, await instanceA.wsTicketService.issue(userOnA));
    const socketOnB = await connectWithTicket(instanceB.url, await instanceB.wsTicketService.issue(userOnB));

    await new Promise<void>((resolve) => socketOnA.emit('room:subscribe', { roomId }, () => resolve()));
    await new Promise<void>((resolve) => socketOnB.emit('room:subscribe', { roomId }, () => resolve()));
    await sleep(100); // let the room join propagate through the Redis adapter

    const receivedOnA: unknown[] = [];
    const receivedOnB: unknown[] = [];
    socketOnA.on('message:new', (msg) => receivedOnA.push(msg));
    socketOnB.on('message:new', (msg) => receivedOnB.push(msg));

    const message = {
      id: randomUUID(),
      roomId,
      senderId: randomUUID(),
      content: 'single delivery please',
      createdAt: new Date().toISOString(),
    };
    // Simulates chat-service publishing once after persisting the message.
    await instanceA.redis.publish('chat:message:new', JSON.stringify({ roomId, message }));

    // Give both instances' subscribers and the Redis adapter time to deliver
    // (and, if buggy, to double-deliver).
    await sleep(300);

    expect(receivedOnA).toHaveLength(1);
    expect(receivedOnA[0]).toEqual(message);
    expect(receivedOnB).toHaveLength(1);
    expect(receivedOnB[0]).toEqual(message);

    socketOnA.disconnect();
    socketOnB.disconnect();
  });
});
```

```bash run cwd=gateway expect=fail match="Received length: 2" timeout=300
npx jest src/realtime/message-subscriber.multi-instance --forceExit
```

**Vì sao đỏ.** Với bản Task 19 (`server.to(...)`) mỗi client nhận hai bản: `expect(receivedOnA).toHaveLength(1)` thất bại với `Expected length: 1`, `Received length: 2`.

### Bước 2 — Sửa subscriber (GREEN)

**Sửa file** `gateway/src/realtime/message-subscriber.service.ts`:

```edit file=gateway/src/realtime/message-subscriber.service.ts
<<<<<<< SEARCH
    this.sub.on('message', (_channel: string, raw: string) => {
      try {
        const { roomId, message } = JSON.parse(raw) as ChatMessagePayload;
        this.gateway.server.to(roomId).emit('message:new', message);
      } catch (err) {
        this.logger.error(`failed to handle ${CHANNEL} payload: ${(err as Error).message}`);
      }
=======
    this.sub.on('message', (_channel: string, raw: string) => {
      try {
        const { roomId, message } = JSON.parse(raw) as ChatMessagePayload;
        this.gateway.server.local.to(roomId).emit('message:new', message);
      } catch (err) {
        this.logger.error(`failed to handle ${CHANNEL} payload: ${(err as Error).message}`);
      }
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* `server.local` là chế độ của Socket.IO: lệnh `emit` chỉ áp dụng cho các socket **đang nối với process này**, không đi qua adapter.
2. *Vì sao cần:* xem lỗi ở trên.
3. *Vì sao chọn cách này:* phương án A.
4. *Hoạt động thế nào:* chat-service publish ⇒ *mỗi* instance nhận ⇒ mỗi instance `local.emit` ⇒ socket của instance đó nhận đúng một lần ⇒ tổng cộng mỗi client một lần.

```bash run cwd=gateway match="Tests:.*passed" timeout=300
npx jest src/realtime && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix(gateway): emit message:new locally to avoid cross-instance duplicate delivery"
```

---

## Task 24: Handler WebSocket luôn trả ack, và lỗi chat-service được báo rõ ràng

**Mục tiêu.** Dù chat-service chết, chậm, hay trả lỗi, client WebSocket **luôn nhận được ack** (không treo) và gateway không hiểu nhầm lỗi thành "không phải thành viên". **Vì sao ở lúc này:** `InternalChatClient` (Task 16) và hai handler (Task 18–19) đã có; hộp lỗi này chỉ rõ khi gọi chúng trong điều kiện *không lý tưởng*.

**File:** Tạo `gateway/src/realtime/events.gateway.unreachable-chat-service.spec.ts`; sửa `gateway/src/realtime/internal-chat.client.ts`, `gateway/src/realtime/internal-chat.client.spec.ts`, `gateway/src/realtime/events.gateway.ts`.

**Hợp đồng:**
- `checkMembership`/`listRoomIds` **ném** `Error('<tên hàm> failed: chat-service responded <status>')` khi chat-service trả non-2xx; mọi `fetch` nội bộ có **timeout 5 giây** (`AbortSignal.timeout`).
- `room:subscribe`/`message:send` **luôn** ack: khi có lỗi hạ tầng ack `{ success: false, error: 'Service unavailable' }` (chi tiết chỉ ghi log, không lộ ra client).

### ⚠ Lỗi (ba triệu chứng cùng một gốc): "tin cậy" phản hồi của service khác

**Lỗi 24a — client treo mãi khi chat-service không với tới được.**
- **Triệu chứng.** Tắt chat-service rồi gửi `room:subscribe` hoặc `message:send` từ client: **callback ack không bao giờ được gọi**; giao diện đứng im. Trong log gateway có exception chưa xử lý. Trong test: `Exceeded timeout of 15000 ms`.
- **Nguyên nhân gốc.** `fetch` tới chat-service bị `ECONNREFUSED` ⇒ promise reject ⇒ handler `async` ném lỗi. Nest bắt exception của handler WebSocket và phát một sự kiện `exception` riêng, **nhưng không gọi ack** của client. Client truyền callback vào `emit` thì mãi mãi chờ.
- **Các phương án.** **A.** `try/catch` trong từng handler, ack `{ success: false, error: 'Service unavailable' }`. Đơn giản, rõ ràng; hơi lặp. **B.** Một `ExceptionFilter` WebSocket chung bắt mọi exception và gọi ack. Không lặp, nhưng filter của Nest WS khó với tới callback ack (không có sẵn API) nên phải tự lấy ack từ đối số cuối của handler — mong manh. **C.** Client tự đặt timeout (`socket.timeout(5000).emit(...)`). Cần thiết như một lớp phòng thủ nữa nhưng **không** thay được việc server trả lời: mọi client khác (mobile, CLI) đều phải nhớ làm.
- **Chọn gì & vì sao.** **A**: tường minh, không phụ thuộc nội bộ framework. C vẫn nên có ở client (ngoài phạm vi). Thông điệp lỗi cố ý **chung chung** (`Service unavailable`) để không lộ địa chỉ/chi tiết nội bộ cho client; chi tiết nằm trong log.

**Lỗi 24b — HTTP 401/500 từ chat-service bị đọc thành câu trả lời hợp lệ.**
- **Triệu chứng.** Đặt sai `INTERNAL_SECRET` (hoặc chat-service lỗi 500): mọi `room:subscribe` đều bị ack **"Not a member of this room"** — một thông báo *sai và gây hiểu nhầm*, che mất lỗi cấu hình. Test: `Received promise resolved instead of rejected`.
- **Nguyên nhân gốc.** Bản đầu gọi `res.json()` **không kiểm `res.ok`**. Khi chat-service trả `401` với body `{ "statusCode": 401, "message": "Invalid internal secret" }`, `body.isMember` là `undefined` ⇒ coi như `false` ⇒ "không phải thành viên".
- **Các phương án.** **A.** Kiểm `res.ok`, nếu sai thì `throw` (rồi handler ack `Service unavailable`). **B.** Trả `false`/mảng rỗng khi lỗi (im lặng). Che lỗi — chính là bug. **C.** Thử lại (retry) vài lần. Hữu ích cho lỗi tạm thời nhưng không giải quyết bản chất "đừng đọc lỗi thành dữ liệu"; ngoài phạm vi (ghi ở "Giới hạn").
- **Chọn gì & vì sao.** **A**: phân biệt rõ "câu trả lời *không*" (200 + `isMember: false`) với "không trả lời được" (non-2xx/ném lỗi).

**Lỗi 24c — gateway có thể treo vô hạn nếu chat-service nhận kết nối nhưng không trả lời.**
- **Triệu chứng.** Chat-service bị đơ (deadlock, GC dài…): các handler WebSocket chờ mãi, tích tụ promise đang chờ.
- **Nguyên nhân gốc.** `fetch` mặc định **không có timeout**.
- **Các phương án.** **A.** `AbortSignal.timeout(5000)` cho mỗi `fetch` — dùng sẵn Node ≥ 18, không thêm thư viện. **B.** Dùng axios có `timeout` — thêm phụ thuộc cho client nội bộ vốn dùng `fetch`. **C.** Circuit breaker (ngắt mạch sau nhiều lỗi liên tiếp) — tốt hơn cho tải cao nhưng là hạ tầng lớn, ngoài phạm vi phase.
- **Chọn gì & vì sao.** **A**, 5 giây — đủ rộng cho truy vấn DB bình thường, đủ ngắn để client không chờ lâu. (Timeout không có test riêng: nó cần giả lập server treo; đây là điểm yếu kiểm thử, chấp nhận vì cơ chế là API chuẩn của Node.)

- **Cách sửa (chung).** `internal-chat.client.ts`: thêm `signal: AbortSignal.timeout(...)` và `if (!res.ok) throw ...` cho `checkMembership`/`listRoomIds`. `events.gateway.ts`: `try/catch` trong `room:subscribe` và `message:send`.
- **Cách kiểm chứng.** `internal-chat.client.spec.ts` (hai case non-2xx ném lỗi) và `events.gateway.unreachable-chat-service.spec.ts` (trỏ `CHAT_SERVICE_URL` vào một cổng đã đóng: cả hai handler phải ack `Service unavailable` thay vì treo).

### Bước 1 — Viết test hồi quy trước (RED)

**Sửa file** `gateway/src/realtime/internal-chat.client.spec.ts`:

```edit file=gateway/src/realtime/internal-chat.client.spec.ts
<<<<<<< SEARCH
import { randomUUID } from 'crypto';
import { InternalChatClient } from './internal-chat.client';
import { startChatStub, ChatStub } from '../../test/chat-stub';

describe('InternalChatClient', () => {
  let stub: ChatStub;
  let client: InternalChatClient;
=======
import { randomUUID } from 'crypto';
import { createServer, Server as HttpServer } from 'http';
import { AddressInfo } from 'net';
import { InternalChatClient } from './internal-chat.client';
import { startChatStub, ChatStub } from '../../test/chat-stub';

/** A bare HTTP server that returns a fixed non-2xx status for every request. */
function startFailingServer(status: number): Promise<{ url: string; server: HttpServer }> {
  return new Promise((resolve) => {
    const server = createServer((_req, res) => {
      res.statusCode = status;
      res.end(JSON.stringify({ message: 'boom' }));
    });
    server.listen(0, '127.0.0.1', () => {
      const port = (server.address() as AddressInfo).port;
      resolve({ url: `http://127.0.0.1:${port}`, server });
    });
  });
}

describe('InternalChatClient', () => {
  let stub: ChatStub;
  let client: InternalChatClient;
>>>>>>> REPLACE
<<<<<<< SEARCH

    expect(result).toEqual({ success: false, error: 'Not a member of this room' });
  });
});
=======

    expect(result).toEqual({ success: false, error: 'Not a member of this room' });
  });

  describe('when chat-service responds with a non-2xx status', () => {
    let failing: { url: string; server: HttpServer };
    let failingClient: InternalChatClient;

    beforeAll(async () => {
      failing = await startFailingServer(500);
      process.env.CHAT_SERVICE_URL = failing.url;
      failingClient = new InternalChatClient();
    });

    afterAll(async () => {
      process.env.CHAT_SERVICE_URL = stub.url;
      await new Promise<void>((resolve) => failing.server.close(() => resolve()));
    });

    it('checkMembership throws a clear error instead of treating the body as a valid response', async () => {
      await expect(failingClient.checkMembership(randomUUID(), randomUUID())).rejects.toThrow(
        /chat-service responded 500/,
      );
    });

    it('listRoomIds throws a clear error instead of treating the body as a valid response', async () => {
      await expect(failingClient.listRoomIds(randomUUID())).rejects.toThrow(
        /chat-service responded 500/,
      );
    });
  });
});
>>>>>>> REPLACE
```

**Tạo file** `gateway/src/realtime/events.gateway.unreachable-chat-service.spec.ts`:

```typescript file=gateway/src/realtime/events.gateway.unreachable-chat-service.spec.ts
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
import { io, Socket as ClientSocket } from 'socket.io-client';
import { RedisModule } from '../redis/redis.module';
import { EventsGateway } from './events.gateway';
import { WsTicketService } from './ws-ticket.service';
import { PRESENCE_OPTIONS, DEFAULT_PRESENCE_OPTIONS, PresenceService } from './presence.service';
import { InternalChatClient } from './internal-chat.client';
import { startChatStub } from '../../test/chat-stub';

describe('EventsGateway when chat-service is unreachable', () => {
  let app: INestApplication;
  let wsTicketService: WsTicketService;
  let baseUrl: string;

  beforeAll(async () => {
    // Start then immediately close a stub so CHAT_SERVICE_URL points at a
    // real, previously-listening port that now refuses connections.
    const deadStub = await startChatStub();
    await deadStub.close();

    process.env.CHAT_SERVICE_URL = deadStub.url;
    process.env.INTERNAL_SECRET = 'test-internal-secret';

    const moduleRef = await Test.createTestingModule({
      imports: [RedisModule],
      providers: [
        EventsGateway,
        WsTicketService,
        PresenceService,
        { provide: PRESENCE_OPTIONS, useValue: DEFAULT_PRESENCE_OPTIONS },
        InternalChatClient,
      ],
    }).compile();

    app = moduleRef.createNestApplication();
    await app.listen(0);
    baseUrl = `http://localhost:${(app.getHttpServer().address() as AddressInfo).port}`;
    wsTicketService = moduleRef.get(WsTicketService);
  });

  afterAll(async () => {
    await app.close();
  });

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
  }

  function emitWithAck<T>(socket: ClientSocket, event: string, payload: unknown): Promise<T> {
    return new Promise((resolve) => socket.emit(event, payload, resolve));
  }

  it('acks room:subscribe with an error instead of hanging', async () => {
    const socket = await connectWithTicket(await wsTicketService.issue(randomUUID()));

    const ack = await emitWithAck<{ success: boolean; error?: string }>(socket, 'room:subscribe', {
      roomId: randomUUID(),
    });

    expect(ack.success).toBe(false);
    expect(ack.error).toBe('Service unavailable');
    socket.disconnect();
  });

  it('acks message:send with an error instead of hanging', async () => {
    const socket = await connectWithTicket(await wsTicketService.issue(randomUUID()));

    const ack = await emitWithAck<{ success: boolean; error?: string }>(socket, 'message:send', {
      roomId: randomUUID(),
      content: 'hello',
    });

    expect(ack.success).toBe(false);
    expect(ack.error).toBe('Service unavailable');
    socket.disconnect();
  });
});
```

```bash run cwd=gateway expect=fail match="Received promise resolved instead of rejected" timeout=300
npx jest src/realtime/internal-chat.client --forceExit
```

```bash run cwd=gateway expect=fail match="Exceeded timeout of 15000 ms" timeout=300
npx jest src/realtime/events.gateway.unreachable-chat-service -t "acks room:subscribe" --forceExit
```

**Vì sao đỏ.** (1) `failingClient.checkMembership` không ném mà **trả về `undefined`** (body `{message:'boom'}` không có `isMember`). (2) Không có `try/catch` nên ack không bao giờ được gọi ⇒ treo tới khi Jest hết giờ. Cả hai đỏ đúng với hai lỗi 24b và 24a.

### Bước 2 — Sửa client và handler (GREEN)

**Sửa file** `gateway/src/realtime/internal-chat.client.ts`:

```edit file=gateway/src/realtime/internal-chat.client.ts
<<<<<<< SEARCH
import { Injectable } from '@nestjs/common';

@Injectable()
export class InternalChatClient {
  private get baseUrl(): string {
=======
import { Injectable } from '@nestjs/common';

const INTERNAL_REQUEST_TIMEOUT_MS = 5000;

@Injectable()
export class InternalChatClient {
  private get baseUrl(): string {
>>>>>>> REPLACE
<<<<<<< SEARCH
  async checkMembership(roomId: string, userId: string): Promise<boolean> {
    const res = await fetch(`${this.baseUrl}/internal/rooms/${roomId}/members/${userId}`, {
      headers: { 'x-internal-secret': this.secret },
    });
    const body = (await res.json()) as { isMember: boolean };
    return body.isMember;
  }
=======
  async checkMembership(roomId: string, userId: string): Promise<boolean> {
    const res = await fetch(`${this.baseUrl}/internal/rooms/${roomId}/members/${userId}`, {
      headers: { 'x-internal-secret': this.secret },
      signal: AbortSignal.timeout(INTERNAL_REQUEST_TIMEOUT_MS),
    });
    if (!res.ok) {
      throw new Error(`checkMembership failed: chat-service responded ${res.status}`);
    }
    const body = (await res.json()) as { isMember: boolean };
    return body.isMember;
  }
>>>>>>> REPLACE
<<<<<<< SEARCH
  async listRoomIds(userId: string): Promise<string[]> {
    const res = await fetch(`${this.baseUrl}/internal/users/${userId}/room-ids`, {
      headers: { 'x-internal-secret': this.secret },
    });
    const body = (await res.json()) as { roomIds: string[] };
    return body.roomIds;
  }
=======
  async listRoomIds(userId: string): Promise<string[]> {
    const res = await fetch(`${this.baseUrl}/internal/users/${userId}/room-ids`, {
      headers: { 'x-internal-secret': this.secret },
      signal: AbortSignal.timeout(INTERNAL_REQUEST_TIMEOUT_MS),
    });
    if (!res.ok) {
      throw new Error(`listRoomIds failed: chat-service responded ${res.status}`);
    }
    const body = (await res.json()) as { roomIds: string[] };
    return body.roomIds;
  }
>>>>>>> REPLACE
<<<<<<< SEARCH
        'x-internal-user-id': userId,
      },
      body: JSON.stringify({ content }),
    });

    if (res.ok) {
=======
        'x-internal-user-id': userId,
      },
      body: JSON.stringify({ content }),
      signal: AbortSignal.timeout(INTERNAL_REQUEST_TIMEOUT_MS),
    });

    if (res.ok) {
>>>>>>> REPLACE
```

**Sửa file** `gateway/src/realtime/events.gateway.ts`:

```edit file=gateway/src/realtime/events.gateway.ts
<<<<<<< SEARCH
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { roomId: string },
  ): Promise<AckResponse> {
    const isMember = await this.internalChatClient.checkMembership(body.roomId, client.data.userId);
    if (!isMember) {
      return { success: false, error: 'Not a member of this room' };
    }
    await client.join(body.roomId);
    return { success: true };
  }

  @SubscribeMessage('message:send')
=======
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { roomId: string },
  ): Promise<AckResponse> {
    try {
      const isMember = await this.internalChatClient.checkMembership(body.roomId, client.data.userId);
      if (!isMember) {
        return { success: false, error: 'Not a member of this room' };
      }
      await client.join(body.roomId);
      return { success: true };
    } catch (err) {
      this.logger.error(`room:subscribe failed: ${(err as Error).message}`);
      return { success: false, error: 'Service unavailable' };
    }
  }

  @SubscribeMessage('message:send')
>>>>>>> REPLACE
<<<<<<< SEARCH
      return { success: false, error: 'content must not be empty' };
    }

    const result = await this.internalChatClient.sendMessage(body.roomId, client.data.userId, body.content);
    return result;
  }

  @SubscribeMessage('room:unsubscribe')
=======
      return { success: false, error: 'content must not be empty' };
    }

    try {
      return await this.internalChatClient.sendMessage(body.roomId, client.data.userId, body.content);
    } catch (err) {
      this.logger.error(`message:send failed: ${(err as Error).message}`);
      return { success: false, error: 'Service unavailable' };
    }
  }

  @SubscribeMessage('room:unsubscribe')
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* client kiểm `res.ok` và đặt timeout; handler bao lời gọi bằng `try/catch` rồi ack lỗi chung.
2. *Vì sao cần:* xem ba lỗi ở trên.
3. *Vì sao chọn cách này:* các phương án A ở từng lỗi. Lưu ý `sendMessage` **không** ném khi chat-service trả 4xx (nó trả `{ success: false, error }` với thông điệp gốc — hữu ích cho client, vd. "Not a member of this room"); chỉ lỗi *mạng/timeout* mới ném và mới thành `Service unavailable`.
4. *Hoạt động thế nào:* chat-service chết ⇒ `fetch` reject ⇒ `catch` ⇒ log chi tiết + ack `{ success: false, error: 'Service unavailable' }`. Chat-service trả 500 ⇒ client ném `chat-service responded 500` ⇒ cũng thành `Service unavailable`.

```bash run cwd=gateway match="Tests:.*passed" timeout=300
npx jest src/realtime && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix(gateway): always ack WS handlers and surface clear chat-service errors"
```

---

## Task 25: Chặn *path injection* — mã hoá `roomId`/`userId` trước khi ghép vào URL

**Mục tiêu.** Mọi giá trị do client điều khiển (`roomId`, `userId`) được `encodeURIComponent` trước khi đưa vào đường dẫn gọi chat-service, để client WebSocket không thể bẻ hướng gateway sang endpoint khác. **Vì sao ở lúc này:** client nội bộ đã đủ chức năng (Task 16) và đủ độ bền (Task 24); đây là lượt rà soát bảo mật cuối của nó.

**File:** Sửa `gateway/src/realtime/internal-chat.client.ts`, `gateway/src/realtime/internal-chat.client.spec.ts`.

**Hợp đồng:** URL gọi chat-service luôn có dạng đúng `/internal/rooms/<1 đoạn>/members/<1 đoạn>`, `/internal/users/<1 đoạn>/room-ids`, `/rooms/<1 đoạn>/messages` — mỗi `<1 đoạn>` là giá trị đã percent-encode, không chứa `/` hay `#` thô.

### ⚠ Lỗi: ghép thẳng giá trị của client vào đường dẫn ⇒ gateway "gọi hộ" kẻ tấn công kèm secret (confused deputy)

- **Triệu chứng.** Không có lỗi nào hiện ra — đó là chỗ nguy hiểm. Một client WebSocket (đã xác thực, bình thường) gửi `room:subscribe` với `roomId = "../users/victim/room-ids#"`. Gateway, **kèm `X-Internal-Secret`**, thực tế gọi `GET /internal/users/victim/room-ids` thay vì endpoint membership ⇒ chat-service trả danh sách phòng của *nạn nhân*. Tương tự, `userId` của `listRoomIds` (lấy từ socket) có thể bẻ sang endpoint membership với `roomId`/`userId` tuỳ ý (`../rooms/TARGET/members/OTHER#`) — kẻ tấn công dò được "user OTHER có ở phòng TARGET không" cho bất kỳ cặp nào. Trong test hồi quy (với hai chuỗi nguy hiểm mà spec dùng) Jest in ra: `Expected pattern: /^\/internal\/rooms\/[^/]+\/members\/[^/]+$/` / `Received string:  "/internal/internal/users/victim/room-ids"`, và `Received string:  "/internal/rooms/TARGET/members/OTHER"`.
- **Nguyên nhân gốc.** URL dựng bằng nối chuỗi: `` `${base}/internal/rooms/${roomId}/members/${userId}` ``. Trình phân tích URL **chuẩn hoá** `..` (đi lên một cấp) và coi `#` là bắt đầu *fragment* (phần sau `#` không gửi đi). Với `roomId = "../users/victim/room-ids#"`: `/internal/rooms/../users/victim/room-ids#/members/<uid>` ⇒ `..` triệt tiêu đoạn `rooms`, `#` cắt phần đuôi ⇒ `/internal/users/victim/room-ids`. Gốc rễ: **dữ liệu của client được coi là một phần cấu trúc đường dẫn** (cùng họ lỗi với SQL injection), cộng với việc gateway là "kẻ được uỷ quyền" luôn đính secret vào mọi request nên bị lợi dụng (*confused deputy*).
- **Các phương án.**
  - **A. `encodeURIComponent` cho từng tham số đường dẫn.** Biến `/` thành `%2F`, `#` thành `%23`, `..` giữ nguyên nhưng nằm *bên trong* một đoạn nên không còn nghĩa "đi lên". Đơn giản, đúng chỗ, chặn cả lớp lỗi.
  - **B. Kiểm định dạng đầu vào** (ví dụ `roomId`/`userId` phải là UUID). Chặn sớm và cho thông báo lỗi tốt, nhưng *phải đúng ở mọi nơi gọi* và cứng nhắc nếu sau này đổi định dạng id; không thay được A (phòng thủ theo chiều sâu thì nên có cả hai).
  - **C. Đưa tham số vào body/query thay vì đường dẫn** (đổi API nội bộ thành `POST /internal/membership` với JSON). Loại bỏ gốc đường dẫn, nhưng đổi hợp đồng giữa hai service (sửa cả chat-service) — quá rộng cho một bản vá.
- **Chọn gì & vì sao.** **A**, vì sửa đúng chỗ phát sinh lỗi, không đổi hợp đồng, và an toàn *bất kể* đầu vào. B là lớp bổ sung hợp lý (ghi ở "Giới hạn").
- **Cách sửa.** Bọc `roomId`/`userId` bằng `encodeURIComponent(...)` ở cả ba hàm.
- **Cách kiểm chứng.** Hai test hồi quy dựng một server HTTP "bắt" đường dẫn nhận được rồi khẳng định nó khớp đúng khuôn một-đoạn và không chứa đường dẫn đích của kẻ tấn công. Khối dưới đây cho thấy trình phân tích URL của Node chuẩn hoá thật như mô tả:

```bash run match="/internal/users/victim/room-ids" nomatch="/internal/rooms/"
node -e "
const roomId = '../users/victim/room-ids#';
console.log(new URL('http://chat/internal/rooms/' + roomId + '/members/u1').pathname);
"
```

```bash run match="/internal/rooms/\.\.%2Fusers%2Fvictim%2Froom-ids%23/members/u1"
node -e "
const roomId = '../users/victim/room-ids#';
console.log(new URL('http://chat/internal/rooms/' + encodeURIComponent(roomId) + '/members/u1').pathname);
"
```

(Khối thứ nhất in ra `/internal/users/victim/room-ids`: đường dẫn bị bẻ sang endpoint khác, `/members/u1` biến mất vì nằm sau `#`. Khối thứ hai in ra đường dẫn đã mã hoá: toàn bộ `roomId` là **một** đoạn `..%2Fusers%2Fvictim%2Froom-ids%23` giữa `/internal/rooms/` và `/members/u1` — không còn `/` thô nên không "đi lên" được.)

### Bước 1 — Viết test hồi quy trước (RED)

**Sửa file** `gateway/src/realtime/internal-chat.client.spec.ts`:

```edit file=gateway/src/realtime/internal-chat.client.spec.ts
<<<<<<< SEARCH
  });
}

describe('InternalChatClient', () => {
  let stub: ChatStub;
  let client: InternalChatClient;
=======
  });
}

/** A bare HTTP server that records the raw (still percent-encoded) request path. */
function startCapturingServer(): Promise<{ url: string; server: HttpServer; lastPath: () => string | undefined }> {
  let lastPath: string | undefined;
  return new Promise((resolve) => {
    const server = createServer((req, res) => {
      lastPath = req.url;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ isMember: false, roomIds: [] }));
    });
    server.listen(0, '127.0.0.1', () => {
      const port = (server.address() as AddressInfo).port;
      resolve({ url: `http://127.0.0.1:${port}`, server, lastPath: () => lastPath });
    });
  });
}

describe('InternalChatClient', () => {
  let stub: ChatStub;
  let client: InternalChatClient;
>>>>>>> REPLACE
<<<<<<< SEARCH
      );
    });
  });
});
=======
      );
    });
  });

  describe('path injection via unescaped roomId/userId', () => {
    let capturing: { url: string; server: HttpServer; lastPath: () => string | undefined };
    let capturingClient: InternalChatClient;

    beforeAll(async () => {
      capturing = await startCapturingServer();
      process.env.CHAT_SERVICE_URL = capturing.url;
      capturingClient = new InternalChatClient();
    });

    afterAll(async () => {
      process.env.CHAT_SERVICE_URL = stub.url;
      await new Promise<void>((resolve) => capturing.server.close(() => resolve()));
    });

    it('percent-encodes a roomId containing / and # before checkMembership builds the URL', async () => {
      const dangerousRoomId = '../internal/users/victim/room-ids#';
      await capturingClient.checkMembership(dangerousRoomId, randomUUID());

      const requestedPath = capturing.lastPath();
      expect(requestedPath).toBeDefined();
      // The dangerous segment must land, escaped, inside the single
      // /members/ segment it belongs to -- never break out into a
      // different path or carry a literal "/" or "#".
      expect(requestedPath).toMatch(/^\/internal\/rooms\/[^/]+\/members\/[^/]+$/);
      expect(requestedPath).not.toContain('/internal/users/victim/room-ids');
      expect(requestedPath).toContain(encodeURIComponent(dangerousRoomId));
    });

    it('percent-encodes a userId containing / and # before listRoomIds builds the URL', async () => {
      const dangerousUserId = '../rooms/TARGET/members/OTHER#';
      await capturingClient.listRoomIds(dangerousUserId);

      const requestedPath = capturing.lastPath();
      expect(requestedPath).toBeDefined();
      expect(requestedPath).toMatch(/^\/internal\/users\/[^/]+\/room-ids$/);
      expect(requestedPath).not.toContain('/rooms/TARGET/members/OTHER');
      expect(requestedPath).toContain(encodeURIComponent(dangerousUserId));
    });
  });
});
>>>>>>> REPLACE
```

```bash run cwd=gateway expect=fail match="Expected pattern" timeout=300
npx jest src/realtime/internal-chat.client --forceExit
```

**Vì sao đỏ.** Bản hiện tại nối chuỗi thô ⇒ server "bắt" nhận một đường dẫn *khác* với khuôn mong đợi (`/internal/internal/users/victim/room-ids`, `/internal/rooms/TARGET/members/OTHER`) ⇒ `toMatch(...)` thất bại với `Expected pattern`. Hai test của hai hàm `checkMembership` và `listRoomIds` đỏ; sáu test còn lại của file vẫn xanh.

### Bước 2 — Mã hoá tham số (GREEN)

**Sửa file** `gateway/src/realtime/internal-chat.client.ts`:

```edit file=gateway/src/realtime/internal-chat.client.ts
<<<<<<< SEARCH
  }

  async checkMembership(roomId: string, userId: string): Promise<boolean> {
    const res = await fetch(`${this.baseUrl}/internal/rooms/${roomId}/members/${userId}`, {
      headers: { 'x-internal-secret': this.secret },
      signal: AbortSignal.timeout(INTERNAL_REQUEST_TIMEOUT_MS),
    });
    if (!res.ok) {
      throw new Error(`checkMembership failed: chat-service responded ${res.status}`);
    }
=======
  }

  async checkMembership(roomId: string, userId: string): Promise<boolean> {
    const res = await fetch(
      `${this.baseUrl}/internal/rooms/${encodeURIComponent(roomId)}/members/${encodeURIComponent(userId)}`,
      {
        headers: { 'x-internal-secret': this.secret },
        signal: AbortSignal.timeout(INTERNAL_REQUEST_TIMEOUT_MS),
      },
    );
    if (!res.ok) {
      throw new Error(`checkMembership failed: chat-service responded ${res.status}`);
    }
>>>>>>> REPLACE
<<<<<<< SEARCH
  }

  async listRoomIds(userId: string): Promise<string[]> {
    const res = await fetch(`${this.baseUrl}/internal/users/${userId}/room-ids`, {
      headers: { 'x-internal-secret': this.secret },
      signal: AbortSignal.timeout(INTERNAL_REQUEST_TIMEOUT_MS),
    });
=======
  }

  async listRoomIds(userId: string): Promise<string[]> {
    const res = await fetch(`${this.baseUrl}/internal/users/${encodeURIComponent(userId)}/room-ids`, {
      headers: { 'x-internal-secret': this.secret },
      signal: AbortSignal.timeout(INTERNAL_REQUEST_TIMEOUT_MS),
    });
>>>>>>> REPLACE
<<<<<<< SEARCH
    userId: string,
    content: string,
  ): Promise<{ success: true } | { success: false; error: string }> {
    const res = await fetch(`${this.baseUrl}/rooms/${roomId}/messages`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
=======
    userId: string,
    content: string,
  ): Promise<{ success: true } | { success: false; error: string }> {
    const res = await fetch(`${this.baseUrl}/rooms/${encodeURIComponent(roomId)}/messages`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* mọi tham số của client được percent-encode, nên `/` → `%2F`, `#` → `%23`, `?` → `%3F`.
2. *Vì sao cần:* xem lỗi ở trên.
3. *Vì sao chọn cách này:* phương án A.
4. *Hoạt động thế nào:* `roomId = "../x#"` ⇒ `..%2Fx%23` — một đoạn đường dẫn nguyên vẹn; chat-service nhận `:roomId = "../x#"` (Nest tự giải mã) và đơn giản không tìm thấy phòng đó ⇒ `isMember: false`.

```bash run cwd=gateway match="Tests:.*passed" timeout=300
npx jest src/realtime && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix(gateway): encodeURIComponent roomId/userId in internal-chat.client URLs"
```

---

# Phần F — Nghiệm thu

## Task 26: Nghiệm thu — typecheck, toàn bộ test, build, smoke test 3 process + 2 gateway

**Mục tiêu.** Chứng minh phase hoạt động **trên các process thật nói chuyện với nhau**, không chỉ test xanh từng project. **Vì sao ở lúc này:** mọi mảnh đã có và đã được kiểm riêng; còn phải xem chuỗi thật — web → gateway → auth-service/chat-service → Redis → gateway → WebSocket — chạy đúng, gồm cả hai ca khó: *hai gateway cùng lúc* (Task 23) và *các thử bypass* (Task 4, 7, 25).

### Bước 1 — Typecheck, build và toàn bộ test của cả bốn project

```bash run timeout=1800 match="all projects green"
npx tsc --noEmit && npm run build
npx jest
(cd auth-service && npx tsc --noEmit && npm run build && npx jest)
(cd gateway && npx tsc --noEmit && npm run build && npx jest)
(cd web && npx tsc --noEmit)
echo "all projects green"
```

Chat-service và gateway chạy test tuần tự (`maxWorkers: 1`) nên bước này mất vài phút.

### Bước 2 — Smoke test: auth-service (3010), chat-service (3000), hai gateway (3020, 3021)

Script dưới khởi động **bốn process thật** từ bản build, trên DB test và Redis db 1, rồi chạy kịch bản bằng `curl` và một client Socket.IO thật. Hai gateway là để kiểm *tin tới đúng một lần dù hai client nằm ở hai instance khác nhau* (Task 23). Script tự tắt mọi process khi thoát (`trap … EXIT`) để không để lại tiến trình/cổng thừa. Các điểm kiểm tra:

| Nhóm | Kiểm gì | Task liên quan |
|---|---|---|
| REST qua gateway | đăng ký, `GET /rooms` **trần** (không đuôi), tạo phòng, `401` khi thiếu token | 20 |
| Bảo mật nội bộ | `/internal/*` không ra được qua gateway (`404`); gọi thẳng chat-service không secret ⇒ `401`; giả header nội bộ ⇒ `401` | 2, 4, 7, 20 |
| WebSocket | ticket, kết nối, `room:subscribe` (member / non-member), ticket dùng lại bị từ chối | 13, 17, 18 |
| Realtime | gửi tin bằng **REST** (không qua socket) ⇒ client ở **cả hai gateway** nhận đúng **1** lần; gửi bằng `message:send` ⇒ cũng đúng 1 lần | 6, 19, 23 |
| Presence | cả hai user online; sau khi ngắt kết nối ⇒ rỗng | 14, 17 |

```bash run timeout=300 match="SMOKE OK"
set -euo pipefail
set -a; . ./.env.test; set +a
CHAT_DB="$DATABASE_URL"; unset DATABASE_URL
(cd auth-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >/dev/null)
AUTH_DB="$(grep '^DATABASE_URL=' auth-service/.env.test | cut -d'"' -f2)"
KEY="$(./scripts/gen-jwt-keys.sh | cut -d'"' -f2)"
SECRET="smoke-internal-secret"
JWKS="http://localhost:3010/.well-known/jwks.json"
LOGDIR="$(mktemp -d)"
pids=()
cleanup() { for p in "${pids[@]:-}"; do kill -TERM "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

PORT=3010 DATABASE_URL="$AUTH_DB" JWT_PRIVATE_KEY="$KEY" node auth-service/dist/main.js >"$LOGDIR/auth.log" 2>&1 &
pids+=($!)
PORT=3000 DATABASE_URL="$CHAT_DB" REDIS_URL="$REDIS_URL" AUTH_JWKS_URL="$JWKS" INTERNAL_SECRET="$SECRET" node dist/main.js >"$LOGDIR/chat.log" 2>&1 &
pids+=($!)
for GP in 3020 3021; do
  PORT=$GP REDIS_URL="$REDIS_URL" AUTH_JWKS_URL="$JWKS" AUTH_SERVICE_URL=http://localhost:3010 \
    CHAT_SERVICE_URL=http://localhost:3000 INTERNAL_SECRET="$SECRET" node gateway/dist/main.js >"$LOGDIR/gateway-$GP.log" 2>&1 &
  pids+=($!)
done

wait_for() {
  for _ in $(seq 1 80); do curl -s -o /dev/null "$1" && return 0; sleep 0.5; done
  echo "timeout waiting for $1"; tail -20 "$LOGDIR"/*.log; exit 1
}
wait_for "$JWKS"; wait_for http://localhost:3000/rooms; wait_for http://localhost:3020/ws-ticket; wait_for http://localhost:3021/ws-ticket

expect() { if [ "$2" != "$3" ]; then echo "FAIL $1: expected $3 got $2"; tail -20 "$LOGDIR"/*.log; exit 1; fi; echo "ok   $1 -> $2"; }
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
json() { node -pe "const v = JSON.parse(require('fs').readFileSync(0))$1; v === undefined ? '' : v"; }
JSONH='Content-Type: application/json'
SUFFIX="$(date +%s)-$$"
GW=http://localhost:3020

register() { curl -s -X POST $GW/auth/register -H "$JSONH" -d "{\"email\":\"$1-$SUFFIX@example.com\",\"password\":\"password123\",\"displayName\":\"$1\"}" | json .accessToken; }
TOKEN_A="$(register alice)"; TOKEN_B="$(register bob)"
expect "register through gateway" "$([ -n "$TOKEN_A" ] && echo yes)" yes
USER_A="$(curl -s $GW/auth/me -H "Authorization: Bearer $TOKEN_A" | json .id)"
USER_B="$(curl -s $GW/auth/me -H "Authorization: Bearer $TOKEN_B" | json .id)"

expect "GET /rooms (bare path) with token" "$(code $GW/rooms -H "Authorization: Bearer $TOKEN_A")" 200
expect "GET /rooms without token" "$(code $GW/rooms)" 401
ROOM="$(curl -s -X POST $GW/rooms -H "Authorization: Bearer $TOKEN_A" -H "$JSONH" -d '{"name":"smoke"}' | json .id)"
expect "create room through gateway" "$([ -n "$ROOM" ] && echo yes)" yes
expect "bob joins" "$(code -X POST $GW/rooms/$ROOM/join -H "Authorization: Bearer $TOKEN_B")" 201

expect "gateway does not expose /internal" "$(code $GW/internal/users/$USER_A/room-ids -H "x-internal-secret: $SECRET")" 404
expect "chat-service /internal without secret" "$(code http://localhost:3000/internal/users/$USER_A/room-ids)" 401
expect "chat-service /internal with secret" "$(code http://localhost:3000/internal/users/$USER_A/room-ids -H "x-internal-secret: $SECRET")" 200
expect "spoofed internal user id, no secret (direct)" "$(code -X POST http://localhost:3000/rooms/$ROOM/messages -H "$JSONH" -H "x-internal-user-id: $USER_A" -d '{"content":"x"}')" 401
expect "spoofed internal headers through gateway" "$(code -X POST $GW/rooms/$ROOM/messages -H "$JSONH" -H "x-internal-secret: $SECRET" -H "x-internal-user-id: $USER_A" -d '{"content":"x"}')" 401

export TOKEN_A TOKEN_B ROOM USER_A USER_B
cat > "$LOGDIR/client.js" <<'JS'
const { io } = require('socket.io-client');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const GW_A = 'http://localhost:3020', GW_B = 'http://localhost:3021';
const { TOKEN_A, TOKEN_B, ROOM, USER_A, USER_B } = process.env;
let failed = false;
const expect = (label, actual, expected) => {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  console.log(`${ok ? 'ok  ' : 'FAIL'} ${label} -> ${JSON.stringify(actual)}`);
  if (!ok) failed = true;
};
const ticketFor = async (gw, token) =>
  (await (await fetch(`${gw}/ws-ticket`, { method: 'POST', headers: { Authorization: `Bearer ${token}` } })).json()).ticket;
const connect = (gw, ticket) =>
  new Promise((resolve, reject) => {
    const s = io(gw, { transports: ['websocket'], auth: { ticket }, reconnection: false, forceNew: true });
    s.on('connect', () => resolve(s));
    s.on('connect_error', (e) => reject(e));
  });
const ack = (s, event, payload) => new Promise((resolve) => s.emit(event, payload, resolve));
const online = async () =>
  (await (await fetch(`http://localhost:3020/rooms/${ROOM}/presence`, { headers: { Authorization: `Bearer ${TOKEN_A}` } })).json()).onlineUserIds.sort();

(async () => {
  const ticketA = await ticketFor(GW_A, TOKEN_A);
  const sa = await connect(GW_A, ticketA);
  const sb = await connect(GW_B, await ticketFor(GW_B, TOKEN_B));
  expect('second use of a ticket is rejected', await connect(GW_A, ticketA).then(() => 'connected', (e) => e.message), 'Unauthorized');

  const gotA = [], gotB = [];
  sa.on('message:new', (m) => gotA.push(m.content));
  sb.on('message:new', (m) => gotB.push(m.content));

  expect('alice subscribes (member)', (await ack(sa, 'room:subscribe', { roomId: ROOM })).success, true);
  expect('bob subscribes on the other gateway (member)', (await ack(sb, 'room:subscribe', { roomId: ROOM })).success, true);
  const stranger = await ack(sb, 'room:subscribe', { roomId: '../internal/users/x/room-ids#' });
  expect('non-member / hostile room id is refused', stranger, { success: false, error: 'Not a member of this room' });
  await sleep(300);

  await fetch(`http://localhost:3020/rooms/${ROOM}/messages`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${TOKEN_A}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ content: 'via REST' }),
  });
  await sleep(800);
  expect('REST send reaches alice (gateway A) exactly once', gotA, ['via REST']);
  expect('REST send reaches bob (gateway B) exactly once', gotB, ['via REST']);

  expect('message:send ack', (await ack(sb, 'message:send', { roomId: ROOM, content: 'via WS' })).success, true);
  await sleep(800);
  expect('WS send reaches alice exactly once', gotA, ['via REST', 'via WS']);
  expect('WS send reaches bob exactly once', gotB, ['via REST', 'via WS']);
  expect('empty content is refused', await ack(sb, 'message:send', { roomId: ROOM, content: '   ' }), { success: false, error: 'content must not be empty' });

  expect('both users are online', await online(), [USER_A, USER_B].sort());
  sa.disconnect();
  sb.disconnect();
  await sleep(800);
  expect('nobody is online after disconnect', await online(), []);
  process.exit(failed ? 1 : 0);
})().catch((e) => { console.log('ERROR', e); process.exit(1); });
JS
NODE_PATH="$PWD/gateway/node_modules" node "$LOGDIR/client.js"
echo "SMOKE OK"
```

Kiểm tra mọi process đã tắt và các cổng đã trống:

```bash run match="ports free"
for p in 3000 3010 3020 3021; do
  if curl -s -o /dev/null --max-time 2 "http://localhost:$p/"; then echo "port $p still in use"; exit 1; fi
done
redis-cli -n 1 flushdb >/dev/null
echo "ports free"
```

### Checklist tiêu chí hoàn thành

- [x] `gateway/` chạy độc lập, không import gì từ `src/` (Task 9–21; `tsc` của gateway chỉ thấy `node_modules` của nó).
- [x] REST qua gateway giống hệt trước khi tách: proxy "ngu", JWT được kiểm ở service đích (Task 20; smoke: `GET /rooms` trần ⇒ 200, thiếu token ⇒ 401).
- [x] WebSocket kết nối qua ticket do gateway phát; `room:subscribe` từ chối người ngoài qua API nội bộ (Task 13, 17, 18; smoke).
- [x] `message:send` lưu qua chat-service và `message:new` tới mọi client trong phòng, **kể cả giữa hai gateway**, đúng một lần (Task 19, 23; smoke).
- [x] Gửi tin bằng REST thuần (không socket) cũng realtime — vá lỗ hổng cũ (Task 6, 19; smoke).
- [x] Presence vẫn đúng sau khi chuyển sang gateway (Task 14, 17; smoke).
- [x] Endpoint nội bộ từ chối thiếu/sai secret; guard không bypass khi thiếu header/biến môi trường; JWT thật vẫn dùng được trên `sendMessage` (Task 2–4, 7; smoke).
- [x] Gateway không treo khi chat-service chết, và không bị bẻ đường dẫn (Task 24, 25).
- [x] Web chỉ dùng `GATEWAY_URL`/`NEXT_PUBLIC_GATEWAY_URL` (Task 22).
- [x] `tsc` sạch và test xanh ở cả 4 project (Bước 1).

---

## Bảng quyết định thiết kế

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| Gateway là **proxy "ngu"** cho REST (Task 20) | Một nguồn sự thật cho xác thực/quyền: service đích tự kiểm JWT; gateway không phải học nghiệp vụ | Xác thực ở gateway (logic quyền nằm hai chỗ) |
| Chat-service **publish Redis** sau khi lưu; gateway **subscribe** (Task 6, 19) | Chat-service không biết gateway có mấy instance/ở đâu; ai nghe cũng được | Chat-service gọi ngược gateway (phải biết địa chỉ từng instance); RabbitMQ (để dành Phase 6) |
| Publish nằm **trong `RoomsService.sendMessage`** (Task 6) | *Mọi* đường gửi tin (WS, REST, `curl` thẳng) đều realtime, không thể quên | Gateway tự `emit` sau khi gọi chat-service (tin gửi bằng REST thuần sẽ không realtime) |
| Gateway **không tự `emit('message:new')`** từ handler WS | Một đường duy nhất ⇒ nhất quán; ack chỉ nói "đã nhờ lưu" | Trả tin trong ack rồi tự phát (hai đường, dễ lệch) |
| **Shared secret** `X-Internal-Secret` cho API nội bộ (Task 2) | Đơn giản, đủ khi chưa có cách ly mạng | mTLS / JWT giữa service (nặng hơn nhiều, để khi có hạ tầng) |
| `X-Internal-User-Id` chỉ được tin **khi có secret đúng** (Task 3–4) | Gateway cần gọi *hộ* user WS (không có JWT) | Gateway tự ký JWT cho user (phải chia sẻ khoá ký) |
| Điều kiện `secret && secret === env` (Task 4) | Bất biến "không có secret ⇒ không bao giờ là nội bộ" giữ đúng dù cấu hình thiếu | Chỉ `secret === env` (`undefined === undefined` ⇒ bypass); fail-fast lúc khởi động (bổ sung, không thay thế) |
| Guard **theo từng route**, không đặt ở cấp class (Task 7) | Hai guard cấp class+method bị **AND**; nhánh nội bộ không bao giờ tới được | Tách controller; decorator `@Public()` + guard toàn cục (nặng cho một route) |
| `isMember` trả boolean, endpoint nội bộ trả `{ isMember }` 200 (Task 1, 5) | "Không phải thành viên" là câu trả lời hợp lệ, không phải lỗi | Ném 403 (gateway phải phân biệt 403 với lỗi thật) |
| Gateway **không có DB**, hỏi chat-service qua HTTP nội bộ (Task 5, 16) | Gateway scale theo kết nối, không giữ DB; chat-service là nguồn sự thật | Sao chép bảng member sang Redis (hai bản dữ liệu); cho gateway đọc DB (phá ranh giới sở hữu) |
| Gateway **tự chứa** (lặp JWKS/Redis/presence/helper test) (Task 9–14) | Mỗi service build và test **một mình**; không import chéo | Package dùng chung / monorepo (nặng, dễ vô tình dính nhau) |
| Presence: Set `presence:user:*` + heartbeat có TTL, dùng **chung khoá** giữa gateway (ghi) và chat-service (đọc) (Task 8, 14) | Đọc Redis rẻ hơn gọi API; instance sập tự dọn nhờ TTL | Chat-service gọi gateway để hỏi presence (thêm một đường phụ thuộc) |
| Ticket WS do **gateway** phát, lưu Redis chung, `GETDEL` (Task 13) | Instance nào cấp, instance nào cũng kiểm được; dùng một lần, nguyên tử | Truyền JWT qua query string (lộ trong log) |
| Test dùng **stub HTTP thật**, không mock `fetch` (Task 15) | Bắt được lỗi dựng URL/header/status/timeout — chỗ gateway dễ sai nhất | Mock `fetch` (không bắt được lỗi tầng mạng) |
| `server.local.to(room).emit()` trong subscriber (Task 23) | Mỗi instance đã tự nhận pub/sub; adapter không được lan thêm | Bầu leader; `redis-emitter` từ chat-service; khử trùng ở client |
| `presence:update` dùng `server.to(...)` (đi qua adapter) (Task 17) | Người xem presence có thể ở instance khác và không có kênh pub/sub riêng | `local` (người ở instance khác sẽ không thấy) |
| Handler WS **luôn ack**, lỗi hạ tầng ⇒ `Service unavailable` chung (Task 24) | Client không treo; không lộ chi tiết nội bộ | Exception filter WS (khó với tới ack); chỉ trông chờ timeout phía client |
| Kiểm `res.ok`, ném lỗi cho non-2xx; timeout 5 giây (Task 24) | Phân biệt "không" với "không trả lời được"; không treo vô hạn | Trả `false` im lặng (che lỗi cấu hình); circuit breaker (ngoài phạm vi) |
| `encodeURIComponent` mọi tham số đường dẫn do client điều khiển (Task 25) | Chặn *path injection*/confused deputy tại điểm dựng URL | Chỉ kiểm định dạng UUID (bổ sung, không thay thế); đổi API nội bộ sang body |
| `@All(['rooms', 'rooms/*'])` dạng mảng (Task 20) | Hai `@All` chồng nhau — cái sau ghi đè cái trước | Hai method; pattern đơn phụ thuộc phiên bản Express |
| Proxy chỉ chuyển tiếp header `Authorization` (Task 20) | Client không nhồi được `X-Internal-*` qua gateway | Chuyển toàn bộ header (cho phép giả mạo header nội bộ) |
| `web/` chỉ biết `GATEWAY_URL` (Task 22) | Thêm service không phải sửa web; một chỗ để gắn rate limit/log | Mỗi service một biến môi trường |
| Jest `maxWorkers: 1` ở cả hai project | Spec dùng chung Postgres/Redis và cổng | DB/Redis riêng cho mỗi worker |
| Task 8 gộp ba commit, đặt trước phần gateway | Mỗi task phải xanh (`tsc`) — commit giữa chừng của lịch sử làm repo hỏng biên dịch | Làm đúng thứ tự commit (một task đỏ giữa chừng) |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Tình huống | Kết quả |
|---|---|
| Client WS kết nối **không có ticket**, ticket sai, hoặc **dùng lại** ticket | Bị từ chối ngay trong bắt tay (`connect_error: Unauthorized`) |
| `room:subscribe` vào phòng mình **không** là thành viên | Ack `{ success: false, error: 'Not a member of this room' }`, không vào phòng |
| `room:subscribe` với `roomId = "../internal/users/x/room-ids#"` | Giá trị được mã hoá thành một đoạn đường dẫn; chat-service không tìm thấy ⇒ "Not a member of this room"; không có request nào tới endpoint khác |
| Chat-service **chết** lúc `room:subscribe`/`message:send` | Ack `{ success: false, error: 'Service unavailable' }` (không treo); chi tiết nằm trong log gateway |
| Chat-service **trả 5xx/401** cho kiểm thành viên (ví dụ sai `INTERNAL_SECRET`) | Client WS thấy `Service unavailable`; log gateway ghi `chat-service responded 401` — **không** bị hiểu nhầm thành "không phải thành viên" |
| Chat-service bị **đơ** (nhận kết nối nhưng không trả lời) | Sau tối đa 5 giây gateway bỏ lời gọi ⇒ `Service unavailable` |
| `INTERNAL_SECRET` **không đặt** ở chat-service | Mọi request nội bộ ⇒ `401` (an toàn); không có đường nào "bypass" bằng `X-Internal-User-Id` |
| Client gửi `X-Internal-Secret`/`X-Internal-User-Id` qua gateway (REST) | Gateway chỉ chuyển `Authorization` ⇒ chat-service không thấy header nội bộ ⇒ `401` nếu không có JWT |
| Gửi tin bằng `curl` thẳng vào chat-service (có JWT) | Vẫn publish ⇒ mọi client trong phòng nhận `message:new` |
| Hai gateway chạy song song, một tin được gửi | Mỗi client nhận **đúng một** `message:new`, bất kể nằm ở instance nào |
| Chat-service publish lúc **không có gateway nào đang nghe** | Tin vẫn nằm trong DB (đọc lại bằng `GET /rooms/:id/messages`); client không nhận realtime (pub/sub không lưu) |
| Instance gateway **sập** đột ngột | Heartbeat các socket của nó hết hạn sau ≤ 60 giây ⇒ presence tự dọn (script Lua prune); user mở lại kết nối ở instance khác vẫn đúng |
| User mở hai tab, đóng một | Vẫn online; chỉ khi **socket cuối** đóng mới phát `presence:update { online: false }` |
| `GET /rooms` (trần) qua gateway | Chuyển tới chat-service như `/rooms/*` (nhờ dạng mảng của `@All`) |
| `/internal/*` gọi qua gateway | `404` — gateway không proxy đường nội bộ |
| Redis lỗi lúc chat-service `sendMessage` | Tin **đã lưu**, nhưng `publish` ném lỗi ⇒ request trả lỗi 5xx; client có thể gửi lại ⇒ tin trùng (xem "Giới hạn đã biết") |

---

## Giới hạn đã biết

- **Pub/sub của Redis là "at-most-once", không lưu.** Client mất kết nối rồi quay lại không được phát bù những `message:new` đã lỡ; phải gọi lại `GET /rooms/:id/messages`. Đây là lý do Phase 6 chuyển sang broker bền cho phần thông báo.
- **Lưu DB xong rồi mới publish, không nguyên tử.** Nếu `publish` lỗi, request nhận lỗi dù tin đã nằm trong DB; client gửi lại sẽ tạo tin trùng. Nếu process chết giữa hai bước, tin được lưu nhưng không phát. Cách xử lý chuẩn (outbox, idempotency key) chưa làm ở phase này.
- **`INTERNAL_SECRET` là một chuỗi dùng chung**, so sánh bằng `===` (không thời gian hằng), không xoay vòng, và **chưa có cách ly mạng**: bất kỳ ai trong mạng nội bộ biết secret là gọi được `/internal/*` và giả được user qua `X-Internal-User-Id`. Cách ly mạng và quản lý secret là việc của hạ tầng (Phase 9). Chưa có fail-fast khi thiếu `INTERNAL_SECRET` lúc khởi động (hiện chỉ "an toàn vì mọi request nội bộ bị 401").
- **Gỡ guard cấp class** (Task 7) làm "mặc định" của `RoomsController` thành *không bảo vệ*: thêm route mới mà quên `@UseGuards` sẽ hở. Chỉ có test hồi quy nhắc nhở; khi controller lớn nên cân nhắc tách controller hoặc guard toàn cục + `@Public()`.
- **Proxy tối giản:** chỉ chuyển `Authorization`; luôn trả JSON (`res.json`), nên phản hồi không phải JSON của service đích bị bọc lại; không có `X-Forwarded-For`, không rate limit, không retry, không circuit breaker, không stream.
- **Kiểm định dạng `roomId`/`userId`** (ví dụ UUID) chưa có — `encodeURIComponent` chặn *injection*, nhưng giá trị rác vẫn tới chat-service rồi bị từ chối ở đó.
- **Timeout 5 giây của `InternalChatClient` chưa có test riêng** (cần server "treo"); nó dựa vào API chuẩn `AbortSignal.timeout`.
- **Hai service cùng biết cấu trúc khoá Redis** `presence:*` (hợp đồng dữ liệu ngầm). Đổi ở một bên mà quên bên kia ⇒ lệch. Giải pháp tương lai: gói dùng chung hoặc API presence.
- **Lặp code có chủ đích** (JWKS, Redis, presence, helper test) giữa chat-service/auth-service/gateway. Chấp nhận để mỗi service độc lập; nếu có từ ba service dùng chung thì nên rút ra gói riêng.
- **Quyền thành viên chỉ được kiểm lúc `room:subscribe`.** Hiện chưa có tính năng rời/loại thành viên nên chưa thành vấn đề; khi có, gateway phải cưỡng chế rời phòng.
- **Thứ tự triển khai thật** (bật gateway trước, rồi mới gỡ WebSocket khỏi chat-service) khác thứ tự của plan này (Task 8 gỡ trước vì đang phát triển cục bộ).

---

## Tự kiểm tra

1. Vì sao gateway **không** tự `emit('message:new')` ngay sau khi `message:send` thành công mà chờ tin quay về qua Redis? Điều gì sẽ hỏng với tin gửi bằng REST?
2. Giải thích lỗi `undefined === undefined` ở Task 4: điều kiện nào của môi trường làm nó bị khai thác, và vì sao thêm `secret &&` đóng được nó bất kể cấu hình?
3. Vì sao hai guard (`JwtAuthGuard` cấp class + `JwtOrInternalAuthGuard` cấp method) khiến gateway luôn nhận `401`? Cho ba cách sửa và nêu rủi ro của cách đã chọn.
4. Có hai cơ chế phát tin tới mọi instance (pub/sub của ta và Redis adapter của Socket.IO). Chỉ ra vì sao chúng gây tin tới hai lần, và vì sao `presence:update` lại **nên** dùng `server.to()` còn `message:new` thì dùng `server.local.to()`.
5. Một client WebSocket gửi `roomId = "../users/victim/room-ids#"`. Vẽ ra URL gateway sẽ gọi trước và sau Task 25. Vì sao gateway đính secret lại làm lỗi này nguy hiểm (confused deputy)?
6. Phân biệt ba kiểu lỗi mà `InternalChatClient` phải xử lý khác nhau: chat-service trả `{ isMember: false }`, trả `401`, và không trả lời. Mỗi kiểu nên dẫn tới ack nào, và vì sao?
7. Vì sao chat-service và gateway có thể cùng đọc/ghi `presence:*` mà không gọi API của nhau? Rủi ro của cách này là gì?
8. Task 8 được đặt *trước* phần dựng gateway dù ở production phải làm ngược lại. Vì sao plan chấp nhận điều này, và thứ tự triển khai đúng ở production là gì?
