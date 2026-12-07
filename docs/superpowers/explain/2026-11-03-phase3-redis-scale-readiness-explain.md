# Phase 3 — Giải thích chi tiết: Redis adapter + Presence bằng Redis Set

> Bản đọc hiểu của plan
> [`2026-11-03-phase3-redis-scale-readiness-plan.md`](../plans/2026-11-03-phase3-redis-scale-readiness-plan.md)
> (spec: [`design`](../specs/2026-11-03-phase3-redis-scale-readiness-design.md)).
>
> Với mỗi đoạn code: **nó nghĩa là gì → tại sao cần → tại sao chọn cách này → hoạt động thế nào.**
> Nên đọc [`phase2-explain`](./2026-11-01-phase2-realtime-websocket-explain.md) trước (Socket.IO gateway, ticket, room).
>
> ⚠️ Đã đối chiếu plan với git. Plan khớp code thật ở hầu hết chỗ, có 3 điều chỉnh nhỏ — xem
> [Điều chỉnh sau khi triển khai](#điều-chỉnh-sau-khi-triển-khai).
> Lưu ý: ở Phase 4–5 toàn bộ lớp WebSocket/presence ghi ở đây được **chuyển sang `gateway/`**
> (chat-service chỉ giữ phần đọc presence). Phase 3 là nơi các ý tưởng này ra đời.

---

## Mục lục

0. [Bài toán Phase 3 giải quyết](#0-bài-toán-phase-3-giải-quyết)
1. [Khái niệm cần nắm](#1-khái-niệm-cần-nắm)
2. [Bức tranh tổng thể](#2-bức-tranh-tổng-thể)
3. [Presence: vì sao phải là Set, không phải string](#3-presence-vì-sao-phải-là-set-không-phải-string)
4. [Task 1 — Dependency và hạ tầng test](#task-1--dependency-và-hạ-tầng-test)
5. [Task 2 — RedisModule và RedisIoAdapter](#task-2--redismodule-và-redisioadapter)
6. [Task 3 — Ticket chuyển sang Redis](#task-3--ticket-chuyển-sang-redis)
7. [Task 4 — PresenceService (Lua)](#task-4--presenceservice-lua)
8. [Task 5 — Tra cứu member của RoomsService](#task-5--tra-cứu-member-của-roomsservice)
9. [Task 6 — Gateway phát presence + harness nhiều instance](#task-6--gateway-phát-presence--harness-nhiều-instance)
10. [Task 7 — Heartbeat, crash, graceful shutdown](#task-7--heartbeat-crash-graceful-shutdown)
11. [Task 8 — GET /rooms/:roomId/presence](#task-8--get-roomsroomidpresence)
12. [Task 9 — main.ts và web client](#task-9--maints-và-web-client)
13. [Task 10 — Nghiệm thu](#task-10--nghiệm-thu)
14. [Điều chỉnh sau khi triển khai](#điều-chỉnh-sau-khi-triển-khai)
15. [Bảng quyết định thiết kế](#bảng-quyết-định-thiết-kế)
16. [Chuyện gì xảy ra khi… (kịch bản)](#chuyện-gì-xảy-ra-khi-kịch-bản)
17. [Giới hạn đã biết](#giới-hạn-đã-biết)
18. [Tự kiểm tra](#tự-kiểm-tra)

---

## 0. Bài toán Phase 3 giải quyết

Sau Phase 2, app chạy đúng **khi chỉ có 1 instance**. Chạy 2 instance sau load balancer là vỡ ba thứ:

| # | Vấn đề khi có nhiều instance | Cách giải |
|---|---|---|
| 1 | Alice nối vào instance A, Bob nối vào B. `server.to(room).emit()` ở A chỉ thấy socket **của A** → Bob không nhận tin | **Redis adapter** (pub/sub giữa các instance) |
| 2 | Ticket cấp ở A nằm trong `Map` RAM của A; client nối vào B → B không biết ticket → từ chối | Lưu ticket trong **Redis** (`SET EX` + `GETDEL`) |
| 3 | "Ai đang online?" nếu lưu trong RAM từng instance thì sai; nếu lưu 1 string thì mở 2 tab rồi đóng 1 tab → bị coi offline | **Redis Set** `socketId` mỗi user + **heartbeat** có TTL |

Thêm: endpoint `GET /rooms/:roomId/presence` và chấm "online" trên web.

---

## 1. Khái niệm cần nắm

| Thuật ngữ | Nghĩa |
|---|---|
| **Horizontal scaling** | Chạy nhiều bản app giống nhau thay vì nâng cấu hình 1 máy |
| **Load balancer (LB)** | Chia request/kết nối tới các instance |
| **Sticky session** | LB luôn đưa 1 client về cùng instance. Cần khi dùng HTTP long-polling. Phase 3 né được nhờ `websocket`-only |
| **Socket.IO adapter** | Lớp quyết định "emit tới room X thì gửi cho ai". Mặc định chỉ trong RAM 1 process |
| **Redis pub/sub** | Instance A `PUBLISH` một kênh, mọi instance đã `SUBSCRIBE` đều nhận. **Fire-and-forget** (không lưu) |
| **Redis Set** | Tập hợp không trùng: `SADD`, `SREM`, `SMEMBERS`, `SCARD` |
| **TTL / `EX`** | Key tự biến mất sau N giây |
| **`GETDEL`** | Đọc và xoá key trong **1 lệnh atomic** (Redis ≥ 6.2) |
| **Lua script trong Redis** | Nhiều lệnh chạy như một khối, không ai chen giữa → **atomic** |
| **Heartbeat** | Tín hiệu "tôi còn sống" gửi định kỳ; ngừng gửi → coi là chết |
| **Orphan socketId** | `socketId` còn nằm trong Set nhưng instance sở hữu nó đã chết |
| **Lazy cleanup (prune)** | Không có tiến trình dọn riêng; mỗi lần đọc/ghi thì tiện tay dọn rác |
| **Transition** | Chuyển trạng thái offline→online hoặc online→offline (chỉ phát event ở thời điểm này) |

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

Cấu trúc code mới:

```
src/redis/          RedisModule (1 client ioredis dùng chung) + RedisIoAdapter
src/realtime/       ws-ticket (Redis) · presence.service (Lua) · presence.controller · events.gateway (sửa)
test/               redis-cleanup · helpers · instance (khởi động cả app thật trên cổng ngẫu nhiên)
scripts/            test-infra.sh (Postgres + Redis không cần Docker)
```

---

## 3. Presence: vì sao phải là Set, không phải string

**Cách ngây thơ (bug gốc):**

```
connect  → SET presence:alice "online"
close    → DEL presence:alice
```

Alice mở tab 1, tab 2. Đóng tab 1 → `DEL` → **offline**, dù tab 2 vẫn mở. Sai.

**Cách đúng:** mỗi user một **Set** các `socketId` đang sống.

```
presence:user:alice = { sockA, sockB }        ← nguồn sự thật
presence:socket:sockA = "alice"   (TTL 60s)   ← "heartbeat": socket này còn sống
presence:socket:sockB = "alice"   (TTL 60s)
```

| Sự kiện | Set sau đó | Phát event? |
|---|---|---|
| Tab 1 mở | `{A}` (trước đó rỗng) | ✅ `online:true` |
| Tab 2 mở | `{A,B}` | ❌ (đã online rồi) |
| Đóng tab 1 | `{B}` | ❌ (vẫn online) |
| Đóng tab 2 | `{}` | ✅ `online:false` |

**Vì sao cần thêm key heartbeat?** Nếu instance A bị `kill -9`, không ai chạy `SREM`. `sockA` nằm mãi
trong Set → Alice "online ảo" vĩnh viễn. Key heartbeat có TTL: không ai gia hạn → tự biến mất sau 60s →
lần đọc/ghi sau phát hiện `sockA` không còn heartbeat → loại khỏi Set (**prune**).

> Set = "ai được tính"; heartbeat = "người đó còn sống không".

---

## Task 1 — Dependency và hạ tầng test

**Cài:** `ioredis` (client Redis) và `@socket.io/redis-adapter`.

*Vì sao `ioredis`?* Adapter hỗ trợ cả `node-redis` và `ioredis`; `ioredis` phổ biến trong hệ Nest và có
`defineCommand` (đăng ký Lua script thành method) — dùng ở Task 4.

### `scripts/test-infra.sh`

Môi trường không có Docker vẫn dựng được Postgres + Redis **native**. Idempotent (chạy lại không sao):
chỉ khởi động service nếu `pg_isready` / `redis-cli ping` thất bại, tạo DB `chat_dev`, `chat_test`, và
`.env.test` nếu chưa có.

### `docker-compose.yml` thêm `redis:7-alpine`

Cần Redis **≥ 6.2** vì `GETDEL`. (Redis 7 thoả.)

### `test/jest.env.ts`

```ts
process.env.REDIS_URL ??= 'redis://localhost:6379/1';
```

`??=` = "chỉ gán nếu chưa có". Redis có 16 database đánh số 0–15; **test luôn dùng db 1** để không bao giờ
đụng dữ liệu dev ở db 0.

### `test/redis-cleanup.ts`

```ts
if ((redis.options.db ?? 0) === 0) throw new Error('Refusing to flush Redis db 0 ...');
await redis.flushdb();
```

`flushdb` xoá sạch database hiện tại — cực nguy hiểm nếu trỏ nhầm vào db 0 của dev. Dòng `throw` là
**lan can an toàn**. Gọi trong `beforeEach` để mỗi test bắt đầu từ Redis rỗng.

### `test/helpers.ts`

| Hàm | Làm gì | Vì sao cần |
|---|---|---|
| `connectSocket(url, ticket)` | Tạo client Socket.IO, resolve khi `connect`, reject khi `connect_error` | `forceNew` + `reconnection:false` → mỗi test một kết nối sạch, không tự nối lại làm nhiễu |
| `emitWithAck` | Bọc `emit` + callback thành Promise | Dùng được `await` |
| `waitFor(fn, timeout)` | Poll mỗi 25ms đến khi `fn()` đúng | Test bất đồng bộ **không dùng `sleep` cứng** để chờ điều kiện — nhanh hơn và ít flaky hơn |
| `sleep` | Chờ cố định | Chỉ dùng khi *chứng minh điều gì KHÔNG xảy ra* (vd. "không có event thứ hai") |

---

## Task 2 — RedisModule và RedisIoAdapter

### `redis.constants.ts`

```ts
export const REDIS = Symbol('REDIS');
```

Token để Nest inject. Dùng `Symbol` thay vì class vì `Redis` (ioredis) không phải provider của Nest;
Symbol đảm bảo không trùng tên với token khác.

### `RedisModule`

```ts
@Global() @Module({ providers: [{ provide: REDIS, useFactory: () => new Redis(url, { maxRetriesPerRequest: 3 }) }], exports: [REDIS] })
export class RedisModule implements OnApplicationShutdown {
  async onApplicationShutdown() { await this.redis.quit(); }
}
```

- `@Global()` → module nào cũng `@Inject(REDIS)` được, khỏi import lại.
- `maxRetriesPerRequest: 3` → Redis sập thì lệnh **báo lỗi sau 3 lần** thay vì treo vô hạn (mặc định ioredis
  retry mãi → request treo, khó phát hiện).
- `quit()` khi tắt app: gửi `QUIT` rồi đóng **êm** (chờ lệnh đang bay xong), khác `disconnect()` cắt ngang.
  Test `redis.status === 'end'` chứng minh kết nối đã đóng thật.

### `RedisIoAdapter`

```ts
export class RedisIoAdapter extends IoAdapter {
  createIOServer(port, options) {
    const server = super.createIOServer(port, options) as Server;
    const pub = this.redis.duplicate();
    const sub = this.redis.duplicate();
    this.clients.push(pub, sub);
    server.adapter(createAdapter(pub, sub));
    return server;
  }
  async dispose() { await Promise.all(this.clients.splice(0).map(c => c.quit().catch(() => undefined))); }
}
```

**Nó làm gì:** thay "bộ phân phối trong RAM" của Socket.IO bằng bộ phân phối qua Redis pub/sub.
`server.to(room).emit(...)` ở A → adapter `PUBLISH` lên Redis → adapter ở B nhận → B phát cho socket
**local** của B trong room đó.

**Vì sao `duplicate()` hai lần?** Một connection Redis đã `SUBSCRIBE` rơi vào *subscriber mode* — **không
chạy được lệnh thường** nữa. Nên cần: `pub` (publish), `sub` (subscribe), và client gốc (SET/GET/Lua) —
ba kết nối riêng.

**Vì sao có `dispose()`?** Hai connection `duplicate` do adapter tự tạo, Nest không biết để đóng. Nếu không
`quit()` thì Jest báo "open handle" và process không thoát. Nest gọi `dispose()` tự động khi `app.close()`.

**Hệ quả quan trọng:** code gateway `this.server.to(roomId).emit('message:new', ...)` **không phải sửa gì**.
`socket.join/leave` vẫn là local (mỗi instance chỉ biết socket của mình) — adapter lo phần liên-instance.

### Hai test — đáng chú ý nhất là test **đối chứng**

1. Có adapter: A emit → client ở B nhận được.
2. **Control:** *không* adapter → client ở B **không** nhận (chờ 300ms).

Test (2) chứng minh test (1) pass **vì adapter**, chứ không phải ngẫu nhiên (vd. hai app vô tình dùng chung
server). Đây là cách kiểm tra "feature này thật sự có tác dụng".

---

## Task 3 — Ticket chuyển sang Redis

```ts
async issue(userId, ttlSec = 30) {
  const ticket = randomBytes(24).toString('hex');
  await this.redis.set(`ws:ticket:${ticket}`, userId, 'EX', ttlSec);
  return ticket;
}
async consume(ticket) {
  return this.redis.getdel(`ws:ticket:${ticket}`);
}
```

| So với Phase 2 (`Map` RAM) | Phase 3 (Redis) |
|---|---|
| Ticket chỉ dùng được ở instance cấp | Dùng được ở **mọi** instance |
| Phải tự quét xoá ticket hết hạn | Redis tự xoá nhờ `EX` |
| "dùng 1 lần" = `Map.delete` | `GETDEL` atomic, đúng **cả khi hai instance consume cùng lúc** |

**Vì sao `GETDEL` mà không `GET` rồi `DEL`?** Hai lệnh rời nhau có kẽ hở: hai instance cùng `GET` thấy
ticket → cả hai cho vào → ticket dùng 2 lần. `GETDEL` là một lệnh → đúng một bên nhận giá trị, bên kia
nhận `null`. Test "hai consume đồng thời → đúng 1 thắng" kiểm chứng điều này.

> `randomBytes(24).toString('hex')` = 24 byte → **48 ký tự hex** (không phải 64; đừng nhầm với chuỗi 32 byte).

### Sửa các nơi gọi (TypeScript chỉ đường)

Đổi `issue/consume` thành `async` → compiler báo lỗi chỗ nào quên `await`:
- `AuthController.wsTicket` → `async` + `await issue(...)`.
- Middleware trong `afterInit` → `await consume(...)` và bọc `try/catch` (Redis lỗi cũng → `Unauthorized`, không
  để lộ lỗi nội bộ, không treo kết nối).
- `events.gateway.spec`: `sed -i 's/wsTicketService\.issue(/await wsTicketService.issue(/g'` — thêm `await`
  hàng loạt.

### `transports: ['websocket']` — bỏ long-polling

Mặc định Socket.IO bắt đầu bằng HTTP long-polling rồi mới nâng cấp WebSocket. Long-polling gồm **nhiều request
HTTP độc lập** thuộc cùng một "session" → nếu LB đưa request 1 tới A, request 2 tới B thì B không biết
session → lỗi. Giải pháp thường là *sticky session*.

`websocket`-only → mỗi client chỉ có **một kết nối TCP** tới đúng một instance suốt đời → LB không cần
sticky, chỉ cần hỗ trợ WebSocket upgrade. Đánh đổi: client/mạng không hỗ trợ WebSocket sẽ không kết nối
được (hiếm ngày nay).

---

## Task 4 — PresenceService (Lua)

### Vì sao Lua?

Mỗi thao tác presence gồm nhiều lệnh (đọc Set, xoá socket chết, thêm socket, đặt heartbeat…). Nếu gửi từng
lệnh, **hai instance chạy xen kẽ** → race. Ví dụ `connect` đếm Set rỗng (→ "chuyển online") trong khi
instance khác cũng đang thêm vào Set → cả hai tưởng mình là "người đầu tiên" → phát `online:true` hai lần.
Redis chạy **một script Lua trọn vẹn** không bị xen → thao tác atomic.

### `PRESENCE_OPTIONS`

```ts
{ heartbeatTtlSec: 60, refreshIntervalMs: 20_000 }
```

Tiêm qua token (không hardcode) để **test dùng giá trị ngắn** (TTL 1s) thay vì chờ 60s thật. Quy tắc:
`refresh` (20s) = TTL/3 → bỏ lỡ được ~2 lần refresh mà vẫn chưa hết hạn.

### `PRUNE_LUA` — hàm dùng chung

```lua
local function prune(userKey)
  local members = redis.call('SMEMBERS', userKey)
  for _, id in ipairs(members) do
    if redis.call('EXISTS', 'presence:socket:' .. id) == 0 then
      redis.call('SREM', userKey, id)
    end
  end
  return redis.call('SCARD', userKey)
end
```

Duyệt mọi socketId trong Set; cái nào **không còn key heartbeat** → là orphan → `SREM`. Trả số socket sống
còn lại. Độ phức tạp O(số tab của 1 user) — nhỏ.

### Bốn lệnh

| Lệnh | Các bước | Trả về |
|---|---|---|
| `presenceConnect` | `prune` → ghi nhớ `before` → `SADD` → `SET heartbeat EX` → (sau fix) `EXPIRE userKey` | `1` nếu `before == 0` (offline→online) |
| `presenceDisconnect` | `SREM` (ghi `removed`) → `DEL heartbeat` → `prune` | `1` nếu `removed == 1` **và** Set rỗng (online→offline) |
| `presenceTouch` | `SADD` + `SET heartbeat EX` (+ `EXPIRE`) | luôn `1` |
| `presenceIsOnline` | `prune` → `SCARD > 0` | `1/0` |

Chi tiết đáng nhớ:

- **`prune` chạy TRƯỚC khi đếm `before`** ở `connect`: nếu Set chỉ có orphan, sau prune là rỗng → connect
  được tính là *offline→online* (test "chỉ có orphan thì connect vẫn là transition").
- **`disconnect` trả `removed == 1 and left == 0`**, không chỉ `left == 0`: ngắt một socket **không có
  trong Set** (đã bị xoá rồi / chưa từng có) thì **không** được coi là chuyển trạng thái → không phát
  `online:false` trùng lặp. Đây là cơ chế chống trùng ở graceful shutdown (Task 7).
- **`touch` = `SADD` + `SET`** (idempotent): nếu event-loop bị đứng lâu làm heartbeat lỡ hết hạn nhưng socket
  vẫn thật sự kết nối, lần `touch` kế **tự chữa lành** (đưa lại vào Set + gia hạn).

### `defineCommand`

```ts
this.client.defineCommand('presenceConnect', { numberOfKeys: 1, lua: `...` });
await this.client.presenceConnect(userKey, socketId, userId, ttl);
```

ioredis gửi script bằng `EVALSHA` (hash) cho nhẹ, tự `EVAL` lại nếu Redis chưa có script. `numberOfKeys: 1`
→ tham số đầu là `KEYS[1]`, còn lại là `ARGV[...]`. Gọi trong `onModuleInit`; định nghĩa lại cùng tên trên client
dùng chung là vô hại.

> ⚠️ Script tự **ghép tên key thứ hai** trong Lua (`'presence:socket:' .. id`) thay vì truyền qua `KEYS`.
> Chạy tốt trên 1 node Redis nhưng **không an toàn với Redis Cluster** (các key phải khai báo trước để
> định tuyến slot). Plan đã ghi rõ nằm ngoài phạm vi.

### `onlineAmong` dùng pipeline

```ts
const pipeline = this.client.pipeline();
for (const id of userIds) pipeline.presenceIsOnline(userKey(id));
const results = await pipeline.exec();
```

Gửi N script trong **một round-trip** thay vì N → danh sách member 100 người chỉ tốn 1 lượt mạng. Mỗi script
vẫn atomic riêng.

### 12 test — đọc theo nhóm

| Nhóm | Chứng minh |
|---|---|
| connect đầu `true`, thứ hai `false` | Chỉ transition mới là `true` |
| "đóng 1 trong 2 tab vẫn online" | **Bug gốc đã hết** |
| "chỉ offline khi socket cuối đi" | `disconnect` cuối `true`, heartbeat bị xoá |
| disconnect socket lạ/đã xoá → `false` | Không có transition giả |
| orphan bị prune; connect khi chỉ có orphan → `true` | Crash safety |
| TTL 1s: im lặng thì offline; `touch` giữ online; `touch` hồi sinh | Heartbeat đúng |
| `onlineAmong` + danh sách rỗng | Pipeline đúng, biên rỗng không crash |

---

## Task 5 — Tra cứu member của RoomsService

```ts
listMemberIds(roomId)  → userId của mọi member trong phòng
listRoomIdsOf(userId)  → roomId của mọi phòng user tham gia
```

Chỉ đọc bảng `RoomMember` (`select` đúng 1 cột). Dùng cho:
- `listRoomIdsOf` → gateway biết **phát `presence:update` tới những phòng nào**.
- `listMemberIds` → controller biết **cần kiểm tra online cho những ai**.

Test có ca "id không tồn tại → mảng rỗng" (không throw).

---

## Task 6 — Gateway phát presence + harness nhiều instance

### `test/instance.ts` — khởi động app **thật** nhiều lần

```ts
Test.createTestingModule({ imports: [AppModule] })
  .overrideProvider(PRESENCE_OPTIONS).useValue({ ...DEFAULT, ...presence })
```

Dựng nguyên `AppModule` + `RedisIoAdapter` trên cổng ngẫu nhiên (`listen(0)`). Mỗi instance có Prisma/Redis
connection riêng nhưng **chung Postgres + Redis** — mô phỏng sát 2 server thật sau LB, ngay trong 1 process
test. `overrideProvider` cho phép mỗi instance dùng TTL/refresh khác nhau (cần cho test crash).

### Hook trong gateway

```ts
async handleConnection(client) {
  const cameOnline = await this.presenceService.connect(userId, client.id);
  if (cameOnline) await this.broadcastPresence(userId, true);
}
async handleDisconnect(client) {
  const userId = client.data.userId; if (!userId) return;
  const wentOffline = await this.presenceService.disconnect(userId, client.id);
  if (wentOffline) await this.broadcastPresence(userId, false);
}
private async broadcastPresence(userId, online) {
  const roomIds = await this.roomsService.listRoomIdsOf(userId);
  if (roomIds.length === 0) return;
  this.server.to(roomIds).emit('presence:update', { userId, online });
}
```

- **Chỉ phát khi chuyển trạng thái** (`cameOnline` / `wentOffline`) — mở 5 tab không spam 5 event.
- **Phát tới các room mà user là *member*** (không phải room đã `subscribe`): lúc vừa connect, socket chưa
  subscribe room nào; nếu phát theo "đã subscribe" thì người khác chẳng bao giờ thấy user online.
  `server.to([a, b, c])` nhận **mảng** room; Socket.IO tự khử trùng (một socket ở nhiều room chỉ nhận **một**
  lần).
- **`try/catch` + log, không throw:** lỗi Redis lúc ghi presence **không được** làm rớt kết nối chat.
  Presence là tính năng phụ.
- **Vì sao lần này dùng `handleConnection` được, trong khi Phase 2 phải dùng middleware?** Phase 2 cần
  *từ chối* kết nối → phải ở middleware (để client nhận `connect_error`). Còn đây chỉ *ghi nhận* một kết nối
  **đã được chấp nhận** → `handleConnection` đúng chỗ. Và `client.data.userId` đã được middleware gắn sẵn.

### Đối chiếu kết quả test (multi-instance, 5 test)

| Test | Ý nghĩa |
|---|---|
| `message:new` gửi ở A tới subscriber ở B | Adapter thật sự chạy end-to-end |
| ticket cấp ở A dùng được ở B, **một lần** (lần hai ở A bị từ chối) | Ticket trên Redis |
| `online:true` xuyên instance | Presence broadcast qua adapter |
| 2 tab (khác instance) → không phát lần 2; đóng tab 1 → không offline; đóng tab 2 → `online:false` | **Bug string đã hết, kể cả đa instance** |
| user không phải member → không nhận presence | Không rò thông tin sang phòng lạ |

Lưu ý cách viết: để khẳng định "**không** có event thứ hai", test `sleep(250)` rồi kiểm mảng — chờ *đủ lâu*
để event (nếu có bug) kịp tới. Còn khẳng định "có event" thì dùng `waitFor` (nhanh, không chờ thừa).

---

## Task 7 — Heartbeat, crash, graceful shutdown

### Heartbeat timer

```ts
this.heartbeatTimer = setInterval(() => void this.refreshHeartbeats(), refreshIntervalMs);
this.heartbeatTimer.unref();
```

```ts
const local = [...this.server.sockets.sockets.values()].filter(s => s.data.userId);
await Promise.allSettled(local.map(s => presenceService.touch(s.data.userId, s.id)));
```

- **Chỉ gia hạn socket *local*** (`this.server.sockets.sockets` là socket kết nối vào *chính instance này*).
  Instance A không gia hạn socket của B. Vì thế khi A chết → socket của A không ai gia hạn → hết TTL → bị prune.
  Đây chính là cơ chế phát hiện crash.
- `.unref()` → timer **không giữ process sống**; không thì app/Jest không thoát được.
- `Promise.allSettled` + log từng lỗi → một socket lỗi không làm hỏng cả lượt refresh.
- `void this.refreshHeartbeats()` → cố ý không `await` trong callback timer (và `void` để lint không kêu
  "floating promise").

### Graceful shutdown

```ts
async onModuleDestroy() {
  if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
  const local = [...(this.server?.sockets?.sockets.values() ?? [])];
  await Promise.all(local.map(s => this.handleDisconnect(s)));
}
```

Tắt êm (SIGTERM): dừng timer, rồi chạy đường `disconnect` cho **mọi socket local** → `SREM` + phát
`online:false` nếu đó là socket cuối của user. Khác crash (`kill -9`): ở đây user chuyển offline **ngay**,
không phải chờ 60s.

Sau đó Nest đóng socket → `handleDisconnect` chạy **lần nữa** cho cùng socket → nhưng `presenceDisconnect`
trả `0` vì `removed == 0` → **không phát `online:false` lần hai**. (Test: `events.filter(!online)` có đúng 1.)
Dấu `?.` / `?? []` phòng khi `server` chưa khởi tạo (module huỷ trước khi gateway init).

`main.ts` phải `enableShutdownHooks()` thì Nest mới chạy `onModuleDestroy` khi nhận SIGTERM/SIGINT.

### 3 test lifecycle

| Test | Cách mô phỏng | Chứng minh |
|---|---|---|
| Sống qua TTL | TTL 1s, refresh 200ms, chờ 1.6s | Timer gia hạn đúng |
| **Crash** | TTL 1s, refresh **600 000ms** (không bao giờ kịp) → như `SIGKILL` | Orphan bị prune, Set về 0 |
| Graceful | `leaving.close()` | `online:false` đúng 1 lần, Set rỗng |

Mẹo hay: không cần thực sự `kill -9` process — chỉ cần chọn `refreshInterval ≫ TTL` là tạo đúng hiện tượng
"instance im lặng" mà các instance khác quan sát.

---

## Task 8 — `GET /rooms/:roomId/presence`

```ts
@Controller('rooms') @UseGuards(JwtAuthGuard)
export class PresenceController {
  @Get(':roomId/presence')
  async getPresence(@Req() req, @Param('roomId') roomId) {
    await this.roomsService.assertMember(req.user.id, roomId);   // 403 nếu không phải member
    const memberIds = await this.roomsService.listMemberIds(roomId);
    return { onlineUserIds: await this.presenceService.onlineAmong(memberIds) };
  }
}
```

**Vì sao cần REST khi đã có `presence:update`?** Event chỉ là **delta** (thay đổi). Client mới mở phòng, hoặc
vừa reconnect, hoặc lỡ event (pub/sub không lưu) thì **không biết trạng thái hiện tại**. REST là
**nguồn sự thật**; event chỉ để cập nhật nhanh.

**Vì sao `assertMember`?** Không để người ngoài dò xem ai đang online trong phòng riêng (tái dùng hàm Phase 1/2).

`RealtimeModule` thêm `controllers` và `PassportModule` (guard JWT cần Passport trong ngữ cảnh module này).

Test: 401 không token · 403 không phải member · chỉ liệt kê member **đang online** (không liệt kê người offline) ·
2 tab đóng lần lượt → vẫn online → rồi offline (kiểm ở tầng HTTP).

---

## Task 9 — `main.ts` và web client

### `main.ts`

```ts
app.useWebSocketAdapter(new RedisIoAdapter(app, app.get<Redis>(REDIS)));
app.enableShutdownHooks();
```

Production phải **gắn adapter** (test `createInstance` đã tự gắn, nhưng `main.ts` thì phải làm tay) và bật hook
tắt êm. Hai dòng này không có test tự động (đã miễn theo spec) — chỉ được kiểm bằng smoke test ở Task 10.

### Proxy `web/app/api/rooms/[roomId]/presence/route.ts`

Cùng mô hình BFF Phase 2: trình duyệt gọi Next.js, Next.js dùng `nestFetch` gắn token từ cookie httpOnly rồi
gọi NestJS. Trình duyệt không bao giờ thấy JWT.

### `chat-client.tsx`

- `transports: ['websocket']` — khớp server.
- `socket.on('connect')`: subscribe room đang mở **và** `loadPresence(roomId)` — vì khi mất kết nối có thể đã lỡ
  delta.
- `selectRoom`: đặt `activeRoomIdRef.current = roomId` **ngay lập tức** (không chờ effect) rồi mới
  `loadPresence`, nếu không `loadPresence` so sánh với giá trị ref cũ → bỏ kết quả.
- `loadPresence` kiểm `roomId === activeRoomIdRef.current` trước khi `setState` — chống **kết quả cũ về muộn**:
  chuyển phòng nhanh A→B, phản hồi của A đến sau B thì không được ghi đè.

> Plan ban đầu **tự vá cục bộ** danh sách online theo `presence:update`. Code thật đã đổi — xem mục
> [Điều chỉnh](#điều-chỉnh-sau-khi-triển-khai) (#3).

---

## Task 10 — Nghiệm thu

1. `tsc` (`src/` và `web/`) + `npm run build` + `npm test`.
2. Chạy **hai lần** `npm test && npm test` — bắt lỗi phụ thuộc thứ tự/flaky (tất cả spec dùng chung 1 Postgres và
   1 Redis nên chạy tuần tự `maxWorkers: 1`).
3. **Smoke test hai process thật:**
   ```bash
   PORT=3000 node dist/main.js & P1=$!
   PORT=3002 node dist/main.js & P2=$!
   curl ... localhost:3000/auth/me   # 401
   curl ... localhost:3002/auth/me   # 401
   kill -TERM $P1 $P2; wait ...
   ```
   Hai instance cùng lên (guard chạy → 401 chứ không phải 500/refused) và thoát **êm** sau SIGTERM, không stack
   trace — xác nhận shutdown hook không treo.
4. Tick checklist trong spec.

---

## Điều chỉnh sau khi triển khai

Đối chiếu plan với commit `9845b81` và `e5a1a3e`:

| # | Plan | Code thật | Vì sao |
|---|---|---|---|
| 1 | Lua `presenceConnect`/`presenceTouch` **không** đặt TTL cho key Set `presence:user:{id}` (dù spec §Key ghi "3 × `HEARTBEAT_TTL`") | Thêm `redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]) * 3)` vào cả hai script; thêm test `ttl ∈ (0, 3]` | Nếu instance chết và user không bao giờ quay lại, key Set (dù chỉ chứa orphan) **nằm mãi** trong Redis — rò rỉ bộ nhớ chậm. `EXPIRE` sau mỗi lần connect/touch → Set tự biến mất sau 3×TTL nếu không ai gia hạn |
| 2 | Không có test cho race "connect rồi ngắt ngay" | Thêm test `leaves no orphan socket when clients connect and disconnect immediately` (15 vòng xen A/B) | Chứng minh `handleConnection` đang chạy dở khi client đóng **không** để lại socketId mồ côi. *Quan sát thêm:* commit chỉ thêm test, không đổi `events.gateway.ts` — đảm bảo này dựa vào việc lệnh `connect` đã được đẩy lên cùng một kết nối ioredis **trước** lệnh `disconnect`, và Redis chạy tuần tự theo thứ tự nhận |
| 3 | Web: `presence:update` → vá cục bộ `onlineUserIds` (thêm/bớt `userId`) | Web: `presence:update` → **gọi lại** `loadPresence(activeRoom)`; `selectRoom` thêm `setOnlineUserIds([])` | Socket **đã subscribe mọi phòng đã mở**, nên nhận cả `presence:update` của người **không thuộc phòng đang xem** → vá cục bộ làm danh sách chứa userId lạ, đếm sai. Re-fetch từ API (nguồn sự thật) luôn đúng. Xoá danh sách khi đổi phòng để khỏi hiện số của phòng trước |

Điểm 3 cũng khớp với mục "Giới hạn đã biết" của spec: `presence:update` chỉ là **advisory**.

---

## Bảng quyết định thiết kế

| Quyết định | Lựa chọn | Lý do | Đã loại |
|---|---|---|---|
| Adapter | `@socket.io/redis-adapter` (pub/sub) | Đơn giản, đủ cho 1 Redis | `redis-streams-adapter` (nặng hơn); sharded adapter (cần Redis Cluster) |
| Transport | `websocket`-only | Không cần sticky session | Giữ polling + sticky LB |
| Ticket | `SET EX` + `GETDEL` | Atomic, dùng 1 lần, TTL do Redis lo | `Map` RAM |
| Redis client | `ioredis` | Phổ biến + `defineCommand` cho Lua | `node-redis` |
| Presence | Redis **Set** `socketId`/user | Đúng nhiều tab/device | 1 string flag (bug) |
| Crash safety | Heartbeat key TTL + prune lười | Không cần tiến trình dọn, không `SCAN` | Set theo instance + `SCAN`; bỏ qua crash |
| Atomic | Lua script | Không race giữa instance | Lệnh rời + `WATCH`/`MULTI` (phức tạp hơn) |
| Phạm vi presence | Global + truy vấn theo room (member từ DB) | Ghi ít key, không phụ thuộc subscribe | Set theo room (ghi nhiều key) |
| Phát event | Chỉ khi **chuyển trạng thái**, tới **mọi phòng user là member** | Không spam; hoạt động ngay khi vừa connect | Phát mỗi tab; phát theo phòng đã subscribe |
| Test | Redis thật, 2 app thật cùng process | Phát hiện lỗi thật (adapter, Lua, TTL) | Mock Redis (không bắt được lỗi Lua) |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Kịch bản | Kết quả |
|---|---|
| Alice mở 3 tab, đóng 2 | Vẫn online, không event. Đóng tab cuối → `online:false` |
| Instance A bị `kill -9`, Alice chỉ có socket ở A | Không event `offline`. Sau ≤ 60s heartbeat hết hạn → `GET .../presence` thấy Alice offline. Client chỉ biết khi **gọi lại REST** |
| Instance A bị SIGTERM | Gateway dọn socket → `online:false` **ngay** |
| Redis sập vài giây | `message:new`/`presence:update` đang bay **mất** (pub/sub không lưu); lịch sử vẫn lấy lại qua REST; presence ghi lỗi chỉ được log, không rớt chat |
| Event cũ tới sau event mới (đảo thứ tự giữa các instance) | Web re-fetch API → luôn đúng trạng thái hiện tại |
| Hai instance consume cùng một ticket | `GETDEL` → đúng một bên thành công |
| Event-loop instance bị đứng > 60s | Heartbeat hết hạn dù socket sống → lần `touch` tiếp theo **tự chữa lành** |
| User đóng tab ngay khi `handleConnection` còn chạy | Lệnh connect/disconnect đi tuần tự trên 1 kết nối Redis → không để lại orphan (có test race) |
| Redis lỗi trong middleware auth | `catch` → `Unauthorized` (từ chối an toàn) |

---

## Giới hạn đã biết

- `presence:update` là **advisory** — có thể đảo thứ tự giữa các instance; client coi REST là nguồn sự thật.
- Instance crash **không phát** `online:false` (không ai chạy handler). Có thể thêm "reaper" ở Phase 9. (Phase 9: không làm; vẫn mở.)
- Pub/sub fire-and-forget: instance mất Redis tạm thời lỡ event đang bay.
- Lua tự ghép tên key → **không dùng được với Redis Cluster** (ngoài phạm vi).
- *Quan sát thêm:* mỗi `broadcastPresence` truy vấn DB (`listRoomIdsOf`) — user có nhiều phòng và nhiều lần
  online/offline dồn dập sẽ gây tải DB; chấp nhận được ở quy mô hiện tại.
- *Quan sát thêm:* `onlineAmong` chạy N script cho N member — phòng rất lớn (hàng nghìn người) nên phân trang
  hoặc cache.

---

## Tự kiểm tra

1. Vì sao `server.to(room).emit()` không cần sửa dù chạy nhiều instance?
2. Vì sao cần ba connection Redis (gốc, pub, sub)?
3. Test "control: không adapter" chứng minh điều gì mà test có adapter không chứng minh được?
4. `GETDEL` giải quyết race nào mà `GET` + `DEL` không giải quyết được?
5. Vì sao cần cả Set **và** key heartbeat? Bỏ một trong hai thì hỏng ở tình huống nào?
6. `disconnect` trả `removed == 1 and left == 0` — nếu chỉ `left == 0` thì graceful shutdown gặp lỗi gì?
7. Vì sao `touch` chỉ duyệt socket **local** mà không duyệt toàn bộ Redis?
8. Vì sao `refreshIntervalMs` nên nhỏ hơn `heartbeatTtlSec` đáng kể?
9. Vì sao phát `presence:update` theo phòng user là *member* chứ không theo phòng đã *subscribe*?
10. Vì sao web chuyển từ "vá cục bộ" sang "re-fetch" khi nhận `presence:update`?
11. Vì sao `.unref()` timer, và `redis.quit()` khác `disconnect()` thế nào?
12. Test crash dùng `refreshIntervalMs = 600000` — vì sao không cần `kill -9` thật?
