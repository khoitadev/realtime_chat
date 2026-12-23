# Phase 1 — Auth + Rooms + Messages (NestJS monolith)
<!-- replay: base=e890cc9 end=aff4e97 -->

> **Phase này làm gì.** Dựng từ con số 0 một **NestJS monolith phẳng** (một process, không `apps/*`) chạy trên Postgres qua Prisma:
> đăng ký / đăng nhập / làm mới phiên / đăng xuất, tạo & tham gia phòng, gửi & đọc tin nhắn qua REST.
> Chưa có WebSocket, Redis, role trong phòng hay tách service — những thứ đó thuộc các phase sau.
>
> - **Spec:** [`2026-10-11-phase1-auth-rooms-messages-design.md`](../specs/2026-10-11-phase1-auth-rooms-messages-design.md) · **Roadmap:** [`2026-10-10-realtime-chat-v2-roadmap-design.md`](../specs/2026-10-10-realtime-chat-v2-roadmap-design.md)
> - **Điều kiện đọc trước:** không có — đây là phase đầu tiên. Bạn chỉ cần biết TypeScript/Node cơ bản và SQL cơ bản.
> - **Trạng thái xác minh:** plan này được kiểm chứng bằng công cụ replay (`scripts/plan-replay`): áp dụng từng bước lên commit nền `e890cc9` (repo chỉ có tài liệu), chạy lệnh thật trên Postgres thật, rồi so cây file với commit cuối phase `aff4e97`. Lần replay xanh gần nhất: **2026-12-21**.
> - **Cách đọc:** làm lần lượt từ Task 1 đến hết. Mỗi task kết thúc bằng một commit và ở trạng thái xanh (test pass, `tsc` sạch). Phần "⚠ Lỗi hay gặp" ghi lại những chỗ người đi trước đã vấp, kèm lý do và các phương án — đừng bỏ qua.

---

## 0. Bài toán

Hệ thống chat gốc (`realtime-chat-system`) có hai lỗi nền tảng. Phase 1 xây lại phần lõi **đúng ngay từ đầu** để các phase sau xây tiếp trên một nền chắc:

| # | Vấn đề | Hậu quả nếu làm sai | Cách giải ở Phase 1 | Task |
|---|---|---|---|---|
| 1 | Refresh token bị **dùng lại** (reuse) nhưng chỉ thu hồi đúng token đó | Kẻ trộm token vẫn giữ các phiên khác còn hiệu lực | Phát hiện dùng lại → thu hồi **toàn bộ** phiên của user | 9 |
| 2 | Phân trang tin nhắn bằng `OFFSET` | Tin mới chen vào giữa hai lần gọi làm **lặp hoặc sót** tin; `OFFSET` lớn thì chậm | Phân trang bằng **cursor `(createdAt, id)`**, không bao giờ `OFFSET`/`skip` | 17, 18 |
| 3 | Test chạy chung DB với dev, hoặc mock DB | Xoá nhầm dữ liệu dev; test xanh mà DB thật vẫn lỗi | TDD trên **Postgres thật**, DB test riêng, jest chạy tuần tự | 3, 20 |

**Vì sao bắt đầu bằng monolith?** Nguyên tắc của roadmap: *chỉ tách service khi có lý do thật* (scale độc lập, ranh giới dữ liệu rõ, công nghệ lưu trữ khác nhau). Bắt đầu nhỏ để hiểu từng quyết định, rồi tách dần ở các phase sau (auth-service ở Phase 4, gateway ở Phase 5…).

**Phạm vi — không làm ở phase này:** WebSocket/realtime (Phase 2), presence & Redis (Phase 3), tách service (Phase 4+), role trong phòng, rate limiting, tìm kiếm, thông báo, analytics.

---

## 1. Khái niệm cần nắm

Phase 1 là nền của tất cả, nên phần này giải thích kỹ hơn các phase sau. Đọc một lượt trước khi code; quay lại tra khi gặp.

### 1.1 Xác thực: JWT access token + refresh token

| Thuật ngữ | Giải thích |
|---|---|
| **Access token (JWT)** | "Thẻ ra vào" **ngắn hạn** (15 phút). Server **không lưu** nó — chỉ cần kiểm chữ ký là biết hợp lệ (*stateless*). |
| **JWT** | JSON Web Token: 3 phần `header.payload.signature`, mã hoá base64url. Payload ở đây chỉ có `{ sub: userId }`. Chữ ký tạo bằng `JWT_SECRET`; sửa payload là chữ ký sai ngay. |
| **Refresh token** | "Thẻ đổi thẻ" **dài hạn** (7 ngày): dùng để xin access token mới khi cái cũ hết hạn. Ở đây là chuỗi **ngẫu nhiên đục (opaque)** 48 byte; server **có lưu** (*stateful*) để kiểm soát và thu hồi. |
| **Vì sao hai loại token?** | Nếu chỉ có một token dài hạn mà bị lộ thì kẻ trộm dùng được cả tuần và server không thu hồi được (stateless). Nếu chỉ có token ngắn hạn thì người dùng phải gõ mật khẩu mỗi 15 phút. Tách đôi: access token lộ chỉ nguy hiểm ~15 phút; quyền "đăng nhập lâu dài" nằm ở refresh token — thứ server nắm trong tay. |
| **Rotation (xoay vòng)** | Mỗi lần dùng refresh token, token cũ bị **thu hồi** và cấp token mới. Token chỉ dùng được **một lần**. |
| **Reuse detection** | Nếu một token **đã thu hồi** lại được đem ra dùng ⇒ có hai bên cùng giữ một bản sao ⇒ nhiều khả năng token bị đánh cắp. Phản ứng: thu hồi mọi phiên. |
| **Hash một chiều** | Biến chuỗi thành "dấu vân tay" không đảo ngược được. DB chỉ lưu hash của refresh token, không lưu token gốc. |
| **bcrypt** | Hàm hash **chậm có chủ đích** cho mật khẩu, tự thêm *salt* (muối ngẫu nhiên) — chống dò mật khẩu hàng loạt. |
| **Guard / Passport / Strategy** | Cơ chế NestJS chặn request chưa xác thực. *Strategy* mô tả **cách** xác thực (ở đây: đọc Bearer JWT); *Guard* áp strategy đó lên route. |

**Vì sao reuse detection phải thu hồi *toàn bộ* phiên (lỗi #1)?** Kịch bản tấn công:

```
1. Kẻ trộm lấy được refresh token T1 của Erin.
2. Erin dùng T1 → server cấp T2, T1 bị thu hồi.
3. Kẻ trộm đem T1 (đã thu hồi) ra dùng.
   → Server thấy một token ĐÃ thu hồi bị dùng lại ⇒ có ≥2 bên cùng giữ T1 ⇒ đã bị đánh cắp.
   → Server KHÔNG phân biệt được ai là Erin thật, ai là kẻ trộm — cả hai đều cầm T1.
   → Cách an toàn duy nhất: thu hồi mọi phiên của Erin, buộc đăng nhập lại bằng mật khẩu.
```

Hệ thống gốc chỉ thu hồi đúng token T1 được dùng lại, nên kẻ trộm nếu đã kịp đổi T1 lấy T2 (hoặc đang giữ phiên khác) vẫn còn quyền truy cập. Chi tiết sửa ở Task 9.

### 1.2 Phân trang bằng cursor, không dùng OFFSET

| Thuật ngữ | Giải thích |
|---|---|
| **OFFSET pagination** | "Bỏ qua N dòng đầu rồi lấy M dòng". Dễ sai khi dữ liệu thay đổi giữa hai lần gọi, và chậm khi N lớn (DB vẫn phải đếm qua N dòng). |
| **Cursor pagination** | Phân trang theo "điểm đánh dấu": bản ghi **cuối cùng của trang trước**. Trang kế tiếp = "những bản ghi nằm sau điểm đó". Neo vào *một bản ghi cụ thể*, không phải *vị trí tương đối*. |
| **Khoá `(createdAt, id)`** | Hai tin có thể có cùng `createdAt` (độ phân giải mili-giây). Thêm `id` làm *tiêu chí phá hoà* để thứ tự là **toàn phần** — không bao giờ có hai tin "bằng nhau". |
| **`take: limit + 1`** | Lấy dư một dòng để biết còn trang sau mà không cần `COUNT`. |

Minh hoạ lỗi của OFFSET (giả sử trang 2 lấy từ vị trí 2):

```
Trang 1 (limit=2, OFFSET 0)  → hai tin mới nhất: [m5, m4]
        ... tin m6 mới chen vào ...
Trang 2 (limit=2, OFFSET 2)  → danh sách giờ là [m6, m5, m4, m3, …] — bỏ 2 đầu → [m4, m3]
                                m4 bị LẶP (đã thấy ở trang 1)
```

### 1.3 Dữ liệu và kiểm thử

| Thuật ngữ | Giải thích |
|---|---|
| **Prisma** | ORM: khai báo bảng trong `schema.prisma`, sinh client TypeScript có kiểu. |
| **Migration** | File SQL ghi lại thay đổi cấu trúc DB, áp dụng lần lượt. `prisma migrate dev` *tạo* migration (tên thư mục theo giờ); `prisma migrate deploy` chỉ *áp dụng* migration có sẵn. |
| **DTO** | Lớp mô tả hình dạng dữ liệu đầu vào + luật kiểm tra (`class-validator`). |
| **TDD** | Viết test **thất bại trước** (RED) → viết code tối thiểu cho pass (GREEN) → commit. Test đỏ phải đỏ *đúng lý do*, nếu không bạn chưa chứng minh được test kiểm đúng thứ cần kiểm. |
| **TDD với Postgres thật** | Không mock Prisma. Test chạy trên một Postgres thật, DB riêng. Lý do: lỗi hay nằm ở **biên DB** (ràng buộc unique, khoá ngoại, thứ tự sort, `NULL`) — mock không bắt được. |
| **Vì sao jest chạy tuần tự (`maxWorkers: 1`)** | Mọi file spec dùng **chung một DB test** và `cleanDatabase()` xoá sạch các bảng trước mỗi case. Hai worker chạy song song sẽ xoá dữ liệu của nhau giữa chừng → lỗi khoá ngoại ngẫu nhiên. Xem Task 20. |

---

## 2. Bức tranh tổng thể

```
 Client (curl / Postman)
   │
   ├── POST /auth/register | /auth/login | /auth/refresh | /auth/logout   (không cần access token)
   ├── GET  /auth/me                                                       (cần Bearer access token)
   │
   └── (cần Bearer access token)
        POST /rooms                       tạo phòng (người tạo tự thành thành viên)   → 201
        POST /rooms/:roomId/join          tham gia phòng                              → 201
        GET  /rooms                       các phòng mình đã tham gia                  → 200
        POST /rooms/:roomId/messages      gửi tin   (403 nếu không phải thành viên)   → 201
        GET  /rooms/:roomId/messages      đọc tin, cursor pagination (403 nếu không phải thành viên) → 200

 NestJS app (một process, cổng 3000)
   AuthModule ──┐
                ├── PrismaModule (@Global) ──► Postgres  (chat_dev khi chạy thật / chat_test khi chạy test)
   RoomsModule ─┘
```

Năm model: `User`, `RefreshToken`, `Room`, `RoomMember`, `Message`.

**Cây thư mục sau Phase 1** (file do plan tạo; `node_modules/`, `dist/`, `.env*` không nằm trong git):

```
.gitignore  package.json  tsconfig.json  tsconfig.build.json  nest-cli.json  jest.config.js
docker-compose.yml                       # đường Docker: postgres-dev (5434) + postgres-test (5433)
.env  .env.test                          # KHÔNG commit
prisma/schema.prisma
prisma/migrations/20261010174958_init/migration.sql
prisma/migrations/migration_lock.toml
test/jest.env.ts   test/db-cleanup.ts
src/main.ts   src/app.module.ts
src/prisma/{prisma.service.ts, prisma.module.ts}
src/auth/{auth.service.ts, auth.service.spec.ts, auth.controller.ts, auth.module.ts,
          jwt.strategy.ts, jwt-auth.guard.ts, dto/{register,login,refresh}.dto.ts}
src/rooms/{rooms.service.ts, rooms.service.spec.ts, rooms.controller.ts, rooms.module.ts,
           dto/{create-room,send-message}.dto.ts}
```

**Nhịp TDD của plan:** Task 1–4 là hạ tầng/scaffold (không có logic để test trước). Task 5–11 là `AuthService` (TDD từng hàm). Task 12 là controller/strategy (scaffold). Task 13–18 là `RoomsService` (TDD). Task 19 là controller. Task 20 củng cố hạ tầng test. Task 21 nghiệm thu. Theo spec, **TDD bắt buộc** cho `AuthService.refresh()` và `RoomsService.getMessages()` (chỗ có logic dễ sai); các phần khác vẫn viết test trước khi tiện, nhưng schema/DTO/controller thì không cần.

---

## 3. Quy ước & ràng buộc (không được phá)

- **Flat monolith** ở gốc repo, không workspace/`apps/*`.
- **Access token:** JWT ký bằng `JWT_SECRET`, payload `{ sub: userId }`, sống 15 phút. **Refresh token:** 48 byte ngẫu nhiên (hex 96 ký tự), chỉ lưu `sha256(token)` trong `RefreshToken.tokenHash`, `expiresAt = now + 7 ngày`.
- **Thông báo lỗi của `refresh()` phải phân biệt** ba trường hợp: token lạ → `"Invalid refresh token"`; đã thu hồi (dùng lại) → `"Session revoked — please log in again"`; hết hạn → `"Refresh token expired"`.
- `logout()` thu hồi **đúng một** token được gửi lên — không bao giờ thu hồi hàng loạt.
- Mọi route trừ `/auth/register`, `/auth/login`, `/auth/refresh`, `/auth/logout` cần `Authorization: Bearer <accessToken>`.
- `…/messages` trả **403** (`ForbiddenException`) nếu người gọi không phải thành viên phòng.
- Dùng exception sẵn có của Nest với response mặc định `{ statusCode, message, error }`: `UnauthorizedException` 401, `ConflictException` 409, `ForbiddenException` 403, `NotFoundException` 404.
- **Phân trang tin nhắn dùng cursor `(createdAt, id)`**, không bao giờ `OFFSET`/`skip`.
- **TDD trên Postgres thật**, DB test tách khỏi DB dev, **không mock Prisma**.
- Code, tên file, lệnh và comment trong code viết tiếng Anh ngắn gọn; giải thích bằng tiếng Việt.
- **Không** thêm dòng `Co-Authored-By` vào commit khi làm theo plan này.

---

## 4. Chuẩn bị môi trường

### 4.1 Công cụ

| Công cụ | Phiên bản | Ghi chú |
|---|---|---|
| Node.js | **20 LTS trở lên** (plan được replay trên Node 22) | `@types/node` ghim 20.x; Nest 10 chạy tốt trên cả hai. |
| npm | 10.x | Đi kèm Node 20/22. |
| PostgreSQL | **16** | Hai database riêng: `chat_dev` và `chat_test`. |
| git | bất kỳ | Mỗi task kết thúc bằng một commit. |

Bạn đang đứng ở **thư mục gốc repo, tại commit nền `e890cc9`** — lúc này repo chỉ có thư mục `docs/`. Mọi lệnh dưới đây chạy từ thư mục gốc.

```bash run
node -e 'const [major] = process.versions.node.split(".").map(Number); if (major < 20) { console.error("need Node >= 20, got " + process.version); process.exit(1); }'
npm --version
```

### 4.2 Hạ tầng Postgres — hai đường

Cả hai đường cho cùng kết quả: **một Postgres cho dev (`chat_dev`) và một cho test (`chat_test`)**. Dự án trỏ vào chúng qua `DATABASE_URL` trong `.env` / `.env.test`.

**Đường A — Docker (minh hoạ, máy của bạn nếu có Docker).** File `docker-compose.yml` được tạo ở Task 2; sau đó:

```bash
docker compose up -d postgres-dev postgres-test    # dev: localhost:5434/chat_dev · test: localhost:5433/chat_test
docker compose ps                                  # hai container phải ở trạng thái running
```

`.env` / `.env.test` cho đường Docker (cổng **5434** và **5433** — lý do chọn 5434 ở hộp lỗi trong Task 2):

```bash
# .env
DATABASE_URL="postgresql://postgres:postgres@localhost:5434/chat_dev"
JWT_SECRET="dev-secret-change-me"
PORT=3000

# .env.test
DATABASE_URL="postgresql://postgres:postgres@localhost:5433/chat_test"
JWT_SECRET="test-secret"
```

**Đường B — Postgres native (đường replay chạy thật).** Một server Postgres 16 đã chạy ở cổng **5432**, user/password `postgres`/`postgres`; ta tạo hai database trên cùng server đó. Lệnh dưới **idempotent** (chạy lại không lỗi): chỉ tạo database khi chưa tồn tại.

```bash run match="chat_test"
pg_isready -h localhost -p 5432
for db in chat_dev chat_test; do
  su postgres -c "psql -p 5432 -Atc \"select 1 from pg_database where datname='$db'\"" | grep -q 1 \
    || su postgres -c "createdb -p 5432 $db"
done
su postgres -c "psql -p 5432 -Atc \"select datname from pg_database where datname in ('chat_dev','chat_test') order by 1\""
```

> Không có quyền `su postgres`? Dùng `psql "postgresql://postgres:postgres@localhost:5432/postgres" -c 'CREATE DATABASE chat_dev'` (và `chat_test`) — cùng kết quả.

`.env` / `.env.test` cho đường native (cả hai cùng cổng 5432, khác tên database) được ghi ở **Task 2**.

### 4.3 Dependency của các project đã có

Không có — đây là phase đầu tiên. `npm install` được chạy ở Task 1.

---

## Task 1: Dựng khung dự án NestJS (scaffold)

**Mục tiêu.** Một app NestJS **trống** chạy được: có `npm run build`, `npx tsc --noEmit` và (về sau) `npm test`. **Vì sao ở lúc này:** mọi task sau cần `package.json`, cấu hình TypeScript và entry point `main.ts`; chưa có logic nên chưa có gì để TDD.

**File:** Tạo `.gitignore`, `package.json`, `tsconfig.json`, `tsconfig.build.json`, `nest-cli.json`, `src/app.module.ts`, `src/main.ts`.

**Hợp đồng tạo ra:** app Nest khởi động ở `process.env.PORT ?? 3000`, có `ValidationPipe` toàn cục; script `build`, `typecheck`, `test`, `prisma:*` trong `package.json`.

### Bước 1 — `.gitignore`

**Tạo file** `.gitignore`:

```text file=.gitignore
.claude/worktrees/
node_modules/
dist/
.env
.env.test
*.log
```

- `.env` và `.env.test` **không bao giờ được commit** (chứa bí mật). Đó là lý do Task 2 ghi giá trị của chúng thẳng vào plan.
- `node_modules/`, `dist/` là sản phẩm sinh ra, không thuộc lịch sử.
- Dòng `.claude/worktrees/` là metadata thư mục worktree của công cụ Claude Code; nó được thêm vào `.gitignore` ở commit cuối phase (`a660c60`, "ignore worktree metadata"). Nó vô hại nếu bạn không dùng công cụ đó, nhưng giữ lại để cây file khớp đúng commit cuối phase.

### Bước 2 — `package.json` với phiên bản **ghim chính xác**

**Tạo file** `package.json`:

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
    "@prisma/client": "5.22.0",
    "bcrypt": "5.1.1",
    "class-transformer": "0.5.1",
    "class-validator": "0.14.4",
    "passport": "0.7.0",
    "passport-jwt": "4.0.1",
    "reflect-metadata": "0.2.2",
    "rxjs": "7.8.2"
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
    "ts-jest": "29.4.14",
    "ts-node": "10.9.2",
    "typescript": "5.9.3"
  }
}
```

**Giải thích.**

1. *Nghĩa là gì:* danh sách dependency của cả phase: NestJS 10 (`@nestjs/*`), Prisma 5, `@nestjs/jwt` + `passport` + `passport-jwt` (xác thực), `bcrypt` (hash mật khẩu), `class-validator`/`class-transformer` (DTO), Jest + `ts-jest` + `@nestjs/testing` (test), `dotenv`/`dotenv-cli` (nạp `.env.test`).
2. *Vì sao ghim chính xác (không `^`/`~`):* để người làm sau này nhận **đúng** các bản đã được kiểm chứng. Một thư viện ra bản major mới phá API (ví dụ `amqplib` ở phase sau) thì khoảng `^` sẽ lặng lẽ kéo bản hỏng về. Số phiên bản lấy từ lockfile của commit cuối phase.
3. *Vì sao chọn cách này:* `package-lock.json` cũng ghim, nhưng plan không chép lockfile (hàng nghìn dòng, sinh tự động); ghim ngay trong `package.json` cho cùng hiệu quả với phụ thuộc trực tiếp.
4. *Hoạt động thế nào:* `npm install` đọc file này, tải đúng các bản trên và sinh `package-lock.json` (đã được bỏ qua khi so sánh; bạn **nên commit** nó).
   Script quan trọng: `prisma:migrate:test` = `dotenv -e .env.test -- prisma migrate deploy` — chạy `migrate deploy` nhưng với biến môi trường lấy từ `.env.test`, tức áp migration lên **DB test**.

> Phụ thuộc gián tiếp (transitive) không được ghim nên có thể trôi nhẹ theo thời gian; nếu một lần cài sau này lỗi lạ, hãy so lại `package-lock.json` đã commit.

### Bước 3 — Cấu hình TypeScript và Nest CLI

**Tạo file** `tsconfig.json`:

```json file=tsconfig.json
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
  }
}
```

- `emitDecoratorMetadata` + `experimentalDecorators` là **bắt buộc**: NestJS dùng decorator và metadata kiểu để *dependency injection* (nhìn kiểu tham số constructor để biết cần tiêm gì). Thiếu hai cờ này, app khởi động báo không resolve được dependency.
- `strictNullChecks` + `noImplicitAny` bật để bắt lỗi `null`/`any` sớm, nhưng **không** bật toàn bộ `strict` (giữ lại sự thoải mái cho phase học).
- `incremental: true` sinh file `*.tsbuildinfo` (đã được bỏ qua khi so sánh).

**Tạo file** `tsconfig.build.json`:

```json file=tsconfig.build.json
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "**/*spec.ts", "test"]
}
```

`tsconfig.build.json` dùng cho `nest build`: **loại** `*spec.ts` và thư mục `test/` ra khỏi bản chạy thật (test không thuộc sản phẩm), trong khi `tsconfig.json` gốc vẫn kiểm cả test khi `tsc --noEmit`.

**Tạo file** `nest-cli.json`:

```json file=nest-cli.json
{
  "$schema": "https://json.schemastore.org/nest-cli",
  "collection": "@nestjs/schematics",
  "sourceRoot": "src"
}
```

### Bước 4 — App rỗng và điểm khởi động

**Tạo file** `src/app.module.ts`:

```typescript file=src/app.module.ts
import { Module } from '@nestjs/common';

@Module({
  imports: [],
})
export class AppModule {}
```

**Tạo file** `src/main.ts`:

```typescript file=src/main.ts
import { NestFactory } from '@nestjs/core';
import { ValidationPipe } from '@nestjs/common';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
  await app.listen(process.env.PORT ?? 3000);
}
bootstrap();
```

- `ValidationPipe` **toàn cục** kiểm mọi request body theo DTO (Task 4) trước khi vào service. `whitelist: true` **loại field thừa** không khai báo trong DTO — chặn client nhét thêm field như `isAdmin: true`. `transform: true` đổi dữ liệu thô thành instance của lớp DTO.
- Cổng lấy từ `PORT`, mặc định 3000.

### Bước 5 — Cài dependency, kiểm tra build, commit

```bash run timeout=900
npm install --no-audit --no-fund
npx tsc --noEmit
npm run build
```

`npm run build` (= `nest build`) sinh `dist/`. Cả hai lệnh phải sạch; app rỗng chưa import gì nên chưa có lỗi nào để mắc.

```bash run
git add -A && git commit -qm "chore: scaffold NestJS project"
```

---

## Task 2: Postgres dev/test và Prisma schema

**Mục tiêu.** Có hai database (dev + test) và đủ 5 bảng của phase, được tạo bằng **migration viết sẵn thành file**. **Vì sao ở lúc này:** `PrismaService` và mọi test ở các task sau đều cần bảng thật trong DB; schema phải có trước.

**File:** Tạo `docker-compose.yml`, `.env`, `.env.test`, `prisma/schema.prisma`, `prisma/migrations/20261010174958_init/migration.sql`, `prisma/migrations/migration_lock.toml`.

**Hợp đồng tạo ra:** biến môi trường `DATABASE_URL` (Prisma đọc), 5 model `User`, `RefreshToken`, `Room`, `RoomMember`, `Message`; Prisma Client đã sinh trong `node_modules/@prisma/client`.

### Bước 1 — `docker-compose.yml` (đường Docker)

**Tạo file** `docker-compose.yml`:

```yaml file=docker-compose.yml
version: "3.8"
services:
  postgres-dev:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: chat_dev
    ports:
      - "5434:5432"
    volumes:
      - pgdata_dev:/var/lib/postgresql/data
  postgres-test:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: chat_test
    ports:
      - "5433:5432"
    volumes:
      - pgdata_test:/var/lib/postgresql/data
volumes:
  pgdata_dev:
  pgdata_test:
```

**Giải thích.** Hai container Postgres 16: `postgres-dev` (DB `chat_dev`, cổng host **5434**) và `postgres-test` (DB `chat_test`, cổng host **5433**). Mỗi cái một volume riêng. **Vì sao tách DB test, khác cổng?** Test sẽ **xoá sạch dữ liệu** trước mỗi case (`cleanDatabase`, Task 3); nếu chung DB với dev thì mỗi lần chạy test là xoá dữ liệu bạn đang dùng. Hai DB khác cổng ⇒ không thể nhầm.

Trên đường native (Task này), file này chỉ nằm đó — ta dùng hai database trên cùng server 5432 — nhưng vẫn commit để đường Docker dùng được.

#### ⚠ Lỗi hay gặp: cổng Postgres dev bị chiếm (`5432` → `5434`)

- **Triệu chứng.** `docker compose up -d` báo `Bind for 0.0.0.0:5432 failed: port is already allocated` (hoặc `address already in use`), hoặc tệ hơn: container lên được nhưng `prisma migrate` kết nối vào **một Postgres khác** đang chiếm 5432 trên máy bạn (sai user/DB).
- **Nguyên nhân gốc.** Bản plan cũ ánh xạ `postgres-dev` ra cổng host `5432` — đúng cổng mặc định của Postgres, mà nhiều máy dev đã có Postgres cài sẵn hoặc container khác dùng cổng này. Bằng chứng: plan cũ ghi `"5432:5432"` và `.env` trỏ `localhost:5432`, còn commit thật `fe276db` dùng `"5434:5432"`. *(Lý do "máy tác giả đã có Postgres ở 5432" là suy luận từ diff — commit không ghi rõ.)*
- **Các phương án.**
  - **A. Giữ 5432** — đúng mặc định, nhưng đụng Postgres có sẵn của máy; bạn phải nhớ tắt nó.
  - **B. Đổi cổng host dev sang 5434** (container vẫn lắng nghe 5432 bên trong) — không đụng ai, chỉ phải nhớ `DATABASE_URL` trỏ `5434`.
  - **C. Không publish cổng, chạy app trong cùng mạng Docker** — sạch nhất nhưng phức tạp hoá việc chạy `npm test` từ máy host.
- **Chọn gì & vì sao.** **B.** Đơn giản, không phải tắt gì, chỉ đổi một con số; DB test đã ở 5433 nên bộ ba `5433/5434` dễ nhớ và không trùng cổng mặc định.
- **Cách sửa.** `ports: ["5434:5432"]` cho `postgres-dev` (như file trên) và `.env` đường Docker trỏ `localhost:5434` (đã ghi ở mục 4.2).
- **Cách kiểm chứng.** `docker compose ps` thấy hai container running, và `psql "postgresql://postgres:postgres@localhost:5434/chat_dev" -c 'select 1'` trả 1. Trên đường native, tương đương là `pg_isready -p 5432` + hai DB đã tạo ở mục 4.2.

### Bước 2 — `.env` và `.env.test` (đường native: cùng cổng 5432)

`.env` và `.env.test` bị git bỏ qua, nên giá trị phải nằm trong plan để bạn tạo lại.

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

> Đường Docker: dùng bản `.env`/`.env.test` ở mục 4.2 (cổng 5434/5433). Chỉ **cổng** khác; mọi thứ còn lại giống hệt.

`JWT_SECRET` ở `.env.test` được `test/jest.env.ts` nạp (Task 3) để test ký/kiểm JWT mà không cần `.env` dev.

### Bước 3 — Prisma schema

**Tạo file** `prisma/schema.prisma`:

```prisma file=prisma/schema.prisma
generator client {
  provider = "prisma-client-js"
}

datasource db {
  provider = "postgresql"
  url      = env("DATABASE_URL")
}

model User {
  id           String   @id @default(uuid())
  email        String   @unique
  passwordHash String
  displayName  String
  createdAt    DateTime @default(now())

  refreshTokens RefreshToken[]
  rooms         RoomMember[]
  messages      Message[]
}

model RefreshToken {
  id        String    @id @default(uuid())
  userId    String
  tokenHash String    @unique
  revokedAt DateTime?
  expiresAt DateTime
  createdAt DateTime  @default(now())

  user User @relation(fields: [userId], references: [id])

  @@index([userId])
}

model Room {
  id        String   @id @default(uuid())
  name      String
  createdBy String
  createdAt DateTime @default(now())

  members  RoomMember[]
  messages Message[]
}

model RoomMember {
  roomId   String
  userId   String
  joinedAt DateTime @default(now())

  room Room @relation(fields: [roomId], references: [id])
  user User @relation(fields: [userId], references: [id])

  @@id([roomId, userId])
}

model Message {
  id        String   @id @default(uuid())
  roomId    String
  senderId  String
  content   String
  createdAt DateTime @default(now())

  room   Room @relation(fields: [roomId], references: [id])
  sender User @relation(fields: [senderId], references: [id])

  @@index([roomId, createdAt, id])
}
```

| Model | Điểm đáng chú ý | Vì sao |
|---|---|---|
| `User` | `email @unique`, chỉ lưu `passwordHash` | DB tự chặn trùng email; không bao giờ lưu mật khẩu thô |
| `RefreshToken` | `tokenHash @unique`, `revokedAt?`, `expiresAt`, `@@index([userId])` | Lưu **hash** token; `revokedAt = null` nghĩa là còn hiệu lực; index theo `userId` để thu hồi hàng loạt (Task 9) nhanh |
| `Room` | `name`, `createdBy` | `createdBy` là chuỗi id (không có quan hệ) — đủ cho phase này |
| `RoomMember` | khoá chính **kép** `@@id([roomId, userId])` | Mỗi người chỉ là thành viên **một lần** mỗi phòng — DB đảm bảo, không chỉ code |
| `Message` | `@@index([roomId, createdAt, id])` | Index **khớp đúng thứ tự** dùng trong phân trang cursor (Task 17) nên truy vấn dùng được index |

`@default(uuid())` cho id: không đoán được và không tiết lộ số lượng bản ghi (khác với id tăng dần).

### Bước 4 — Migration viết thẳng thành file

Bình thường bạn chạy `npx prisma migrate dev --name init` và Prisma **sinh** thư mục `prisma/migrations/<giờ>_init/`. Tên thư mục chứa giờ nên mỗi người một khác; để plan tái lập được, ta **viết sẵn file với tên cố định** và chỉ chạy `migrate deploy` (áp dụng migration có sẵn, không tạo mới). SQL dưới đây chính là thứ Prisma sinh ra từ schema ở trên.

**Tạo file** `prisma/migrations/20261010174958_init/migration.sql`:

```sql file=prisma/migrations/20261010174958_init/migration.sql
-- CreateTable
CREATE TABLE "User" (
    "id" TEXT NOT NULL,
    "email" TEXT NOT NULL,
    "passwordHash" TEXT NOT NULL,
    "displayName" TEXT NOT NULL,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "User_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "RefreshToken" (
    "id" TEXT NOT NULL,
    "userId" TEXT NOT NULL,
    "tokenHash" TEXT NOT NULL,
    "revokedAt" TIMESTAMP(3),
    "expiresAt" TIMESTAMP(3) NOT NULL,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "RefreshToken_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "Room" (
    "id" TEXT NOT NULL,
    "name" TEXT NOT NULL,
    "createdBy" TEXT NOT NULL,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "Room_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "RoomMember" (
    "roomId" TEXT NOT NULL,
    "userId" TEXT NOT NULL,
    "joinedAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "RoomMember_pkey" PRIMARY KEY ("roomId","userId")
);

-- CreateTable
CREATE TABLE "Message" (
    "id" TEXT NOT NULL,
    "roomId" TEXT NOT NULL,
    "senderId" TEXT NOT NULL,
    "content" TEXT NOT NULL,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "Message_pkey" PRIMARY KEY ("id")
);

-- CreateIndex
CREATE UNIQUE INDEX "User_email_key" ON "User"("email");

-- CreateIndex
CREATE UNIQUE INDEX "RefreshToken_tokenHash_key" ON "RefreshToken"("tokenHash");

-- CreateIndex
CREATE INDEX "RefreshToken_userId_idx" ON "RefreshToken"("userId");

-- CreateIndex
CREATE INDEX "Message_roomId_createdAt_id_idx" ON "Message"("roomId", "createdAt", "id");

-- AddForeignKey
ALTER TABLE "RefreshToken" ADD CONSTRAINT "RefreshToken_userId_fkey" FOREIGN KEY ("userId") REFERENCES "User"("id") ON DELETE RESTRICT ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "RoomMember" ADD CONSTRAINT "RoomMember_roomId_fkey" FOREIGN KEY ("roomId") REFERENCES "Room"("id") ON DELETE RESTRICT ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "RoomMember" ADD CONSTRAINT "RoomMember_userId_fkey" FOREIGN KEY ("userId") REFERENCES "User"("id") ON DELETE RESTRICT ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "Message" ADD CONSTRAINT "Message_roomId_fkey" FOREIGN KEY ("roomId") REFERENCES "Room"("id") ON DELETE RESTRICT ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "Message" ADD CONSTRAINT "Message_senderId_fkey" FOREIGN KEY ("senderId") REFERENCES "User"("id") ON DELETE RESTRICT ON UPDATE CASCADE;
```

Prisma tự thêm `migration_lock.toml` để ghi nhớ nhà cung cấp DB (`postgresql`). File này **không có ký tự xuống dòng cuối** (đúng như Prisma sinh ra), nên ta ghi bằng `printf` thay vì khối `file=` (khối `file=` luôn thêm `\n` cuối):

```bash run
mkdir -p prisma/migrations
printf '%s\n%s\n%s' \
  '# Please do not edit this file manually' \
  '# It should be added in your version-control system (i.e. Git)' \
  'provider = "postgresql"' > prisma/migrations/migration_lock.toml
cat prisma/migrations/migration_lock.toml
```

### Bước 5 — Áp migration và sinh Prisma Client

```bash run timeout=300
npx prisma generate
npx prisma migrate deploy
npm run prisma:migrate:test
```

1. `prisma generate` sinh client TypeScript có kiểu theo schema.
2. `prisma migrate deploy` áp migration lên DB trong `.env` → **`chat_dev`** (Prisma tự đọc `.env`).
3. `npm run prisma:migrate:test` áp **cùng** migration lên **`chat_test`** (nhờ `dotenv -e .env.test`).

Kiểm tra DB test thật sự có 5 bảng (cộng bảng nội bộ `_prisma_migrations`):

```bash run match="RefreshToken"
su postgres -c "psql -p 5432 -d chat_test -Atc \"select table_name from information_schema.tables where table_schema='public' order by 1\""
```

### Bước 6 — Commit

```bash run
git add -A && git commit -qm "feat: add Postgres dev/test containers and Prisma schema"
```

## Task 3: PrismaService và nối Jest với DB test

**Mục tiêu.** Một `PrismaClient` dùng chung cho cả app, và Jest chạy trên **DB test** (không phải dev). **Vì sao ở lúc này:** schema đã có (Task 2); trước khi viết bất kỳ test nghiệp vụ nào ta phải chắc test nói chuyện với đúng database, vì test sẽ **xoá dữ liệu**.

**File:** Tạo `src/prisma/prisma.service.ts`, `src/prisma/prisma.module.ts`, `jest.config.js`, `test/jest.env.ts`, `test/db-cleanup.ts`; sửa `src/app.module.ts`. Tạo rồi xoá `src/prisma/prisma.sanity.spec.ts` (test tạm).

**Hợp đồng tạo ra:**
- `PrismaService` — injectable, kế thừa `PrismaClient`, kết nối ở `onModuleInit`, ngắt ở `onModuleDestroy`. `AuthService`/`RoomsService` sẽ tiêm nó.
- `cleanDatabase(prisma: PrismaService): Promise<void>` — xoá sạch mọi bảng theo thứ tự an toàn khoá ngoại, gọi trong `beforeEach` của mọi spec.

### Bước 1 — Cấu hình Jest và nạp `.env.test`

**Tạo file** `jest.config.js`:

```javascript file=jest.config.js
module.exports = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  rootDir: '.',
  roots: ['<rootDir>/src'],
  testRegex: '.*\\.spec\\.ts$',
  setupFiles: ['<rootDir>/test/jest.env.ts'],
  testTimeout: 15000,
};
```

- `preset: 'ts-jest'` — biên dịch TypeScript khi chạy test. `roots: ['<rootDir>/src']` + `testRegex` — chỉ tìm `*.spec.ts` trong `src/` (thư mục `test/` chứa helper, không phải test).
- `setupFiles` — chạy **trước** khi bất kỳ file test nào import module. Quan trọng vì `PrismaClient` đọc `DATABASE_URL` ngay khi được tạo.
- `testTimeout: 15000` — mặc định của Jest là 5 giây; test chạm DB thật + `bcrypt` (cố ý chậm) cần dư dả hơn.

**Tạo file** `test/jest.env.ts`:

```typescript file=test/jest.env.ts
import { config } from 'dotenv';
import { resolve } from 'path';

config({ path: resolve(__dirname, '../.env.test') });
```

Nạp `.env.test` bằng `dotenv` để `DATABASE_URL` trỏ `chat_test` và `JWT_SECRET` có giá trị trong test.

**Tạo file** `test/db-cleanup.ts`:

```typescript file=test/db-cleanup.ts
import { PrismaService } from '../src/prisma/prisma.service';

export async function cleanDatabase(prisma: PrismaService): Promise<void> {
  await prisma.message.deleteMany();
  await prisma.roomMember.deleteMany();
  await prisma.refreshToken.deleteMany();
  await prisma.room.deleteMany();
  await prisma.user.deleteMany();
}
```

**Vì sao đúng thứ tự này?** Xoá **bảng con trước, bảng cha sau**: `Message` và `RoomMember` tham chiếu `Room`/`User`; `RefreshToken` tham chiếu `User`; `Room` được `Message`/`RoomMember` tham chiếu. Xoá `User` trước sẽ vi phạm khoá ngoại (`ON DELETE RESTRICT`). Gọi hàm này trong `beforeEach` ⇒ mỗi test bắt đầu từ DB trống, **độc lập** nhau.

> Hàm này nhập `PrismaService` nên chưa biên dịch được cho đến Bước 3 — bình thường, ta sẽ viết test trước ở bước sau.

### Bước 2 — Test "sanity" tạm thời (RED)

Test này không phải test nghiệp vụ; nó chỉ chứng minh **hạ tầng nối đúng chỗ**. Quan trọng nhất là nó khẳng định database đang kết nối là `chat_test`:

**Tạo file** `src/prisma/prisma.sanity.spec.ts`:

```typescript file=src/prisma/prisma.sanity.spec.ts
import { PrismaService } from './prisma.service';

describe('PrismaService test DB wiring', () => {
  it('connects to the test database and can query', async () => {
    const prisma = new PrismaService();
    await prisma.$connect();
    const rows = await prisma.$queryRaw<{ db: string }[]>`SELECT current_database() AS db`;
    expect(rows[0].db).toBe('chat_test');
    await prisma.$disconnect();
  });
});
```

```bash run expect=fail match="Cannot find module './prisma.service'"
npx jest src/prisma
```

Đỏ vì `prisma.service.ts` **chưa tồn tại** — đúng lý do ta muốn.

### Bước 3 — Viết `PrismaService`, `PrismaModule` và nối vào `AppModule` (GREEN)

**Tạo file** `src/prisma/prisma.service.ts`:

```typescript file=src/prisma/prisma.service.ts
import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { PrismaClient } from '@prisma/client';

@Injectable()
export class PrismaService extends PrismaClient implements OnModuleInit, OnModuleDestroy {
  async onModuleInit() {
    await this.$connect();
  }

  async onModuleDestroy() {
    await this.$disconnect();
  }
}
```

1. *Nghĩa là gì:* một lớp Nest kế thừa `PrismaClient`, nên mọi service gọi trực tiếp `this.prisma.user...`.
2. *Vì sao cần:* tất cả code truy cập DB đi qua một đối tượng duy nhất ⇒ **một connection pool cho cả app**.
3. *Vì sao chọn cách này:* kế thừa (thay vì bọc) để không phải viết lại từng phương thức; vòng đời `onModuleInit`/`onModuleDestroy` mở/đóng kết nối đúng lúc app khởi động/tắt — nhờ vậy Jest không bị treo vì kết nối còn mở.
4. *Hoạt động thế nào:* Nest gọi `onModuleInit` khi module được khởi tạo (`$connect`), `onModuleDestroy` khi app đóng (`$disconnect`).

**Tạo file** `src/prisma/prisma.module.ts`:

```typescript file=src/prisma/prisma.module.ts
import { Global, Module } from '@nestjs/common';
import { PrismaService } from './prisma.service';

@Global()
@Module({
  providers: [PrismaService],
  exports: [PrismaService],
})
export class PrismaModule {}
```

`@Global()` làm `PrismaService` dùng được ở **mọi module mà không phải `imports: [PrismaModule]`** lại — `AuthModule`, `RoomsModule` chỉ cần tiêm.

**Sửa file** `src/app.module.ts`:

```edit file=src/app.module.ts
<<<<<<< SEARCH
import { Module } from '@nestjs/common';

@Module({
  imports: [],
})
export class AppModule {}
=======
import { Module } from '@nestjs/common';
import { PrismaModule } from './prisma/prisma.module';

@Module({
  imports: [PrismaModule],
})
export class AppModule {}
>>>>>>> REPLACE
```

```bash run
npx jest src/prisma && npx tsc --noEmit
```

Test sanity xanh = Jest đã nạp `.env.test` và nói chuyện với `chat_test`.

### Bước 4 — Xoá test tạm và commit

```bash run
rm src/prisma/prisma.sanity.spec.ts
git add -A && git commit -qm "feat: wire PrismaService and Jest to the Postgres test database"
```

### ⚠ Lỗi hay gặp: thiếu `.env.test` ⇒ test lặng lẽ chạy trên DB **dev**

- **Triệu chứng.** Không có lỗi nào cả. Test vẫn xanh, nhưng dữ liệu trong `chat_dev` biến mất sau mỗi lần chạy test (vì `cleanDatabase` xoá bảng), hoặc test sanity ở Bước 2 đỏ với `Expected: "chat_test" Received: "chat_dev"`.
- **Nguyên nhân gốc.** Prisma Client **tự nạp file `.env`** khi không thấy `DATABASE_URL` trong môi trường. Nếu `.env.test` thiếu, gõ sai tên hoặc `dotenv` không nạp được, `DATABASE_URL` còn trống lúc Prisma khởi động → nó rơi về `.env` (DB dev). *(Đã kiểm chứng khi viết plan: xoá `.env.test` thì một test dùng `PrismaService` vẫn pass, kết nối vào DB trong `.env`.)*
- **Các phương án.**
  - **A. Tin vào quy ước** (`.env.test` luôn có) — không tốn gì nhưng sai một lần là mất dữ liệu dev.
  - **B. Test sanity khẳng định `current_database() = 'chat_test'`** — một test rẻ, bắt đúng lỗi, chỉ chạy khi bạn dựng hạ tầng.
  - **C. Mọi spec đều kiểm tên DB** trong `beforeAll` — an toàn nhất nhưng lặp code ở từng spec.
  - **D. Bắt buộc `DATABASE_URL` có chữ `test`** trong `jest.env.ts` rồi throw nếu không — chặn tận gốc, nhưng thêm code cứng nhắc không có trong spec.
- **Chọn gì & vì sao.** **B** trong phase này: ta đang dựng nền, một lần kiểm tra khi hạ tầng mới nối là đủ, và test tạm bị xoá nên không để lại gánh nặng. *(C/D là hướng hardening hợp lý nếu dự án có nhiều người cùng chạy test; không nằm trong commit thật của phase.)*
- **Cách sửa.** Đảm bảo `.env.test` tồn tại với `DATABASE_URL` trỏ `chat_test` (Task 2 Bước 2) và chạy lại test sanity ở Bước 2.
- **Cách kiểm chứng.** `npx jest src/prisma` xanh với khẳng định `chat_test`.

---

## Task 4: DTO xác thực và cấu hình JwtModule

**Mục tiêu.** Có ba DTO đầu vào cho auth và `AuthModule` với `JwtModule` đã cấu hình (ký bằng `JWT_SECRET`, sống 15 phút). **Vì sao ở lúc này:** `AuthService` (Task 5) cần `JwtService` để ký token và các DTO để định kiểu tham số. Task này là scaffold nên **không TDD**.

**File:** Tạo `src/auth/dto/register.dto.ts`, `src/auth/dto/login.dto.ts`, `src/auth/dto/refresh.dto.ts`, `src/auth/auth.module.ts`; sửa `src/app.module.ts`.

**Hợp đồng tạo ra:** `RegisterDto {email, password, displayName}`, `LoginDto {email, password}`, `RefreshDto {refreshToken}`; `AuthModule` cung cấp `JwtService` đã cấu hình; `ConfigModule` toàn cục.

### Bước 1 — DTO

**Tạo file** `src/auth/dto/register.dto.ts`:

```typescript file=src/auth/dto/register.dto.ts
import { IsEmail, IsString, MinLength } from 'class-validator';

export class RegisterDto {
  @IsEmail()
  email!: string;

  @MinLength(8)
  password!: string;

  @IsString()
  @MinLength(1)
  displayName!: string;
}
```

**Tạo file** `src/auth/dto/login.dto.ts`:

```typescript file=src/auth/dto/login.dto.ts
import { IsEmail, IsString } from 'class-validator';

export class LoginDto {
  @IsEmail()
  email!: string;

  @IsString()
  password!: string;
}
```

**Tạo file** `src/auth/dto/refresh.dto.ts`:

```typescript file=src/auth/dto/refresh.dto.ts
import { IsString } from 'class-validator';

export class RefreshDto {
  @IsString()
  refreshToken!: string;
}
```

1. *Nghĩa là gì:* mỗi lớp mô tả hình dạng body của một request, kèm luật kiểm tra bằng decorator `class-validator`.
2. *Vì sao cần:* DTO là **hàng rào đầu vào**: cùng với `ValidationPipe` toàn cục (Task 1), body sai định dạng bị chặn bằng `400` **trước khi** vào service — service không phải tự kiểm tra từng field.
3. *Vì sao chọn cách này:* `@MinLength(8)` cho mật khẩu là yêu cầu tối thiểu; `LoginDto` chỉ kiểm `@IsString()` cho mật khẩu, không kiểm độ dài: lúc đăng nhập ta so với hash đã lưu chứ không áp lại luật tạo mật khẩu (nếu sau này luật đổi, người dùng cũ vẫn đăng nhập được).
4. *Hoạt động thế nào:* dấu `!` sau tên field (`email!: string`) báo TypeScript "field này chắc chắn có giá trị" vì `ValidationPipe` gán và kiểm tra trước khi service chạy.

### Bước 2 — `AuthModule` chỉ với `JwtModule`

**Tạo file** `src/auth/auth.module.ts`:

```typescript file=src/auth/auth.module.ts
import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { JwtModule } from '@nestjs/jwt';

@Module({
  imports: [
    ConfigModule,
    JwtModule.registerAsync({
      imports: [ConfigModule],
      inject: [ConfigService],
      useFactory: (config: ConfigService) => ({
        secret: config.get<string>('JWT_SECRET'),
        signOptions: { expiresIn: '15m' },
      }),
    }),
  ],
})
export class AuthModule {}
```

- `registerAsync` + `ConfigService`: đọc `JWT_SECRET` từ biến môi trường **lúc chạy**, không hard-code bí mật trong mã nguồn.
- `expiresIn: '15m'`: đúng yêu cầu — access token sống 15 phút.
- Ở commit gốc, `AuthModule` khai báo `providers: [AuthService]` ngay cả khi `AuthService` **chưa tồn tại**, nên dự án không biên dịch được cho đến Task 5. Plan này tránh điều đó: module chỉ có `JwtModule` bây giờ, và Task 5 thêm `AuthService` vào đúng lúc nó ra đời — nhờ vậy **mọi task đều kết thúc ở trạng thái xanh**.

### Bước 3 — Nối vào `AppModule`

**Sửa file** `src/app.module.ts`:

```edit file=src/app.module.ts
<<<<<<< SEARCH
import { Module } from '@nestjs/common';
import { PrismaModule } from './prisma/prisma.module';

@Module({
  imports: [PrismaModule],
})
export class AppModule {}
=======
import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { PrismaModule } from './prisma/prisma.module';
import { AuthModule } from './auth/auth.module';

@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true }), PrismaModule, AuthModule],
})
export class AppModule {}
>>>>>>> REPLACE
```

`ConfigModule.forRoot({ isGlobal: true })` nạp `.env` và làm `ConfigService` dùng được ở mọi module.

```bash run
npx tsc --noEmit
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "feat: add auth DTOs and JwtModule config"
```

## Task 5: `AuthService.register`

**Mục tiêu.** Đăng ký tài khoản: hash mật khẩu bằng bcrypt, lưu user, rồi phát luôn cặp token. **Vì sao ở lúc này:** DTO và `JwtModule` đã sẵn (Task 4); `register` là hàm đơn giản nhất của `AuthService` và đặt luôn hàm dùng chung `issueTokens` mà `login`/`refresh` sẽ dùng lại.

**File:** Tạo `src/auth/auth.service.spec.ts`, `src/auth/auth.service.ts`; sửa `src/auth/auth.module.ts`.

**Hợp đồng tạo ra:**
- `AuthService.register(dto: RegisterDto): Promise<{ accessToken: string; refreshToken: string }>` — ném `ConflictException('Email already registered')` (409) khi trùng email.
- `AuthService` (private) `issueTokens(userId)` — ký access token, sinh refresh token, lưu hash.

### Bước 1 — Viết test trước (RED)

Spec dựng một **module Nest thật** chỉ gồm những gì cần: `ConfigModule`, `JwtModule` (ký bằng `JWT_SECRET` nạp từ `.env.test`), `AuthService` và `PrismaService` thật. Không mock gì cả; `beforeEach` gọi `cleanDatabase` để mỗi case bắt đầu từ DB trống.

**Tạo file** `src/auth/auth.service.spec.ts`:

```typescript file=src/auth/auth.service.spec.ts
import { Test } from '@nestjs/testing';
import { ConfigModule } from '@nestjs/config';
import { JwtModule } from '@nestjs/jwt';
import { ConflictException } from '@nestjs/common';
import { AuthService } from './auth.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';

describe('AuthService', () => {
  let authService: AuthService;
  let prisma: PrismaService;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [
        ConfigModule.forRoot({ isGlobal: true }),
        JwtModule.register({ secret: process.env.JWT_SECRET, signOptions: { expiresIn: '15m' } }),
      ],
      providers: [AuthService, PrismaService],
    }).compile();

    authService = moduleRef.get(AuthService);
    prisma = moduleRef.get(PrismaService);
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });

  describe('register', () => {
    it('creates a user and returns an access+refresh token pair', async () => {
      const result = await authService.register({
        email: 'alice@example.com',
        password: 'password123',
        displayName: 'Alice',
      });

      expect(result.accessToken).toBeDefined();
      expect(result.refreshToken).toBeDefined();

      const user = await prisma.user.findUnique({ where: { email: 'alice@example.com' } });
      expect(user).not.toBeNull();
      expect(user!.passwordHash).not.toBe('password123');
    });

    it('rejects a duplicate email with 409', async () => {
      await authService.register({
        email: 'bob@example.com',
        password: 'password123',
        displayName: 'Bob',
      });

      await expect(
        authService.register({
          email: 'bob@example.com',
          password: 'anotherpassword',
          displayName: 'Bob 2',
        }),
      ).rejects.toThrow(ConflictException);
    });
  });
});
```

Hai case: (1) đăng ký thành công trả đủ cặp token **và** `passwordHash` trong DB khác mật khẩu thô (chứng minh đã hash); (2) trùng email → `ConflictException`.

```bash run expect=fail match="Cannot find module './auth.service'"
npx jest src/auth
```

Đỏ vì `auth.service.ts` chưa tồn tại.

### Bước 2 — Viết `AuthService.register` và `issueTokens` (GREEN)

**Tạo file** `src/auth/auth.service.ts`:

```typescript file=src/auth/auth.service.ts
import { ConflictException, Injectable } from '@nestjs/common';
import { JwtService } from '@nestjs/jwt';
import * as bcrypt from 'bcrypt';
import { randomBytes, createHash } from 'crypto';
import { PrismaService } from '../prisma/prisma.service';
import { RegisterDto } from './dto/register.dto';

@Injectable()
export class AuthService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly jwtService: JwtService,
  ) {}

  private async issueTokens(userId: string): Promise<{ accessToken: string; refreshToken: string }> {
    const accessToken = await this.jwtService.signAsync({ sub: userId });
    const refreshToken = randomBytes(48).toString('hex');
    const tokenHash = createHash('sha256').update(refreshToken).digest('hex');
    const expiresAt = new Date(Date.now() + 7 * 24 * 60 * 60 * 1000);

    await this.prisma.refreshToken.create({
      data: { userId, tokenHash, expiresAt },
    });

    return { accessToken, refreshToken };
  }

  async register(dto: RegisterDto): Promise<{ accessToken: string; refreshToken: string }> {
    const existing = await this.prisma.user.findUnique({ where: { email: dto.email } });
    if (existing) {
      throw new ConflictException('Email already registered');
    }

    const passwordHash = await bcrypt.hash(dto.password, 10);
    const user = await this.prisma.user.create({
      data: { email: dto.email, passwordHash, displayName: dto.displayName },
    });

    return this.issueTokens(user.id);
  }
}
```

**`issueTokens(userId)` — hàm dùng chung**

1. *Nghĩa là gì:* tạo access token (JWT) + refresh token (chuỗi ngẫu nhiên), lưu hash của refresh token vào DB, trả cả hai.
2. *Vì sao cần:* `register`, `login` và `refresh` đều kết thúc bằng việc phát cặp token; gom vào một chỗ để quy tắc (TTL, cách hash) chỉ tồn tại **một nơi**.
3. *Vì sao chọn cách này:*

   | Chi tiết | Lý do |
   |---|---|
   | `randomBytes(48)` | Ngẫu nhiên mật mã học (CSPRNG), 384 bit — không đoán được. **Không dùng `Math.random`**. |
   | Chỉ lưu `sha256(token)` | Nếu DB bị lộ, kẻ tấn công **không có token dùng được** (chỉ có hash một chiều). Token gốc chỉ tồn tại ở client. |
   | **SHA-256, không phải bcrypt** | Mật khẩu do người đặt (entropy thấp) cần hash chậm như bcrypt để chống dò. Refresh token đã là 384 bit ngẫu nhiên — không thể dò — nên hash nhanh là đủ, và tra cứu theo hash cần nhanh (`tokenHash @unique` có index). |
   | Payload JWT chỉ `{ sub }` | Càng ít thông tin trong token càng tốt; `sub` (subject) là userId theo chuẩn JWT. |
   | `expiresAt = now + 7 ngày` | TTL refresh token theo spec. |

4. *Hoạt động thế nào:* `signAsync` ký JWT (15 phút, theo cấu hình `JwtModule`) → sinh 48 byte ngẫu nhiên đổi thành 96 ký tự hex → hash SHA-256 → `INSERT` một dòng `RefreshToken` → trả `{ accessToken, refreshToken }` (token **gốc**, không phải hash).

**`register`**

1. *Nghĩa là gì:* kiểm email chưa tồn tại → hash mật khẩu → tạo user → phát token.
2. *Vì sao cần:* người dùng đăng ký xong được đăng nhập luôn, không phải gọi `login` thêm.
3. *Vì sao chọn cách này:* `bcrypt.hash(password, 10)` — bcrypt tự sinh *salt* (hai lần hash cùng mật khẩu ra kết quả khác nhau) và **cost 10** nghĩa là 2¹⁰ vòng, đủ chậm để chặn dò hàng loạt mà vẫn nhanh cho người dùng thật. Trùng email trả `409 Conflict`.
4. *Hoạt động thế nào:* `findUnique` theo email → nếu có thì ném `ConflictException` → `bcrypt.hash` → `user.create` → `issueTokens`.

> Lưu ý đánh đổi: `409` cho biết email **đã được đăng ký** (lộ sự tồn tại tài khoản). Đây là đánh đổi quen thuộc giữa trải nghiệm người dùng và riêng tư; ngoài phạm vi phase này.

Giờ đăng ký `AuthService` vào module:

**Sửa file** `src/auth/auth.module.ts`:

```edit file=src/auth/auth.module.ts
<<<<<<< SEARCH
import { JwtModule } from '@nestjs/jwt';
=======
import { JwtModule } from '@nestjs/jwt';
import { AuthService } from './auth.service';
>>>>>>> REPLACE
<<<<<<< SEARCH
  ],
})
export class AuthModule {}
=======
  ],
  providers: [AuthService],
  exports: [AuthService],
})
export class AuthModule {}
>>>>>>> REPLACE
```

```bash run
npx jest src/auth && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add AuthService.register with password hashing"
```

---

## Task 6: `AuthService.login`

**Mục tiêu.** Đăng nhập bằng email + mật khẩu. **Vì sao ở lúc này:** `register` đã tạo được user có `passwordHash` hợp lệ để đối chiếu; `issueTokens` đã có.

**File:** Sửa `src/auth/auth.service.spec.ts`, `src/auth/auth.service.ts`.

**Hợp đồng tạo ra:** `AuthService.login(dto: LoginDto)` → cặp token; ném `UnauthorizedException('Invalid credentials')` (401) khi **sai email hoặc sai mật khẩu** (cùng một thông báo).

### Bước 1 — Test trước (RED)

Ba case: đúng thông tin → có token; email lạ → 401; sai mật khẩu → 401. `beforeEach` bên trong `describe('login')` đăng ký sẵn user `carol` (chạy **sau** `cleanDatabase` của `beforeEach` ngoài).

**Sửa file** `src/auth/auth.service.spec.ts`:

```edit file=src/auth/auth.service.spec.ts
<<<<<<< SEARCH
import { Test } from '@nestjs/testing';
import { ConfigModule } from '@nestjs/config';
import { JwtModule } from '@nestjs/jwt';
import { ConflictException } from '@nestjs/common';
import { AuthService } from './auth.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
=======
import { Test } from '@nestjs/testing';
import { ConfigModule } from '@nestjs/config';
import { JwtModule } from '@nestjs/jwt';
import { ConflictException, UnauthorizedException } from '@nestjs/common';
import { AuthService } from './auth.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
>>>>>>> REPLACE
<<<<<<< SEARCH
      ).rejects.toThrow(ConflictException);
    });
  });
});
=======
      ).rejects.toThrow(ConflictException);
    });
  });

  describe('login', () => {
    beforeEach(async () => {
      await authService.register({
        email: 'carol@example.com',
        password: 'correct-password',
        displayName: 'Carol',
      });
    });

    it('returns tokens for correct credentials', async () => {
      const result = await authService.login({
        email: 'carol@example.com',
        password: 'correct-password',
      });

      expect(result.accessToken).toBeDefined();
      expect(result.refreshToken).toBeDefined();
    });

    it('rejects an unknown email with 401', async () => {
      await expect(
        authService.login({ email: 'nobody@example.com', password: 'whatever' }),
      ).rejects.toThrow(UnauthorizedException);
    });

    it('rejects a wrong password with 401', async () => {
      await expect(
        authService.login({ email: 'carol@example.com', password: 'wrong-password' }),
      ).rejects.toThrow(UnauthorizedException);
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="Property 'login' does not exist"
npx jest src/auth
```

Đỏ vì `AuthService` chưa có `login` (lỗi biên dịch TypeScript do `ts-jest` báo).

### Bước 2 — Viết `login` (GREEN)

**Sửa file** `src/auth/auth.service.ts`:

```edit file=src/auth/auth.service.ts
<<<<<<< SEARCH
import { ConflictException, Injectable } from '@nestjs/common';
import { JwtService } from '@nestjs/jwt';
import * as bcrypt from 'bcrypt';
import { randomBytes, createHash } from 'crypto';
import { PrismaService } from '../prisma/prisma.service';
import { RegisterDto } from './dto/register.dto';

@Injectable()
export class AuthService {
=======
import { ConflictException, Injectable, UnauthorizedException } from '@nestjs/common';
import { JwtService } from '@nestjs/jwt';
import * as bcrypt from 'bcrypt';
import { randomBytes, createHash } from 'crypto';
import { PrismaService } from '../prisma/prisma.service';
import { RegisterDto } from './dto/register.dto';
import { LoginDto } from './dto/login.dto';

@Injectable()
export class AuthService {
>>>>>>> REPLACE
<<<<<<< SEARCH

    return this.issueTokens(user.id);
  }
}
=======

    return this.issueTokens(user.id);
  }

  async login(dto: LoginDto): Promise<{ accessToken: string; refreshToken: string }> {
    const user = await this.prisma.user.findUnique({ where: { email: dto.email } });
    if (!user) {
      throw new UnauthorizedException('Invalid credentials');
    }

    const valid = await bcrypt.compare(dto.password, user.passwordHash);
    if (!valid) {
      throw new UnauthorizedException('Invalid credentials');
    }

    return this.issueTokens(user.id);
  }
}
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* tìm user theo email, so mật khẩu với hash, phát token.
2. *Vì sao cần:* cấp phiên mới cho người dùng đã có tài khoản.
3. *Vì sao chọn cách này:* **cả hai trường hợp lỗi trả cùng thông báo `Invalid credentials`.** Nếu "email không tồn tại" và "sai mật khẩu" trả khác nhau, kẻ tấn công dò được email nào có tài khoản (*user enumeration*). `bcrypt.compare` so sánh mật khẩu thô với hash an toàn (tự lấy salt từ hash).
4. *Hoạt động thế nào:* `findUnique(email)` → không có ⇒ 401 → `bcrypt.compare` → sai ⇒ 401 → `issueTokens`.

```bash run match="5 passed"
npx jest src/auth && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add AuthService.login"
```

---

## Task 7: `AuthService.refresh` — xoay vòng token (đường hạnh phúc)

**Mục tiêu.** Đổi một refresh token hợp lệ lấy cặp mới và **thu hồi token cũ**. **Vì sao ở lúc này:** có `register`/`login` để tạo token; đây là phần quan trọng nhất của phase nên ta xây **từng lớp**, mỗi lớp một test: Task 7 (xoay vòng), 8 (token lạ), 9 (dùng lại), 10 (hết hạn).

**File:** Sửa `src/auth/auth.service.spec.ts`, `src/auth/auth.service.ts`.

**Hợp đồng tạo ra:** `AuthService.refresh(refreshToken: string)` → cặp token mới; sau khi gọi, dòng `RefreshToken` cũ có `revokedAt != null`, dòng mới có `revokedAt = null`.

**Rotation là gì và vì sao?** Mỗi refresh token chỉ dùng **một lần**: dùng xong bị đánh dấu `revokedAt` và client nhận token mới. Nhờ vậy cửa sổ nguy hiểm của một token bị lộ rất hẹp — và (quan trọng hơn) **việc dùng lại token cũ trở thành dấu hiệu phát hiện được** (Task 9).

### Bước 1 — Test trước (RED)

Test thêm `import { createHash } from 'crypto'` để tự tính hash và tra thẳng DB: token cũ phải có `revokedAt` khác null, token mới `revokedAt` là null và **khác** token cũ.

**Sửa file** `src/auth/auth.service.spec.ts`:

```edit file=src/auth/auth.service.spec.ts
<<<<<<< SEARCH
import { AuthService } from './auth.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';

describe('AuthService', () => {
  let authService: AuthService;
=======
import { AuthService } from './auth.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
import { createHash } from 'crypto';

describe('AuthService', () => {
  let authService: AuthService;
>>>>>>> REPLACE
<<<<<<< SEARCH
      ).rejects.toThrow(UnauthorizedException);
    });
  });
});
=======
      ).rejects.toThrow(UnauthorizedException);
    });
  });

  describe('refresh', () => {
    it('rotates the token: old token becomes revoked, new token is valid and unrevoked', async () => {
      const { refreshToken } = await authService.register({
        email: 'dave@example.com',
        password: 'password123',
        displayName: 'Dave',
      });

      const result = await authService.refresh(refreshToken);

      expect(result.accessToken).toBeDefined();
      expect(result.refreshToken).toBeDefined();
      expect(result.refreshToken).not.toBe(refreshToken);

      const oldHash = createHash('sha256').update(refreshToken).digest('hex');
      const oldRow = await prisma.refreshToken.findUnique({ where: { tokenHash: oldHash } });
      expect(oldRow!.revokedAt).not.toBeNull();

      const newHash = createHash('sha256').update(result.refreshToken).digest('hex');
      const newRow = await prisma.refreshToken.findUnique({ where: { tokenHash: newHash } });
      expect(newRow!.revokedAt).toBeNull();
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="Property 'refresh' does not exist"
npx jest src/auth
```

### Bước 2 — Viết `refresh` bản đầu (GREEN)

**Sửa file** `src/auth/auth.service.ts`:

```edit file=src/auth/auth.service.ts
<<<<<<< SEARCH

    return this.issueTokens(user.id);
  }
}
=======

    return this.issueTokens(user.id);
  }

  async refresh(refreshToken: string): Promise<{ accessToken: string; refreshToken: string }> {
    const tokenHash = createHash('sha256').update(refreshToken).digest('hex');
    const stored = await this.prisma.refreshToken.findUnique({ where: { tokenHash } });

    if (!stored) {
      throw new UnauthorizedException('Invalid refresh token');
    }

    await this.prisma.refreshToken.update({
      where: { id: stored.id },
      data: { revokedAt: new Date() },
    });

    return this.issueTokens(stored.userId);
  }
}
>>>>>>> REPLACE
```

Bản này **cố tình chưa đủ**: nó mới xử lý "token không tồn tại" và "xoay vòng". Chưa kiểm token **đã thu hồi** (Task 9) hay **hết hạn** (Task 10). Đừng vội thêm — mỗi nhánh sẽ được thêm cùng lúc với test đỏ của nó.

```bash run match="6 passed"
npx jest src/auth && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add AuthService.refresh happy-path rotation"
```

---

## Task 8: Ghim thông báo lỗi của token lạ

**Mục tiêu.** Một test khoá chặt thông báo `Invalid refresh token`. **Vì sao ở lúc này:** nhánh `!stored` đã có từ Task 7, nên đây là test **pass ngay** — có chủ đích: nó là *rào chắn hồi quy*. Ba thông báo lỗi của `refresh()` là một phần hợp đồng (client dựa vào chúng để hiển thị đúng), nên mỗi cái cần một test ghim lại.

**File:** Sửa `src/auth/auth.service.spec.ts`.

**Sửa file** `src/auth/auth.service.spec.ts`:

```edit file=src/auth/auth.service.spec.ts
<<<<<<< SEARCH
      const newRow = await prisma.refreshToken.findUnique({ where: { tokenHash: newHash } });
      expect(newRow!.revokedAt).toBeNull();
    });
  });
});
=======
      const newRow = await prisma.refreshToken.findUnique({ where: { tokenHash: newHash } });
      expect(newRow!.revokedAt).toBeNull();
    });

    it('rejects an unknown token with "Invalid refresh token"', async () => {
      await expect(authService.refresh('not-a-real-token')).rejects.toThrow(
        'Invalid refresh token',
      );
    });
  });
});
>>>>>>> REPLACE
```

Task này **không có bước RED** vì không có hành vi mới. Nếu bạn muốn tự chứng minh test có tác dụng: đổi tạm `'Invalid refresh token'` trong `auth.service.ts` thành chuỗi khác, thấy test đỏ, rồi trả lại.

```bash run match="7 passed"
npx jest src/auth
```

```bash run
git add -A && git commit -qm "test: pin AuthService.refresh invalid-token error message"
```

## Task 9: `refresh` — phát hiện dùng lại và thu hồi **toàn bộ** phiên (sửa lỗi #1)

**Mục tiêu.** Khi một refresh token **đã bị thu hồi** lại được đem ra dùng, thu hồi **mọi** refresh token còn hiệu lực của user đó và từ chối với `"Session revoked — please log in again"`. **Vì sao ở lúc này:** Task 7 đã tạo được token bị thu hồi (do xoay vòng) — giờ mới có thứ để "dùng lại".

**File:** Sửa `src/auth/auth.service.spec.ts`, `src/auth/auth.service.ts`.

**Hợp đồng:** `refresh(token)` với token đã `revokedAt != null` ⇒ ném `UnauthorizedException('Session revoked — please log in again')` **và** mọi `RefreshToken` của cùng user có `revokedAt = null` đều bị đặt `revokedAt = now()`.

### Bước 1 — Test trước (RED)

Test dựng đúng kịch bản tấn công ở mục 1.1: user Erin có **hai phiên** A và B (đăng ký rồi đăng nhập lại). Xoay phiên A một lần ⇒ token A gốc đã bị thu hồi. Dùng lại token A gốc ⇒ phải bị phát hiện. Rồi **điểm mấu chốt**: phiên B — chưa từng bị dùng lại — cũng phải chết.

**Sửa file** `src/auth/auth.service.spec.ts`:

```edit file=src/auth/auth.service.spec.ts
<<<<<<< SEARCH
        'Invalid refresh token',
      );
    });
  });
});
=======
        'Invalid refresh token',
      );
    });

    it('detects reuse of a revoked token and revokes ALL of that user\'s sessions', async () => {
      const { refreshToken: sessionA } = await authService.register({
        email: 'erin@example.com',
        password: 'password123',
        displayName: 'Erin',
      });
      // second session for the same user
      const { refreshToken: sessionB } = await authService.login({
        email: 'erin@example.com',
        password: 'password123',
      });

      // rotate session A once — the original sessionA token is now revoked
      await authService.refresh(sessionA);

      // reuse the already-revoked original sessionA token
      await expect(authService.refresh(sessionA)).rejects.toThrow(
        'Session revoked — please log in again',
      );

      // sessionB, which was never reused, must now ALSO be revoked
      await expect(authService.refresh(sessionB)).rejects.toThrow(
        'Session revoked — please log in again',
      );
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="Received promise resolved instead of rejected"
npx jest src/auth
```

**Vì sao đỏ.** Code ở Task 7 không hề nhìn `revokedAt` của token tìm được: gặp token đã thu hồi, nó cứ thu hồi lần nữa rồi **phát cặp token mới** — tức dùng lại token cũ lại được thưởng một phiên mới. Jest báo "Received promise resolved instead of rejected" ở khẳng định đầu tiên.

### Bước 2 — Sửa `refresh` (GREEN)

**Sửa file** `src/auth/auth.service.ts`:

```edit file=src/auth/auth.service.ts
<<<<<<< SEARCH
      throw new UnauthorizedException('Invalid refresh token');
    }

    await this.prisma.refreshToken.update({
      where: { id: stored.id },
      data: { revokedAt: new Date() },
=======
      throw new UnauthorizedException('Invalid refresh token');
    }

    if (stored.revokedAt) {
      await this.prisma.refreshToken.updateMany({
        where: { userId: stored.userId, revokedAt: null },
        data: { revokedAt: new Date() },
      });
      throw new UnauthorizedException('Session revoked — please log in again');
    }

    await this.prisma.refreshToken.update({
      where: { id: stored.id },
      data: { revokedAt: new Date() },
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* nếu token tồn tại nhưng `revokedAt` đã có giá trị ⇒ coi là bị đánh cắp: `updateMany` đặt `revokedAt = now()` cho **mọi** token của `userId` đó còn `revokedAt = null`, rồi ném 401.
2. *Vì sao cần:* xem kịch bản ở mục 1.1 — hai bên cùng giữ một token thì server không biết ai là chủ thật.
3. *Vì sao chọn cách này:* xem hộp lỗi bên dưới (các phương án A/B/C).
4. *Hoạt động thế nào:* `where: { userId, revokedAt: null }` chỉ chạm các token **còn hiệu lực** (không ghi đè dấu thời gian thu hồi cũ của token đã chết). Sau đó mọi `refresh` với bất kỳ token nào của user đều rơi vào nhánh `revokedAt` và bị từ chối.

```bash run match="8 passed"
npx jest src/auth && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix: revoke ALL user sessions on refresh-token reuse detection"
```

### ⚠ Lỗi hay gặp: dùng lại refresh token chỉ thu hồi đúng token đó

- **Triệu chứng.** Hệ thống không báo lỗi gì — đó là cái khó. Về hành vi: sau khi token cũ bị dùng lại, bạn vẫn `refresh` được bằng token của **phiên khác**. Trong test của Task này nó hiện ra là khẳng định thứ hai (`refresh(sessionB)` phải ném `Session revoked`) không ném. Nếu bạn chưa có nhánh `revokedAt` thì tệ hơn: dùng lại token cũ còn nhận được **cặp token mới**.
- **Nguyên nhân gốc.** Spec ghi rõ đây là lỗi của hệ thống gốc: "phát hiện reuse nhưng không revoke các token khác". Ở tầng thiết kế: khi thấy token đã thu hồi bị dùng lại, server **không có cách nào biết ai trong hai bên cùng giữ token là kẻ trộm**. Chỉ thu hồi token bị dùng lại thì kẻ trộm — nếu đã kịp đổi lấy token mới hoặc đang giữ phiên khác — vẫn còn đầy đủ quyền.
- **Các phương án.**
  - **A. Chỉ thu hồi token bị dùng lại** (cách của hệ thống gốc). Đơn giản, ít làm phiền người dùng. Nhưng không chặn được kẻ trộm đã có token khác của user ⇒ lỗ hổng.
  - **B. Thu hồi mọi token còn hiệu lực của user** (đúng spec). An toàn nhất vì không cần phân biệt chủ thật/kẻ trộm. Nhược: người dùng thật bị đăng xuất khỏi **mọi thiết bị** và phải đăng nhập lại.
  - **C. Thu hồi theo "họ token" (token family):** chỉ những token cùng một chuỗi xoay vòng từ một lần đăng nhập. Chính xác hơn, ít phiền thiết bị khác. Nhược: phải thêm cột `familyId` vào schema và logic gán/nhân giống — vượt phạm vi Phase 1 và không phải điều spec yêu cầu.
- **Chọn gì & vì sao.** **B.** Spec yêu cầu thu hồi toàn bộ; sự cố "token đã thu hồi bị dùng lại" hiếm xảy ra với người dùng bình thường nên cái giá "đăng nhập lại" chấp nhận được, đổi lại đóng hẳn lỗ hổng. C là hướng cải tiến có thể cân nhắc về sau.
- **Cách sửa.** Khối `edit` ở Bước 2 (`updateMany` theo `userId` + `revokedAt: null`, rồi ném `Session revoked — please log in again`).
- **Cách kiểm chứng.** Test `detects reuse of a revoked token and revokes ALL of that user's sessions` — gồm khẳng định **phiên B cũng chết**. Thật sự đỏ trước khi sửa, xanh sau khi sửa.

> **Ghi chú thứ tự kiểm tra** (dùng ở Task 10): kiểm `revokedAt` đặt **trước** kiểm hết hạn, vì "đã thu hồi mà vẫn bị dùng" mang dấu hiệu tấn công, nặng hơn "hết hạn tự nhiên".

---

## Task 10: `refresh` — token hết hạn

**Mục tiêu.** Token chưa thu hồi nhưng quá `expiresAt` ⇒ `"Refresh token expired"`. **Vì sao ở lúc này:** hai nhánh lỗi kia đã có; đây là nhánh còn thiếu trước khi xoay vòng.

**File:** Sửa `src/auth/auth.service.spec.ts`, `src/auth/auth.service.ts`.

**Hợp đồng:** `refresh(token)` với token chưa thu hồi nhưng `expiresAt < now` ⇒ ném `UnauthorizedException('Refresh token expired')`, **không** thu hồi thêm gì.

### Bước 1 — Test trước (RED)

Test **không chờ 7 ngày thật**: nó tạo thẳng trong DB một `RefreshToken` có `expiresAt` 1 giây trong quá khứ (với `tokenHash` tính từ một chuỗi đã biết), rồi gọi `refresh` bằng chuỗi đó.

**Sửa file** `src/auth/auth.service.spec.ts`:

```edit file=src/auth/auth.service.spec.ts
<<<<<<< SEARCH
        'Session revoked — please log in again',
      );
    });
  });
});
=======
        'Session revoked — please log in again',
      );
    });

    it('rejects an expired (but not revoked) token with "Refresh token expired"', async () => {
      await authService.register({
        email: 'frank@example.com',
        password: 'password123',
        displayName: 'Frank',
      });
      const owner = await prisma.user.findUniqueOrThrow({ where: { email: 'frank@example.com' } });

      const expiredPlainToken = 'expired-token-plaintext';
      const expiredHash = createHash('sha256').update(expiredPlainToken).digest('hex');
      await prisma.refreshToken.create({
        data: {
          userId: owner.id,
          tokenHash: expiredHash,
          expiresAt: new Date(Date.now() - 1000), // 1 second in the past
        },
      });

      await expect(authService.refresh(expiredPlainToken)).rejects.toThrow(
        'Refresh token expired',
      );
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="Received promise resolved instead of rejected"
npx jest src/auth
```

Đỏ vì code hiện tại bỏ qua `expiresAt` và vui vẻ xoay vòng một token đã hết hạn.

### Bước 2 — Thêm kiểm tra hết hạn (GREEN)

**Sửa file** `src/auth/auth.service.ts`:

```edit file=src/auth/auth.service.ts
<<<<<<< SEARCH
      throw new UnauthorizedException('Session revoked — please log in again');
    }

    await this.prisma.refreshToken.update({
      where: { id: stored.id },
      data: { revokedAt: new Date() },
=======
      throw new UnauthorizedException('Session revoked — please log in again');
    }

    if (stored.expiresAt < new Date()) {
      throw new UnauthorizedException('Refresh token expired');
    }

    await this.prisma.refreshToken.update({
      where: { id: stored.id },
      data: { revokedAt: new Date() },
>>>>>>> REPLACE
```

Đặt **sau** nhánh `revokedAt` và **trước** bước xoay vòng. Hết hạn chỉ là hết phiên tự nhiên nên chỉ từ chối, không thu hồi hàng loạt.

```bash run match="9 passed"
npx jest src/auth && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add AuthService.refresh expired-token case"
```

**Ba thông báo lỗi của `refresh()` — tóm tắt:**

| Tình huống | Thông báo | Ý nghĩa với client |
|---|---|---|
| Token không tồn tại | `Invalid refresh token` | Gửi sai / giả mạo |
| Đã thu hồi (dùng lại) | `Session revoked — please log in again` | Bị phát hiện đánh cắp; phải đăng nhập lại |
| Hết hạn | `Refresh token expired` | Hết phiên bình thường |

Phân biệt để client hiển thị đúng và để log/giám sát nhận ra sự cố bảo mật.

---

## Task 11: `AuthService.logout`

**Mục tiêu.** Đăng xuất = thu hồi **đúng một** refresh token được gửi lên. **Vì sao ở lúc này:** `refresh` đã đủ nên ta kiểm chứng được ảnh hưởng của logout lên phiên khác.

**File:** Sửa `src/auth/auth.service.spec.ts`, `src/auth/auth.service.ts`.

**Hợp đồng:** `AuthService.logout(refreshToken)` luôn trả `{ success: true }`; token đó có `revokedAt` khác null; **token của phiên khác không bị đụng**.

### Bước 1 — Test trước (RED)

Grace có hai phiên A, B. Đăng xuất A ⇒ A bị thu hồi **và phiên B vẫn `refresh` được** (đăng xuất ở thiết bị này không đá thiết bị khác ra).

**Sửa file** `src/auth/auth.service.spec.ts`:

```edit file=src/auth/auth.service.spec.ts
<<<<<<< SEARCH
      );
    });
  });
});
=======
      );
    });
  });

  describe('logout', () => {
    it('revokes only the given token, leaving other sessions of the same user valid', async () => {
      const { refreshToken: sessionA } = await authService.register({
        email: 'grace@example.com',
        password: 'password123',
        displayName: 'Grace',
      });
      const { refreshToken: sessionB } = await authService.login({
        email: 'grace@example.com',
        password: 'password123',
      });

      const result = await authService.logout(sessionA);
      expect(result).toEqual({ success: true });

      const hashA = createHash('sha256').update(sessionA).digest('hex');
      const rowA = await prisma.refreshToken.findUnique({ where: { tokenHash: hashA } });
      expect(rowA!.revokedAt).not.toBeNull();

      // sessionB must still be usable
      const refreshed = await authService.refresh(sessionB);
      expect(refreshed.accessToken).toBeDefined();
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="Property 'logout' does not exist"
npx jest src/auth
```

### Bước 2 — Viết `logout` (GREEN)

**Sửa file** `src/auth/auth.service.ts`:

```edit file=src/auth/auth.service.ts
<<<<<<< SEARCH

    return this.issueTokens(stored.userId);
  }
}
=======

    return this.issueTokens(stored.userId);
  }

  async logout(refreshToken: string): Promise<{ success: true }> {
    const tokenHash = createHash('sha256').update(refreshToken).digest('hex');
    await this.prisma.refreshToken.updateMany({
      where: { tokenHash, revokedAt: null },
      data: { revokedAt: new Date() },
    });
    return { success: true };
  }
}
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* tính hash của token, đánh dấu `revokedAt` cho dòng khớp (nếu còn hiệu lực), luôn trả `{ success: true }`.
2. *Vì sao cần:* người dùng phải tự kết thúc được phiên của thiết bị này.
3. *Vì sao chọn cách này:* dùng `updateMany` (không phải `update`) và **luôn trả thành công**: logout là *idempotent* — token không tồn tại hay đã thu hồi cũng không báo lỗi, đồng thời **không tiết lộ** token có hợp lệ hay không. `where: { tokenHash, revokedAt: null }` chỉ thu hồi đúng token đó; khác hẳn nhánh phát hiện dùng lại (thu hồi hàng loạt).
4. *Hoạt động thế nào:* `sha256(token)` → `updateMany` → trả `{ success: true }`.

```bash run match="10 passed"
npx jest src/auth && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add AuthService.logout"
```

---

## Task 12: JwtStrategy, JwtAuthGuard và AuthController

**Mục tiêu.** Nối `AuthService` ra HTTP và bảo vệ route bằng Bearer JWT. **Vì sao ở lúc này:** logic auth đã xong và được test; giờ mới "lắp vỏ". Task này là scaffold nên **không TDD** (được kiểm bằng smoke test thật ở Task 21).

**File:** Tạo `src/auth/jwt.strategy.ts`, `src/auth/jwt-auth.guard.ts`, `src/auth/auth.controller.ts`; sửa `src/auth/auth.module.ts`.

**Hợp đồng tạo ra:**
- `JwtAuthGuard` — dùng bằng `@UseGuards(JwtAuthGuard)`; thiếu/sai/hết hạn token ⇒ 401; thành công thì `req.user = { id: <userId> }`.
- Route: `POST /auth/register|login|refresh` (201), `POST /auth/logout` (200), `GET /auth/me` (cần Bearer).

### Bước 1 — Strategy và Guard

**Tạo file** `src/auth/jwt.strategy.ts`:

```typescript file=src/auth/jwt.strategy.ts
import { Injectable } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { PassportStrategy } from '@nestjs/passport';
import { ExtractJwt, Strategy } from 'passport-jwt';

@Injectable()
export class JwtStrategy extends PassportStrategy(Strategy) {
  constructor(config: ConfigService) {
    super({
      jwtFromRequest: ExtractJwt.fromAuthHeaderAsBearerToken(),
      ignoreExpiration: false,
      secretOrKey: config.get<string>('JWT_SECRET')!,
    });
  }

  async validate(payload: { sub: string }) {
    return { id: payload.sub };
  }
}
```

1. *Nghĩa là gì:* mô tả **cách** Passport xác thực: lấy token từ header `Authorization: Bearer …`, kiểm chữ ký bằng `JWT_SECRET`, từ chối nếu hết hạn.
2. *Vì sao cần:* để mọi route có thể được bảo vệ chỉ bằng một decorator.
3. *Vì sao chọn cách này:* `validate` **không truy vấn DB** — chỉ trả `{ id: payload.sub }`. Token là stateless nên xác thực nhanh và là nền cho Phase 4 (xác minh JWT mà không gọi lại auth-service). Đánh đổi cố hữu của JWT: access token đã phát hành **không thu hồi được** trong 15 phút còn lại.
4. *Hoạt động thế nào:* Passport kiểm chữ ký + hạn rồi gọi `validate(payload)`; giá trị trả về được gắn vào `req.user`.

**Tạo file** `src/auth/jwt-auth.guard.ts`:

```typescript file=src/auth/jwt-auth.guard.ts
import { Injectable } from '@nestjs/common';
import { AuthGuard } from '@nestjs/passport';

@Injectable()
export class JwtAuthGuard extends AuthGuard('jwt') {}
```

`AuthGuard('jwt')` bọc strategy tên `jwt` (tên mặc định của `passport-jwt`) thành một guard dùng được trong Nest.

### Bước 2 — Controller

**Tạo file** `src/auth/auth.controller.ts`:

```typescript file=src/auth/auth.controller.ts
import { Body, Controller, Get, HttpCode, Post, Req, UseGuards } from '@nestjs/common';
import { AuthService } from './auth.service';
import { RegisterDto } from './dto/register.dto';
import { LoginDto } from './dto/login.dto';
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
  register(@Body() dto: RegisterDto) {
    return this.authService.register(dto);
  }

  @Post('login')
  login(@Body() dto: LoginDto) {
    return this.authService.login(dto);
  }

  @Post('refresh')
  refresh(@Body() dto: RefreshDto) {
    return this.authService.refresh(dto.refreshToken);
  }

  @Post('logout')
  @HttpCode(200)
  logout(@Body() dto: RefreshDto) {
    return this.authService.logout(dto.refreshToken);
  }

  @Get('me')
  @UseGuards(JwtAuthGuard)
  async me(@Req() req: { user: { id: string } }) {
    const user = await this.prisma.user.findUniqueOrThrow({ where: { id: req.user.id } });
    return { id: user.id, email: user.email, displayName: user.displayName };
  }
}
```

| Route | Bảo vệ | Ghi chú |
|---|---|---|
| `POST /auth/register`, `/login`, `/refresh` | không | Là các route để **lấy** token. Trả **201** (mặc định của `@Post` trong Nest) — spec ghi 200 cho `login`/`refresh` nhưng code cuối phase không đặt `@HttpCode(200)`; plan theo code thật |
| `POST /auth/logout` | không (nhận refresh token trong body) | `@HttpCode(200)`: POST mặc định trả 201 nhưng logout không "tạo" gì nên trả 200 |
| `GET /auth/me` | `JwtAuthGuard` | Trả `{ id, email, displayName }` — **không trả `passwordHash`** |

Controller chỉ nối HTTP với service (mỗi file một trách nhiệm). Ngoại lệ nhỏ: `me` đọc thẳng `PrismaService` thay vì đi qua `AuthService` — chấp nhận được vì chỉ đọc một bản ghi, nhưng nếu `me` phức tạp hơn thì nên chuyển vào service.

### Bước 3 — Đăng ký vào module

**Sửa file** `src/auth/auth.module.ts`:

```edit file=src/auth/auth.module.ts
<<<<<<< SEARCH
import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { JwtModule } from '@nestjs/jwt';
import { AuthService } from './auth.service';

@Module({
  imports: [
    ConfigModule,
    JwtModule.registerAsync({
      imports: [ConfigModule],
      inject: [ConfigService],
=======
import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { JwtModule } from '@nestjs/jwt';
import { PassportModule } from '@nestjs/passport';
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
>>>>>>> REPLACE
<<<<<<< SEARCH
      }),
    }),
  ],
  providers: [AuthService],
  exports: [AuthService],
})
export class AuthModule {}
=======
      }),
    }),
  ],
  controllers: [AuthController],
  providers: [AuthService, JwtStrategy],
  exports: [AuthService],
})
export class AuthModule {}
>>>>>>> REPLACE
```

`PassportModule` cung cấp hạ tầng Passport; `JwtStrategy` phải nằm trong `providers` để Nest khởi tạo và đăng ký nó với Passport.

```bash run
npx tsc --noEmit && npx jest src/auth
```

### Bước 4 — Commit

```bash run
git add -A && git commit -qm "feat: add JwtStrategy, JwtAuthGuard, and AuthController"
```

## Task 13: `RoomsService.createRoom`

**Mục tiêu.** Tạo phòng và biến người tạo thành thành viên **trong một thao tác**. **Vì sao ở lúc này:** auth đã xong; giờ sang nửa thứ hai của phase — phòng và tin nhắn. `createRoom` là hàm đơn giản nhất và đặt khung cho spec của `RoomsService`.

**File:** Tạo `src/rooms/dto/create-room.dto.ts`, `src/rooms/rooms.service.spec.ts`, `src/rooms/rooms.service.ts`.

**Hợp đồng tạo ra:** `RoomsService.createRoom(userId: string, dto: CreateRoomDto): Promise<Room>`; sau khi gọi, tồn tại dòng `RoomMember(roomId, userId)` của người tạo.

> **Từ task này bạn có hai file spec** (`auth` và `rooms`). Hãy chạy test **theo thư mục** (`npx jest src/rooms`) cho đến Task 20. Chạy `npx jest` trần với hai file spec có thể thỉnh thoảng báo lỗi khoá ngoại ngẫu nhiên — đó chính là bài học được xử lý ở **Task 20**, đừng vội sửa test.

### Bước 1 — Test trước (RED)

Spec dựng module Nest chỉ với `RoomsService` + `PrismaService` thật. Helper `createUser(email)` tạo user trực tiếp bằng Prisma (`passwordHash: 'x'` — ta không cần đăng nhập ở đây, chỉ cần một user tồn tại).

**Tạo file** `src/rooms/rooms.service.spec.ts`:

```typescript file=src/rooms/rooms.service.spec.ts
import { Test } from '@nestjs/testing';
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
    await cleanDatabase(prisma);
  });

  async function createUser(email: string) {
    return prisma.user.create({
      data: { email, passwordHash: 'x', displayName: email },
    });
  }

  describe('createRoom', () => {
    it('creates a room and makes the creator a member', async () => {
      const user = await createUser('owner@example.com');

      const room = await roomsService.createRoom(user.id, { name: 'General' });

      expect(room.name).toBe('General');
      expect(room.createdBy).toBe(user.id);

      const membership = await prisma.roomMember.findUnique({
        where: { roomId_userId: { roomId: room.id, userId: user.id } },
      });
      expect(membership).not.toBeNull();
    });
  });
});
```

```bash run expect=fail match="Cannot find module './rooms.service'"
npx jest src/rooms
```

### Bước 2 — Viết DTO và `createRoom` (GREEN)

**Tạo file** `src/rooms/dto/create-room.dto.ts`:

```typescript file=src/rooms/dto/create-room.dto.ts
import { IsString, MinLength } from 'class-validator';

export class CreateRoomDto {
  @IsString()
  @MinLength(1)
  name!: string;
}
```

**Tạo file** `src/rooms/rooms.service.ts`:

```typescript file=src/rooms/rooms.service.ts
import { Injectable } from '@nestjs/common';
import { Room } from '@prisma/client';
import { PrismaService } from '../prisma/prisma.service';
import { CreateRoomDto } from './dto/create-room.dto';

@Injectable()
export class RoomsService {
  constructor(private readonly prisma: PrismaService) {}

  async createRoom(userId: string, dto: CreateRoomDto): Promise<Room> {
    return this.prisma.room.create({
      data: {
        name: dto.name,
        createdBy: userId,
        members: { create: { userId } },
      },
    });
  }
}
```

1. *Nghĩa là gì:* tạo `Room` kèm `RoomMember` của người tạo bằng **nested write** (`members: { create: { userId } }`).
2. *Vì sao cần:* người tạo phải là thành viên của phòng mình tạo, nếu không họ không đọc/gửi được tin ở phòng đó.
3. *Vì sao chọn cách này:* Prisma bọc nested write trong **một transaction**, nên không thể xảy ra tình trạng "phòng đã có mà người tạo chưa phải thành viên" (hoặc ngược lại) — điều có thể xảy ra nếu viết hai lệnh `create` rời nhau và process chết giữa chừng.
4. *Hoạt động thế nào:* một lệnh `room.create` sinh `INSERT Room` rồi `INSERT RoomMember` cùng transaction.

```bash run match="1 passed"
npx jest src/rooms && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add RoomsService.createRoom"
```

---

## Task 14: `RoomsService.joinRoom`

**Mục tiêu.** Tham gia một phòng đã có; gọi lại không sao. **Vì sao ở lúc này:** `createRoom` cho ta phòng để join.

**File:** Sửa `src/rooms/rooms.service.spec.ts`, `src/rooms/rooms.service.ts`.

**Hợp đồng:** `RoomsService.joinRoom(userId, roomId): Promise<RoomMember>` — phòng không tồn tại ⇒ `NotFoundException('Room not found')` (404); đã là thành viên ⇒ thành công, không đổi gì (idempotent).

### Bước 1 — Test trước (RED)

Ba case: join thành công; phòng không tồn tại → 404; đã là thành viên → vẫn `resolves` (không ném lỗi).

**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
import { Test } from '@nestjs/testing';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
=======
import { Test } from '@nestjs/testing';
import { NotFoundException } from '@nestjs/common';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
>>>>>>> REPLACE
<<<<<<< SEARCH
      expect(membership).not.toBeNull();
    });
  });
});
=======
      expect(membership).not.toBeNull();
    });
  });

  describe('joinRoom', () => {
    it('adds the user as a member of an existing room', async () => {
      const owner = await createUser('owner2@example.com');
      const joiner = await createUser('joiner@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'Random' });

      await roomsService.joinRoom(joiner.id, room.id);

      const membership = await prisma.roomMember.findUnique({
        where: { roomId_userId: { roomId: room.id, userId: joiner.id } },
      });
      expect(membership).not.toBeNull();
    });

    it('throws NotFoundException for a non-existent room', async () => {
      const user = await createUser('lonely@example.com');

      await expect(roomsService.joinRoom(user.id, 'does-not-exist')).rejects.toThrow(
        NotFoundException,
      );
    });

    it('is idempotent when the user is already a member', async () => {
      const owner = await createUser('owner3@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'Dup' });

      await expect(roomsService.joinRoom(owner.id, room.id)).resolves.toBeDefined();
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="Property 'joinRoom' does not exist"
npx jest src/rooms
```

### Bước 2 — Viết `joinRoom` (GREEN)

**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
import { Injectable } from '@nestjs/common';
import { Room } from '@prisma/client';
import { PrismaService } from '../prisma/prisma.service';
import { CreateRoomDto } from './dto/create-room.dto';

=======
import { Injectable, NotFoundException } from '@nestjs/common';
import { Room, RoomMember } from '@prisma/client';
import { PrismaService } from '../prisma/prisma.service';
import { CreateRoomDto } from './dto/create-room.dto';

>>>>>>> REPLACE
<<<<<<< SEARCH
      },
    });
  }
}
=======
      },
    });
  }

  async joinRoom(userId: string, roomId: string): Promise<RoomMember> {
    const room = await this.prisma.room.findUnique({ where: { id: roomId } });
    if (!room) {
      throw new NotFoundException('Room not found');
    }

    return this.prisma.roomMember.upsert({
      where: { roomId_userId: { roomId, userId } },
      create: { roomId, userId },
      update: {},
    });
  }
}
>>>>>>> REPLACE
```

- `upsert` với `update: {}`: nếu dòng `(roomId, userId)` đã có thì **không làm gì và không lỗi** — thao tác *idempotent*. Gọi join hai lần vẫn ổn.
- `roomId_userId` là tên Prisma tự sinh cho **khoá chính kép** `@@id([roomId, userId])`.
- Phòng ở Phase 1 là **công khai**: ai biết `roomId` đều join được (chưa có lời mời/quyền; role thuộc phase sau).

```bash run match="4 passed"
npx jest src/rooms && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add RoomsService.joinRoom"
```

---

## Task 15: `RoomsService.listRooms`

**Mục tiêu.** Liệt kê các phòng mình đã tham gia. **Vì sao ở lúc này:** đã có `createRoom` + `joinRoom` để tạo dữ liệu cho test.

**File:** Sửa `src/rooms/rooms.service.spec.ts`, `src/rooms/rooms.service.ts`.

**Hợp đồng:** `RoomsService.listRooms(userId): Promise<Room[]>` — **chỉ** phòng mà user là thành viên.

### Bước 1 — Test trước (RED)

User có phòng A; người khác có phòng B. `listRooms(user)` phải trả đúng `[A]`, không lộ phòng B.

**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
      await expect(roomsService.joinRoom(owner.id, room.id)).resolves.toBeDefined();
    });
  });
});
=======
      await expect(roomsService.joinRoom(owner.id, room.id)).resolves.toBeDefined();
    });
  });

  describe('listRooms', () => {
    it('returns only rooms the user has joined', async () => {
      const user = await createUser('lister@example.com');
      const outsider = await createUser('outsider@example.com');

      const roomA = await roomsService.createRoom(user.id, { name: 'A' });
      await roomsService.createRoom(outsider.id, { name: 'B' });
      await roomsService.joinRoom(user.id, roomA.id); // already a member, no-op

      const rooms = await roomsService.listRooms(user.id);

      expect(rooms.map((r) => r.id)).toEqual([roomA.id]);
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="Property 'listRooms' does not exist"
npx jest src/rooms
```

### Bước 2 — Viết `listRooms` (GREEN)

**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
      update: {},
    });
  }
}
=======
      update: {},
    });
  }

  async listRooms(userId: string): Promise<Room[]> {
    const memberships = await this.prisma.roomMember.findMany({
      where: { userId },
      include: { room: true },
    });
    return memberships.map((m) => m.room);
  }
}
>>>>>>> REPLACE
```

Lấy các `RoomMember` của user, `include: { room: true }` để nạp luôn phòng trong **một** truy vấn (tránh N+1), rồi `map` ra `Room`.

```bash run match="5 passed"
npx jest src/rooms && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add RoomsService.listRooms"
```

---

## Task 16: `RoomsService.sendMessage` và `assertMember`

**Mục tiêu.** Gửi tin vào phòng, **chỉ** khi là thành viên. **Vì sao ở lúc này:** có phòng + thành viên; kiểm tra quyền thành viên sẽ được `getMessages` (Task 17) dùng lại.

**File:** Tạo `src/rooms/dto/send-message.dto.ts`; sửa `src/rooms/rooms.service.spec.ts`, `src/rooms/rooms.service.ts`.

**Hợp đồng tạo ra:**
- `RoomsService.sendMessage(userId, roomId, dto: SendMessageDto): Promise<Message>` — không phải thành viên ⇒ `ForbiddenException('Not a member of this room')` (403).
- `private assertMember(userId, roomId)` — kiểm tra thành viên dùng chung cho `sendMessage` và `getMessages`.

### Bước 1 — Test trước (RED)

Hai case: thành viên gửi được (kiểm `content`, `senderId`, `roomId`); người ngoài → `ForbiddenException`.

**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
import { Test } from '@nestjs/testing';
import { NotFoundException } from '@nestjs/common';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
=======
import { Test } from '@nestjs/testing';
import { ForbiddenException, NotFoundException } from '@nestjs/common';
import { RoomsService } from './rooms.service';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
>>>>>>> REPLACE
<<<<<<< SEARCH
      expect(rooms.map((r) => r.id)).toEqual([roomA.id]);
    });
  });
});
=======
      expect(rooms.map((r) => r.id)).toEqual([roomA.id]);
    });
  });

  describe('sendMessage', () => {
    it('creates a message when the sender is a room member', async () => {
      const user = await createUser('sender@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Chat' });

      const message = await roomsService.sendMessage(user.id, room.id, { content: 'hello' });

      expect(message.content).toBe('hello');
      expect(message.senderId).toBe(user.id);
      expect(message.roomId).toBe(room.id);
    });

    it('throws ForbiddenException when the sender is not a room member', async () => {
      const owner = await createUser('owner4@example.com');
      const outsider = await createUser('outsider2@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'Private' });

      await expect(
        roomsService.sendMessage(outsider.id, room.id, { content: 'intruder' }),
      ).rejects.toThrow(ForbiddenException);
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="Property 'sendMessage' does not exist"
npx jest src/rooms
```

### Bước 2 — Viết DTO, `assertMember` và `sendMessage` (GREEN)

**Tạo file** `src/rooms/dto/send-message.dto.ts`:

```typescript file=src/rooms/dto/send-message.dto.ts
import { IsString, MinLength } from 'class-validator';

export class SendMessageDto {
  @IsString()
  @MinLength(1)
  content!: string;
}
```

**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
import { Injectable, NotFoundException } from '@nestjs/common';
import { Room, RoomMember } from '@prisma/client';
import { PrismaService } from '../prisma/prisma.service';
import { CreateRoomDto } from './dto/create-room.dto';

@Injectable()
export class RoomsService {
=======
import { ForbiddenException, Injectable, NotFoundException } from '@nestjs/common';
import { Message, Room, RoomMember } from '@prisma/client';
import { PrismaService } from '../prisma/prisma.service';
import { CreateRoomDto } from './dto/create-room.dto';
import { SendMessageDto } from './dto/send-message.dto';

@Injectable()
export class RoomsService {
>>>>>>> REPLACE
<<<<<<< SEARCH
    });
    return memberships.map((m) => m.room);
  }
}
=======
    });
    return memberships.map((m) => m.room);
  }

  private async assertMember(userId: string, roomId: string): Promise<void> {
    const membership = await this.prisma.roomMember.findUnique({
      where: { roomId_userId: { roomId, userId } },
    });
    if (!membership) {
      throw new ForbiddenException('Not a member of this room');
    }
  }

  async sendMessage(userId: string, roomId: string, dto: SendMessageDto): Promise<Message> {
    await this.assertMember(userId, roomId);
    return this.prisma.message.create({
      data: { roomId, senderId: userId, content: dto.content },
    });
  }
}
>>>>>>> REPLACE
```

1. *Nghĩa là gì:* `assertMember` tra `RoomMember(roomId, userId)`; không có ⇒ ném 403. `sendMessage` gọi nó **trước** khi tạo tin.
2. *Vì sao cần:* chỉ thành viên mới được gửi/đọc tin trong phòng — yêu cầu của spec.
3. *Vì sao chọn cách này:* **một hàm kiểm tra quyền dùng chung** — tránh lặp và tránh quên ở hàm mới. Trả **403** (không phải 404): người dùng *đã đăng nhập* nhưng *không có quyền* với phòng này.
4. *Hoạt động thế nào:* `findUnique` theo khoá kép → null ⇒ `ForbiddenException`; ngược lại `message.create` với `senderId = userId` (lấy từ token, **không** từ body — client không giả mạo được người gửi).

```bash run match="7 passed"
npx jest src/rooms && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add RoomsService.sendMessage with membership check"
```

## Task 17: `RoomsService.getMessages` — phân trang bằng cursor (sửa lỗi #2)

**Mục tiêu.** Đọc tin nhắn theo từng trang bằng cursor `(createdAt, id)`, **không** dùng `OFFSET`. **Vì sao ở lúc này:** có `sendMessage` để tạo tin và `assertMember` để kiểm quyền. Đây là hàm bắt buộc TDD thứ hai của phase.

**File:** Sửa `src/rooms/rooms.service.spec.ts`, `src/rooms/rooms.service.ts`.

**Hợp đồng:** `RoomsService.getMessages(userId, roomId, cursor?, limit = 20): Promise<{ items: Message[]; nextCursor: string | null }>`
- Không phải thành viên ⇒ 403.
- `items` trong mỗi trang xếp **cũ → mới**; các **trang** đi từ mới nhất về cũ.
- `nextCursor = "<createdAt ISO>|<id>"` của tin **cũ nhất trong trang** nếu còn trang sau, ngược lại `null`.

### Bước 1 — Test trước (RED)

Seed 5 tin (`message-0` … `message-4`, `createdAt` tăng dần mỗi giây). Với `limit = 2`: trang 1 = `[message-3, message-4]` (có `nextCursor`), trang 2 = `[message-1, message-2]`, trang 3 = `[message-0]` với `nextCursor = null`. Thêm test **403 cho người ngoài**.

**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
      ).rejects.toThrow(ForbiddenException);
    });
  });
});
=======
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
    }

    it('throws ForbiddenException when the caller is not a member', async () => {
      const owner = await createUser('msgowner@example.com');
      const outsider = await createUser('msgoutsider@example.com');
      const room = await roomsService.createRoom(owner.id, { name: 'Secret' });

      await expect(roomsService.getMessages(outsider.id, room.id)).rejects.toThrow(
        ForbiddenException,
      );
    });

    it('paginates in newest-first pages but returns each page oldest-to-newest, with a nextCursor while more remain', async () => {
      const user = await createUser('paginator@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Paged' });
      await seedMessages(room.id, user.id, 5); // oldest..newest

      const page1 = await roomsService.getMessages(user.id, room.id, undefined, 2);
      expect(page1.items.map((m) => m.content)).toEqual(['message-3', 'message-4']);
      expect(page1.nextCursor).not.toBeNull();

      const page2 = await roomsService.getMessages(user.id, room.id, page1.nextCursor!, 2);
      expect(page2.items.map((m) => m.content)).toEqual(['message-1', 'message-2']);
      expect(page2.nextCursor).not.toBeNull();

      const page3 = await roomsService.getMessages(user.id, room.id, page2.nextCursor!, 2);
      expect(page3.items.map((m) => m.content)).toEqual(['message-0']);
      expect(page3.nextCursor).toBeNull();
    });
  });
});
>>>>>>> REPLACE
```

```bash run expect=fail match="Property 'getMessages' does not exist"
npx jest src/rooms
```

### Bước 2 — Viết `getMessages` (GREEN)

**Sửa file** `src/rooms/rooms.service.ts`:

```edit file=src/rooms/rooms.service.ts
<<<<<<< SEARCH
      data: { roomId, senderId: userId, content: dto.content },
    });
  }
}
=======
      data: { roomId, senderId: userId, content: dto.content },
    });
  }

  async getMessages(
    userId: string,
    roomId: string,
    cursor?: string,
    limit = 20,
  ): Promise<{ items: Message[]; nextCursor: string | null }> {
    await this.assertMember(userId, roomId);

    const where: {
      roomId: string;
      OR?: Array<{ createdAt: { lt: Date } } | { createdAt: Date; id: { lt: string } }>;
    } = { roomId };

    if (cursor) {
      const separatorIndex = cursor.lastIndexOf('|');
      const cursorCreatedAt = new Date(cursor.slice(0, separatorIndex));
      const cursorId = cursor.slice(separatorIndex + 1);
      where.OR = [
        { createdAt: { lt: cursorCreatedAt } },
        { createdAt: cursorCreatedAt, id: { lt: cursorId } },
      ];
    }

    const rows = await this.prisma.message.findMany({
      where,
      orderBy: [{ createdAt: 'desc' }, { id: 'desc' }],
      take: limit + 1,
    });

    const hasMore = rows.length > limit;
    const page = hasMore ? rows.slice(0, limit) : rows;
    const last = page[page.length - 1];
    const nextCursor = hasMore ? `${last.createdAt.toISOString()}|${last.id}` : null;

    return { items: page.reverse(), nextCursor };
  }
}
>>>>>>> REPLACE
```

**Cursor là gì và hoạt động thế nào?** Cursor là *vị trí của bản ghi cuối cùng của trang trước*, dạng chuỗi `` `${createdAt.toISOString()}|${id}` ``. Trang kế tiếp lấy "những tin **cũ hơn** vị trí đó":

```typescript
where.OR = [
  { createdAt: { lt: cursorCreatedAt } },                 // cũ hơn hẳn
  { createdAt: cursorCreatedAt, id: { lt: cursorId } },   // cùng thời điểm nhưng id nhỏ hơn
];
orderBy: [{ createdAt: 'desc' }, { id: 'desc' }],
take: limit + 1,
```

1. *Nghĩa là gì:* một điều kiện "nhỏ hơn theo cặp `(createdAt, id)`" viết bằng `OR`, kèm sắp xếp giảm dần theo đúng cặp đó.
2. *Vì sao cần:* để trang kế tiếp **neo vào một bản ghi cụ thể**. Tin mới chen vào phía trên không làm dịch vị trí của cursor.
3. *Vì sao chọn cách này (và không chọn cách khác):*
   - **Vì sao cặp `(createdAt, id)` chứ không chỉ `createdAt`?** Hai tin có thể có **cùng `createdAt`** (cột là `TIMESTAMP(3)` — độ phân giải mili-giây — nên gửi đồng thời dễ trùng). Chỉ so `createdAt`: dùng `<` thì **bỏ sót** tin cùng thời điểm; dùng `<=` thì **lặp**. Thêm `id` làm *tiêu chí phá hoà* ⇒ thứ tự toàn phần, không bao giờ hai tin "bằng nhau". Index `(roomId, createdAt, id)` (Task 2) khớp đúng thứ tự này.
   - **Vì sao ISO string trong cursor lại an toàn?** `toISOString()` giữ đủ mili-giây — đúng độ chính xác của cột `TIMESTAMP(3)` — nên phép so sánh khi đọc lại cursor không mất độ phân giải.
   - **Không dùng `OFFSET`/`skip`:** xem mục 1.2 — lặp/sót khi có chèn, và chậm khi offset lớn.
4. *Hoạt động thế nào:* `cursor.lastIndexOf('|')` tách ở dấu `|` **cuối cùng** (chuỗi ISO không chứa `|`) → dựng điều kiện `OR` → truy vấn sắp **mới → cũ**.

**`take: limit + 1` — biết còn trang sau mà không cần `COUNT`:**

```typescript
const hasMore = rows.length > limit;                      // nhận dư một dòng ⇒ còn trang sau
const page = hasMore ? rows.slice(0, limit) : rows;       // bỏ dòng dư
const last = page[page.length - 1];                       // tin CŨ NHẤT của trang (vì sắp giảm dần)
const nextCursor = hasMore ? `${last.createdAt.toISOString()}|${last.id}` : null;
return { items: page.reverse(), nextCursor };             // đảo lại: trả cũ → mới
```

DB trả **mới → cũ** (để lấy "N tin mới nhất" trước) nhưng API trả mỗi trang theo **cũ → mới** (thứ tự đọc tự nhiên), nên cuối cùng phải `reverse()`. Hết dữ liệu ⇒ `nextCursor = null`.

```bash run match="9 passed"
npx jest src/rooms && npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add RoomsService.getMessages with cursor pagination"
```

---

## Task 18: Hai ca "độc" của cursor — trùng `createdAt` và chèn giữa hai lần gọi

**Mục tiêu.** Khoá chặt hai tình huống mà `OFFSET` (và cursor làm ẩu) thất bại. **Vì sao ở lúc này:** logic cursor đã có; đây là **kiểm chứng hồi quy** cho đúng hai lý do ta bỏ `OFFSET`. Task này **không đổi code sản phẩm** — cả hai test pass ngay. Nếu bạn thấy chúng đỏ thì Task 17 viết sai (ví dụ dùng `<=`, hoặc quên phá hoà bằng `id`), và **không được sửa test cho dễ**.

**File:** Sửa `src/rooms/rooms.service.spec.ts`.

**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
      expect(page3.items.map((m) => m.content)).toEqual(['message-0']);
      expect(page3.nextCursor).toBeNull();
    });
  });
});
=======
      expect(page3.items.map((m) => m.content)).toEqual(['message-0']);
      expect(page3.nextCursor).toBeNull();
    });

    it('tie-breaks by id when two messages share the exact same createdAt', async () => {
      const user = await createUser('tiebreak@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'Tied' });
      const sameInstant = new Date();

      const [msgA, msgB] = await Promise.all([
        prisma.message.create({
          data: { roomId: room.id, senderId: user.id, content: 'tied-a', createdAt: sameInstant },
        }),
        prisma.message.create({
          data: { roomId: room.id, senderId: user.id, content: 'tied-b', createdAt: sameInstant },
        }),
      ]);
      const [lower, higher] = [msgA, msgB].sort((a, b) => (a.id < b.id ? -1 : 1));

      const page1 = await roomsService.getMessages(user.id, room.id, undefined, 1);
      expect(page1.items[0].id).toBe(higher.id);
      expect(page1.nextCursor).toBe(`${higher.createdAt.toISOString()}|${higher.id}`);

      const page2 = await roomsService.getMessages(user.id, room.id, page1.nextCursor!, 1);
      expect(page2.items[0].id).toBe(lower.id);
      expect(page2.nextCursor).toBeNull();
    });

    it('is not affected by a new message inserted between two paginated calls', async () => {
      const user = await createUser('midinsert@example.com');
      const room = await roomsService.createRoom(user.id, { name: 'MidInsert' });
      await seedMessages(room.id, user.id, 4); // message-0..message-3, oldest..newest

      const page1 = await roomsService.getMessages(user.id, room.id, undefined, 2);
      expect(page1.items.map((m) => m.content)).toEqual(['message-2', 'message-3']);

      // simulate a new message arriving after page1 was fetched but before page2
      await prisma.message.create({
        data: {
          roomId: room.id,
          senderId: user.id,
          content: 'message-new',
          createdAt: new Date(Date.now() + 10_000), // newer than everything seeded
        },
      });

      const page2 = await roomsService.getMessages(user.id, room.id, page1.nextCursor!, 2);
      expect(page2.items.map((m) => m.content)).toEqual(['message-0', 'message-1']);
    });
  });
});
>>>>>>> REPLACE
```

1. **Cùng `createdAt` (tie-break).** Tạo hai tin cùng một `Date`. Trang 1 (`limit = 1`) phải trả tin có `id` **lớn hơn**, trang 2 trả tin có `id` nhỏ hơn — **không sót, không lặp**. Test tự tính `lower`/`higher` bằng cách sắp hai `id` rồi kiểm cả `nextCursor`.
2. **Chèn giữa hai lần gọi.** Lấy trang 1, **chèn thêm một tin mới** (mới hơn tất cả), rồi lấy trang 2 bằng cursor: kết quả vẫn là `message-0, message-1` — **không bị dịch**. Đây chính là điểm `OFFSET` thất bại mà cursor chống được, vì cursor neo vào một bản ghi, không phải vị trí tương đối.

```bash run match="11 passed"
npx jest src/rooms
```

### Kiểm tra "test này có răng không?" (đột biến có chủ đích)

Một test không bao giờ đỏ thì không chứng minh được gì. Ta cố ý làm hỏng điều kiện cursor thành "cũ hơn **hoặc bằng** (xấp xỉ)" và xem test tie-break có bắt được không:

```bash run expect=fail match="tie-breaks by id"
sed -i 's/{ createdAt: { lt: cursorCreatedAt } }/{ createdAt: { lt: new Date(cursorCreatedAt.getTime() + 1) } }/' src/rooms/rooms.service.ts
git diff --stat src/rooms/rooms.service.ts
npx jest src/rooms
```

Đỏ vì với bản "hỏng" điều kiện `lt` lại gồm cả chính tin làm cursor, nên trang kế tiếp **lặp** tin cuối của trang trước. Khi viết plan, đột biến này làm đỏ cả ba test phân trang (trong đó có test tie-break). Khôi phục ngay:

```bash run
git checkout -- src/rooms/rooms.service.ts
git status --short
npx jest src/rooms
```

### Commit

```bash run
git add -A && git commit -qm "test: verify cursor pagination tie-break and concurrent-insert safety"
```

---

## Task 19: `RoomsController` và `RoomsModule`

**Mục tiêu.** Mở các chức năng phòng/tin nhắn ra HTTP, sau `JwtAuthGuard`. **Vì sao ở lúc này:** service đã hoàn chỉnh và được test; giờ lắp vỏ HTTP. Scaffold nên **không TDD** (kiểm bằng smoke test thật ở Task 21).

**File:** Tạo `src/rooms/rooms.controller.ts`, `src/rooms/rooms.module.ts`; sửa `src/app.module.ts`.

**Hợp đồng tạo ra:** năm route dưới `/rooms`, tất cả cần `Authorization: Bearer <accessToken>` (xem sơ đồ mục 2).

**Tạo file** `src/rooms/rooms.controller.ts`:

```typescript file=src/rooms/rooms.controller.ts
import { Body, Controller, Get, Param, Post, Query, Req, UseGuards } from '@nestjs/common';
import { JwtAuthGuard } from '../auth/jwt-auth.guard';
import { RoomsService } from './rooms.service';
import { CreateRoomDto } from './dto/create-room.dto';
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
    @Query('cursor') cursor?: string,
    @Query('limit') limit?: string,
  ) {
    const parsedLimit = limit ? parseInt(limit, 10) : 20;
    return this.roomsService.getMessages(req.user.id, roomId, cursor, parsedLimit);
  }

  @Post(':roomId/messages')
  sendMessage(
    @Req() req: { user: { id: string } },
    @Param('roomId') roomId: string,
    @Body() dto: SendMessageDto,
  ) {
    return this.roomsService.sendMessage(req.user.id, roomId, dto);
  }
}
```

- `@Controller('rooms') @UseGuards(JwtAuthGuard)` — áp guard cho **toàn bộ** controller: không thể quên bảo vệ một route mới.
- `@Req() req: { user: { id: string } }` — `req.user` do `JwtStrategy.validate` gắn (Task 12). `userId` luôn lấy từ token, không từ body/URL.
- `getMessages` đọc `cursor` và `limit` từ query string; `limit` đi qua `parseInt(limit, 10)`, mặc định 20. *(Giới hạn đã biết: chưa chặn `NaN`/âm/quá lớn — xem phần "Giới hạn đã biết".)*

**Tạo file** `src/rooms/rooms.module.ts`:

```typescript file=src/rooms/rooms.module.ts
import { Module } from '@nestjs/common';
import { PassportModule } from '@nestjs/passport';
import { RoomsService } from './rooms.service';
import { RoomsController } from './rooms.controller';

@Module({
  imports: [PassportModule],
  controllers: [RoomsController],
  providers: [RoomsService],
})
export class RoomsModule {}
```

`RoomsModule` import `PassportModule` để guard hoạt động trong module này; `PrismaService` có sẵn nhờ `PrismaModule` là `@Global()`.

**Sửa file** `src/app.module.ts`:

```edit file=src/app.module.ts
<<<<<<< SEARCH
import { ConfigModule } from '@nestjs/config';
import { PrismaModule } from './prisma/prisma.module';
import { AuthModule } from './auth/auth.module';

@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true }), PrismaModule, AuthModule],
})
export class AppModule {}
=======
import { ConfigModule } from '@nestjs/config';
import { PrismaModule } from './prisma/prisma.module';
import { AuthModule } from './auth/auth.module';
import { RoomsModule } from './rooms/rooms.module';

@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true }), PrismaModule, AuthModule, RoomsModule],
})
export class AppModule {}
>>>>>>> REPLACE
```

```bash run
npx tsc --noEmit && npx jest src/auth && npx jest src/rooms
```

```bash run
git add -A && git commit -qm "feat: add RoomsController wired behind JwtAuthGuard"
```

---

## Task 20: Củng cố — chạy Jest tuần tự trên DB test dùng chung

**Mục tiêu.** Làm cho `npx jest` (chạy cả hai file spec) **ổn định**, không còn lỗi khoá ngoại ngẫu nhiên. **Vì sao ở lúc này:** chỉ khi có **hai** file spec cùng chạm một DB test thì vấn đề mới lộ ra — tức sau Task 13. Trong lịch sử thật, nó được phát hiện và sửa ở commit `fix:` cuối phase; plan này giữ đúng thứ tự đó để bạn thấy lỗi tận mắt.

**File:** Sửa `jest.config.js`.

**Hợp đồng:** `npx jest` (và `npm test`) luôn chạy các file spec **lần lượt**, không song song.

### Bước 1 — Tái hiện lỗi (RED)

Ép Jest dùng hai worker và chạy lặp vài lần cho đến khi lỗi hiện ra (lỗi mang tính **ngẫu nhiên**, nên cần lặp; mỗi lượt thất bại thì dừng):

```bash run expect=fail match="Foreign key constraint violated" timeout=900
for i in $(seq 1 15); do
  echo "=== run $i"
  npx jest --maxWorkers=2 || exit 1
done
```

Bạn sẽ thấy một case đỏ với thông báo kiểu ``Foreign key constraint violated: `Message_roomId_fkey (index)` `` hoặc với `RefreshToken_userId_fkey`; các case khác vẫn xanh, và chạy lại có thể lại xanh.

### Bước 2 — Sửa (GREEN)

**Sửa file** `jest.config.js`:

```edit file=jest.config.js
<<<<<<< SEARCH
  testRegex: '.*\\.spec\\.ts$',
  setupFiles: ['<rootDir>/test/jest.env.ts'],
  testTimeout: 15000,
};
=======
  testRegex: '.*\\.spec\\.ts$',
  setupFiles: ['<rootDir>/test/jest.env.ts'],
  testTimeout: 15000,
  // Spec files share one real Postgres test database (no mocking Prisma, per
  // spec) and each file's cleanDatabase() truncates the same tables. Running
  // spec files in parallel workers races their cleanup/creation against each
  // other, so they must run serially.
  maxWorkers: 1,
};
>>>>>>> REPLACE
```

```bash run timeout=900 match="21 passed"
for i in 1 2 3 4 5; do
  npx jest || exit 1
done
```

Năm lượt liên tiếp đều xanh, mỗi lượt đủ **21 test** (10 auth + 11 rooms).

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "fix: run Jest suites serially against the shared Postgres test DB"
```

### ⚠ Lỗi hay gặp: test xanh/đỏ ngẫu nhiên vì hai file spec cùng xoá một DB

- **Triệu chứng.** Chạy `npx jest` đầy đủ thỉnh thoảng báo ``PrismaClientKnownRequestError … Foreign key constraint violated: `Message_roomId_fkey (index)` `` (hoặc `RefreshToken_userId_fkey`, …) ở một test bất kỳ; chạy lại lại xanh; chạy từng file riêng thì luôn xanh. *(Khi viết plan, 4/6 lượt chạy 2 worker bị đỏ.)*
- **Nguyên nhân gốc.** Cả hai spec dùng **chung một database test** (không mock, theo thiết kế) và mỗi spec gọi `cleanDatabase()` trong `beforeEach` để xoá sạch các bảng. Jest mặc định chạy các file spec ở **nhiều worker song song** (số worker phụ thuộc số lõi CPU, nên lỗi cũng phụ thuộc máy). Worker A đang tạo `Room` rồi chèn `Message` thì worker B xoá bảng `Room` ở giữa ⇒ lệnh `INSERT` của A tham chiếu một bản ghi cha đã biến mất ⇒ vi phạm khoá ngoại. Commit sửa lỗi mô tả đúng điều này: hai file spec cùng `truncate` các bảng trong `beforeEach` đua nhau, gây lỗi khoá ngoại ngắt quãng khi chạy cả bộ test.
- **Các phương án.**
  - **A. Mỗi worker một database/schema riêng** (dùng `JEST_WORKER_ID` để chọn DB, migrate cho từng DB). Song song thật, nhanh. Nhược: phức tạp (tạo/migrate nhiều DB, dọn dẹp), vượt xa nhu cầu của 21 test.
  - **B. `maxWorkers: 1` trong `jest.config.js`** — các file spec chạy lần lượt. Một dòng cấu hình, hiệu lực với **mọi** cách gọi Jest. Nhược: không song song (chậm hơn khi bộ test lớn).
  - **C. `--runInBand` trong script `npm test`.** Tương đương về tác dụng nhưng chỉ có hiệu lực khi chạy qua script đó; ai gõ `npx jest` hoặc dùng plugin IDE vẫn song song và dính lỗi.
  - **D. Bỏ `cleanDatabase`, để mỗi test dùng dữ liệu riêng (email/id duy nhất).** Song song được, nhưng phá thiết kế "mỗi case bắt đầu từ DB trống", dễ rò dữ liệu giữa các test và khó lý giải khi sai.
- **Chọn gì & vì sao.** **B.** Với 21 test thì chạy tuần tự chỉ mất vài chục giây, đổi lại có tính **tất định** và không thêm hạ tầng; vì nằm trong config nên không ai quên được. Khi bộ test lớn hơn mới đáng cân nhắc A.
- **Cách sửa.** Thêm `maxWorkers: 1` kèm chú thích vào `jest.config.js` (khối `edit` ở Bước 2).
- **Cách kiểm chứng.** Bước 1 đỏ (lặp tối đa 15 lượt với 2 worker), Bước 2 xanh 5 lượt liên tiếp với cấu hình mới.

---

## Task 21: Nghiệm thu

**Mục tiêu.** Chứng minh cả phase hoạt động **trên một server thật**, không chỉ test xanh. **Vì sao ở lúc này:** mọi mảnh đã có. Test tích hợp (Task 5–18) kiểm từng service; ta còn phải xem chuỗi HTTP thật — guard, `ValidationPipe`, status code — chạy đúng.

### Bước 1 — Typecheck, build, toàn bộ test

```bash run match="21 passed" timeout=900
npx tsc --noEmit
npm run build
npx jest
```

### Bước 2 — Smoke test trên server thật (DB dev)

Script dưới khởi động app đã build (`node dist/main.js`, cổng 3000, DB `chat_dev`), chạy chuỗi kịch bản bằng `curl`, kiểm từng status code/thông báo, rồi **tắt server** (`trap … EXIT`) để không để lại tiến trình/cổng thừa. Email dùng hậu tố ngẫu nhiên nên chạy lại nhiều lần không bị `409`.

```bash run timeout=180
PORT_NUM=3000
node dist/main.js > /tmp/phase1-smoke.log 2>&1 &
SERVER_PID=$!
trap 'kill $SERVER_PID 2>/dev/null || true; wait $SERVER_PID 2>/dev/null || true' EXIT

for i in $(seq 1 40); do
  curl -s -o /dev/null "http://localhost:$PORT_NUM/auth/me" && break
  sleep 0.5
done

BASE="http://localhost:$PORT_NUM"
SUFFIX="$(date +%s)-$$"
json() { node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{const v=JSON.parse(s)[process.argv[1]];process.stdout.write(v===undefined||v===null?"":String(v))})' "$1"; }
call() { # call METHOD PATH [TOKEN] [JSON-BODY] -> prints "<status> <body>"
  local method="$1" path="$2" token="${3:-}" body="${4:-}"
  local args=(-s -w '\n%{http_code}' -X "$method" "$BASE$path" -H 'Content-Type: application/json')
  [ -n "$token" ] && args+=(-H "Authorization: Bearer $token")
  [ -n "$body" ] && args+=(-d "$body")
  local out; out="$(curl "${args[@]}")"
  echo "${out##*$'\n'} ${out%$'\n'*}"
}
status() { echo "${1%% *}"; }
body() { echo "${1#* }"; }
expect() { # expect LABEL ACTUAL EXPECTED
  if [ "$2" != "$3" ]; then echo "FAIL $1: expected $3 got $2"; echo "--- server log"; tail -20 /tmp/phase1-smoke.log; exit 1; fi
  echo "ok   $1 -> $2"
}

R="$(call POST /auth/register '' "{\"email\":\"smoke-$SUFFIX@example.com\",\"password\":\"password123\",\"displayName\":\"Smoke\"}")"
expect "register" "$(status "$R")" 201
ACCESS="$(body "$R" | json accessToken)"; REFRESH="$(body "$R" | json refreshToken)"

expect "me with token" "$(status "$(call GET /auth/me "$ACCESS")")" 200
expect "me without token" "$(status "$(call GET /auth/me)")" 401
expect "register invalid body" "$(status "$(call POST /auth/register '' '{"email":"nope","password":"x"}')")" 400
expect "register duplicate email" "$(status "$(call POST /auth/register '' "{\"email\":\"smoke-$SUFFIX@example.com\",\"password\":\"password123\",\"displayName\":\"Smoke\"}")")" 409
expect "login wrong password" "$(status "$(call POST /auth/login '' "{\"email\":\"smoke-$SUFFIX@example.com\",\"password\":\"wrong-password\"}")")" 401

R2="$(call POST /auth/refresh '' "{\"refreshToken\":\"$REFRESH\"}")"
expect "refresh (rotate)" "$(status "$R2")" 201
ROTATED="$(body "$R2" | json refreshToken)"
R3="$(call POST /auth/refresh '' "{\"refreshToken\":\"$REFRESH\"}")"
expect "refresh old token again (reuse)" "$(status "$R3")" 401
expect "reuse message" "$(body "$R3" | json message)" "Session revoked — please log in again"
expect "rotated token also revoked (mass revoke on real DB)" "$(status "$(call POST /auth/refresh '' "{\"refreshToken\":\"$ROTATED\"}")")" 401

L="$(call POST /auth/login '' "{\"email\":\"smoke-$SUFFIX@example.com\",\"password\":\"password123\"}")"
expect "login again" "$(status "$L")" 201
TOKEN="$(body "$L" | json accessToken)"

RM="$(call POST /rooms "$TOKEN" '{"name":"smoke room"}')"
expect "create room" "$(status "$RM")" 201
ROOM="$(body "$RM" | json id)"
expect "send message" "$(status "$(call POST "/rooms/$ROOM/messages" "$TOKEN" '{"content":"hello"}')")" 201
GM="$(call GET "/rooms/$ROOM/messages" "$TOKEN")"
expect "read messages" "$(status "$GM")" 200
expect "nextCursor is null (one page)" "$(body "$GM" | json nextCursor)" ""
expect "list rooms" "$(status "$(call GET /rooms "$TOKEN")")" 200

O="$(call POST /auth/register '' "{\"email\":\"outsider-$SUFFIX@example.com\",\"password\":\"password123\",\"displayName\":\"Outsider\"}")"
OTOKEN="$(body "$O" | json accessToken)"
expect "outsider cannot send" "$(status "$(call POST "/rooms/$ROOM/messages" "$OTOKEN" '{"content":"x"}')")" 403
expect "outsider cannot read" "$(status "$(call GET "/rooms/$ROOM/messages" "$OTOKEN")")" 403
expect "join unknown room" "$(status "$(call POST /rooms/does-not-exist/join "$OTOKEN")")" 404
expect "outsider joins" "$(status "$(call POST "/rooms/$ROOM/join" "$OTOKEN")")" 201
expect "member can now read" "$(status "$(call GET "/rooms/$ROOM/messages" "$OTOKEN")")" 200
echo "SMOKE OK"
```

Kiểm tra server đã tắt và không còn lắng nghe cổng 3000:

```bash run
! curl -s -o /dev/null --max-time 2 http://localhost:3000/auth/me
echo "port 3000 is free"
```

### Checklist tiêu chí hoàn thành (từ spec)

- [x] Register/login/refresh/logout hoạt động đúng qua `curl` (Bước 2).
- [x] Reuse-detection: dùng lại refresh token đã thu hồi ⇒ mọi phiên của user bị thu hồi; `refresh` với token hợp lệ khác của cùng user ngay sau đó ⇒ `401` (Task 9 + smoke test trên DB thật).
- [x] Tạo room, join room, gửi/đọc message qua REST với kiểm tra quyền thành viên (Bước 2).
- [x] Cursor pagination: không lặp/lệch khi chèn giữa hai lần gọi, tie-break đúng (Task 17–18).
- [x] `npx tsc --noEmit` sạch; 21 test TDD đều pass, ổn định qua nhiều lượt (Task 20, Bước 1 trên).

---

## Bảng quyết định thiết kế

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| Monolith phẳng (không `apps/*`) | Tránh phức tạp sớm; tách khi có lý do thật | Tách nhiều service ngay từ đầu |
| Access JWT ngắn hạn (15m) + refresh opaque dài hạn (7d) | Rủi ro lộ access token hẹp; quyền lâu dài do server kiểm soát và thu hồi được | Một token dài hạn; JWT cho cả hai loại |
| Refresh token = 48 byte ngẫu nhiên, lưu **SHA-256** | DB lộ cũng không có token dùng được; token đã đủ entropy nên hash nhanh là đủ | Lưu token gốc; dùng bcrypt cho token |
| Xoay vòng mỗi lần dùng | Token dùng một lần ⇒ dùng lại là tín hiệu phát hiện được | Giữ nguyên token đến khi hết hạn |
| Phát hiện dùng lại ⇒ thu hồi **tất cả** phiên (Task 9) | Không phân biệt được kẻ trộm với chủ thật | Chỉ thu hồi token bị dùng lại (lỗi #1 của bản gốc); thu hồi theo "họ token" (cần thêm cột) |
| `logout` thu hồi đúng một token | Đăng xuất một thiết bị không ảnh hưởng thiết bị khác | Thu hồi mọi phiên |
| Cùng thông báo cho "sai email" và "sai mật khẩu" | Chống dò tài khoản tồn tại | Thông báo riêng từng trường hợp |
| Ba thông báo lỗi khác nhau cho `refresh` | Client hiển thị đúng; giám sát nhận ra sự cố bảo mật | Một thông báo chung |
| Kiểm `revokedAt` trước `expiresAt` | "Đã thu hồi mà vẫn dùng" nặng hơn "hết hạn tự nhiên" | Kiểm hết hạn trước |
| Cursor `(createdAt, id)` (Task 17–18) | Không lặp/sót khi có chèn; có phá hoà; khớp index | `OFFSET`/`skip` (lỗi #2); cursor chỉ `createdAt` |
| `take: limit + 1` | Biết còn trang sau không cần `COUNT` | Truy vấn đếm riêng |
| `assertMember` dùng chung, ném `403` | Một nơi duy nhất kiểm quyền; đã đăng nhập nhưng thiếu quyền ⇒ 403 | Lặp kiểm tra trong từng hàm; 404 |
| `createRoom` dùng nested write | Phòng và thành viên đầu tiên cùng một transaction | Hai lệnh `create` rời nhau |
| `joinRoom` dùng `upsert` với `update: {}` | Idempotent, không lỗi khi join lại | `create` rồi bắt lỗi trùng khoá |
| `ValidationPipe` `whitelist` + DTO | Chặn đầu vào sai và field thừa | Tin body từ client |
| `PrismaModule` là `@Global()` | Một client, một connection pool; không import lặp | Mỗi module tự khai báo `PrismaService` |
| Test với **Postgres thật**, DB test tách riêng, **không mock** | Bắt lỗi ở biên DB; không xoá nhầm dữ liệu dev | Mock Prisma; chung DB dev/test |
| Jest `maxWorkers: 1` (Task 20) | DB test dùng chung ⇒ phải tuần tự, tất định | DB riêng cho mỗi worker; `--runInBand` trong script; bỏ `cleanDatabase` |
| Chỉ TDD bắt buộc cho `refresh()` và `getMessages()` | Chỗ có logic dễ sai; schema/controller/DTO không cần test trước | TDD mọi thứ |
| Ghim phiên bản chính xác; migration viết thẳng thành file | Tái lập được, không phụ thuộc giờ/phiên bản trôi | Khoảng `^`; `migrate dev` mỗi người một tên |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Tình huống | Kết quả |
|---|---|
| Đăng ký email đã có | `409 Email already registered` |
| Body đăng ký sai định dạng (email hỏng, mật khẩu < 8 ký tự…) | `400` từ `ValidationPipe` |
| Đăng nhập sai mật khẩu / sai email | `401 Invalid credentials` (cùng thông báo) |
| Gọi API cần token mà thiếu/sai/hết hạn | `401` |
| `refresh` token lạ | `401 Invalid refresh token` |
| `refresh` token hết hạn (chưa thu hồi) | `401 Refresh token expired` |
| `refresh` token đã thu hồi (bị dùng lại) | `401 Session revoked — please log in again` **và** mọi phiên của user bị thu hồi |
| `logout` rồi dùng phiên khác của cùng user | Phiên khác **vẫn dùng được** |
| `logout` hai lần / token lạ | Vẫn `{ success: true }` (idempotent) |
| `join` phòng không tồn tại | `404 Room not found` |
| `join` phòng mình đã ở | Thành công, không đổi gì |
| Gửi/đọc tin khi không là thành viên | `403 Not a member of this room` |
| Tin mới chen vào giữa hai lần lấy trang | Trang kế **không lặp, không sót** (cursor neo bản ghi) |
| Hai tin cùng `createdAt` | Thứ tự xác định theo `id`; không sót, không lặp |
| Body có field thừa | `whitelist` loại bỏ field thừa |
| Thiếu `.env.test` khi chạy test | Test lặng lẽ chạy trên DB dev (xem hộp lỗi Task 3) |
| Chạy `npx jest` với 2+ worker trước Task 20 | Lỗi khoá ngoại ngẫu nhiên (xem Task 20) |

---

## Giới hạn đã biết

**Cố ý chưa làm (phase sau):** WebSocket/realtime, presence/Redis, tách service, role trong phòng, rate limit, tìm kiếm, thông báo, analytics.

**Quan sát thêm** (suy ra từ code, chưa phải yêu cầu của spec; cần biết khi mở rộng):

1. **Access token không thu hồi được** trong 15 phút còn lại (bản chất JWT stateless). Khi reuse detection thu hồi mọi phiên, access token đã phát hành vẫn dùng được đến lúc hết hạn.
2. **`refresh()` không nằm trong một transaction.** Về lý thuyết, hai request **cùng lúc** gửi cùng một token chưa thu hồi có thể cùng qua các bước kiểm tra rồi cùng cấp token mới. Cần biết nếu sau này gặp client gọi refresh trùng lặp (ví dụ nhiều tab).
3. **`limit` và `cursor` chưa được kiểm tra đầu vào:** `parseInt` có thể ra `NaN`, âm hoặc rất lớn; cursor sai định dạng không được bắt riêng.
4. **Phòng công khai:** ai biết `roomId` đều `join` được.
5. **Không giới hạn tần suất** đăng nhập/đăng ký (chống dò mật khẩu).
6. **`register` lộ email đã tồn tại** qua `409`.
7. **Status code của `login`/`refresh` là 201**, không phải 200 như spec ghi (chỉ `logout` có `@HttpCode(200)`). Client nào kiểm `status === 200` sẽ lỗi; nếu muốn đúng spec, thêm `@HttpCode(200)` cho hai route này.
8. **Cổng Docker dev là 5434**, không phải 5432 (xem hộp lỗi Task 2); đường native dùng 5432 — đừng nhầm hai `.env`.

**Những điều sẽ đổi ở các phase sau** (chỉ để bạn không ngạc nhiên khi mở code mới; không làm ở đây): `tsconfig.json`/`tsconfig.build.json` sẽ được thêm `exclude` cho thư mục `web/`; `assertMember` được mở thành `public` cho gateway dùng lại; bảng `User`/`RefreshToken` rời khỏi database của chat khi auth tách thành service ở Phase 4.

---

## Tự kiểm tra

1. Vì sao dùng **hai** loại token thay vì một? Mỗi loại stateful hay stateless, và vì sao?
2. Vì sao lưu `sha256(refreshToken)` mà không lưu token gốc? Vì sao SHA-256 mà không bcrypt cho token nhưng lại dùng bcrypt cho mật khẩu?
3. Mô tả kịch bản tấn công mà reuse detection chặn được. Vì sao phải thu hồi **tất cả** phiên chứ không chỉ token bị dùng lại? Phương án "token family" đổi lấy điều gì?
4. Vì sao kiểm tra `revokedAt` đặt trước kiểm tra `expiresAt`?
5. Vì sao `login` trả cùng một lỗi cho sai email và sai mật khẩu?
6. `OFFSET` hỏng ở đâu khi có tin mới chen vào? Cursor khắc phục bằng cách nào?
7. Vì sao cursor cần cặp `(createdAt, id)`? Điều gì xảy ra với `<` và `<=` nếu chỉ dùng `createdAt`?
8. `take: limit + 1` dùng để làm gì? Vì sao phải `reverse()` ở cuối?
9. Vì sao `createRoom` dùng nested write? Điều gì có thể hỏng nếu tạo phòng và thành viên bằng hai lệnh riêng?
10. Vì sao `joinRoom` dùng `upsert` với `update: {}`?
11. Vì sao `cleanDatabase` xoá theo thứ tự `message → roomMember → refreshToken → room → user`?
12. Task 8 và Task 18 không thêm code sản phẩm mà chỉ thêm test — vì sao vẫn đáng làm? Làm sao biết một test "có răng"?
13. Vì sao hai file spec chạy song song trên cùng DB test gây lỗi khoá ngoại ngẫu nhiên, và vì sao chọn `maxWorkers: 1`?
14. Nếu `.env.test` bị thiếu, test chạy trên DB nào? Làm sao phát hiện sớm?
