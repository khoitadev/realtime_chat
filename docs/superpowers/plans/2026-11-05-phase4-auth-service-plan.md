# Phase 4 — Tách auth-service (RS256 + JWKS, DB riêng `auth_db`)
<!-- replay: base=ebe951a end=335796e -->

> **Phase này làm gì.** Đến hết Phase 3, mọi thứ nằm trong **một** app NestJS (chat-service): đăng ký/đăng nhập, phòng, tin nhắn, WebSocket, presence — và **một** database có cả bảng `User`, `RefreshToken` lẫn `Room`, `Message`.
> Phase 4 **tách phần xác thực ra thành `auth-service`** (project NestJS thứ hai, cổng `3010`, database riêng `auth_db`). Token đổi từ **HS256 (một secret dùng chung)** sang **RS256 (private key ký, public key kiểm)**; chat-service lấy public key qua **JWKS** thay vì giữ secret. Dữ liệu user cũ được **chép** sang `auth_db` bằng script rồi mới **xoá** khỏi chat DB (migration có chốt chặn an toàn). BFF `web/` được trỏ lại cho đúng hai backend.
>
> - **Spec:** [`2026-11-05-phase4-auth-service-design.md`](../specs/2026-11-05-phase4-auth-service-design.md)
> - **Điều kiện đọc trước:** Phase 1 (JWT access + refresh token xoay vòng, reuse detection) và Phase 3 (Redis, presence, `scripts/test-infra.sh`). Bạn bắt đầu từ code đúng tại cuối Phase 3 (commit `ebe951a`).
> - **Trạng thái xác minh:** plan này được kiểm chứng bằng công cụ replay (`scripts/plan-replay`): áp dụng từng bước lên commit nền `ebe951a`, chạy lệnh thật (Postgres, Redis, hai server Nest thật, Next.js thật), rồi so cây file với commit cuối phase `335796e`. Lần replay xanh gần nhất: **2026-12-22**.
> - **Cách đọc:** làm lần lượt từ Task 1 đến Task 10. Mỗi task kết thúc bằng một commit và ở trạng thái xanh. Các hộp "⚠ Lỗi hay gặp" ghi lại những chỗ người đi trước đã vấp (kể cả lỗi mà review phát hiện sau khi code đã chạy), kèm nguyên nhân, các phương án và lý do chọn — đừng bỏ qua.

---

## 0. Bài toán

Sau Phase 3, hệ thống chạy tốt nhưng có một **điểm yếu cấu trúc**: *mọi service biết cùng một `JWT_SECRET`*. Phase 4 sửa nó và kéo theo vài việc bắt buộc:

| # | Vấn đề | Hậu quả nếu để nguyên | Cách giải ở Phase 4 | Task |
|---|---|---|---|---|
| 1 | Token ký **HS256** bằng một secret dùng chung | Service nào lộ secret thì kẻ tấn công **ký được token cho bất kỳ ai**; mỗi service mới lại phải được trao secret | **RS256**: chỉ auth-service giữ *private key*; các service khác chỉ có *public key* (vô hại nếu lộ) | 2, 3, 6 |
| 2 | Public key phải đến tay các service khác bằng cách nào đó | Copy key qua biến môi trường ⇒ đổi key phải redeploy mọi service cùng lúc | **JWKS** (`/.well-known/jwks.json`): auth-service công bố, service khác tự tải và cache; có `kid` để chọn đúng key, nhiều key khi đổi key | 2, 5 |
| 3 | Chat-service phụ thuộc auth-service lúc chạy | Auth chết ⇒ cả chat sập; hoặc kẻ tấn công gửi token với `kid` ngẫu nhiên để dội auth-service | `JwksService`: **cache + single-flight + rate-limit refetch + stale-on-error**, không bao giờ gọi auth-service trong mỗi request | 5 |
| 4 | Dữ liệu user vẫn nằm trong chat DB | Hai service cùng "sở hữu" một bảng ⇒ không phải tách thật | `auth_db` riêng; chat DB **bỏ** `User`, `RefreshToken` | 1, 7 |
| 5 | Khoá ngoại **xuyên database** không tồn tại | `RoomMember.userId → User.id` không thể giữ khi `User` sang DB khác | Bỏ FK; `userId` chỉ còn là chuỗi UUID, tính đúng đắn do token của auth-service bảo đảm | 7 |
| 6 | User đã có (kèm `id`, vì `Message.senderId` trỏ vào đó) không được mất | Drop bảng trước khi chép = mất sạch người dùng | Script **chép giữ nguyên `id`**, idempotent, đối soát; migration drop có **chốt chặn** (guard) | 4, 7 |
| 7 | BFF `web/` đang gọi mọi thứ vào chat-service | Sau khi tách, `/auth/*` không còn ở đó ⇒ đăng nhập/refresh hỏng | `web/` gọi `AUTH_URL` cho register/login/refresh, `NEST_URL` cho phần còn lại | 8 |

**Vì sao làm lúc này?** Nguyên tắc của roadmap: *chỉ tách service khi có lý do thật*. Lý do thật ở đây là **quyền sở hữu dữ liệu** (data ownership) chứ không chỉ cô lập lỗi: chỉ auth-service được giữ dữ liệu người dùng và chỉ nó được **tạo** token. Phase 5 (gateway) và các phase sau sẽ thêm service mới; nếu còn HS256 thì mỗi service mới là một nơi nữa có thể làm lộ secret.

**Phạm vi — không làm ở phase này:** tự động rotate key theo lịch (chỉ có *cơ chế*: JWKS nhiều key + `kid`), thu hồi access token trước hạn, gateway (Phase 5), message broker (Phase 6), xoá user kéo theo dữ liệu chat.

---

## 1. Khái niệm cần nắm

| Thuật ngữ | Nghĩa đơn giản | Liên hệ code |
|---|---|---|
| **HS256** | Ký **đối xứng**: một secret vừa ký vừa kiểm. Ai biết secret là ký được. | Cách cũ ở chat-service (`JWT_SECRET`) |
| **RS256** | Ký **bất đối xứng** RSA + SHA-256: *private key ký*, *public key kiểm*. | `AuthModule` của auth-service |
| **PEM** | Định dạng văn bản của key (`-----BEGIN PRIVATE KEY-----…`). | `JWT_PRIVATE_KEY` trong `.env` |
| **pkcs8 / spki** | Chuẩn mã hoá khi xuất private key / public key ra PEM. | `KeyService`, `JwksService` |
| **JWK** | Một key viết dưới dạng JSON: `{kty:'RSA', n, e, kid, use:'sig', alg:'RS256'}` (`n`,`e` là hai số của public key). | Kiểu `Jwk` |
| **JWKS** | JWK **Set**: `{ keys: [jwk, …] }`, công khai tại `/.well-known/jwks.json`. | `JwksController` |
| **`kid`** | Key ID, nằm trong **header** của JWT: "token này ký bằng key nào". | Verifier dùng để chọn public key |
| **Thumbprint (RFC 7638)** | Băm SHA-256 của `{"e","kty","n"}` ⇒ `kid` **tính từ chính key**, không cấu hình tay. | `toJwk()` |
| **`iss` / `aud`** | Claim "ai phát hành" / "dành cho ai"; verifier kiểm để chặn token của hệ thống khác. | `auth-service` / `realtime-chat` |
| **Stateless verify** | Kiểm token chỉ bằng toán học (chữ ký + hạn), không tra DB, không gọi service. | `JwtStrategy` của chat-service |
| **Algorithm confusion** | Tấn công: đổi header thành `HS256` rồi ký bằng **public key** (vốn công khai) làm secret; verifier ngây thơ lấy public key làm secret HMAC và chấp nhận. | Chặn bằng `algorithms: ['RS256']` |
| **`alg: none`** | Token "không chữ ký"; verifier lỏng lẻo chấp nhận. | Cũng chặn bằng whitelist thuật toán |
| **Key rotation** | Đổi key định kỳ. JWKS phải chứa **nhiều key** để token cũ còn sống (≤ 15 phút) vẫn kiểm được. | `JWT_PREVIOUS_PUBLIC_KEYS` |
| **Stale-on-error** | Lấy key mới thất bại thì **dùng tiếp bản cũ** thay vì sập. | `JwksService` |
| **Single-flight** | Nhiều caller cùng cần ⇒ chỉ **một** request thật, mọi người chờ chung kết quả. | `inflight` trong `JwksService` |
| **Data ownership** | Mỗi loại dữ liệu có đúng một service chủ sở hữu. | `auth_db` chỉ của auth-service |
| **FK xuyên DB** | Ràng buộc khoá ngoại không thể trỏ sang database khác. | Lý do bỏ FK ở Task 7 |
| **Migration destructive + guard** | Migration xoá dữ liệu không đảo ngược được; *guard* là chốt chặn từ chối chạy khi chưa đủ điều kiện an toàn. | Task 7 |
| **Snapshot (REPEATABLE READ)** | Mức cô lập transaction cho phép đọc nhiều bảng như tại **một thời điểm** duy nhất. | `migrateUsers` (Task 4) |

---

## 2. Bức tranh tổng thể

```
 Trình duyệt ──► Next.js BFF (web/ :3001) ──┬─► auth-service :3010 ── auth_db (User, RefreshToken)
                                             │     POST /auth/register|login|refresh|logout, GET /auth/me
                                             │     GET  /.well-known/jwks.json   ← public key (JWKS)
                                             │            ▲
                                             │            │ tải + cache, rất hiếm khi gọi
                                             └─► chat-service :3000 ── chat DB (Room, RoomMember, Message) + Redis
                                                   JwksService: kid → public key ──► verify RS256
                                                   POST /ws-ticket, /rooms, WebSocket, presence…
```

Luồng token: đăng nhập ở auth-service → nhận `accessToken` (RS256, 15 phút) + `refreshToken` → BFF mang access token tới chat-service → chat-service đọc `kid` ở header JWT → lấy public key từ cache JWKS → kiểm chữ ký, `iss`, `aud`, hạn → biết `sub` = userId.
**Chat-service không gọi auth-service trong lúc xử lý request** — chỉ thỉnh thoảng làm mới JWKS.

**Cây thư mục sau Phase 4** (chỉ liệt kê file Phase 4 tạo/sửa/xoá; `node_modules/`, `dist/`, `.env*` không nằm trong git):

```
auth-service/                                  # project NestJS mới, độc lập (package.json riêng)
  package.json  tsconfig.json  tsconfig.build.json  nest-cli.json  jest.config.js
  .env  .env.test                              # KHÔNG commit
  prisma/schema.prisma                         # User, RefreshToken (có FK, vì cùng một DB)
  prisma/migrations/20261105095500_init/migration.sql   + migration_lock.toml
  scripts/migrate-users-from-chat.ts           # CLI chép user từ chat DB sang auth_db
  test/jest.env.ts  test/db-cleanup.ts
  src/main.ts  src/app.module.ts
  src/prisma/{prisma.service.ts, prisma.module.ts}
  src/keys/{key.service.ts, keys.module.ts, jwks.controller.ts, *.spec.ts}
  src/auth/{auth.service.ts, auth.controller.ts, auth.module.ts, jwt.strategy.ts,
            jwt-auth.guard.ts, dto/*, *.spec.ts}
  src/migration/{migrate-users.ts, migrate-users.spec.ts}
(chat-service, thư mục gốc)
  src/auth/{jwks.service.ts, jwt.strategy.ts (viết lại), auth.module.ts (viết lại), jwt-auth.spec.ts, jwks.service.spec.ts}
  src/auth/{auth.service.ts, auth.controller.ts, dto/*, *.spec.ts}      ← XOÁ (đã chuyển sang auth-service)
  src/realtime/{ws-ticket.controller.ts (mới), ws-ticket.controller.spec.ts (mới)}
  prisma/schema.prisma                         # bỏ User, RefreshToken, FK
  prisma/migrations/20261105000000_drop_user_tables_and_fks/migration.sql   # có guard
  test/jwt.ts                                  # helper ký token + server JWKS giả cho test
  scripts/{gen-jwt-keys.sh, smoke-phase4.sh}   # test-infra.sh được sửa
web/{lib/auth.ts, lib/nest-fetch.ts, middleware.ts, app/api/{login,register,ws-ticket}/route.ts}
docker-compose.yml  tsconfig.json  tsconfig.build.json  package.json
```

**Nhịp của plan.** Task 1 là khung + hạ tầng (không có logic để test trước). Task 2–5 xây phần mới *bên cạnh* code cũ (auth-service, rồi `JwksService`) nên chat-service **vẫn chạy bằng HS256** trong lúc đó — mọi task đều xanh. Task 6 là bước **cắt chuyển** (cut-over) của chat-service sang JWKS. Task 7 xoá bảng khỏi chat DB. Task 8 chỉnh `web/`. Task 9–10 là smoke test và nghiệm thu. Thứ tự này tuân theo nguyên tắc **copy → chuyển traffic → drop**, không bao giờ drop trước.

---

## 3. Quy ước & ràng buộc (không được phá)

- **Hai project độc lập**, không monorepo (`apps/*`): `auth-service/` có `package.json`, `tsconfig`, Prisma schema, `.env*` riêng; chat-service vẫn ở gốc repo, `src/` **không dời**. Không import chéo giữa hai bên.
- **Cổng:** auth-service `3010`, chat-service `3000`, web `3001`.
- **Access token:** RS256, header có `kid`, payload `{ sub: userId }`, `iss = auth-service`, `aud = realtime-chat`, sống 15 phút. **Refresh token:** vẫn là chuỗi ngẫu nhiên đục (opaque) lưu hash ở `auth_db` (cơ chế Phase 1 không đổi, kể cả reuse detection).
- **Verify luôn có `algorithms: ['RS256']`** — dòng bảo mật quan trọng nhất của phase.
- **Biến môi trường:** auth-service: `DATABASE_URL`, `JWT_PRIVATE_KEY` (PEM một dòng, xuống dòng viết `\n`), `JWT_PREVIOUS_PUBLIC_KEYS` (tuỳ chọn), `JWT_ISSUER`, `JWT_AUDIENCE`, `PORT`. Chat-service: `AUTH_JWKS_URL` (mặc định `http://localhost:3010/.well-known/jwks.json`), `JWT_ISSUER`, `JWT_AUDIENCE`. Script migrate: `SOURCE_DATABASE_URL` (chat DB cũ) + `DATABASE_URL` (auth_db). Web: `AUTH_URL` (mặc định `http://localhost:3010`), `NEST_URL`.
- `POST /auth/ws-ticket` **không còn**; thay bằng `POST /ws-ticket` ở chat-service (ticket thuộc về WebSocket nên ở cùng service giữ Redis).
- **TDD trên I/O thật:** Postgres, Redis, HTTP, WebSocket đều thật; không mock Prisma/Redis/socket. Ngoại lệ hợp lệ: server HTTP giả *ở tầng mạng* phục vụ JWKS cho test (`test/jwt.ts`) — vì thứ cần kiểm là logic fetch/cache/verify của `JwksService`, còn "auth-service thật" đã được chạy thật ở smoke test.
- **Migration Prisma viết thẳng thành file** và chạy bằng `prisma migrate deploy` (không `migrate dev`: nó đặt tên thư mục theo giờ, mỗi người một khác).
- **Ghim phiên bản dependency chính xác** (không `^`/`~`).
- Code, tên file, lệnh và comment trong code viết tiếng Anh ngắn gọn; giải thích bằng tiếng Việt. **Không** thêm dòng `Co-Authored-By` vào commit khi làm theo plan.

---

## 4. Chuẩn bị môi trường

### 4.1 Công cụ

| Công cụ | Phiên bản | Ghi chú |
|---|---|---|
| Node.js | **20 LTS trở lên** (plan được replay trên Node 22) | `fetch` và `AbortSignal.timeout` có sẵn từ Node 18; `JwksService` dùng cả hai. |
| npm | 10.x | Đi kèm Node 20/22. |
| PostgreSQL | **16** | Từ phase này có **bốn** database: `chat_dev`, `chat_test`, `auth_dev`, `auth_test`. |
| Redis | 7 | Chat-service dùng (Phase 3); test dùng Redis database số `1`. |
| `openssl`, `curl`, `git` | bất kỳ | `openssl` sinh RSA key (Task 1); `curl` dùng trong smoke test. |

Bạn đang đứng ở **thư mục gốc repo, tại commit nền `ebe951a`** (cuối Phase 3): chat-service chạy bằng HS256, có `scripts/test-infra.sh`, có thư mục `web/` (Next.js). Mọi lệnh dưới đây chạy từ thư mục gốc.

```bash run
node -e 'const [major] = process.versions.node.split(".").map(Number); if (major < 20) { console.error("need Node >= 20, got " + process.version); process.exit(1); }'
npm --version
openssl version
```

### 4.2 Hạ tầng — hai đường

**Đường A — Docker (minh hoạ, máy của bạn nếu có Docker).** `docker-compose.yml` của Phase 3 đã có `postgres-dev` (cổng host **5434**), `postgres-test` (**5433**) và `redis` (**6379**). Task 1 sẽ thêm hai Postgres cho auth-service: `postgres-auth-dev` (**5435**, DB `auth_dev`) và `postgres-auth-test` (**5436**, DB `auth_test`).

```bash
docker compose up -d postgres-test redis          # đủ để bắt đầu; Task 1 sẽ thêm postgres-auth-*
docker compose ps
```

`.env.test` của chat-service cho đường Docker (cổng **5433**, Redis database `1`):

```bash
# .env.test
DATABASE_URL="postgresql://postgres:postgres@localhost:5433/chat_test"
REDIS_URL="redis://localhost:6379/1"
```

**Đường B — Postgres + Redis native (đường replay chạy thật).** Một server Postgres 16 ở cổng **5432** và Redis ở **6379**, đã chạy sẵn. Script `scripts/test-infra.sh` (từ Phase 3) khởi động chúng nếu cần, tạo `chat_dev`/`chat_test` (idempotent) và ghi `.env.test` nếu chưa có. Chạy nó ngay bây giờ:

```bash run match="postgres:5432 redis:6379 ready"
./scripts/test-infra.sh
```

> Từ Task 1, chính script này cũng tạo thêm `auth_dev`, `auth_test` và `auth-service/.env*`. Nó **không bao giờ ghi đè** file `.env*` đã có.

### 4.3 Cài dependency của các project đã có

Tại commit nền có hai project: chat-service ở thư mục gốc và `web/` (Next.js, Task 8 cần). Cài cả hai (`npm ci` dựng đúng cây trong lockfile):

```bash run timeout=900
npm ci
npx prisma generate
(cd web && npm ci)
```

Đưa **chat DB test** về đúng trạng thái cuối Phase 3 (đủ ba bảng `User`, `RefreshToken`, … như ở commit nền). `migrate reset` xoá sạch rồi áp lại mọi migration — an toàn vì đây là DB test dùng riêng; nó cũng bảo đảm bạn không dính dữ liệu thừa của lần làm trước.

```bash run match="Database reset successful|already in sync|migrations? applied" timeout=300
npx dotenv -e .env.test -- prisma migrate reset --force --skip-seed --skip-generate
```

Trước khi đụng vào gì, kiểm tra điểm xuất phát **xanh** (đây cũng là phép thử hạ tầng Postgres + Redis của bạn):

```bash run match="Tests:\s+\d+ passed" timeout=900
npx tsc --noEmit
npx jest
```

---

## Task 1: Dựng khung `auth-service/` và hạ tầng của nó

**Mục tiêu.** Một project NestJS **trống nhưng chạy được** ở `auth-service/`: có `package.json` riêng, TypeScript, Jest, Prisma schema (`User`, `RefreshToken`) với migration, kết nối được `auth_test`; cộng với hạ tầng dùng chung (Docker, `test-infra.sh`, script sinh key). **Vì sao ở lúc này:** mọi task sau đặt code vào `auth-service/`; chưa có logic nên chưa có gì để TDD — ta kiểm bằng `tsc`, `build` và `migrate deploy`.

**File:** Tạo `scripts/gen-jwt-keys.sh`, `auth-service/{package.json, tsconfig.json, tsconfig.build.json, nest-cli.json, jest.config.js, .env.test}`, `auth-service/prisma/{schema.prisma, migrations/…}`, `auth-service/src/{main.ts, app.module.ts, prisma/*}`, `auth-service/test/{jest.env.ts, db-cleanup.ts}`. Sửa `docker-compose.yml`, `scripts/test-infra.sh`, `tsconfig.json`, `tsconfig.build.json`.

**Hợp đồng tạo ra:** project `auth-service/` build/test độc lập; DB `auth_dev`/`auth_test` + file `auth-service/.env`, `.env.test`; script `./scripts/gen-jwt-keys.sh` in một dòng `JWT_PRIVATE_KEY="…"`.

**Vì sao thư mục độc lập mà không dùng Nest monorepo (`apps/*`)?** Monorepo bắt dời toàn bộ `src/` của chat-service (đổi mọi import) và dễ vô tình `import` chéo giữa hai service — phá ranh giới sở hữu dữ liệu. Thư mục riêng với `package.json` riêng ép ranh giới ở cấp project: auth-service *không thể* import code của chat-service vì chỉ nhìn thấy `node_modules` của chính nó.

### Bước 1 — Script sinh RSA key

**Tạo file** `scripts/gen-jwt-keys.sh`:

```bash file=scripts/gen-jwt-keys.sh exec
#!/usr/bin/env bash
# Prints a single-line JWT_PRIVATE_KEY (PEM with literal \n) for an .env file.
# Usage: ./scripts/gen-jwt-keys.sh >> auth-service/.env
set -euo pipefail
KEY="$(openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 2>/dev/null)"
printf 'JWT_PRIVATE_KEY="%s"\n' "$(printf '%s\n' "$KEY" | awk '{printf "%s\\n", $0}')"
```

- **Nghĩa là gì.** Sinh một private key RSA 2048-bit bằng `openssl` và in ra **một dòng** `JWT_PRIVATE_KEY="-----BEGIN PRIVATE KEY-----\n…\n-----END PRIVATE KEY-----\n"`: mỗi dấu xuống dòng của PEM được thay bằng hai ký tự `\` `n` *nguyên văn*.
- **Vì sao cần.** File `.env` chỉ thuận tiện với giá trị một dòng. `KeyService` (Task 2) sẽ đổi `\n` ngược lại thành xuống dòng thật.
- **Vì sao cách này.** `2048` bit là mức tối thiểu hiện nay cho RSA; dùng `openssl` có sẵn thay vì thêm dependency chỉ để sinh key.
- **Hoạt động.** `openssl genpkey` in PEM nhiều dòng → `awk` nối từng dòng kèm chuỗi `\n` → `printf` bọc trong dấu nháy kép.

### Bước 2 — Hạ tầng: Docker và `test-infra.sh`

Thêm hai Postgres cho auth-service vào `docker-compose.yml` (mỗi cái một volume riêng; cổng host **5435** và **5436** để không đụng 5433/5434 của chat):

**Sửa file** `docker-compose.yml`:

```edit file=docker-compose.yml
<<<<<<< SEARCH
      - "5433:5432"
    volumes:
      - pgdata_test:/var/lib/postgresql/data
  redis:
    image: redis:7-alpine
    ports:
=======
      - "5433:5432"
    volumes:
      - pgdata_test:/var/lib/postgresql/data
  postgres-auth-dev:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: auth_dev
    ports:
      - "5435:5432"
    volumes:
      - pgdata_auth_dev:/var/lib/postgresql/data
  postgres-auth-test:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: auth_test
    ports:
      - "5436:5432"
    volumes:
      - pgdata_auth_test:/var/lib/postgresql/data
  redis:
    image: redis:7-alpine
    ports:
>>>>>>> REPLACE
<<<<<<< SEARCH
volumes:
  pgdata_dev:
  pgdata_test:
=======
volumes:
  pgdata_dev:
  pgdata_test:
  pgdata_auth_dev:
  pgdata_auth_test:
>>>>>>> REPLACE
```

Mở rộng `scripts/test-infra.sh` (đường native): tạo thêm `auth_dev`, `auth_test`, và ghi `auth-service/.env.test` + `auth-service/.env` *nếu chưa có*. `.env` của auth-service chứa cả private key — script gọi `gen-jwt-keys.sh` để sinh một key riêng cho máy bạn.

**Sửa file** `scripts/test-infra.sh`:

```edit file=scripts/test-infra.sh
<<<<<<< SEARCH
fi

su postgres -c "psql -p $PG_PORT -qtc \"ALTER USER postgres PASSWORD 'postgres'\"" >/dev/null
for db in chat_dev chat_test; do
  su postgres -c "psql -p $PG_PORT -tAc \"SELECT 1 FROM pg_database WHERE datname='$db'\"" | grep -q 1 \
    || su postgres -c "createdb -p $PG_PORT $db"
done
=======
fi

su postgres -c "psql -p $PG_PORT -qtc \"ALTER USER postgres PASSWORD 'postgres'\"" >/dev/null
for db in chat_dev chat_test auth_dev auth_test; do
  su postgres -c "psql -p $PG_PORT -tAc \"SELECT 1 FROM pg_database WHERE datname='$db'\"" | grep -q 1 \
    || su postgres -c "createdb -p $PG_PORT $db"
done
>>>>>>> REPLACE
<<<<<<< SEARCH
ENV
fi

echo "postgres:${PG_PORT} redis:${REDIS_PORT} ready"
=======
ENV
fi

if [ ! -f "$ROOT/auth-service/.env.test" ]; then
  cat > "$ROOT/auth-service/.env.test" <<ENV
DATABASE_URL="postgresql://postgres:postgres@localhost:${PG_PORT}/auth_test"
ENV
fi

if [ ! -f "$ROOT/auth-service/.env" ]; then
  {
    echo "DATABASE_URL=\"postgresql://postgres:postgres@localhost:${PG_PORT}/auth_dev\""
    "$ROOT/scripts/gen-jwt-keys.sh"
  } > "$ROOT/auth-service/.env"
fi

echo "postgres:${PG_PORT} redis:${REDIS_PORT} ready"
>>>>>>> REPLACE
```

Vì sao hai DB test (`chat_test`, `auth_test`) mà không dùng chung một? Mỗi service sở hữu DB của mình và test của mỗi bên `cleanDatabase()` (xoá sạch bảng) trước từng case — nếu chung DB thì test của service này xoá dữ liệu của service kia. Tách DB là cách ép ranh giới ngay ở hạ tầng test.

### Bước 3 — Khung project `auth-service/`

`package.json` với phiên bản **ghim chính xác** (số lấy từ lockfile của commit cuối phase). Các dependency giống chat-service (Nest, Prisma, Passport, bcrypt, `@nestjs/jwt`) cộng `pg` + `ts-node` (dành cho script migrate ở Task 4):

**Tạo file** `auth-service/package.json`:

```json file=auth-service/package.json
{
  "name": "realtime-chat-auth-service",
  "version": "0.1.0",
  "private": true,
  "scripts": {
    "build": "nest build",
    "start": "node dist/main.js",
    "start:dev": "nest start --watch",
    "prisma:generate": "prisma generate",
    "prisma:migrate:dev": "prisma migrate dev",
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
    "@types/pg": "8.23.1",
    "dotenv": "16.6.1",
    "dotenv-cli": "7.4.4",
    "jest": "29.7.0",
    "pg": "8.23.1",
    "prisma": "5.22.0",
    "ts-jest": "29.4.15",
    "ts-node": "10.9.2",
    "typescript": "5.9.3"
  }
}
```

`tsconfig.json`, `tsconfig.build.json`, `nest-cli.json`, `jest.config.js` — gần như bản sao của chat-service. Điểm đáng chú ý ở `jest.config.js`: `maxWorkers: 1` vì các file spec dùng chung **một** DB test và mỗi file xoá sạch bảng (cùng lý do như chat-service, xem Phase 1).

**Tạo file** `auth-service/tsconfig.json`:

```json file=auth-service/tsconfig.json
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

**Tạo file** `auth-service/tsconfig.build.json`:

```json file=auth-service/tsconfig.build.json
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "**/*spec.ts", "test", "scripts"]
}
```

**Tạo file** `auth-service/nest-cli.json`:

```json file=auth-service/nest-cli.json
{
  "$schema": "https://json.schemastore.org/nest-cli",
  "collection": "@nestjs/schematics",
  "sourceRoot": "src"
}
```

**Tạo file** `auth-service/jest.config.js`:

```javascript file=auth-service/jest.config.js
module.exports = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  rootDir: '.',
  roots: ['<rootDir>/src'],
  testRegex: '.*\\.spec\\.ts$',
  setupFiles: ['<rootDir>/test/jest.env.ts'],
  testTimeout: 15000,
  // Specs share one real Postgres test database; run files serially.
  maxWorkers: 1,
};
```

### Bước 4 — Prisma schema và migration

`User` và `RefreshToken` giống hệt Phase 1 (cùng cột). Khác biệt so với chat DB: ở đây hai bảng **cùng nằm trong một DB** nên **khoá ngoại** `RefreshToken.userId → User.id` hoàn toàn hợp lệ.

**Tạo file** `auth-service/prisma/schema.prisma`:

```prisma file=auth-service/prisma/schema.prisma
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
```

Migration **viết thẳng thành file** (đây chính là SQL mà `prisma migrate dev` sẽ sinh ra từ schema trên; ta không dùng `migrate dev` vì nó đặt tên thư mục theo giờ chạy):

**Tạo file** `auth-service/prisma/migrations/20261105095500_init/migration.sql`:

```sql file=auth-service/prisma/migrations/20261105095500_init/migration.sql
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

-- CreateIndex
CREATE UNIQUE INDEX "User_email_key" ON "User"("email");

-- CreateIndex
CREATE UNIQUE INDEX "RefreshToken_tokenHash_key" ON "RefreshToken"("tokenHash");

-- CreateIndex
CREATE INDEX "RefreshToken_userId_idx" ON "RefreshToken"("userId");

-- AddForeignKey
ALTER TABLE "RefreshToken" ADD CONSTRAINT "RefreshToken_userId_fkey" FOREIGN KEY ("userId") REFERENCES "User"("id") ON DELETE RESTRICT ON UPDATE CASCADE;
```

**Tạo file** `auth-service/prisma/migrations/migration_lock.toml`:

```toml file=auth-service/prisma/migrations/migration_lock.toml noeol
# Please do not edit this file manually
# It should be added in your version-control system (i.e. Git)
provider = "postgresql"
```

### Bước 5 — Mã nguồn tối thiểu và cấu hình test

`PrismaService`/`PrismaModule` (`@Global()` để một client duy nhất cho cả app), `AppModule` chỉ có `ConfigModule` + `PrismaModule`, `main.ts` mở cổng **3010** với `ValidationPipe` (`whitelist` loại field thừa, `transform` ép kiểu theo DTO) và `enableShutdownHooks()` (để `onModuleDestroy` chạy khi nhận SIGTERM).

**Tạo file** `auth-service/src/prisma/prisma.service.ts`:

```typescript file=auth-service/src/prisma/prisma.service.ts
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

**Tạo file** `auth-service/src/prisma/prisma.module.ts`:

```typescript file=auth-service/src/prisma/prisma.module.ts
import { Global, Module } from '@nestjs/common';
import { PrismaService } from './prisma.service';

@Global()
@Module({
  providers: [PrismaService],
  exports: [PrismaService],
})
export class PrismaModule {}
```

**Tạo file** `auth-service/src/app.module.ts`:

```typescript file=auth-service/src/app.module.ts
import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { PrismaModule } from './prisma/prisma.module';

@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true }), PrismaModule],
})
export class AppModule {}
```

**Tạo file** `auth-service/src/main.ts`:

```typescript file=auth-service/src/main.ts
import { NestFactory } from '@nestjs/core';
import { ValidationPipe } from '@nestjs/common';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
  app.enableShutdownHooks();
  await app.listen(process.env.PORT ?? 3010);
}
bootstrap();
```

Cấu hình Jest. `test/jest.env.ts` nạp `.env.test` rồi **tự sinh một cặp RSA tạm** nếu chưa có `JWT_PRIVATE_KEY` — test không cần file key nào, và mỗi lần chạy dùng key khác nhau (nên test không thể vô tình dựa vào một key cố định). `test/db-cleanup.ts` xoá bảng theo thứ tự con → cha (`RefreshToken` trước `User`) vì có FK.

**Tạo file** `auth-service/test/jest.env.ts`:

```typescript file=auth-service/test/jest.env.ts
import { config } from 'dotenv';
import { generateKeyPairSync } from 'crypto';
import { resolve } from 'path';

config({ path: resolve(__dirname, '../.env.test') });

// Tests get an ephemeral RSA key unless one is configured explicitly.
if (!process.env.JWT_PRIVATE_KEY) {
  const { privateKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
  process.env.JWT_PRIVATE_KEY = privateKey.export({ type: 'pkcs8', format: 'pem' }) as string;
}
```

**Tạo file** `auth-service/test/db-cleanup.ts`:

```typescript file=auth-service/test/db-cleanup.ts
import { PrismaService } from '../src/prisma/prisma.service';

export async function cleanDatabase(prisma: PrismaService): Promise<void> {
  await prisma.refreshToken.deleteMany();
  await prisma.user.deleteMany();
}
```

### Bước 6 — `.env.test`, cài đặt và kiểm tra

`.env.test` của auth-service (git bỏ qua) cho đường native — cùng cổng 5432, DB `auth_test`:

**Tạo file** `auth-service/.env.test`:

```text file=auth-service/.env.test
DATABASE_URL="postgresql://postgres:postgres@localhost:5432/auth_test"
```

Đường Docker: `DATABASE_URL="postgresql://postgres:postgres@localhost:5436/auth_test"` (và `auth_dev` ở cổng 5435 cho `.env` dev). Chỉ khác **cổng**.

Chạy `test-infra.sh` để tạo `auth_dev`/`auth_test` và `auth-service/.env` (có private key riêng của bạn):

```bash run match="postgres:5432 redis:6379 ready"
./scripts/test-infra.sh
test -s auth-service/.env && grep -q '^JWT_PRIVATE_KEY=' auth-service/.env && echo "auth-service/.env ok"
su postgres -c "psql -p 5432 -Atc \"select datname from pg_database where datname in ('auth_dev','auth_test') order by 1\""
```

Cài dependency, sinh Prisma Client, áp migration lên `auth_test`, biên dịch:

```bash run timeout=900
cd auth-service
npm install
npx prisma generate
npm run prisma:migrate:test
npx tsc --noEmit
npm run build
test -f dist/main.js
```

### Bước 7 — Loại `auth-service/` khỏi `tsconfig` của chat-service (RED → GREEN)

`auth-service/` nằm *bên trong* thư mục gốc của chat-service, nên `tsc` và `nest build` của chat-service sẽ nhìn thấy các file `.ts` ở đó. Hãy xem chuyện gì xảy ra **trước khi** sửa — lệnh dưới phải **đỏ**:

```bash run expect=fail match="TS2339|TS2305"
npx tsc --noEmit
```

Chat-service (vốn xanh ở mục 4.3) giờ báo lỗi kiểu `Property 'message' does not exist on type 'PrismaService'` và `Module '"@prisma/client"' has no exported member 'Message'`. Thêm `"auth-service"` vào `exclude` của **cả hai** tsconfig gốc:

**Sửa file** `tsconfig.json`:

```edit file=tsconfig.json
<<<<<<< SEARCH
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true
  },
  "exclude": ["node_modules", "dist", "web"]
}
=======
    "forceConsistentCasingInFileNames": true,
    "noFallthroughCasesInSwitch": true
  },
  "exclude": ["node_modules", "dist", "web", "auth-service"]
}
>>>>>>> REPLACE
```

**Sửa file** `tsconfig.build.json`:

```edit file=tsconfig.build.json
<<<<<<< SEARCH
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "web", "**/*spec.ts", "test"]
}
=======
{
  "extends": "./tsconfig.json",
  "exclude": ["node_modules", "dist", "web", "auth-service", "**/*spec.ts", "test"]
}
>>>>>>> REPLACE
```

```bash run
npx tsc --noEmit
rm -rf dist
npm run build
test -f dist/main.js
```

#### ⚠ Lỗi hay gặp: quên `exclude` ⇒ `tsc` của chat-service báo lỗi Prisma lạ, build đổi cấu trúc `dist/`

- **Triệu chứng.** Khi `auth-service/` đã có mã nguồn nhưng gốc chưa `exclude` nó: `npx tsc --noEmit` ở thư mục gốc báo khoảng 15 lỗi như `src/rooms/rooms.service.ts: error TS2339: Property 'message' does not exist on type 'PrismaService'` và `error TS2305: Module '"@prisma/client"' has no exported member 'Message'` — dù bạn chưa đụng gì vào chat-service. `npm run build` cũng báo cùng lỗi, và thư mục `dist/` xuất hiện thêm `dist/auth-service/` kèm `dist/src/` (thay vì `dist/main.js`), nên `npm start` (`node dist/main.js`) không chạy được.
- **Nguyên nhân gốc.** Không có `include`, TypeScript lấy **mọi** `.ts` dưới thư mục chứa `tsconfig.json`, trừ phần `exclude`. Khi mã của `auth-service/` lọt vào cùng một chương trình biên dịch: (1) thư mục gốc chung của các file nguồn bị suy ra lại nên cây `dist/` đổi hình; (2) hai project cùng cài `@prisma/client` cùng phiên bản nhưng **sinh Prisma Client khác nhau** (một bên có `Room/Message`, bên kia có `User/RefreshToken`) — nhiều khả năng TypeScript coi hai bản `@prisma/client` cùng tên/cùng phiên bản là một gói và dùng nhầm bản đã sinh của bên kia. *(Cơ chế (2) là suy luận từ triệu chứng; ta không đào sâu vì cách sửa không phụ thuộc vào nó.)*
- **Các phương án.**
  - **A. `exclude: ["auth-service"]`** ở cả `tsconfig.json` và `tsconfig.build.json` — một từ, rõ ý.
  - **B. Đặt `"include": ["src", "test"]`** — chặt hơn, nhưng ai thêm thư mục mã nguồn mới (vd. `scripts/`) sẽ quên thêm vào `include`.
  - **C. Project references** — đúng bài bản cho nhiều project, nhưng phức tạp hơn nhiều so với nhu cầu hai project độc lập.
- **Chọn gì & vì sao.** **A**: tối thiểu, dễ hiểu, giống cách `web/` đã bị loại trừ từ trước. Phải sửa **cả hai** file vì `tsconfig.build.json` có `exclude` riêng và `exclude` của file cha **không** được kế thừa (mảng trong file con thay hẳn mảng của cha).
- **Cách sửa.** Hai khối `edit` ở Bước 7.
- **Cách kiểm chứng.** Lệnh đỏ ở đầu Bước 7 chuyển xanh; `test -f dist/main.js` đúng.

### Bước 8 — Commit

```bash run
git add -A && git commit -qm "chore: scaffold auth-service project with its own Prisma schema and test infra"
```

---

## Task 2: `KeyService` và endpoint JWKS (TDD)

**Mục tiêu.** auth-service nạp **private key** từ biến môi trường, suy ra **public key** và `kid`, rồi công bố public key ở `GET /.well-known/jwks.json`. **Vì sao ở lúc này:** Task 3 cần một chỗ đứng cho "key để ký token" (`KeyService`) trước khi viết `AuthModule` RS256; và JWKS là thứ chat-service sẽ tải ở Task 5–6.

**File:** Tạo `auth-service/src/keys/{key.service.ts, key.service.spec.ts, keys.module.ts, jwks.controller.ts, jwks.controller.spec.ts}`.

**Hợp đồng tạo ra:**
- `KeyService` — `privatePem`, `publicPem` (PEM pkcs8/spki), `kid` (chuỗi base64url), `getJwks(): { keys: Jwk[] }`; ném lỗi **ngay khi khởi tạo** nếu thiếu/sai key.
- Kiểu `Jwk = { kty, n, e, kid, use: 'sig', alg: 'RS256' }`.
- `GET /.well-known/jwks.json` → `{ keys: [...] }` kèm `Cache-Control: public, max-age=300`.
- `KeysModule` xuất `KeyService`.

### Bước 1 — Viết test trước (RED)

`key.service.spec.ts` kiểm tám điều. Mỗi điều ứng với một quyết định thiết kế ở Bước 2:

| Test | Kiểm điều gì | Vì sao |
|---|---|---|
| `kid` ổn định | cùng key ⇒ cùng `kid`; khác key ⇒ khác `kid` | `kid` phải là hàm của key (thumbprint), không phải số ngẫu nhiên |
| JWK không lộ thành phần private | các khoá của JWK **chỉ** là `alg,e,kid,kty,n,use`; không có `d,p,q,dp,dq,qi` | JWKS là công khai; lộ `d` là lộ private key |
| Vòng khép kín | token ký bằng `privatePem` verify được bằng public key dựng lại **từ JWK** | chứng minh JWK công bố thực sự đủ để kiểm token |
| PEM một dòng | chuỗi có `\n` *nguyên văn* (kiểu `.env`) cho cùng `kid` với PEM nhiều dòng | `.env` chỉ chứa giá trị một dòng |
| Key cũ khi rotate | `JWKS = [key hiện tại, ...key cũ]`, khử trùng theo `kid`, key hiện tại luôn đứng đầu | token ký bằng key cũ còn sống ≤ 15 phút |
| Thiếu key / không phải PEM / không phải RSA | ném lỗi lúc khởi tạo | fail fast |

`jwks.controller.spec.ts` dựng một app Nest thật trên cổng ngẫu nhiên, gọi `fetch` tới `/.well-known/jwks.json` và kiểm: 200, header `Cache-Control`, nội dung đúng `getJwks()`, và token ký bằng private key verify được bằng key tải về từ endpoint.

Chú ý hàm trợ giúp `service()` trong `key.service.spec.ts` — nó chứa một bài học (hộp lỗi ngay sau lệnh chạy test):

**Tạo file** `auth-service/src/keys/key.service.spec.ts`:

```typescript file=auth-service/src/keys/key.service.spec.ts
import { ConfigService } from '@nestjs/config';
import { JwtService } from '@nestjs/jwt';
import { createPublicKey, generateKeyPairSync } from 'crypto';
import { KeyService } from './key.service';

function newPrivatePem(): string {
  const { privateKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
  return privateKey.export({ type: 'pkcs8', format: 'pem' }) as string;
}

function publicPemOf(privatePem: string): string {
  return createPublicKey(privatePem).export({ type: 'spki', format: 'pem' }) as string;
}

function service(env: Record<string, string | undefined>): KeyService {
  // ConfigService.get() prefers process.env over its internal config, and jest.env.ts sets
  // JWT_PRIVATE_KEY there, so read strictly from the supplied env instead.
  return new KeyService({ get: (key: string) => env[key] } as unknown as ConfigService);
}

describe('KeyService', () => {
  it('derives a stable kid from the key (same key => same kid, different key => different kid)', () => {
    const pem = newPrivatePem();
    expect(service({ JWT_PRIVATE_KEY: pem }).kid).toBe(service({ JWT_PRIVATE_KEY: pem }).kid);
    expect(service({ JWT_PRIVATE_KEY: newPrivatePem() }).kid).not.toBe(service({ JWT_PRIVATE_KEY: pem }).kid);
  });

  it('publishes a JWK with kty/n/e/kid/use/alg and no private members', () => {
    const keys = service({ JWT_PRIVATE_KEY: newPrivatePem() });
    const [jwk] = keys.getJwks().keys;

    expect(Object.keys(jwk).sort()).toEqual(['alg', 'e', 'kid', 'kty', 'n', 'use']);
    expect(jwk).toMatchObject({ kty: 'RSA', use: 'sig', alg: 'RS256', kid: keys.kid });
    for (const secret of ['d', 'p', 'q', 'dp', 'dq', 'qi']) {
      expect(jwk).not.toHaveProperty(secret);
    }
  });

  it('produces a public key that verifies tokens signed with the private key', async () => {
    const keys = service({ JWT_PRIVATE_KEY: newPrivatePem() });
    const jwt = new JwtService();
    const token = jwt.sign(
      { sub: 'u1' },
      { privateKey: keys.privatePem, algorithm: 'RS256', keyid: keys.kid },
    );

    const [jwk] = keys.getJwks().keys;
    const pem = createPublicKey({ key: jwk, format: 'jwk' }).export({
      type: 'spki',
      format: 'pem',
    }) as string;

    expect((await jwt.verifyAsync(token, { publicKey: pem, algorithms: ['RS256'] })).sub).toBe('u1');
  });

  it('accepts a single-line PEM with literal \\n sequences (as written in .env files)', () => {
    const pem = newPrivatePem();
    const escaped = pem.trim().replace(/\n/g, '\\n');

    expect(service({ JWT_PRIVATE_KEY: escaped }).kid).toBe(service({ JWT_PRIVATE_KEY: pem }).kid);
  });

  it('keeps previous public keys in the JWKS after the current one, without duplicates', () => {
    const currentPem = newPrivatePem();
    const oldPem = newPrivatePem();
    const previous = [publicPemOf(oldPem), publicPemOf(currentPem)].join('\n');

    const keys = service({ JWT_PRIVATE_KEY: currentPem, JWT_PREVIOUS_PUBLIC_KEYS: previous });
    const published = keys.getJwks().keys;

    expect(published).toHaveLength(2);
    expect(published[0].kid).toBe(keys.kid);
    expect(published[1].kid).toBe(service({ JWT_PRIVATE_KEY: oldPem }).kid);
  });

  it('fails fast when the private key is missing', () => {
    expect(() => service({})).toThrow(/JWT_PRIVATE_KEY/);
  });

  it('fails fast when the private key is not valid PEM', () => {
    expect(() => service({ JWT_PRIVATE_KEY: 'not a key' })).toThrow();
  });

  it('rejects non-RSA keys', () => {
    const { privateKey } = generateKeyPairSync('ed25519');
    const pem = privateKey.export({ type: 'pkcs8', format: 'pem' }) as string;

    expect(() => service({ JWT_PRIVATE_KEY: pem })).toThrow(/RSA/);
  });
});
```

> Bản trên là **nguyên văn đúng như commit cuối** (đã chứa cách sửa của hộp lỗi bên dưới). Đừng "đơn giản hoá" hàm `service()` thành `new KeyService(new ConfigService(env))` — xem hộp lỗi.

**Tạo file** `auth-service/src/keys/jwks.controller.spec.ts`:

```typescript file=auth-service/src/keys/jwks.controller.spec.ts
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { AddressInfo } from 'net';
import { createPublicKey } from 'crypto';
import { JwtService } from '@nestjs/jwt';
import { JwksController } from './jwks.controller';
import { KeyService } from './key.service';

describe('GET /.well-known/jwks.json', () => {
  let app: INestApplication;
  let baseUrl: string;
  let keys: KeyService;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      controllers: [JwksController],
      providers: [
        KeyService,
        {
          provide: ConfigService,
          useValue: new ConfigService({ JWT_PRIVATE_KEY: process.env.JWT_PRIVATE_KEY }),
        },
      ],
    }).compile();

    app = moduleRef.createNestApplication();
    await app.listen(0);
    baseUrl = `http://localhost:${(app.getHttpServer().address() as AddressInfo).port}`;
    keys = moduleRef.get(KeyService);
  });

  afterAll(async () => {
    await app.close();
  });

  it('serves the JWKS with a public cache header', async () => {
    const res = await fetch(`${baseUrl}/.well-known/jwks.json`);

    expect(res.status).toBe(200);
    expect(res.headers.get('cache-control')).toBe('public, max-age=300');
    const body = await res.json();
    expect(body.keys).toHaveLength(1);
    expect(body.keys[0].kid).toBe(keys.kid);
  });

  it('publishes a key that verifies a token signed by this service', async () => {
    const jwt = new JwtService();
    const token = jwt.sign(
      { sub: 'u1' },
      { privateKey: keys.privatePem, algorithm: 'RS256', keyid: keys.kid },
    );

    const { keys: published } = await (await fetch(`${baseUrl}/.well-known/jwks.json`)).json();
    const pem = createPublicKey({ key: published[0], format: 'jwk' }).export({
      type: 'spki',
      format: 'pem',
    }) as string;

    expect((await jwt.verifyAsync(token, { publicKey: pem, algorithms: ['RS256'] })).sub).toBe('u1');
  });
});
```

```bash run expect=fail match="Cannot find module './key.service'|Cannot find module './jwks.controller'"
cd auth-service
npx jest src/keys
```

**Vì sao phải đỏ, và đỏ đúng lý do?** Chưa có `key.service.ts` nên ts-jest báo `Cannot find module './key.service'` ngay từ bước biên dịch — đỏ vì *thiếu mã*, không phải vì test sai. Đó là bằng chứng test thật sự phụ thuộc vào thứ ta sắp viết.

#### ⚠ Lỗi hay gặp: `new ConfigService({...})` trong test **không** đọc từ object bạn đưa vào

- **Triệu chứng.** Nếu viết hàm trợ giúp theo cách tự nhiên nhất — `new KeyService(new ConfigService(env))` — thì sau khi có `KeyService`, bốn test đỏ **dù mã đúng**: `kid` của hai key khác nhau lại bằng nhau (`Expected: not "ncxt…"`), danh sách JWKS dài 3 thay vì 2 (`Expected length: 2 / Received length: 3`), và ba test "fails fast…" báo `Received function did not throw` (không ném lỗi dù `env = {}` hay `JWT_PRIVATE_KEY: 'not a key'`).
- **Nguyên nhân gốc.** `ConfigService.get(key)` của `@nestjs/config` tra **`process.env` trước**, rồi mới tới cấu hình nội bộ (object truyền vào constructor). Mà `auth-service/test/jest.env.ts` (Task 1) đã *đặt sẵn* `process.env.JWT_PRIVATE_KEY` cho cả bộ test. Vì thế mọi `KeyService` trong test **đều thấy cùng một key** từ `process.env` và bỏ qua `env` bạn đưa vào: các test "khác key" thành "cùng key", test "thiếu key" luôn thấy key.
- **Các phương án.**
  - **A. Giả `ConfigService` bằng một object chỉ có `get`** đọc thẳng từ `env` của từng test (cách đang dùng). Không đụng `process.env`; mỗi test hoàn toàn cô lập.
  - **B. Xoá/ghi lại `process.env.JWT_PRIVATE_KEY` trong từng test** (`beforeEach`/`afterEach`). Dùng được `ConfigService` thật nhưng dễ rò trạng thái giữa các test và làm hỏng test khác nếu quên khôi phục.
  - **C. Không đặt `JWT_PRIVATE_KEY` trong `jest.env.ts`** mà để mỗi spec tự cấp. Mâu thuẫn với các spec dùng `AuthModule` thật (Task 3) vốn cần key sẵn.
- **Chọn gì & vì sao.** **A.** `KeyService` chỉ cần *một hàm* `get(key)` nên giả đúng giao diện nhỏ đó là đủ, tránh phụ thuộc thứ tự ưu tiên ngầm của `ConfigService`. Đây là "giả" ở mức đối tượng cấu hình thuần (không phải mock logic nghiệp vụ hay I/O) nên vẫn đúng quy ước "không mock I/O".
- **Cách sửa.** Hàm `service()` trong spec ở trên (có comment giải thích).
- **Cách kiểm chứng.** `npx jest src/keys` xanh ở Bước 2. Thử đổi `service()` về `new ConfigService(env)` sẽ thấy đúng bốn test đỏ như mô tả.

### Bước 2 — Viết code (GREEN)

`KeyService` — nạp key, suy ra public key và `kid`, quản lý key cũ:

**Tạo file** `auth-service/src/keys/key.service.ts`:

```typescript file=auth-service/src/keys/key.service.ts
import { Injectable } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { createHash, createPrivateKey, createPublicKey, KeyObject } from 'crypto';

export type Jwk = {
  kty: string;
  n: string;
  e: string;
  kid: string;
  use: 'sig';
  alg: 'RS256';
};

/** RFC 7638-style thumbprint of an RSA public key => stable `kid`. */
function toJwk(publicKey: KeyObject): Jwk {
  const { kty, n, e } = publicKey.export({ format: 'jwk' }) as {
    kty: string;
    n: string;
    e: string;
  };
  const kid = createHash('sha256').update(JSON.stringify({ e, kty, n })).digest('base64url');
  return { kty, n, e, kid, use: 'sig', alg: 'RS256' };
}

@Injectable()
export class KeyService {
  readonly privatePem: string;
  readonly publicPem: string;
  readonly kid: string;
  private readonly jwks: Jwk[];

  constructor(config: ConfigService) {
    const raw = config.get<string>('JWT_PRIVATE_KEY');
    if (!raw) {
      throw new Error('JWT_PRIVATE_KEY is required');
    }

    // .env files commonly store PEM on one line with literal \n sequences.
    const privateKey = createPrivateKey(raw.replace(/\\n/g, '\n'));
    if (privateKey.asymmetricKeyType !== 'rsa') {
      throw new Error('JWT_PRIVATE_KEY must be an RSA key (RS256)');
    }

    const publicKey = createPublicKey(privateKey);
    this.privatePem = privateKey.export({ type: 'pkcs8', format: 'pem' }) as string;
    this.publicPem = publicKey.export({ type: 'spki', format: 'pem' }) as string;

    const current = toJwk(publicKey);
    this.kid = current.kid;

    const previous = (config.get<string>('JWT_PREVIOUS_PUBLIC_KEYS') ?? '')
      .replace(/\\n/g, '\n')
      .split(/(?=-----BEGIN PUBLIC KEY-----)/)
      .map((pem) => pem.trim())
      .filter(Boolean)
      .map((pem) => toJwk(createPublicKey(pem)))
      .filter((jwk) => jwk.kid !== current.kid);

    const seen = new Set<string>();
    this.jwks = [current, ...previous].filter((jwk) => !seen.has(jwk.kid) && !!seen.add(jwk.kid));
  }

  getJwks(): { keys: Jwk[] } {
    return { keys: this.jwks };
  }
}
```

Giải thích từng phần quan trọng:

- **Fail fast.** `if (!raw) throw …`; `createPrivateKey(...)` tự ném nếu không phải PEM; `asymmetricKeyType !== 'rsa'` ném lỗi cho key ed25519/EC. *Nghĩa là* app **không khởi động được** với key sai. *Vì sao:* lỗi cấu hình lộ ngay lúc deploy thay vì lúc ký token đầu tiên (khi đã có người dùng chờ). *Hoạt động:* constructor chạy khi Nest khởi tạo `KeyService`, trước khi app nhận request.
- **`raw.replace(/\\n/g, '\n')`.** Đổi hai ký tự `\`+`n` nguyên văn trong `.env` thành xuống dòng thật (khớp với `gen-jwt-keys.sh` ở Task 1).
- **Public key được *suy ra* từ private key** (`createPublicKey(privateKey)`), không đọc từ biến riêng. *Vì sao:* hai key không bao giờ lệch cặp. Private key đã chứa đủ thông tin để tính public key.
- **`kid` = thumbprint SHA-256 của `{"e","kty","n"}`** (RFC 7638). Thứ tự khoá trong `JSON.stringify({ e, kty, n })` là **thứ tự bảng chữ cái** — đúng chuẩn, nên cùng key luôn cho cùng `kid` trên mọi máy. *Vì sao không đặt `kid` bằng tay (vd. `"key-1"`)?* Vì có thể khai sai (hai key khác nhau cùng `kid`, hoặc quên đổi khi đổi key); `kid` tính từ key thì **không thể** sai.
- **`publicKey.export({ format: 'jwk' })`** của *public* key chỉ có `kty`, `n`, `e` — không có thành phần private; test "no private members" khoá điều đó lại.
- **Key cũ khi rotate.** `JWT_PREVIOUS_PUBLIC_KEYS` chứa các public key PEM nối nhau; `split(/(?=-----BEGIN PUBLIC KEY-----)/)` dùng *lookahead* nên **tách ở trước** mỗi dòng `BEGIN` mà **giữ lại** dòng đó. Danh sách cuối = `[key hiện tại, ...key cũ]`, khử trùng theo `kid` (`seen` + `!!seen.add(...)`), key hiện tại luôn đứng đầu. *Vì sao cần:* khi đổi key, token đã ký bằng key cũ còn sống tới 15 phút; nếu JWKS chỉ còn key mới, chúng bị từ chối oan. Phase 4 chỉ có **cơ chế** này, chưa tự động rotate theo lịch.

#### ⚠ Lỗi hay gặp: khai báo `Jwk` bằng `interface` ⇒ test không biên dịch được

- **Triệu chứng.** Nếu viết `export interface Jwk { … }` thay vì `export type Jwk = { … }`, `npx tsc --noEmit` (và ts-jest khi chạy `key.service.spec.ts`) báo: `error TS2345: Argument of type '{ key: Jwk; format: "jwk"; }' is not assignable to parameter of type … JsonWebKeyInput` … `Index signature for type 'string' is missing in type 'Jwk'`. Chỉ spec thất bại ở dòng `createPublicKey({ key: jwk, format: 'jwk' })`; mã sản phẩm không lỗi.
- **Nguyên nhân gốc.** `createPublicKey` nhận `JsonWebKey` — kiểu có **index signature** (`[key: string]: unknown`). TypeScript chỉ cho phép gán một *type alias* object-literal cho kiểu có index signature (nó "ngầm" có chữ ký chỉ mục); một **`interface` thì không**.
- **Các phương án.**
  - **A. Dùng `type Jwk = {…}`** (cách đang dùng): không đổi nơi gọi.
  - **B. Giữ `interface` và ép kiểu ở nơi gọi** (`jwk as unknown as JsonWebKey`): rải ép kiểu khắp các test và mã dùng JWK.
  - **C. Khai `interface Jwk extends Record<string, unknown>`**: làm mất kiểm tra chặt của từng trường (`alg: 'RS256'`, …).
- **Chọn gì & vì sao.** **A.** Đơn giản nhất, giữ nguyên kiểm tra kiểu của từng trường, không ép kiểu rải rác.
- **Cách sửa.** `export type Jwk = { … }` như file ở trên.
- **Cách kiểm chứng.** `npx tsc --noEmit` sạch và `npx jest src/keys` xanh (10 test). Đổi thành `interface` sẽ thấy đúng lỗi `TS2345` ở trên.

`KeysModule` và `JwksController`:

**Tạo file** `auth-service/src/keys/keys.module.ts`:

```typescript file=auth-service/src/keys/keys.module.ts
import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { JwksController } from './jwks.controller';
import { KeyService } from './key.service';

@Module({
  imports: [ConfigModule],
  controllers: [JwksController],
  providers: [KeyService],
  exports: [KeyService],
})
export class KeysModule {}
```

**Tạo file** `auth-service/src/keys/jwks.controller.ts`:

```typescript file=auth-service/src/keys/jwks.controller.ts
import { Controller, Get, Res } from '@nestjs/common';
import { Response } from 'express';
import { KeyService } from './key.service';

@Controller('.well-known')
export class JwksController {
  constructor(private readonly keys: KeyService) {}

  @Get('jwks.json')
  jwks(@Res({ passthrough: true }) res: Response) {
    res.setHeader('Cache-Control', 'public, max-age=300');
    return this.keys.getJwks();
  }
}
```

- **`@Controller('.well-known')` + `@Get('jwks.json')`** — đường dẫn chuẩn (`/.well-known/jwks.json`) để mọi client/service biết chỗ lấy key.
- **`Cache-Control: public, max-age=300`** cho phép proxy/CDN cache 5 phút (`@Res({ passthrough: true })` để vẫn trả giá trị bình thường, Nest tự serialize JSON).

```bash run match="Tests:\s+10 passed"
cd auth-service
npx jest src/keys
npx tsc --noEmit
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(auth-service): add KeyService and JWKS endpoint"
```

---

## Task 3: Chuyển xác thực sang auth-service và ký RS256 (TDD)

**Mục tiêu.** `auth-service` có đủ `register / login / refresh / logout / me` (cơ chế Phase 1, kể cả xoay vòng refresh token và reuse detection), nhưng access token giờ là **RS256** có `kid`, `iss`, `aud`. **Vì sao ở lúc này:** Task 1 đã có khung, Task 2 đã có `KeyService`; giờ nối chúng thành dịch vụ đăng nhập thật. Chat-service **chưa bị đụng** — nó vẫn có bản `src/auth/` cũ chạy HS256, nên mọi thứ vẫn xanh (nguyên tắc copy → chuyển traffic → drop).

**File:** Tạo `auth-service/src/auth/{auth.service.ts, auth.controller.ts, auth.module.ts, jwt.strategy.ts, jwt-auth.guard.ts, dto/{register,login,refresh}.dto.ts, auth.service.spec.ts, auth.controller.spec.ts}`. Sửa `auth-service/src/app.module.ts`.

**Hợp đồng tạo ra:**
- `POST /auth/register`, `/auth/login`, `/auth/refresh`, `/auth/logout`, `GET /auth/me` ở cổng 3010. Status code như Phase 1: `register/login/refresh` → **201**, `logout` → **200**.
- Access token: header `{ alg: 'RS256', kid }`, payload `{ sub, iss: 'auth-service', aud: 'realtime-chat', exp (15 phút) }`.
- `AuthModule` xuất `AuthService` và `KeysModule` (để test lấy được `KeyService`).

**Quy trình: sao chép rồi chỉnh tối thiểu.** Mã Phase 1 (`src/auth/*`) được **chép** sang `auth-service/src/auth/`, không di chuyển (chat-service vẫn cần bản cũ cho tới Task 6). Phần lớn file giữ **nguyên văn**: `auth.service.ts`, các DTO, `jwt-auth.guard.ts`. Lý do `auth.service.ts` không phải sửa dù đổi HS256 → RS256: *cách ký do cấu hình `JwtModule` quyết định*, không nằm cứng trong service — `signAsync({ sub })` ký bằng thuật toán/khoá mà module cấu hình.

### Bước 1 — Viết test trước (RED)

Hai spec, đều chạy trên **Postgres thật** (`auth_test`):

- `auth.service.spec.ts` — toàn bộ test của `AuthService` ở Phase 1 (đăng ký, đăng nhập, `refresh` đủ các nhánh: token lạ / hết hạn / bị dùng lại ⇒ thu hồi mọi phiên, `logout`), **cộng hai test mới** cho access token: *(1)* là RS256, header có `kid` đúng, payload có `iss/aud/sub`, và verify được bằng **JWK công bố** (dựng PEM từ JWK rồi `verifyAsync` với `algorithms: ['RS256']`); *(2)* **không** verify được bằng một public key khác. Khác biệt so với bản Phase 1: module test giờ là `AuthModule` thật (cùng `PrismaModule`, `ConfigModule`) chứ không còn `JwtModule.register({ secret })` — để kiểm đúng cấu hình sản phẩm.
- `auth.controller.spec.ts` — dựng app Nest thật trên cổng ngẫu nhiên và gọi HTTP: 201/400/409 khi đăng ký, đăng nhập đúng/sai, xoay vòng refresh token và **dùng lại token cũ ⇒ 401 + mọi phiên bị thu hồi** (không được làm yếu test này), logout, `GET /auth/me` (401 khi thiếu token, 200 khi có), và `/.well-known/jwks.json` chứa `kid` của token vừa cấp.

**Tạo file** `auth-service/src/auth/auth.service.spec.ts`:

```typescript file=auth-service/src/auth/auth.service.spec.ts
import { Test } from '@nestjs/testing';
import { ConfigModule } from '@nestjs/config';
import { JwtService } from '@nestjs/jwt';
import { ConflictException, UnauthorizedException } from '@nestjs/common';
import { createHash, createPublicKey, generateKeyPairSync } from 'crypto';
import { AuthService } from './auth.service';
import { AuthModule } from './auth.module';
import { KeyService } from '../keys/key.service';
import { PrismaModule } from '../prisma/prisma.module';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';

describe('AuthService', () => {
  let authService: AuthService;
  let prisma: PrismaService;
  let keys: KeyService;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [ConfigModule.forRoot({ isGlobal: true }), PrismaModule, AuthModule],
    }).compile();

    authService = moduleRef.get(AuthService);
    prisma = moduleRef.get(PrismaService);
    keys = moduleRef.get(KeyService);
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });

  describe('access token', () => {
    it('is an RS256 JWT with kid, iss, aud and sub, verifiable with the published JWK', async () => {
      const { accessToken } = await authService.register({
        email: 'rs256@example.com',
        password: 'password123',
        displayName: 'Rs256',
      });
      const user = await prisma.user.findUniqueOrThrow({ where: { email: 'rs256@example.com' } });

      const header = JSON.parse(Buffer.from(accessToken.split('.')[0], 'base64url').toString());
      expect(header).toMatchObject({ alg: 'RS256', kid: keys.kid });

      const [jwk] = keys.getJwks().keys;
      const pem = createPublicKey({ key: jwk, format: 'jwk' }).export({
        type: 'spki',
        format: 'pem',
      }) as string;
      const payload = await new JwtService().verifyAsync(accessToken, {
        publicKey: pem,
        algorithms: ['RS256'],
        issuer: 'auth-service',
        audience: 'realtime-chat',
      });
      expect(payload.sub).toBe(user.id);
    });

    it('cannot be verified with a different key', async () => {
      const { accessToken } = await authService.register({
        email: 'otherkey@example.com',
        password: 'password123',
        displayName: 'OtherKey',
      });
      const { publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
      const wrongPem = publicKey.export({ type: 'spki', format: 'pem' }) as string;

      await expect(
        new JwtService().verifyAsync(accessToken, { publicKey: wrongPem, algorithms: ['RS256'] }),
      ).rejects.toThrow();
    });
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

    it('rejects an unknown token with "Invalid refresh token"', async () => {
      await expect(authService.refresh('not-a-real-token')).rejects.toThrow(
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
```

**Tạo file** `auth-service/src/auth/auth.controller.spec.ts`:

```typescript file=auth-service/src/auth/auth.controller.spec.ts
import { Test } from '@nestjs/testing';
import { INestApplication, ValidationPipe } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { AddressInfo } from 'net';
import { AuthModule } from './auth.module';
import { PrismaModule } from '../prisma/prisma.module';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';

describe('AuthController (HTTP)', () => {
  let app: INestApplication;
  let prisma: PrismaService;
  let baseUrl: string;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [ConfigModule.forRoot({ isGlobal: true }), PrismaModule, AuthModule],
    }).compile();

    app = moduleRef.createNestApplication();
    app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
    await app.listen(0);
    baseUrl = `http://localhost:${(app.getHttpServer().address() as AddressInfo).port}`;
    prisma = moduleRef.get(PrismaService);
  });

  afterAll(async () => {
    await app.close();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
  });

  function post(path: string, body: unknown) {
    return fetch(`${baseUrl}${path}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
  }

  const alice = { email: 'alice@example.com', password: 'password123', displayName: 'Alice' };

  it('registers and returns a token pair (201)', async () => {
    const res = await post('/auth/register', alice);

    expect(res.status).toBe(201);
    const body = await res.json();
    expect(typeof body.accessToken).toBe('string');
    expect(typeof body.refreshToken).toBe('string');
  });

  it('rejects an invalid payload with 400 and a duplicate email with 409', async () => {
    expect((await post('/auth/register', { email: 'nope' })).status).toBe(400);

    await post('/auth/register', alice);
    expect((await post('/auth/register', alice)).status).toBe(409);
  });

  it('logs in with valid credentials and rejects bad ones with 401', async () => {
    await post('/auth/register', alice);

    expect((await post('/auth/login', { email: alice.email, password: alice.password })).status).toBe(201);
    expect((await post('/auth/login', { email: alice.email, password: 'wrongpassword' })).status).toBe(401);
  });

  it('rotates the refresh token and treats reuse of the old one as theft (401, all sessions revoked)', async () => {
    const first = await (await post('/auth/register', alice)).json();
    const rotated = await (await post('/auth/refresh', { refreshToken: first.refreshToken })).json();
    expect(rotated.refreshToken).not.toBe(first.refreshToken);

    const reuse = await post('/auth/refresh', { refreshToken: first.refreshToken });
    expect(reuse.status).toBe(401);

    const afterTheft = await post('/auth/refresh', { refreshToken: rotated.refreshToken });
    expect(afterTheft.status).toBe(401);
  });

  it('logs out by revoking the refresh token', async () => {
    const { refreshToken } = await (await post('/auth/register', alice)).json();

    expect((await post('/auth/logout', { refreshToken })).status).toBe(200);
    expect((await post('/auth/refresh', { refreshToken })).status).toBe(401);
  });

  it('GET /auth/me requires a valid token and returns the profile', async () => {
    expect((await fetch(`${baseUrl}/auth/me`)).status).toBe(401);

    const { accessToken } = await (await post('/auth/register', alice)).json();
    const res = await fetch(`${baseUrl}/auth/me`, {
      headers: { Authorization: `Bearer ${accessToken}` },
    });

    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({ email: alice.email, displayName: 'Alice' });
  });

  it('serves a JWKS whose key verifies the issued access token header kid', async () => {
    const { accessToken } = await (await post('/auth/register', alice)).json();
    const { kid } = JSON.parse(Buffer.from(accessToken.split('.')[0], 'base64url').toString());

    const jwks = await (await fetch(`${baseUrl}/.well-known/jwks.json`)).json();

    expect(jwks.keys.map((k: { kid: string }) => k.kid)).toContain(kid);
  });
});
```

```bash run expect=fail match="Cannot find module './auth.service'|Cannot find module './auth.module'"
cd auth-service
npx jest src/auth
```

Đỏ vì chưa có `auth.service.ts` / `auth.module.ts` — đỏ đúng lý do (thiếu mã), chưa phải test sai.

### Bước 2 — Viết code (GREEN)

Các file **giống hệt** Phase 1 (chép nguyên văn): DTO, guard, service.

**Tạo file** `auth-service/src/auth/dto/register.dto.ts`:

```typescript file=auth-service/src/auth/dto/register.dto.ts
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

**Tạo file** `auth-service/src/auth/dto/login.dto.ts`:

```typescript file=auth-service/src/auth/dto/login.dto.ts
import { IsEmail, IsString } from 'class-validator';

export class LoginDto {
  @IsEmail()
  email!: string;

  @IsString()
  password!: string;
}
```

**Tạo file** `auth-service/src/auth/dto/refresh.dto.ts`:

```typescript file=auth-service/src/auth/dto/refresh.dto.ts
import { IsString } from 'class-validator';

export class RefreshDto {
  @IsString()
  refreshToken!: string;
}
```

**Tạo file** `auth-service/src/auth/jwt-auth.guard.ts`:

```typescript file=auth-service/src/auth/jwt-auth.guard.ts
import { Injectable } from '@nestjs/common';
import { AuthGuard } from '@nestjs/passport';

@Injectable()
export class JwtAuthGuard extends AuthGuard('jwt') {}
```

**Tạo file** `auth-service/src/auth/auth.service.ts`:

```typescript file=auth-service/src/auth/auth.service.ts
import { ConflictException, Injectable, UnauthorizedException } from '@nestjs/common';
import { JwtService } from '@nestjs/jwt';
import * as bcrypt from 'bcrypt';
import { randomBytes, createHash } from 'crypto';
import { PrismaService } from '../prisma/prisma.service';
import { RegisterDto } from './dto/register.dto';
import { LoginDto } from './dto/login.dto';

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

  async refresh(refreshToken: string): Promise<{ accessToken: string; refreshToken: string }> {
    const tokenHash = createHash('sha256').update(refreshToken).digest('hex');
    const stored = await this.prisma.refreshToken.findUnique({ where: { tokenHash } });

    if (!stored) {
      throw new UnauthorizedException('Invalid refresh token');
    }

    if (stored.revokedAt) {
      await this.prisma.refreshToken.updateMany({
        where: { userId: stored.userId, revokedAt: null },
        data: { revokedAt: new Date() },
      });
      throw new UnauthorizedException('Session revoked — please log in again');
    }

    if (stored.expiresAt < new Date()) {
      throw new UnauthorizedException('Refresh token expired');
    }

    await this.prisma.refreshToken.update({
      where: { id: stored.id },
      data: { revokedAt: new Date() },
    });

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
```

`AuthController` giống Phase 1 **trừ endpoint `ws-ticket`** (nó thuộc về chat-service từ Task 6, nên controller này không còn phụ thuộc `WsTicketService`):

**Tạo file** `auth-service/src/auth/auth.controller.ts`:

```typescript file=auth-service/src/auth/auth.controller.ts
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

Hai file thật sự mới — nơi **chọn RS256**:

**Tạo file** `auth-service/src/auth/auth.module.ts`:

```typescript file=auth-service/src/auth/auth.module.ts
import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { JwtModule } from '@nestjs/jwt';
import { PassportModule } from '@nestjs/passport';
import { AuthService } from './auth.service';
import { AuthController } from './auth.controller';
import { JwtStrategy } from './jwt.strategy';
import { KeysModule } from '../keys/keys.module';
import { KeyService } from '../keys/key.service';

@Module({
  imports: [
    ConfigModule,
    PassportModule,
    KeysModule,
    JwtModule.registerAsync({
      imports: [ConfigModule, KeysModule],
      inject: [ConfigService, KeyService],
      useFactory: (config: ConfigService, keys: KeyService) => ({
        privateKey: keys.privatePem,
        publicKey: keys.publicPem,
        signOptions: {
          algorithm: 'RS256' as const,
          keyid: keys.kid,
          issuer: config.get<string>('JWT_ISSUER', 'auth-service'),
          audience: config.get<string>('JWT_AUDIENCE', 'realtime-chat'),
          expiresIn: '15m',
        },
      }),
    }),
  ],
  controllers: [AuthController],
  providers: [AuthService, JwtStrategy],
  exports: [AuthService, KeysModule],
})
export class AuthModule {}
```

- **Nghĩa là gì.** `JwtModule.registerAsync` cấu hình `JwtService` ký bằng `privateKey` với `algorithm: 'RS256'`, đóng dấu `keyid` (thành `kid` trong header), `issuer`, `audience`, hạn 15 phút. `issuer`/`audience` mặc định `auth-service` / `realtime-chat`, đổi được bằng `JWT_ISSUER` / `JWT_AUDIENCE`.
- **Vì sao `registerAsync`.** Khoá chỉ có sau khi `KeyService` đã nạp xong; `inject: [ConfigService, KeyService]` bảo Nest đưa cả hai vào `useFactory`.
- **Vì sao `exports: [AuthService, KeysModule]`.** `AppModule` chỉ cần `AuthModule`, còn test lấy `KeyService` qua module này (`moduleRef.get(KeyService)`).
- **Hoạt động.** Khi `authService.issueTokens` gọi `jwtService.signAsync({ sub })`, thư viện dùng private key + `signOptions` ở trên: token ra có header `{"alg":"RS256","typ":"JWT","kid":"…"}` và payload `{"sub","iat","exp","aud","iss"}`.

**Tạo file** `auth-service/src/auth/jwt.strategy.ts`:

```typescript file=auth-service/src/auth/jwt.strategy.ts
import { Injectable } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { PassportStrategy } from '@nestjs/passport';
import { ExtractJwt, Strategy } from 'passport-jwt';
import { KeyService } from '../keys/key.service';

@Injectable()
export class JwtStrategy extends PassportStrategy(Strategy) {
  constructor(keys: KeyService, config: ConfigService) {
    super({
      jwtFromRequest: ExtractJwt.fromAuthHeaderAsBearerToken(),
      ignoreExpiration: false,
      algorithms: ['RS256'],
      secretOrKey: keys.publicPem,
      issuer: config.get<string>('JWT_ISSUER', 'auth-service'),
      audience: config.get<string>('JWT_AUDIENCE', 'realtime-chat'),
    });
  }

  validate(payload: { sub: string }) {
    return { id: payload.sub };
  }
}
```

- **Nghĩa là gì.** Strategy kiểm access token cho **chính auth-service** (cụ thể là `GET /auth/me` có `@UseGuards(JwtAuthGuard)`). Nó biết thẳng public key của mình (`secretOrKey: keys.publicPem`).
- **`algorithms: ['RS256']` là dòng bảo mật quan trọng nhất của cả phase.** Không có whitelist này, thư viện có thể chấp nhận thuật toán do **kẻ tấn công** chọn trong header: `alg: none` (không chữ ký) hoặc `HS256` ký bằng *public key* (algorithm confusion — xem mục 1). Ép `RS256` loại cả hai. Chat-service sẽ lặp lại điều này ở Task 6 và có bộ test cho từng kiểu tấn công.
- `iss`/`aud` bắt buộc khớp: token của hệ thống khác (cùng thuật toán nhưng khác nơi phát hành/đối tượng) bị từ chối.
- `validate(payload)` trả `{ id: payload.sub }` nên mọi controller dùng `req.user.id` như trước.

`AppModule` nay import `AuthModule`:

**Sửa file** `auth-service/src/app.module.ts`:

```edit file=auth-service/src/app.module.ts
<<<<<<< SEARCH
import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { PrismaModule } from './prisma/prisma.module';

@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true }), PrismaModule],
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

Kiểm tra: toàn bộ test xanh, và các file "chép nguyên văn" thật sự **bằng** bản cũ ở chat-service (so sánh bằng `diff`):

```bash run match="Tests:\s+\d+ passed"
cd auth-service
npx jest
npx tsc --noEmit
cd ..
for f in auth.service.ts jwt-auth.guard.ts dto/register.dto.ts dto/login.dto.ts dto/refresh.dto.ts; do
  diff -q "src/auth/$f" "auth-service/src/auth/$f" && echo "same: $f"
done
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(auth-service): move auth to the new service and sign RS256 access tokens"
```

---

## Task 4: Script chép user từ chat DB sang `auth_db` (TDD)

**Mục tiêu.** Một hàm `migrateUsers(sourceUrl, target)` và một CLI chép **toàn bộ** `User` + `RefreshToken` từ chat DB cũ sang `auth_db`, **giữ nguyên `id`**, an toàn khi chạy lại (idempotent), và **đối soát** kết quả (lệch ⇒ báo lỗi, thoát mã ≠ 0). **Vì sao ở lúc này:** auth-service đã có bảng `User`/`RefreshToken` rỗng (Task 1). Dữ liệu thật vẫn nằm trong chat DB; phải chép sang **trước** khi Task 7 xoá bảng ở chat DB.

**File:** Tạo `auth-service/src/migration/{migrate-users.ts, migrate-users.spec.ts}`, `auth-service/scripts/migrate-users-from-chat.ts`.

**Hợp đồng tạo ra:**
- `migrateUsers(sourceUrl: string, target: PrismaClient): Promise<{ users: number; refreshTokens: number }>`; ném `Error` có chữ `Reconciliation failed` khi đích thiếu bản ghi nào của nguồn.
- CLI `auth-service/scripts/migrate-users-from-chat.ts`: đọc `SOURCE_DATABASE_URL` (chat DB cũ) và `DATABASE_URL` (auth_db); in `Migrated N users and M refresh tokens`; lỗi ⇒ `process.exit(1)`.

**Vì sao phải giữ nguyên `id`?** `Room.createdBy`, `RoomMember.userId`, `Message.senderId` trong chat DB đang trỏ tới `User.id` cũ. Nếu auth_db cấp `id` mới, mọi dữ liệu chat mất chủ. Và **vì sao chép rồi mới xoá (không bao giờ xoá trước)**: thứ tự an toàn của một cuộc tách dữ liệu là *copy → chuyển traffic → drop*; nếu bước chép hỏng, bản gốc vẫn còn.

**Vì sao đọc nguồn bằng `pg` thô mà không dùng Prisma?** Prisma Client của auth-service sinh từ schema của auth-service — nó **không biết** chat DB. Và chính chat DB sẽ bị xoá `User` ở Task 7 (schema Prisma của chat không còn model đó). `pg` + SQL tường minh độc lập với mọi schema Prisma.

### Bước 1 — Viết test trước (RED)

Bốn test, chạy với **hai database Postgres thật**: `auth_test` (đích) và một database "legacy" tạm tạo ngay trong test (`CREATE DATABASE legacy_chat_<ngẫu nhiên>`, có bảng `User`/`RefreshToken` đúng DDL của chat DB cũ, xoá ở `afterAll`):

| Test | Kiểm điều gì |
|---|---|
| copy giữ nguyên | 3 user × 2 token ⇒ kết quả `{ users: 3, refreshTokens: 6 }`; `id` giữ nguyên; **trạng thái đã thu hồi (`revokedAt`) giữ nguyên**; hash mật khẩu giữ nguyên |
| idempotent | chạy hai lần ⇒ không nhân đôi bản ghi |
| nguồn rỗng | `{ users: 0, refreshTokens: 0 }`, không lỗi |
| đối soát bắt lỗi | email của user nguồn **đã bị chiếm** ở đích bởi `id` khác ⇒ `createMany` lặng lẽ bỏ qua hàng đó ⇒ đối soát phải ném `Reconciliation failed` |

**Tạo file** `auth-service/src/migration/migrate-users.spec.ts`:

```typescript file=auth-service/src/migration/migrate-users.spec.ts
import { Client } from 'pg';
import { randomUUID } from 'crypto';
import { PrismaService } from '../prisma/prisma.service';
import { cleanDatabase } from '../../test/db-cleanup';
import { migrateUsers } from './migrate-users';

// DDL copied from the chat-service init migration (the legacy schema being migrated away from).
const LEGACY_DDL = `
CREATE TABLE "User" (
  "id" TEXT NOT NULL,
  "email" TEXT NOT NULL,
  "passwordHash" TEXT NOT NULL,
  "displayName" TEXT NOT NULL,
  "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT "User_pkey" PRIMARY KEY ("id")
);
CREATE TABLE "RefreshToken" (
  "id" TEXT NOT NULL,
  "userId" TEXT NOT NULL,
  "tokenHash" TEXT NOT NULL,
  "revokedAt" TIMESTAMP(3),
  "expiresAt" TIMESTAMP(3) NOT NULL,
  "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT "RefreshToken_pkey" PRIMARY KEY ("id")
);`;

describe('migrateUsers (legacy chat DB -> auth_db)', () => {
  const legacyName = `legacy_chat_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
  let admin: Client;
  let legacyUrl: string;
  let prisma: PrismaService;

  function urlFor(database: string): string {
    const url = new URL(process.env.DATABASE_URL!);
    url.pathname = `/${database}`;
    return url.toString();
  }

  beforeAll(async () => {
    admin = new Client({ connectionString: urlFor('postgres') });
    await admin.connect();
    await admin.query(`CREATE DATABASE "${legacyName}"`);
    legacyUrl = urlFor(legacyName);

    prisma = new PrismaService();
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await admin.query(`DROP DATABASE IF EXISTS "${legacyName}" WITH (FORCE)`);
    await admin.end();
  });

  beforeEach(async () => {
    await cleanDatabase(prisma);
    const legacy = new Client({ connectionString: legacyUrl });
    await legacy.connect();
    await legacy.query('DROP TABLE IF EXISTS "RefreshToken"; DROP TABLE IF EXISTS "User";');
    await legacy.query(LEGACY_DDL);
    await legacy.end();
  });

  async function seedLegacy(users: number, tokensPerUser: number) {
    const legacy = new Client({ connectionString: legacyUrl });
    await legacy.connect();
    const ids: string[] = [];
    for (let i = 0; i < users; i++) {
      const id = randomUUID();
      ids.push(id);
      await legacy.query(
        'INSERT INTO "User" ("id","email","passwordHash","displayName") VALUES ($1,$2,$3,$4)',
        [id, `u${i}-${id}@example.com`, `hash-${i}`, `User ${i}`],
      );
      for (let t = 0; t < tokensPerUser; t++) {
        await legacy.query(
          'INSERT INTO "RefreshToken" ("id","userId","tokenHash","revokedAt","expiresAt") VALUES ($1,$2,$3,$4,$5)',
          [randomUUID(), id, `th-${id}-${t}`, t === 0 ? new Date('2026-01-01T00:00:00Z') : null, new Date('2027-01-01T00:00:00Z')],
        );
      }
    }
    await legacy.end();
    return ids;
  }

  it('copies users and refresh tokens preserving ids and fields', async () => {
    const ids = await seedLegacy(3, 2);

    const result = await migrateUsers(legacyUrl, prisma);

    expect(result).toEqual({ users: 3, refreshTokens: 6 });
    const users = await prisma.user.findMany({ orderBy: { email: 'asc' } });
    expect(users.map((u) => u.id).sort()).toEqual([...ids].sort());
    const tokens = await prisma.refreshToken.findMany();
    expect(tokens).toHaveLength(6);
    expect(tokens.filter((t) => t.revokedAt !== null)).toHaveLength(3); // revoked state preserved
    expect(users[0].passwordHash).toMatch(/^hash-/);
  });

  it('is idempotent: running twice does not duplicate rows', async () => {
    await seedLegacy(2, 1);

    await migrateUsers(legacyUrl, prisma);
    await migrateUsers(legacyUrl, prisma);

    expect(await prisma.user.count()).toBe(2);
    expect(await prisma.refreshToken.count()).toBe(2);
  });

  it('handles an empty legacy database', async () => {
    expect(await migrateUsers(legacyUrl, prisma)).toEqual({ users: 0, refreshTokens: 0 });
  });

  it('fails reconciliation (non-zero exit; other rows stay committed, re-runnable) when a source row cannot be inserted', async () => {
    await seedLegacy(1, 0);
    // Same email already owned by a different id in the target: createMany skips it silently.
    const legacy = new Client({ connectionString: legacyUrl });
    await legacy.connect();
    const { rows } = await legacy.query('SELECT "email" FROM "User" LIMIT 1');
    await legacy.end();
    await prisma.user.create({
      data: { id: randomUUID(), email: rows[0].email, passwordHash: 'x', displayName: 'squatter' },
    });

    await expect(migrateUsers(legacyUrl, prisma)).rejects.toThrow(/reconciliation/i);
  });
});
```

```bash run expect=fail match="Cannot find module './migrate-users'"
cd auth-service
npx jest src/migration
```

### Bước 2 — Viết code (GREEN)

**Tạo file** `auth-service/src/migration/migrate-users.ts`:

```typescript file=auth-service/src/migration/migrate-users.ts
import { PrismaClient } from '@prisma/client';
import { Client } from 'pg';

export interface MigrationResult {
  users: number;
  refreshTokens: number;
}

/**
 * One-time copy of User + RefreshToken from the legacy chat database into auth_db.
 * Ids are preserved; re-running is safe (skipDuplicates). Throws if any source row
 * is missing from the target afterwards (e.g. an email collision).
 */
export async function migrateUsers(
  sourceUrl: string,
  target: PrismaClient,
): Promise<MigrationResult> {
  const source = new Client({ connectionString: sourceUrl });
  await source.connect();
  try {
    // One consistent snapshot of both tables (users and their tokens cannot skew).
    // Writes to the source must still be frozen for the whole migration window.
    await source.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    const users = (
      await source.query(
        'SELECT "id","email","passwordHash","displayName","createdAt" FROM "User"',
      )
    ).rows as Array<{ id: string; email: string; passwordHash: string; displayName: string; createdAt: Date }>;
    const tokens = (
      await source.query(
        'SELECT "id","userId","tokenHash","revokedAt","expiresAt","createdAt" FROM "RefreshToken"',
      )
    ).rows as Array<{
      id: string;
      userId: string;
      tokenHash: string;
      revokedAt: Date | null;
      expiresAt: Date;
      createdAt: Date;
    }>;

    await source.query('COMMIT');

    await target.$transaction([
      target.user.createMany({ data: users, skipDuplicates: true }),
      target.refreshToken.createMany({ data: tokens, skipDuplicates: true }),
    ]);

    const migratedUsers = await target.user.count({ where: { id: { in: users.map((u) => u.id) } } });
    const migratedTokens = await target.refreshToken.count({
      where: { id: { in: tokens.map((t) => t.id) } },
    });
    if (migratedUsers !== users.length || migratedTokens !== tokens.length) {
      throw new Error(
        `Reconciliation failed: users ${migratedUsers}/${users.length}, ` +
          `refresh tokens ${migratedTokens}/${tokens.length}`,
      );
    }

    return { users: users.length, refreshTokens: tokens.length };
  } finally {
    await source.end();
  }
}
```

Giải thích từng phần:

- **`createMany({ skipDuplicates: true })` ⇒ idempotent.** Dòng nào đã có (trùng khoá chính/unique) bị bỏ qua thay vì ném lỗi, nên chạy lại lần hai không nhân đôi và không lỗi. Hai `createMany` nằm trong **một** `$transaction([...])`: hoặc cả hai bảng cùng được ghi, hoặc không bảng nào.
- **Đối soát theo `id`**: đếm xem bao nhiêu `id` của nguồn **có mặt** ở đích. *Vì sao cần dù đã có `skipDuplicates`?* Chính `skipDuplicates` che mất lỗi: nếu `email` của một user nguồn đã bị người khác chiếm ở đích (ràng buộc `unique` trên `email`), hàng đó bị bỏ qua **im lặng**. Không đối soát thì ta tưởng đã chép đủ, rồi Task 7 xoá nguồn và mất user đó. Test "squatter" khoá điều này.
- **Đọc cả hai bảng trong một snapshot** (`BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY … COMMIT`) — xem hộp lỗi ngay dưới.
- `finally { await source.end() }` luôn đóng kết nối nguồn, kể cả khi ném lỗi.

#### ⚠ Lỗi hay gặp: đọc hai bảng bằng hai `SELECT` rời ⇒ có thể lệch nhau nếu có ghi xen giữa

- **Triệu chứng.** Không thấy trong test (nó xảy ra ở môi trường có dữ liệu *đang được ghi*): script thất bại giữa chừng với lỗi khoá ngoại của `auth_db`, kiểu `Foreign key constraint violated: RefreshToken_userId_fkey`, hoặc âm thầm chép thiếu. *(Triệu chứng này là suy luận từ cơ chế; commit sửa không ghi lại một lần hỏng cụ thể.)*
- **Nguyên nhân gốc.** Bản đầu đọc `User` bằng một `SELECT`, rồi đọc `RefreshToken` bằng một `SELECT` khác, mỗi câu tự commit (mức cô lập mặc định `READ COMMITTED`: mỗi câu thấy dữ liệu *tại lúc câu đó chạy*). Nếu ai đó đăng ký **giữa hai câu**, thì `RefreshToken` mới của họ xuất hiện ở câu thứ hai trong khi `User` của họ không có trong kết quả câu thứ nhất ⇒ ở đích có token mồ côi (vi phạm FK `RefreshToken.userId → User.id` mà schema auth-service có).
- **Các phương án.**
  - **A. Một snapshot `REPEATABLE READ READ ONLY`** quanh cả hai `SELECT` (cách đang dùng): mọi câu trong transaction thấy cùng một ảnh chụp cơ sở dữ liệu; không khoá ai.
  - **B. `LOCK TABLE … IN SHARE MODE`** cả hai bảng trong lúc đọc: cũng nhất quán, nhưng chặn mọi người ghi (đăng ký/đăng nhập) trong lúc đọc.
  - **C. Chỉ dựa vào việc đóng băng ghi** (vận hành): không cần mã gì thêm, nhưng nếu quên/trượt thì lỗi lặng lẽ.
- **Chọn gì & vì sao.** **A**: một dòng, không chặn ai, và là lớp bảo vệ *trong mã*. **Không thay thế** việc đóng băng ghi: snapshot chỉ bảo đảm hai bảng nhất quán *với nhau*; user đăng ký **sau** `COMMIT` vẫn không được chép và sẽ mất khi Task 7 drop. Vì thế quy trình vận hành (Task 7) vẫn yêu cầu đóng băng ghi suốt cửa sổ migrate.
- **Cách sửa.** `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` trước hai `SELECT` và `COMMIT` sau chúng (có trong `migrate-users.ts` ở trên). Bản cũ chỉ là hai `SELECT` liên tiếp không có `BEGIN`/`COMMIT`.
- **Cách kiểm chứng.** Test jest vẫn xanh (hành vi không đổi khi không có ghi xen). Để *thấy* đúng khác biệt giữa hai mức cô lập, chạy mô phỏng sau (tạo database tạm, hai kết nối, rồi xoá):

```bash run match="read committed: 1 then 2" timeout=120
cd auth-service
DOTENV_CONFIG_PATH=.env.test node -r dotenv/config -e '
const { Client } = require("pg");
const url = (db) => { const u = new URL(process.env.DATABASE_URL); u.pathname = "/" + db; return u.toString(); };
(async () => {
  const admin = new Client({ connectionString: url("postgres") });
  await admin.connect();
  await admin.query("DROP DATABASE IF EXISTS snapshot_demo WITH (FORCE)");
  await admin.query("CREATE DATABASE snapshot_demo");
  const a = new Client({ connectionString: url("snapshot_demo") });
  const b = new Client({ connectionString: url("snapshot_demo") });
  await a.connect(); await b.connect();
  await a.query("CREATE TABLE t (id int)");
  await b.query("INSERT INTO t VALUES (1)");
  const count = async (c) => Number((await c.query("SELECT count(*) AS n FROM t")).rows[0].n);

  await a.query("BEGIN");                                   // default: READ COMMITTED
  const rc1 = await count(a);
  await b.query("INSERT INTO t VALUES (2)");                // a concurrent write
  const rc2 = await count(a);
  await a.query("COMMIT");
  console.log("read committed: " + rc1 + " then " + rc2);

  await a.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
  const rr1 = await count(a);
  await b.query("INSERT INTO t VALUES (3)");                // another concurrent write
  const rr2 = await count(a);
  await a.query("COMMIT");
  console.log("repeatable read: " + rr1 + " then " + rr2);

  await a.end(); await b.end();
  await admin.query("DROP DATABASE snapshot_demo WITH (FORCE)");
  await admin.end();
})().catch((e) => { console.error(e); process.exit(1); });
'
```

Dòng đầu cho thấy `1 then 2` (một câu `SELECT` thứ hai **thấy** dòng ghi xen vào — đó là kịch bản lệch); dòng thứ hai là `2 then 2` (snapshot không thấy ghi xen — nhất quán).

#### ⚠ Lỗi hay gặp: đối soát chạy **sau** khi đã commit nên không "hoàn tác" được

- **Triệu chứng.** Khi đối soát báo `Reconciliation failed: users 2/3`, người đọc tưởng "không có gì được ghi" (tên test ban đầu: *fails reconciliation (and writes nothing)*). Thực tế hai user còn lại **đã được ghi** vào `auth_db`.
- **Nguyên nhân gốc.** `$transaction([...])` commit ngay khi hai `createMany` xong; hai phép đếm đối soát chạy **sau đó**, ngoài transaction, nên ném lỗi cũng không cuộn lại gì được. Tên test ban đầu mô tả sai hành vi; commit `3d0d0c8` chỉ sửa **tên test** cho đúng sự thật.
- **Các phương án.**
  - **A. Giữ nguyên hành vi, sửa tài liệu/tên test** (đã chọn): script thoát mã ≠ 0, các hàng còn lại đã commit, chạy lại được sau khi gỡ xung đột (idempotent).
  - **B. Đối soát *trong* một interactive transaction** (`prisma.$transaction(async tx => …)`) và ném lỗi để cuộn lại tất cả: "tất cả hoặc không gì cả", nhưng giữ transaction mở lâu hơn và phức tạp hơn cho một script chạy một lần.
- **Chọn gì & vì sao.** **A**: chạy lại an toàn nên "ghi một phần" không gây hại; quan trọng là script **báo lỗi to** (mã thoát ≠ 0) để người vận hành không tiếp tục sang bước drop.
- **Cách sửa.** Tên test cuối: `fails reconciliation (non-zero exit; other rows stay committed, re-runnable) when a source row cannot be inserted` (trong `migrate-users.spec.ts` ở trên).
- **Cách kiểm chứng.** Chính test đó.

CLI bọc `migrateUsers` cho việc vận hành:

**Tạo file** `auth-service/scripts/migrate-users-from-chat.ts`:

```typescript file=auth-service/scripts/migrate-users-from-chat.ts
import { PrismaClient } from '@prisma/client';
import { migrateUsers } from '../src/migration/migrate-users';

async function main() {
  const sourceUrl = process.env.SOURCE_DATABASE_URL;
  if (!sourceUrl || !process.env.DATABASE_URL) {
    throw new Error('Set SOURCE_DATABASE_URL (legacy chat DB) and DATABASE_URL (auth DB)');
  }
  const prisma = new PrismaClient();
  try {
    const result = await migrateUsers(sourceUrl, prisma);
    console.log(`Migrated ${result.users} users and ${result.refreshTokens} refresh tokens`);
  } finally {
    await prisma.$disconnect();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
```

- Thiếu biến môi trường ⇒ ném lỗi rõ ràng và thoát mã 1; lỗi bất kỳ ⇒ `process.exit(1)` (để script vận hành/CI dừng lại).
- `tsconfig.build.json` đã loại thư mục `scripts` khỏi bản build; script chạy bằng `ts-node` (đã có trong devDependencies ở Task 1). Bạn sẽ chạy nó thật ở bước "diễn tập cutover" của Task 7.

```bash run match="Tests:\s+\d+ passed"
cd auth-service
npx jest src/migration
npx tsc --noEmit
```

Thử nhanh rằng CLI từ chối chạy khi thiếu cấu hình (thoát mã khác 0, nói rõ thiếu gì):

```bash run expect=fail match="Set SOURCE_DATABASE_URL"
cd auth-service
env -u SOURCE_DATABASE_URL DATABASE_URL=x npx ts-node scripts/migrate-users-from-chat.ts
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat(auth-service): add one-time user migration from the legacy chat database"
```

---

## Task 5: Helper test JWT và `JwksService` (TDD) — chat-service tải public key an toàn

**Mục tiêu.** Hai thứ trong chat-service (thư mục gốc): (1) bộ **helper test** (`test/jwt.ts`) để ký token RS256 giống auth-service, giả mạo các kiểu token xấu, và dựng một **server HTTP thật** phục vụ JWKS; (2) `JwksService` — thành phần lấy public key theo `kid` từ JWKS, có cache và đủ lớp phòng thủ. **Vì sao ở lúc này:** Task 6 sẽ nối `JwksService` vào `JwtStrategy`; muốn cắt chuyển an toàn thì ta cần đã có bộ test thật cho nó (và cho cả các cuộc tấn công) *trước*. Task này **chưa đụng** `JwtStrategy`, nên chat-service vẫn chạy HS256 và xanh.

**File:** Tạo `test/jwt.ts`, `src/auth/jwks.service.spec.ts`, `src/auth/jwks.service.ts`.

**Hợp đồng tạo ra:**
- `JwksService.getPublicKeyPem(kid: string | undefined): Promise<string>` — trả PEM (spki) của key, hoặc ném `UnauthorizedException` (`'Missing key id'` / `'Unknown signing key'`). Cấu hình qua `JWKS_OPTIONS = { url, ttlMs, minRefetchMs }`.
- Helper test: `generateTestKey()`, `defaultKey`, `signToken(userId, opts)`, `signHs256WithPublicKey(userId)`, `unsignedToken(userId)`, `startJwksServer(keys)` (có `hits()`, `setKeys()`, `setDown()`, `close()`), `acquireJwksServer()`/`releaseJwksServer()`.

### Bước 1 — Helper test và test của `JwksService` (RED)

**Helper `test/jwt.ts`.** Đây là *hạ tầng test*, không phải mã sản phẩm:

| Hàm | Dùng để |
|---|---|
| `generateTestKey()` / `defaultKey` | Cặp key RSA + `kid` (tính bằng cùng công thức thumbprint như `KeyService`) + JWK để công bố |
| `signToken(userId, opts)` | Ký RS256 **giống auth-service**; cho phép ghi đè `key`, `kid`, `issuer`, `audience`, hạn (`expiresInSec`) để tạo token xấu |
| `signHs256WithPublicKey` | **Giả mạo kinh điển** (algorithm confusion): HS256 ký bằng *public key* làm secret |
| `unsignedToken` | Token `alg: none`, không chữ ký |
| `startJwksServer(keys)` | **HTTP server thật** phục vụ `/.well-known/jwks.json`; `hits()` đếm số request, `setKeys()` đổi key (mô phỏng rotate), `setDown(true)` ⇒ trả 503 |
| `acquireJwksServer` / `releaseJwksServer` | Một server dùng chung có **đếm tham chiếu** cho các spec dựng cả app (Task 6); tự đặt `process.env.AUTH_JWKS_URL` |

**Vì sao một server HTTP giả mà không phải mock?** Quy ước của dự án: không mock logic. Thứ cần kiểm là *toàn bộ* logic `fetch` + cache + verify của `JwksService`, nên mã đó chạy thật qua mạng loopback. Phần giả duy nhất là "auth-service" ở đầu kia — một server nhỏ trả JSON — là **hạ tầng test ở tầng mạng** hợp lệ. Việc "auth-service thật phát token, chat-service thật chấp nhận" được chứng minh riêng bằng smoke test ở Task 9. Lợi ích riêng của server thật: `hits()` cho phép **chứng minh bằng con số** rằng "không gọi lại server".

**Tạo file** `test/jwt.ts`:

```typescript file=test/jwt.ts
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

Hai chi tiết đáng chú ý trong helper:

- `close()` gọi `server.closeAllConnections()` trước `server.close()`. `fetch` (undici) giữ kết nối keep-alive; không đóng chủ động thì `server.close()` chờ đến khi các kết nối đó tự hết hạn, làm chậm/treo `afterEach`/`afterAll`. (`closeAllConnections` có từ Node 18.2.)
- `acquireJwksServer` dùng đếm tham chiếu vì nhiều instance app trong **cùng một file spec** (vd. multi-instance) dùng chung một server; chỉ tắt khi người cuối cùng `release`.

**Test của `JwksService`** (mỗi test = một cơ chế phòng thủ):

**Tạo file** `src/auth/jwks.service.spec.ts`:

```typescript file=src/auth/jwks.service.spec.ts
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

```bash run expect=fail match="Cannot find module './jwks.service'"
npx jest src/auth/jwks.service
```

Đỏ vì chưa có `jwks.service.ts` (`Cannot find module './jwks.service'`).

> **Về `sleep` thật trong test.** Năm test dùng `sleep(250…450 ms)` để vượt qua cửa sổ `minRefetchMs`/`ttlMs` rất nhỏ (200–400 ms) mà test tự cấu hình. Các ngưỡng này nhỏ để test nhanh; thời gian chờ luôn dài hơn cửa sổ một khoảng đệm 30–100 ms. Chỉ máy quá tải mới làm lệch; nếu thấy đỏ ngẫu nhiên, nới `sleep`, không đổi logic.

### Bước 2 — Viết code (GREEN)

**Tạo file** `src/auth/jwks.service.ts`:

```typescript file=src/auth/jwks.service.ts
import { Inject, Injectable, Logger, UnauthorizedException } from '@nestjs/common';
import { createPublicKey } from 'crypto';

export const JWKS_OPTIONS = Symbol('JWKS_OPTIONS');

export interface JwksOptions {
  url: string;
  /** After this long the cached key set is considered stale and is refreshed. */
  ttlMs: number;
  /** Minimum gap between two fetch attempts (protects auth-service from unknown-kid floods). */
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
  private keys = new Map<string, string>(); // kid -> SPKI PEM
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

    // After a failed refresh the previous key set is still in place (stale-on-error).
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

**Trạng thái bên trong:** `keys: Map<kid, PEM>`, `lastSuccessAt` (lần tải thành công gần nhất), `lastAttemptAt` (lần *thử* gần nhất, thành công hay không), `inflight` (lần tải đang dở, nếu có).

**Thuật toán `getPublicKeyPem(kid)`**, theo thứ tự:

```
1. Không có kid                          → 401 'Missing key id' (không gọi server)
2. Có trong cache VÀ còn tươi (< ttlMs)  → trả luôn
3. Đã ≥ minRefetchMs kể từ lần thử trước → refresh() (tải JWKS)
   ngược lại, nếu đang có lần tải dở     → chờ lần tải đó
4. Tra lại cache: có → trả; không → 401 'Unknown signing key'
```

Mỗi cơ chế phòng thủ chống một rủi ro thật và có test riêng:

| Cơ chế | Chống gì | Test chứng minh |
|---|---|---|
| **Cache** (`ttlMs` = 10 phút ở sản phẩm) | Gọi auth-service mỗi request | 3 lần tra ⇒ `hits() === 1` |
| **Single-flight** (`inflight`) | 5 request cùng lúc ⇒ 5 lần tải | 5 lời gọi song song ⇒ `hits() === 1`. *Hoạt động:* `refresh()` đặt `lastAttemptAt` và `inflight` **đồng bộ** (trước khi `await`), nên các lời gọi đến sau thấy "vừa thử xong" và chỉ chờ `inflight` |
| **Rate-limit refetch** (`minRefetchMs` = 10 giây) | Kẻ tấn công gửi token với `kid` ngẫu nhiên để **dội** auth-service | `unknown-1`, `unknown-2` trong cửa sổ ⇒ 0 lần tải thêm; sau cửa sổ ⇒ đúng 1 lần |
| **Refetch khi gặp `kid` lạ** | Rotate: key mới chưa có trong cache | Sau cửa sổ, `kid` mới được chấp nhận |
| **Thay bản cũ bằng bản mới (`this.keys = next`)** | Key đã bị gỡ khỏi JWKS vẫn dùng mãi | Sau TTL, key cũ ⇒ 401 |
| **Stale-on-error** | auth-service chết tạm thời làm sập cả chat | Server `setDown(true)` + cache còn ⇒ vẫn trả key |
| **Không sập khi chưa có cache** | Chat-service khởi động lúc auth-service chưa lên | Down + cache rỗng ⇒ `401` (không phải 500, app vẫn sống), rồi tự hồi phục khi server lên lại |
| **Timeout 3 giây** (`AbortSignal.timeout(3000)`) | JWKS endpoint treo làm treo cả request đăng nhập | — (không có test; xem "Giới hạn đã biết") |

Các chi tiết cần hiểu thêm:

- **`fetchKeys` nuốt lỗi** (`try/catch` chỉ `logger.warn`): nó **không bao giờ ném**. *Vì sao:* kết quả cuối cùng luôn quy về "có key không?" — nếu lần tải hỏng thì bản cũ (nếu có) vẫn nằm đó (**stale-on-error**), còn nếu không thì `getPublicKeyPem` ném `Unknown signing key` (401). Người gọi không bao giờ nhận 500 chỉ vì auth-service đang chậm.
- **`createPublicKey({ key: jwk, format: 'jwk' }).export({ type: 'spki', format: 'pem' })`**: đổi JWK về PEM — dạng mà `passport-jwt` (Task 6) cần. `kty !== 'RSA'` hoặc thiếu `kid` ⇒ bỏ qua key đó.
- **Chỉ thay `this.keys` khi tải thành công** (và đặt `lastSuccessAt` sau cùng): tải hỏng không xoá cache đang tốt.
- **Phụ thuộc `JWKS_OPTIONS` qua DI** (`@Inject(JWKS_OPTIONS)`): test truyền `{ url, ttlMs, minRefetchMs }` nhỏ; sản phẩm cấu hình ở `AuthModule` (Task 6).

```bash run match="Tests:\s+10 passed"
npx jest src/auth/jwks.service
npx tsc --noEmit
```

Toàn bộ test chat-service vẫn xanh (ta mới thêm file, chưa sửa gì):

```bash run match="Tests:\s+\d+ passed" timeout=900
npx jest
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: add JwksService (cached, rate-limited, stale-on-error) and JWT test helpers"
```

---

## Task 6: Chat-service chuyển sang verify bằng JWKS (RS256) và nhận `POST /ws-ticket`

**Mục tiêu.** Chat-service **thôi** tự phát/kiểm token bằng `JWT_SECRET`: mọi route có `JwtAuthGuard` giờ kiểm access token **RS256** bằng public key lấy từ JWKS của auth-service (qua `JwksService` của Task 5). Phần xác thực cũ (`AuthService`, `AuthController`, DTO) bị xoá khỏi chat-service, và endpoint cấp ticket WebSocket chuyển thành `POST /ws-ticket`. **Vì sao ở lúc này:** đây là bước **chuyển traffic** (cut-over) của nguyên tắc copy → chuyển → drop. Cả hai vế đã sẵn: auth-service ký RS256 (Task 3) và `JwksService` có test đầy đủ (Task 5). Sau task này, bảng `User` ở chat DB không còn được dùng bởi mã — Task 7 mới xoá chúng.

**File:** Tạo `src/auth/jwt-auth.spec.ts`, `src/realtime/ws-ticket.controller.ts`, `src/realtime/ws-ticket.controller.spec.ts`. Viết lại `src/auth/jwt.strategy.ts`, `src/auth/auth.module.ts`. Sửa `src/realtime/realtime.module.ts`, `test/instance.ts`, `src/realtime/presence.controller.spec.ts`, `src/realtime/presence.lifecycle.spec.ts`, `package.json`, `scripts/test-infra.sh`. **Xoá** `src/auth/{auth.service.ts, auth.controller.ts, auth.service.spec.ts, auth.controller.spec.ts, dto/*}`.

**Hợp đồng tạo ra / dùng:**
- Chat-service nhận access token RS256 do auth-service ký: `Authorization: Bearer <token>`; `req.user = { id: payload.sub }` (**không đổi** so với trước nên mọi controller/gateway cũ chạy tiếp).
- Cấu hình: `AUTH_JWKS_URL` (mặc định `http://localhost:3010/.well-known/jwks.json`), `JWT_ISSUER` (`auth-service`), `JWT_AUDIENCE` (`realtime-chat`).
- `POST /ws-ticket` (cần Bearer) → **201** `{ ticket, expiresIn: 30 }`; `POST /auth/ws-ticket` **không còn** (404).

### Bước 1 — Viết test trước (RED)

Hai spec mới, đều dựng **app đầy đủ** (Postgres + Redis thật) qua `createInstance()`:

**`jwt-auth.spec.ts` — mười loại token.** Mỗi dòng là *một cuộc tấn công thật được mô phỏng* và gọi `GET /rooms` (route có `JwtAuthGuard`). Đây là bộ test quan trọng nhất của phase:

| Token | Kết quả | Chặn điều gì |
|---|---|---|
| RS256 hợp lệ, ký bằng key mà JWKS công bố | 200 | — (đường hạnh phúc) |
| Không có token | 401 | — |
| Chuỗi rác `not.a.jwt` | 401 | — |
| `kid` **không** có trong JWKS (ký bằng key lạ) | 401 | Key của kẻ tấn công |
| Mượn `kid` đúng nhưng ký bằng private key **khác** | 401 | Giả mạo chữ ký |
| Token hết hạn | 401 | Phát lại token cũ |
| Sai `iss` | 401 | Token của service khác |
| Sai `aud` | 401 | Token dành cho ứng dụng khác |
| `alg: none` | 401 | Token không chữ ký |
| HS256 ký bằng *public key* làm secret | 401 | **Algorithm confusion** |

**`ws-ticket.controller.spec.ts`** — 401 khi thiếu token; trả ticket 48 ký tự hex với `expiresIn: 30`; ticket mở được WebSocket **đúng một lần** (lần hai bị từ chối); và `POST /auth/ws-ticket` cũ trả **404** (chứng minh route đã chuyển hẳn).

Hai spec cần JWKS server giả đang chạy khi app khởi động (để `AUTH_JWKS_URL` có giá trị). `createInstance()` trong `test/instance.ts` được sửa: gọi `acquireJwksServer()` **trước** khi dựng app và `releaseJwksServer()` sau khi đóng:

**Sửa file** `test/instance.ts`:

```edit file=test/instance.ts
<<<<<<< SEARCH
import { Test } from '@nestjs/testing';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { AppModule } from '../src/app.module';
import { REDIS } from '../src/redis/redis.constants';
import { RedisIoAdapter } from '../src/redis/redis-io.adapter';
=======
import { Test } from '@nestjs/testing';
import { AddressInfo } from 'net';
import Redis from 'ioredis';
import { acquireJwksServer, releaseJwksServer } from './jwt';
import { AppModule } from '../src/app.module';
import { REDIS } from '../src/redis/redis.constants';
import { RedisIoAdapter } from '../src/redis/redis-io.adapter';
>>>>>>> REPLACE
<<<<<<< SEARCH

/** Boots a full app instance (real Postgres + real Redis + Redis adapter) on a random port. */
export async function createInstance(presence: Partial<PresenceOptions> = {}): Promise<TestInstance> {
  const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(PRESENCE_OPTIONS)
    .useValue({ ...DEFAULT_PRESENCE_OPTIONS, ...presence })
=======

/** Boots a full app instance (real Postgres + real Redis + Redis adapter) on a random port. */
export async function createInstance(presence: Partial<PresenceOptions> = {}): Promise<TestInstance> {
  await acquireJwksServer();
  const moduleRef = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(PRESENCE_OPTIONS)
    .useValue({ ...DEFAULT_PRESENCE_OPTIONS, ...presence })
>>>>>>> REPLACE
<<<<<<< SEARCH
    url: `http://localhost:${port}`,
    redis,
    get: <T>(token: unknown) => app.get<T>(token as never),
    close: () => app.close(),
  };
}
=======
    url: `http://localhost:${port}`,
    redis,
    get: <T>(token: unknown) => app.get<T>(token as never),
    close: async () => {
      await app.close();
      await releaseJwksServer();
    },
  };
}
>>>>>>> REPLACE
```

**Tạo file** `src/auth/jwt-auth.spec.ts`:

```typescript file=src/auth/jwt-auth.spec.ts
import { randomUUID } from 'crypto';
import { createInstance, TestInstance } from '../../test/instance';
import {
  defaultKey,
  generateTestKey,
  signHs256WithPublicKey,
  signToken,
  unsignedToken,
} from '../../test/jwt';

describe('JWT verification through JwtAuthGuard (GET /rooms)', () => {
  let app: TestInstance;

  beforeAll(async () => {
    app = await createInstance();
  });

  afterAll(async () => {
    await app.close();
  });

  function get(token?: string) {
    return fetch(`${app.url}/rooms`, {
      headers: token ? { Authorization: `Bearer ${token}` } : {},
    });
  }

  const userId = () => randomUUID();

  it('accepts a valid RS256 token signed by the published key', async () => {
    const res = await get(signToken(userId()));

    expect(res.status).toBe(200);
    expect(await res.json()).toEqual([]);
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

**Tạo file** `src/realtime/ws-ticket.controller.spec.ts`:

```typescript file=src/realtime/ws-ticket.controller.spec.ts
import { randomUUID } from 'crypto';
import { createInstance, TestInstance } from '../../test/instance';
import { cleanRedis } from '../../test/redis-cleanup';
import { connectSocket } from '../../test/helpers';
import { signToken } from '../../test/jwt';

describe('POST /ws-ticket', () => {
  let app: TestInstance;

  beforeAll(async () => {
    app = await createInstance();
  });

  afterAll(async () => {
    await app.close();
  });

  beforeEach(async () => {
    await cleanRedis(app.redis);
  });

  it('returns 401 without a token', async () => {
    const res = await fetch(`${app.url}/ws-ticket`, { method: 'POST' });
    expect(res.status).toBe(401);
  });

  it('returns a 48-char hex ticket with expiresIn 30 for a valid access token', async () => {
    const res = await fetch(`${app.url}/ws-ticket`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${signToken(randomUUID())}` },
    });

    expect(res.status).toBe(201);
    const body = await res.json();
    expect(body.expiresIn).toBe(30);
    expect(body.ticket).toMatch(/^[0-9a-f]{48}$/);
  });

  it('issues a ticket that opens a websocket exactly once', async () => {
    const res = await fetch(`${app.url}/ws-ticket`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${signToken(randomUUID())}` },
    });
    const { ticket } = await res.json();

    const socket = await connectSocket(app.url, ticket);
    expect(socket.connected).toBe(true);
    socket.disconnect();

    await expect(connectSocket(app.url, ticket)).rejects.toBeDefined();
  });

  it('no longer serves the old POST /auth/ws-ticket route', async () => {
    const res = await fetch(`${app.url}/auth/ws-ticket`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${signToken(randomUUID())}` },
    });
    expect(res.status).toBe(404);
  });
});
```

```bash run expect=fail match="Expected: 20[01]" timeout=300
npx jest src/auth/jwt-auth src/realtime/ws-ticket.controller
```

Đỏ **đúng lý do**: chat-service vẫn kiểm HS256 bằng `JWT_SECRET`, nên token RS256 hợp lệ bị 401 (test mong 200) và `/ws-ticket` chưa tồn tại (404, test mong 201). Các test "từ chối token xấu" tình cờ đã xanh (401 vì lý do khác) — điều đó không sao: các dòng đỏ là các dòng chứng minh chức năng mới còn thiếu.

### Bước 2 — Viết code (GREEN)

**2a. `JwtStrategy` mới — chọn khoá theo `kid` cho từng token.**

**Ghi đè file** `src/auth/jwt.strategy.ts`:

```typescript file=src/auth/jwt.strategy.ts
import { Inject, Injectable } from "@nestjs/common";
import { PassportStrategy } from "@nestjs/passport";
import { ExtractJwt, Strategy } from "passport-jwt";
import { JwksService } from "./jwks.service";

export const JWT_VERIFY_OPTIONS = Symbol("JWT_VERIFY_OPTIONS");

export interface JwtVerifyOptions {
  issuer: string;
  audience: string;
}

/** Reads the (unverified) `kid` from the JWT header; verification happens afterwards. */
function readKid(rawJwt: string): string | undefined {
  try {
    const header = JSON.parse(
      Buffer.from(rawJwt.split(".")[0], "base64url").toString(),
    );
    return typeof header.kid === "string" ? header.kid : undefined;
  } catch {
    return undefined;
  }
}

@Injectable()
export class JwtStrategy extends PassportStrategy(Strategy) {
  constructor(
    jwks: JwksService,
    @Inject(JWT_VERIFY_OPTIONS) options: JwtVerifyOptions,
  ) {
    super({
      jwtFromRequest: ExtractJwt.fromAuthHeaderAsBearerToken(),
      ignoreExpiration: false,
      algorithms: ["RS256"],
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

- **Nghĩa là gì.** `secretOrKeyProvider` (tính năng của `passport-jwt`) cho phép chọn khoá **theo từng token** thay vì một `secretOrKey` cố định. Hàm đọc `kid` từ header JWT, nhờ `JwksService` lấy PEM tương ứng, rồi `passport-jwt` kiểm chữ ký với PEM đó.
- **`readKid` đọc header *chưa kiểm chứng* — có an toàn không?** An toàn, vì việc đọc `kid` chỉ để biết *dùng khoá nào*; việc *kiểm chứng* là bước sau, bằng khoá vừa lấy. Nếu kẻ tấn công đưa `kid` giả / không có trong JWKS ⇒ `getPublicKeyPem` ném 401 (không có khoá). Nếu đưa `kid` thật nhưng chữ ký giả ⇒ kiểm chữ ký thất bại. Cả hai đều 401.
- **`algorithms: ['RS256']` + `issuer` + `audience` + `ignoreExpiration: false`** — đây là lớp chặn `alg: none`, HS256-confusion, token của hệ khác, token hết hạn (mỗi thứ có một dòng trong bảng test ở trên).
- **Lỗi từ `getPublicKeyPem`** (đã là `UnauthorizedException`) được chuyển qua `done(err)` ⇒ guard trả 401.
- **`validate(payload)` trả `{ id: payload.sub }`** — giữ nguyên hình dạng `req.user` nên `RoomsController`, `PresenceController`, gateway… không phải sửa gì.

#### ⚠ Lỗi hay gặp: bỏ kiểu của tham số `secretOrKeyProvider` ⇒ `TS7006` (implicit any)

- **Triệu chứng.** Viết gọn `secretOrKeyProvider: (_req, rawJwt, done) => {…}` thì `npx tsc --noEmit` (và ts-jest) báo ba lỗi: `error TS7006: Parameter '_req' implicitly has an 'any' type.` (tương tự `rawJwt`, `done`).
- **Nguyên nhân gốc.** Tuỳ chọn của `super(...)` trong `@types/passport-jwt` là kiểu **union** (`StrategyOptions | StrategyOptionsWithRequest`…), nên TypeScript không suy ra được kiểu tham số của hàm callback từ ngữ cảnh. `noImplicitAny` bật nên báo lỗi. *(Ghi chú này khớp với ghi chú của chính tác giả khi làm: "explicit parameter types in `secretOrKeyProvider`; `@types/passport-jwt` union typing needs explicit types".)*
- **Các phương án.**
  - **A. Khai kiểu tường minh cho ba tham số** (`_req: unknown, rawJwt: string, done: (err: unknown, key?: string) => void`) — cục bộ, không ảnh hưởng chỗ khác.
  - **B. Ép kiểu cả object tuỳ chọn** (`as StrategyOptions`) — gọn nhưng che mất việc kiểm tra các trường khác.
  - **C. Tắt `noImplicitAny`** — nới lỏng cả dự án chỉ vì một chỗ.
- **Chọn gì & vì sao.** **A**: chính xác, cục bộ, giữ nguyên độ chặt của dự án.
- **Cách sửa.** Ba tham số có kiểu tường minh như trong file ở trên.
- **Cách kiểm chứng.** `npx tsc --noEmit` sạch.

**2b. `AuthModule` của chat-service — chỉ còn *verify*.**

**Ghi đè file** `src/auth/auth.module.ts`:

```typescript file=src/auth/auth.module.ts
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

Chỉ cung cấp: `JWKS_OPTIONS` (`AUTH_JWKS_URL`, `ttlMs` 10 phút, `minRefetchMs` 10 giây), `JWT_VERIFY_OPTIONS` (`issuer`/`audience`), `JwksService`, `JwtStrategy`. Không còn `JwtModule`, `AuthService`, `AuthController`, và **không còn import `RealtimeModule`** (module cũ cần nó chỉ vì `AuthController` gọi `WsTicketService`). Dùng `useFactory` đọc `process.env` *lúc khởi tạo* (không phải lúc import file) nên test có thể đặt `AUTH_JWKS_URL` trước khi dựng app.

**2c. Xoá phần xác thực khỏi chat-service.** Mã đã có bản sao ở auth-service (Task 3) nên chat-service không cần nữa — giữ lại là hai nơi cùng "sở hữu" đăng nhập:

```delete
src/auth/auth.controller.ts
src/auth/auth.controller.spec.ts
src/auth/auth.service.ts
src/auth/auth.service.spec.ts
src/auth/dto/login.dto.ts
src/auth/dto/refresh.dto.ts
src/auth/dto/register.dto.ts
```

**2d. `POST /ws-ticket` ở chat-service.** Ticket WebSocket (Phase 2) lưu trong Redis và gateway tiêu thụ nó — cả hai đều ở chat-service, nên endpoint cấp ticket cũng ở đây thay vì auth-service:

**Tạo file** `src/realtime/ws-ticket.controller.ts`:

```typescript file=src/realtime/ws-ticket.controller.ts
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

**Sửa file** `src/realtime/realtime.module.ts`:

```edit file=src/realtime/realtime.module.ts
<<<<<<< SEARCH
import { WsTicketService } from './ws-ticket.service';
import { EventsGateway } from './events.gateway';
import { PresenceController } from './presence.controller';
import {
  DEFAULT_PRESENCE_OPTIONS,
  PRESENCE_OPTIONS,
=======
import { WsTicketService } from './ws-ticket.service';
import { EventsGateway } from './events.gateway';
import { PresenceController } from './presence.controller';
import { WsTicketController } from './ws-ticket.controller';
import {
  DEFAULT_PRESENCE_OPTIONS,
  PRESENCE_OPTIONS,
>>>>>>> REPLACE
<<<<<<< SEARCH

@Module({
  imports: [RoomsModule, PassportModule],
  controllers: [PresenceController],
  providers: [
    WsTicketService,
    EventsGateway,
=======

@Module({
  imports: [RoomsModule, PassportModule],
  controllers: [PresenceController, WsTicketController],
  providers: [
    WsTicketService,
    EventsGateway,
>>>>>>> REPLACE
```

`@Controller('ws-ticket')` + `@Post()` ⇒ `POST /ws-ticket`; `@UseGuards(JwtAuthGuard)` ⇒ cần access token hợp lệ; trả `{ ticket, expiresIn: WS_TICKET_TTL_SEC }` (30 giây). Route cũ `POST /auth/ws-ticket` biến mất cùng `AuthController` ⇒ 404 (test khoá điều đó). Đây là **thay đổi phá vỡ API công khai** — chấp nhận được vì `web/` được sửa đồng bộ ở Task 8.

**2e. Sửa hai spec cũ cho phù hợp.** `presence.controller.spec.ts` từng đăng ký user qua `AuthService` (đã bị xoá); giờ nó tạo một dòng `User` (còn cần vì bảng/FK còn tồn tại tới Task 7) rồi ký token bằng `signToken`.

**Sửa file** `src/realtime/presence.controller.spec.ts`:

```edit file=src/realtime/presence.controller.spec.ts
<<<<<<< SEARCH
import { cleanDatabase } from '../../test/db-cleanup';
import { cleanRedis } from '../../test/redis-cleanup';
import { connectSocket } from '../../test/helpers';
import { AuthService } from '../auth/auth.service';
import { PrismaService } from '../prisma/prisma.service';
import { RoomsService } from '../rooms/rooms.service';
import { WsTicketService } from './ws-ticket.service';
=======
import { cleanDatabase } from '../../test/db-cleanup';
import { cleanRedis } from '../../test/redis-cleanup';
import { connectSocket } from '../../test/helpers';
import { signToken } from '../../test/jwt';
import { PrismaService } from '../prisma/prisma.service';
import { RoomsService } from '../rooms/rooms.service';
import { WsTicketService } from './ws-ticket.service';
>>>>>>> REPLACE
<<<<<<< SEARCH
  });

  async function registerUser(email: string) {
    const { accessToken } = await app
      .get<AuthService>(AuthService)
      .register({ email, password: 'password123', displayName: email });
    const user = await prisma.user.findUniqueOrThrow({ where: { email } });
    return { id: user.id, accessToken };
  }

  async function goOnline(userId: string) {
=======
  });

  async function registerUser(email: string) {
    // Users no longer live in this service: only a user row for the FK (dropped in Task 7) and a signed token.
    const user = await prisma.user.create({
      data: { email, passwordHash: 'x', displayName: email },
    });
    return { id: user.id, accessToken: signToken(user.id) };
  }

  async function goOnline(userId: string) {
>>>>>>> REPLACE
```

```text
(không có gì thêm — `presence.lifecycle.spec.ts` được sửa ở hộp lỗi ngay dưới)
```

#### ⚠ Lỗi hay gặp: `presence.lifecycle.spec` lỗi `Connection is closed` ngắt quãng khi đóng instance

- **Triệu chứng.** Sau khi chuyển sang JWKS, spec `presence.lifecycle` thỉnh thoảng in lỗi chưa được bắt kiểu `Error: Connection is closed.` (từ ioredis) lúc dọn dẹp ở `afterAll`, có thể làm Jest báo lỗi hoặc treo. *(Tần suất không được tác giả ghi lại; commit chỉ ghi nguyên nhân. Nếu bạn chạy thấy đỏ ngẫu nhiên ở spec này, đây là chỗ nên nhìn đầu tiên.)*
- **Nguyên nhân gốc.** (Theo ghi chú của chính tác giả khi làm.) Khi test kết thúc, các socket client vừa ngắt kết nối; phía server xử lý sự kiện `disconnect` và **phát một cập nhật presence qua Redis adapter** (publish). Nếu lúc đó `afterAll` đã đóng Redis, lệnh publish bị từ chối với `Connection is closed` — và vì nó nằm trong một handler của adapter, lỗi **không thể bắt từ phía gọi** (`EventsGateway.broadcastPresence`). Đây là một vấn đề tiềm ẩn đã biết: chỉ xảy ra khi Redis đóng trong lúc còn sự kiện ngắt kết nối đang xử lý.
- **Các phương án.**
  - **A. Chờ một nhịp ngắn (`await sleep(200)`) trong `afterAll` trước khi đóng instance** — để server xử lý xong các `disconnect` cuối. Đơn giản, chỉ ảnh hưởng test.
  - **B. Sửa mã sản phẩm: bắt lỗi publish trong gateway** (try/catch quanh `broadcastPresence`). Đúng gốc hơn, nhưng đụng vào mã Phase 3 ngoài phạm vi phase này và lỗi nằm ở tầng adapter nên không dễ bắt.
  - **C. Đóng instance trước, ngắt client sau.** Đảo thứ tự không loại bỏ cuộc đua, chỉ đổi chỗ.
- **Chọn gì & vì sao.** **A** — rủi ro thấp, đúng phạm vi (một dòng trong test), và ghi rõ đây là **giải pháp tạm** cho một vấn đề tiềm ẩn đã biết (xem "Giới hạn đã biết"). Đổi lại: mã sản phẩm vẫn có cuộc đua khi tắt server lúc còn người dùng đang ngắt kết nối.
- **Cách sửa.**

**Sửa file** `src/realtime/presence.lifecycle.spec.ts`:

```edit file=src/realtime/presence.lifecycle.spec.ts
<<<<<<< SEARCH
  });

  afterAll(async () => {
    await Promise.all(instances.map((i) => i.close().catch(() => undefined)));
  });

=======
  });

  afterAll(async () => {
    await sleep(200); // let the server finish handling the clients' last disconnects before Redis closes
    await Promise.all(instances.map((i) => i.close().catch(() => undefined)));
  });

>>>>>>> REPLACE
```

- **Cách kiểm chứng.** Chạy spec nhiều lần liên tiếp (`for i in 1 2 3; do npx jest src/realtime/presence.lifecycle || exit 1; done`) đều xanh.

**2f. Dependency.** Chat-service không băm mật khẩu nữa (`bcrypt`, `@types/bcrypt` bỏ), không ký token nữa (`@nestjs/jwt` chuyển từ `dependencies` sang `devDependencies` vì chỉ còn `test/jwt.ts` dùng `JwtService` để ký token thử). Ghi lại `package.json` với phiên bản **ghim chính xác** rồi cài lại để `node_modules` khớp:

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
    "@nestjs/platform-socket.io": "10.4.22",
    "@nestjs/websockets": "10.4.22",
    "@prisma/client": "5.22.0",
    "@socket.io/redis-adapter": "8.3.0",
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

```bash run timeout=600
npm install
npx prisma generate
test ! -d node_modules/bcrypt && echo "bcrypt removed"
```

**2g. Dọn `JWT_SECRET` khỏi hạ tầng test.** Chat-service không còn đọc `JWT_SECRET`, nhưng `scripts/test-infra.sh` vẫn ghi dòng đó vào `.env.test` mới tạo. Bỏ nó đi:

**Sửa file** `scripts/test-infra.sh`:

```edit file=scripts/test-infra.sh
<<<<<<< SEARCH
if [ ! -f "$ROOT/.env.test" ]; then
  cat > "$ROOT/.env.test" <<ENV
DATABASE_URL="postgresql://postgres:postgres@localhost:${PG_PORT}/chat_test"
JWT_SECRET="test-secret"
REDIS_URL="redis://localhost:${REDIS_PORT}/1"
ENV
fi
=======
if [ ! -f "$ROOT/.env.test" ]; then
  cat > "$ROOT/.env.test" <<ENV
DATABASE_URL="postgresql://postgres:postgres@localhost:${PG_PORT}/chat_test"
REDIS_URL="redis://localhost:${REDIS_PORT}/1"
ENV
fi
>>>>>>> REPLACE
```

Với `.env.test` bạn **đã có** từ trước (script không ghi đè file có sẵn), xoá dòng cũ bằng tay:

```bash run
sed -i '/^JWT_SECRET=/d' .env.test
! grep -q JWT_SECRET .env.test && echo ".env.test has no JWT_SECRET"
```

> **Vì sao dọn?** Một biến cấu hình "mồ côi" còn lại sẽ **che giấu** lỗi sót: nếu còn đoạn mã nào vẫn đọc `JWT_SECRET`, test vẫn xanh nhờ giá trị cũ thay vì đỏ để lộ ra việc quên cắt chuyển. Gỡ biến đi để test tự lên tiếng. *(Lý do này là suy luận từ ý nghĩa của thay đổi — commit chỉ ghi "stale `JWT_SECRET` removed from test infra".)*

**Kiểm tra GREEN:**

```bash run match="Tests:\s+\d+ passed" timeout=900
npx tsc --noEmit
npx jest
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "feat: verify access tokens via JWKS (RS256) and move ws-ticket to chat-service"
```

---

## Task 7: Xoá `User`/`RefreshToken` và các khoá ngoại khỏi chat DB — migration destructive có chốt chặn

**Mục tiêu.** Chat DB chỉ còn ba bảng của riêng nó (`Room`, `RoomMember`, `Message`); `RoomMember.userId`, `Message.senderId`, `Room.createdBy` trở thành chuỗi UUID thường, **không còn khoá ngoại**. Các spec không còn tạo hàng `User` trong DB. Migration xoá bảng là **không đảo ngược**, nên nó có **chốt chặn (guard)**: từ chối chạy nếu `User` còn dữ liệu mà người vận hành chưa xác nhận đã chép sang `auth_db`. **Vì sao ở lúc này:** theo nguyên tắc *copy → chuyển traffic → drop*: Task 4 đã có script chép, Task 6 đã chuyển mã chat-service sang JWKS (không còn dòng mã nào đọc `User`). Bây giờ mới an toàn để xoá — và đây là bước *cuối cùng* trong chuỗi, không bao giờ làm sớm hơn.

**File:** Sửa `prisma/schema.prisma`, `test/db-cleanup.ts`, `src/rooms/rooms.service.spec.ts`, `src/realtime/{events.gateway.spec.ts, multi-instance.spec.ts, presence.controller.spec.ts, presence.lifecycle.spec.ts}`. Tạo `prisma/migrations/20261105000000_drop_user_tables_and_fks/migration.sql`.

**Hợp đồng tạo ra:**
- Prisma schema của chat-service chỉ có `Room`, `RoomMember`, `Message`.
- Helper test: `createUser(email)` trả `{ id: randomUUID(), email, displayName }` — **không** ghi DB; `cleanDatabase` chỉ xoá `message`, `roomMember`, `room`.
- Migration `20261105000000_drop_user_tables_and_fks` (tên đặt tay để luôn đứng *sau* migration `init` của Phase 1).

### Vì sao phải bỏ khoá ngoại (và hệ quả)

Khoá ngoại (FK) là ràng buộc *trong một database*: Postgres không cho `RoomMember.userId` trỏ tới bảng `User` nằm ở database khác. Sau khi `User` sống ở `auth_db`, giữ FK là **không thể**, nên chỉ còn cách bỏ nó.

| | Trước (Phase 1–3) | Sau (Phase 4) |
|---|---|---|
| Ai bảo đảm `userId` có thật? | Postgres (FK từ chối giá trị lạ) | **Tầng ứng dụng**: chỉ token do auth-service ký mới mang `sub` hợp lệ, và `JwtStrategy` (Task 6) chỉ nhận token như thế |
| Xoá user ở auth thì sao? | không áp dụng (cùng DB) | dữ liệu chat của user đó **không tự động bị xoá** (hiện chưa có luồng xoá user — xem "Giới hạn đã biết") |

Đây là **đánh đổi chấp nhận có chủ đích**: mất một lớp bảo vệ của DB để đổi lấy ranh giới sở hữu dữ liệu thật sự.

### Thứ tự an toàn khi chạy trên dữ liệu thật

Migration này xoá bảng `User` — nếu chưa chép user sang `auth_db` thì **mất toàn bộ tài khoản**. Trên bất kỳ database nào có dữ liệu thật, phải đi đúng thứ tự (migration tự nhắc lại ở đầu file):

```
0. Sao lưu:  pg_dump chat_db > backup.sql      (migration không đảo ngược được)
1. Đóng băng ghi trên chat-service (dừng đăng ký/đăng nhập)  ← không ai tạo user/token mới trong lúc chép
2. Chạy auth-service/scripts/migrate-users-from-chat.ts, kiểm số lượng in ra
3. CREATE TABLE _users_migrated_to_auth (confirmed_at timestamptz DEFAULT now());   ← "tôi xác nhận đã chép xong"
4. Áp migration này (nó tự xoá bảng cờ khi xong)
```

Bước 1 không thể bỏ: snapshot ở Task 4 chỉ bảo đảm hai bảng nhất quán *với nhau*; user đăng ký **sau** lúc chép vẫn không có ở `auth_db` và sẽ mất khi `User` bị xoá.

### Bước 1 — Sửa schema và thấy `tsc` đỏ (RED)

Bỏ hai model và hai quan hệ (`RoomMember.user`, `Message.sender`). Các cột `userId`, `senderId`, `createdBy` vẫn còn, chỉ là `String` thường:

**Ghi đè file** `prisma/schema.prisma`:

```prisma file=prisma/schema.prisma
generator client {
  provider = "prisma-client-js"
}

datasource db {
  provider = "postgresql"
  url      = env("DATABASE_URL")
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

  @@id([roomId, userId])
}

model Message {
  id        String   @id @default(uuid())
  roomId    String
  senderId  String
  content   String
  createdAt DateTime @default(now())

  room Room @relation(fields: [roomId], references: [id])

  @@index([roomId, createdAt, id])
}
```

Sinh lại Prisma Client rồi biên dịch — mọi chỗ còn dùng `prisma.user` / `prisma.refreshToken` phải lộ ra:

```bash run expect=fail match="TS2339"
npx prisma generate
npx tsc --noEmit
```

**Vì sao đỏ, và đỏ đúng lý do?** Client mới không còn model `User`/`RefreshToken` nên các helper cũ (`cleanDatabase`, `createUser` trong các spec) báo `error TS2339: Property 'user' does not exist on type 'PrismaService'` (tương tự với `refreshToken`). Compiler chỉ ra *chính xác* những chỗ phải sửa ở Bước 3 — đó là lý do ta sửa schema **trước** rồi để `tsc` dẫn đường, thay vì mò thủ công.

### Bước 2 — Viết migration bằng tay, **có chốt chặn**

Đây là SQL mà `prisma migrate dev` sẽ sinh ra từ thay đổi schema ở Bước 1 (bốn lệnh `DROP`) **cộng** khối `DO $$ … $$` ở đầu mà Prisma không bao giờ tự sinh. Ta viết thẳng thành file để mọi người có cùng tên thư mục, cùng nội dung:

**Tạo file** `prisma/migrations/20261105000000_drop_user_tables_and_fks/migration.sql`:

```sql file=prisma/migrations/20261105000000_drop_user_tables_and_fks/migration.sql
-- Users now live in auth-service (auth_db).
-- Required order on any database that holds real data:
--   1. freeze writes (registrations/logins) on the chat service
--   2. run auth-service/scripts/migrate-users-from-chat.ts and verify the reported counts
--   3. CREATE TABLE _users_migrated_to_auth (confirmed_at timestamptz DEFAULT now());
--   4. apply this migration (it removes the marker table again)
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM "User") AND to_regclass('public._users_migrated_to_auth') IS NULL THEN
    RAISE EXCEPTION 'Refusing to drop "User": it still has rows. Migrate users to auth_db first, then create the _users_migrated_to_auth marker table (see the steps at the top of this migration).';
  END IF;
END $$;

-- DropForeignKey
ALTER TABLE "RoomMember" DROP CONSTRAINT "RoomMember_userId_fkey";

-- DropForeignKey
ALTER TABLE "Message" DROP CONSTRAINT "Message_senderId_fkey";

-- DropTable (its FK to "User" goes with it)
DROP TABLE "RefreshToken";

-- DropTable
DROP TABLE "User";

-- Remove the confirmation marker, if it was used
DROP TABLE IF EXISTS "_users_migrated_to_auth";
```

Giải thích từng phần:

- **Thứ tự các lệnh `DROP`.** Phải bỏ hai FK (`RoomMember_userId_fkey`, `Message_senderId_fkey`) **trước**, rồi mới `DROP TABLE "RefreshToken"` (nó có FK trỏ `User`), rồi `DROP TABLE "User"`. Đảo thứ tự thì Postgres từ chối vì còn bảng khác tham chiếu.
- **Khối guard (`DO $$ … RAISE EXCEPTION … $$`).** *Nghĩa là gì:* một đoạn PL/pgSQL chạy ngay đầu migration: nếu `"User"` **còn ít nhất một hàng** *và* bảng cờ `_users_migrated_to_auth` **chưa tồn tại** thì ném lỗi, toàn bộ migration bị huỷ. *Vì sao cần:* quên chạy script chép user là lỗi **không thể cứu** sau khi `DROP` đã chạy. *Hoạt động:* `to_regclass('public._users_migrated_to_auth')` trả `NULL` nếu bảng không tồn tại. Postgres chạy cả file migration như **một lệnh nhiều câu = một transaction ngầm**, nên khi guard ném lỗi thì *chưa có gì bị xoá* (Bước 5 kiểm chứng điều này). Trên DB **rỗng** (CI, DB test, máy dev mới) `EXISTS (SELECT 1 FROM "User")` là sai nên guard lặng lẽ đi qua — không ai bị làm phiền.
- **Dòng cuối `DROP TABLE IF EXISTS "_users_migrated_to_auth"`.** Bảng cờ chỉ là "giấy phép dùng một lần"; migration dọn nó để DB về trạng thái sạch, và lần sau không còn cờ cũ nào lọt lại.

#### ⚠ Lỗi hay gặp: migration `DROP` không có chốt chặn — chỉ có một dòng chú thích

- **Triệu chứng.** Không có triệu chứng ngay — đó chính là nguy hiểm. Bản đầu của migration này (plan cũ, commit `4f97c6e`) chỉ có bốn lệnh `DROP` và hai dòng chú thích "chạy script chuyển user *trước* khi áp migration". Ai chạy `prisma migrate deploy` trên DB có dữ liệu mà quên script thì `User`/`RefreshToken` biến mất **âm thầm và vĩnh viễn**: không lỗi, không cảnh báo, test xanh. Lỗi chỉ hiện khi không ai đăng nhập được nữa.
- **Nguyên nhân gốc.** Migration là bước **tự động** (`migrate deploy` chạy mọi migration chưa áp, thường trong pipeline deploy) còn "phải chạy script trước" là bước **thủ công** chỉ nằm trong chú thích. Chú thích không chặn được ai. Review toàn nhánh (commit `335796e`, ghi chú P4-R12 trong ledger) chỉ ra khoảng trống này.
- **Các phương án.**
  - **A. Chỉ giữ chú thích** (bản đầu): không tốn gì, nhưng không có gì ngăn sai sót.
  - **B. Guard trong chính migration + bảng cờ do người vận hành tạo** (đã chọn): không thể áp nhầm; cần một bước thủ công có chủ đích (`CREATE TABLE …`).
  - **C. Guard tự kiểm số user ở `auth_db`:** lý tưởng nhất, nhưng Postgres **không truy vấn được database khác** (không có `USE db` như MySQL; muốn phải cài `dblink`/`postgres_fdw`, thêm phụ thuộc và quyền) — loại.
  - **D. Không đưa lệnh `DROP` vào chuỗi migration**, để người vận hành chạy tay: an toàn, nhưng DB test/CI/dev mới sẽ không bao giờ có schema đúng, và "tay" lại là quy trình dễ quên.
  - **E. Hai bước phát hành (expand/contract):** phát hành mã không còn đọc `User` trước, vài ngày sau mới phát hành migration drop. Đúng bài bản cho production lớn; ở đây thừa vì mã và migration đi cùng một lần chuyển.
- **Chọn gì & vì sao.** **B.** Nó biến "nhớ chạy script" thành "migration từ chối chạy cho tới khi bạn *nói rõ* đã chạy", mà không làm phiền DB rỗng. Đánh đổi chấp nhận: cờ chỉ là *lời khai* của người vận hành — guard không kiểm chứng được `auth_db` thật sự đã đủ dữ liệu (đó là việc của bước đối soát trong script, Task 4).
- **Cách sửa.** Khối `DO $$ … $$` và dòng `DROP TABLE IF EXISTS "_users_migrated_to_auth"` trong file migration ở trên.
- **Cách kiểm chứng.** Bước 5 (diễn tập trên DB tạm có dữ liệu): migration bị từ chối khi chưa có cờ, và chạy thành công, dữ liệu chat còn nguyên, sau khi đã chép user + tạo cờ.

### Bước 3 — Sửa helper và các spec (GREEN, phần mã)

`cleanDatabase` thôi xoá `refreshToken` và `user`:

**Ghi đè file** `test/db-cleanup.ts`:

```typescript file=test/db-cleanup.ts
import { PrismaService } from '../src/prisma/prisma.service';

export async function cleanDatabase(prisma: PrismaService): Promise<void> {
  await prisma.message.deleteMany();
  await prisma.roomMember.deleteMany();
  await prisma.room.deleteMany();
}
```

Các spec từng tạo user bằng `prisma.user.create(...)` (cần vì FK). Giờ `userId` chỉ là chuỗi, nên `createUser` chỉ cần *sinh một UUID* — không đụng DB. Cùng một mẫu sửa ở năm file:

**Sửa file** `src/rooms/rooms.service.spec.ts`:

```edit file=src/rooms/rooms.service.spec.ts
<<<<<<< SEARCH
import { Test } from '@nestjs/testing';
import { ForbiddenException, NotFoundException } from '@nestjs/common';
import { RoomsService } from './rooms.service';
=======
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { ForbiddenException, NotFoundException } from '@nestjs/common';
import { RoomsService } from './rooms.service';
>>>>>>> REPLACE
<<<<<<< SEARCH
  });

  async function createUser(email: string) {
    return prisma.user.create({
      data: { email, passwordHash: 'x', displayName: email },
    });
  }

  describe('createRoom', () => {
=======
  });

  async function createUser(email: string) {
    return { id: randomUUID(), email, displayName: email };
  }

  describe('createRoom', () => {
>>>>>>> REPLACE
```

**Sửa file** `src/realtime/events.gateway.spec.ts`:

```edit file=src/realtime/events.gateway.spec.ts
<<<<<<< SEARCH
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
=======
import { randomUUID } from 'crypto';
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { AddressInfo } from 'net';
>>>>>>> REPLACE
<<<<<<< SEARCH
  });

  async function createUser(email: string) {
    return prisma.user.create({ data: { email, passwordHash: 'x', displayName: email } });
  }

  function connectWithTicket(ticket: string): Promise<ClientSocket> {
=======
  });

  async function createUser(email: string) {
    return { id: randomUUID(), email, displayName: email };
  }

  function connectWithTicket(ticket: string): Promise<ClientSocket> {
>>>>>>> REPLACE
```

**Sửa file** `src/realtime/multi-instance.spec.ts`:

```edit file=src/realtime/multi-instance.spec.ts
<<<<<<< SEARCH
import { Socket as ClientSocket } from 'socket.io-client';
import { createInstance, TestInstance } from '../../test/instance';
import { cleanDatabase } from '../../test/db-cleanup';
=======
import { randomUUID } from 'crypto';
import { Socket as ClientSocket } from 'socket.io-client';
import { createInstance, TestInstance } from '../../test/instance';
import { cleanDatabase } from '../../test/db-cleanup';
>>>>>>> REPLACE
<<<<<<< SEARCH
  });

  async function createUser(email: string) {
    return prisma.user.create({ data: { email, passwordHash: 'x', displayName: email } });
  }

  async function connectTo(instance: TestInstance, userId: string): Promise<ClientSocket> {
=======
  });

  async function createUser(email: string) {
    return { id: randomUUID(), email, displayName: email };
  }

  async function connectTo(instance: TestInstance, userId: string): Promise<ClientSocket> {
>>>>>>> REPLACE
```

**Sửa file** `src/realtime/presence.lifecycle.spec.ts`:

```edit file=src/realtime/presence.lifecycle.spec.ts
<<<<<<< SEARCH
import { Socket as ClientSocket } from 'socket.io-client';
import { createInstance, TestInstance } from '../../test/instance';
import { cleanDatabase } from '../../test/db-cleanup';
=======
import { randomUUID } from 'crypto';
import { Socket as ClientSocket } from 'socket.io-client';
import { createInstance, TestInstance } from '../../test/instance';
import { cleanDatabase } from '../../test/db-cleanup';
>>>>>>> REPLACE
<<<<<<< SEARCH
  }

  async function createUser(email: string) {
    return prisma.user.create({ data: { email, passwordHash: 'x', displayName: email } });
  }

  beforeAll(async () => {
=======
  }

  async function createUser(email: string) {
    return { id: randomUUID(), email, displayName: email };
  }

  beforeAll(async () => {
>>>>>>> REPLACE
```

`presence.controller.spec.ts` ở Task 6 còn tạo một hàng `User` "chỉ để thoả FK" — giờ bỏ hẳn (và `_email` có dấu gạch dưới vì không còn dùng):

**Sửa file** `src/realtime/presence.controller.spec.ts`:

```edit file=src/realtime/presence.controller.spec.ts
<<<<<<< SEARCH
import { Socket as ClientSocket } from 'socket.io-client';
import { createInstance, TestInstance } from '../../test/instance';
import { cleanDatabase } from '../../test/db-cleanup';
=======
import { randomUUID } from 'crypto';
import { Socket as ClientSocket } from 'socket.io-client';
import { createInstance, TestInstance } from '../../test/instance';
import { cleanDatabase } from '../../test/db-cleanup';
>>>>>>> REPLACE
<<<<<<< SEARCH
    sockets.forEach((s) => s.disconnect());
  });

  async function registerUser(email: string) {
    // Users no longer live in this service: only a user row for the FK (dropped in Task 7) and a signed token.
    const user = await prisma.user.create({
      data: { email, passwordHash: 'x', displayName: email },
    });
    return { id: user.id, accessToken: signToken(user.id) };
  }

  async function goOnline(userId: string) {
=======
    sockets.forEach((s) => s.disconnect());
  });

  async function registerUser(_email: string) {
    const id = randomUUID();
    return { id, accessToken: signToken(id) };
  }

  async function goOnline(userId: string) {
>>>>>>> REPLACE
```

- **Vì sao đáng tin?** Số test **không đổi** so với cuối Task 6: đây là refactor chứ không phải bỏ test. Hành vi được kiểm vẫn như cũ (đa instance, presence, gateway, rooms); chỉ *cách dựng dữ liệu* nhẹ hơn.
- **Vì sao `randomUUID()`?** `User.id` do `@default(uuid())` sinh; dùng cùng định dạng để các test (ví dụ kiểm `senderId`) không phụ thuộc vào kiểu id.

### Bước 4 — Áp migration lên DB test và chạy toàn bộ test

DB `chat_test` đang ở trạng thái cuối Task 6 (còn bảng `User`, và có thể còn dòng dữ liệu thừa do test trước để lại). `migrate reset` xoá sạch rồi áp lại **toàn bộ** chuỗi migration từ đầu — vừa bảo đảm guard thấy `User` rỗng, vừa chứng minh chuỗi migration chạy được từ DB trắng:

```bash run match="Database reset successful|already in sync|migrations? applied" timeout=300
npx dotenv -e .env.test -- prisma migrate reset --force --skip-seed --skip-generate
npx prisma generate
npx tsc --noEmit
```

```bash run match="Tests:\s+\d+ passed" timeout=900
npx jest
npx jest
```

Chạy **hai lần liên tiếp** (xanh cả hai) để loại trừ test phụ thuộc thứ tự/dữ liệu dư từ lần trước.

#### ⚠ Lỗi hay gặp: áp migration lên DB test còn dữ liệu cũ ⇒ guard từ chối (`Refusing to drop "User"`)

- **Triệu chứng.** Chạy `npm run prisma:migrate:test` (tức `prisma migrate deploy` trên `chat_test`) ngay sau Task 6 báo `Error: P3018 … Database error: ERROR: Refusing to drop "User": it still has rows…`, và chạy lại thì báo `Error: P3009 … migrate found failed migrations in the target database`. *(Chỉ xảy ra nếu lần chạy test cuối còn để lại hàng `User`; có hay không phụ thuộc spec nào chạy cuối.)*
- **Nguyên nhân gốc.** `cleanDatabase` xoá dữ liệu **trước** mỗi test, không phải **sau**: spec nào chạy cuối cùng để lại dữ liệu của test cuối. Guard (đúng ý nghĩa của nó) coi đó là "user thật chưa chép". Khi thất bại, Prisma ghi migration vào bảng `_prisma_migrations` với trạng thái *failed* và **từ chối mọi migration sau đó** (P3009) cho tới khi bạn xử lý.
- **Các phương án.**
  - **A. `migrate reset` cho DB test** (đã chọn): DB test là dữ liệu bỏ đi; reset đơn giản, tất định, và kiểm cả chuỗi migration từ đầu.
  - **B. `TRUNCATE "User","RefreshToken" CASCADE` bằng tay rồi `migrate deploy`:** nhanh hơn nhưng phải nhớ liệt kê đúng bảng.
  - **C. Tạo bảng cờ trên DB test để qua guard:** thắng được guard nhưng tập thói quen *bỏ qua* chốt chặn — tệ nhất.
- **Chọn gì & vì sao.** **A** — vì chỉ DB dùng bỏ đi mới được phép xoá thế này; với DB có dữ liệu thật thì **không bao giờ** dùng `reset` (xem diễn tập Bước 5).
- **Cách sửa.** Lệnh `migrate reset` ở Bước 4. Nếu bạn đã lỡ dính P3009 trên DB test: `reset` cũng xử lý được; trên DB có dữ liệu phải dùng `prisma migrate resolve` (Bước 5).
- **Cách kiểm chứng.** Bước 4 xanh hai lượt; Bước 5 tái hiện đúng lỗi này có chủ đích.

### Bước 5 — Diễn tập cutover trên DB tạm (kiểm chứng guard và quy trình thật)

Test đơn vị không chạm được câu hỏi quan trọng nhất của task này: *"trên một DB có dữ liệu thật, quy trình có đúng không?"*. Ta diễn tập trên hai database tạm (`chat_rehearsal` giả làm chat DB cũ **có dữ liệu**, `auth_rehearsal` làm `auth_db` mới), rồi xoá chúng.

> **Đường Docker:** đổi `PG` thành `postgresql://postgres:postgres@localhost:5434` (container `postgres-dev` của chat-service); các lệnh còn lại giữ nguyên. Replay chạy đường native (cổng 5432).

**5a. Dựng "chat DB cũ" có dữ liệu.** Để có DB ở trạng thái *trước* migration drop, ta chép thư mục `prisma/` ra chỗ tạm **bỏ migration drop đi**, áp phần còn lại, rồi chèn một user có token, một phòng, một tin nhắn (để kiểm khi drop xong thì dữ liệu chat còn nguyên):

```bash run match="legacy chat DB ready" timeout=300
set -e
PG=postgresql://postgres:postgres@localhost:5432
RH=/tmp/phase4-rehearsal
rm -rf "$RH" && mkdir -p "$RH"
cp -r prisma "$RH/prisma"
rm -rf "$RH/prisma/migrations/20261105000000_drop_user_tables_and_fks"
psql "$PG/postgres" -q \
  -c 'DROP DATABASE IF EXISTS chat_rehearsal WITH (FORCE)' \
  -c 'DROP DATABASE IF EXISTS auth_rehearsal WITH (FORCE)' \
  -c 'CREATE DATABASE chat_rehearsal' \
  -c 'CREATE DATABASE auth_rehearsal'
DATABASE_URL="$PG/chat_rehearsal" npx prisma migrate deploy --schema "$RH/prisma/schema.prisma" >/dev/null
psql "$PG/chat_rehearsal" -q \
  -c "INSERT INTO \"User\"(id,email,\"passwordHash\",\"displayName\") VALUES ('11111111-1111-1111-1111-111111111111','old-user@example.com','not-a-real-hash','Old User')" \
  -c "INSERT INTO \"RefreshToken\"(id,\"userId\",\"tokenHash\",\"expiresAt\") VALUES ('rt-1','11111111-1111-1111-1111-111111111111','hash-1',now()+interval '1 day')" \
  -c "INSERT INTO \"Room\"(id,name,\"createdBy\") VALUES ('room-1','general','11111111-1111-1111-1111-111111111111')" \
  -c "INSERT INTO \"RoomMember\"(\"roomId\",\"userId\") VALUES ('room-1','11111111-1111-1111-1111-111111111111')" \
  -c "INSERT INTO \"Message\"(id,\"roomId\",\"senderId\",content) VALUES ('msg-1','room-1','11111111-1111-1111-1111-111111111111','hello')"
echo "legacy chat DB ready"
```

**5b. Áp migration thật khi chưa chép user ⇒ phải bị từ chối.** Đây là kịch bản "quên script" mà guard sinh ra để chặn:

```bash run expect=fail match="Refusing to drop" timeout=300
PG=postgresql://postgres:postgres@localhost:5432
DATABASE_URL="$PG/chat_rehearsal" npx prisma migrate deploy
```

Output có `Error: P3018` kèm đúng câu `Refusing to drop "User": it still has rows…`. Rồi kiểm hai điều: **chưa có gì bị xoá** (transaction ngầm đã cuộn lại), và Prisma từ chối mọi lần chạy kế tiếp cho tới khi bạn xử lý (`P3009`):

```bash run expect=fail match="P3009" timeout=300
PG=postgresql://postgres:postgres@localhost:5432
test "$(psql "$PG/chat_rehearsal" -Atc 'select count(*) from "User"')" = 1
DATABASE_URL="$PG/chat_rehearsal" npx prisma migrate deploy
```

#### ⚠ Lỗi hay gặp: sau khi guard từ chối, `migrate deploy` kẹt ở `P3009`

- **Triệu chứng.** Bạn làm đúng theo thông báo của guard (chép user, tạo bảng cờ) nhưng `prisma migrate deploy` vẫn báo `Error: P3009: migrate found failed migrations in the target database, new migrations will not be applied … The 20261105000000_drop_user_tables_and_fks migration started at … failed`.
- **Nguyên nhân gốc.** Prisma ghi lần chạy thất bại vào `_prisma_migrations` (cột `finished_at` rỗng, `rolled_back_at` rỗng). Với Prisma, một migration "đang dở" là tình huống nguy hiểm nên nó **không tự thử lại** — bắt người vận hành xác nhận rằng trạng thái DB đã ổn. Ở đây ta *biết* nó ổn (guard huỷ trước khi xoá gì).
- **Các phương án.**
  - **A. `prisma migrate resolve --rolled-back <tên-migration>`** (đã chọn): đánh dấu "lần đó đã được cuộn lại, cho phép thử lại". Chỉ sửa bảng `_prisma_migrations`, không đụng dữ liệu.
  - **B. Sửa/xoá dòng trong `_prisma_migrations` bằng SQL tay:** cùng kết quả nhưng dễ gõ nhầm và bỏ qua kiểm tra của Prisma.
  - **C. `prisma migrate reset`:** xoá **toàn bộ dữ liệu** — chỉ chấp nhận ở DB dev/test, tuyệt đối không ở DB có dữ liệu thật (mất chính thứ ta đang cố bảo vệ).
- **Chọn gì & vì sao.** **A**: an toàn nhất, đúng công cụ Prisma dành cho việc này; chỉ dùng **sau khi** bạn đã chắc nguyên nhân thất bại được giải quyết (nếu migration hỏng *giữa chừng* trên DB không có transaction bao quanh, phải kiểm trạng thái DB trước).
- **Cách sửa.** Lệnh `migrate resolve` ở Bước 5c.
- **Cách kiểm chứng.** Sau `resolve`, `migrate deploy` ở 5c chạy thành công.

**5c. Quy trình đúng: chép user → tạo cờ → áp migration.** `resolve` trước (xoá trạng thái failed), rồi chạy script của Task 4 bằng `ts-node` (đây chính là lần dùng thật đầu tiên của nó), tạo bảng cờ, áp migration:

```bash run match="cutover rehearsal ok" timeout=600
set -e
PG=postgresql://postgres:postgres@localhost:5432
export DATABASE_URL="$PG/chat_rehearsal"
npx prisma migrate resolve --rolled-back 20261105000000_drop_user_tables_and_fks >/dev/null

# 1) copy users into auth_db (the script reads SOURCE_DATABASE_URL, writes DATABASE_URL)
(cd auth-service \
  && DATABASE_URL="$PG/auth_rehearsal" npx prisma migrate deploy >/dev/null \
  && SOURCE_DATABASE_URL="$PG/chat_rehearsal" DATABASE_URL="$PG/auth_rehearsal" \
     npx ts-node scripts/migrate-users-from-chat.ts)
test "$(psql "$PG/auth_rehearsal" -Atc "select id from \"User\"")" = "11111111-1111-1111-1111-111111111111"

# 2) operator confirmation marker, 3) apply the destructive migration
psql "$PG/chat_rehearsal" -q -c 'CREATE TABLE _users_migrated_to_auth (confirmed_at timestamptz DEFAULT now())'
npx prisma migrate deploy >/dev/null

# 4) outcome: user tables and marker gone, chat data intact (no FK, ids are plain strings)
test "$(psql "$PG/chat_rehearsal" -Atc "select to_regclass('\"User\"') is null and to_regclass('\"RefreshToken\"') is null and to_regclass('_users_migrated_to_auth') is null")" = "t"
test "$(psql "$PG/chat_rehearsal" -Atc "select \"senderId\" from \"Message\" where id='msg-1'")" = "11111111-1111-1111-1111-111111111111"
echo "cutover rehearsal ok"
```

Chuỗi này chứng minh cùng lúc: script Task 4 chạy thật trên DB có dữ liệu (`Migrated 1 users and 1 refresh tokens`), `id` được giữ nguyên, guard cho đi khi có cờ, bảng `User`/`RefreshToken`/cờ biến mất, và tin nhắn vẫn trỏ về đúng `senderId` dù FK không còn.

**5d. Dọn dẹp** (hai DB tạm và thư mục tạm; không để rác):

```bash run
PG=postgresql://postgres:postgres@localhost:5432
psql "$PG/postgres" -q -c 'DROP DATABASE IF EXISTS chat_rehearsal WITH (FORCE)' -c 'DROP DATABASE IF EXISTS auth_rehearsal WITH (FORCE)'
rm -rf /tmp/phase4-rehearsal
```

### Bước 6 — Commit

```bash run
git add -A && git commit -qm "feat: drop User/RefreshToken and cross-service FKs from the chat database"
```

---

## Task 8: BFF `web/` gọi đúng hai backend — kể cả middleware

**Mục tiêu.** Next.js BFF (`web/`) gọi **auth-service** (`AUTH_URL`) cho đăng ký / đăng nhập / làm mới token, và **chat-service** (`NEST_URL`) cho mọi thứ còn lại, kể cả `POST /ws-ticket` mới. **Vì sao ở lúc này:** Task 6 đã *gỡ* `/auth/*` khỏi chat-service, nên từ thời điểm đó `web/` đang gọi vào những địa chỉ không còn tồn tại. Đây là đầu mối cuối của việc cắt chuyển. `web/` không có test tự động (BFF được miễn TDD từ Phase 2), nên task này **tự kiểm bằng chạy ba process thật** — lý do nằm ở hộp lỗi bên dưới.

**File:** Tạo `web/lib/auth.ts`. Sửa `web/app/api/{login,register,ws-ticket}/route.ts`, `web/lib/nest-fetch.ts`, `web/middleware.ts`.

**Hợp đồng tạo ra:**
- `AUTH_URL = process.env.AUTH_URL ?? 'http://localhost:3010'`.

| Lời gọi từ `web/` | Đích sau Phase 4 |
|---|---|
| `POST /api/register`, `POST /api/login` | `{AUTH_URL}/auth/register`, `{AUTH_URL}/auth/login` |
| làm mới token trong `nest-fetch.ts` (khi gọi chat-service bị 401) | `{AUTH_URL}/auth/refresh` |
| làm mới token trong `middleware.ts` (trước khi render `/chat`) | `{AUTH_URL}/auth/refresh` |
| `GET /api/ws-ticket` | `{NEST_URL}/ws-ticket` |
| rooms, messages, presence | `{NEST_URL}/…` (không đổi) |

Đây là **thay đổi phá vỡ API công khai** của chat-service (`/auth/*` đổi sang cổng khác, `/auth/ws-ticket` thành `/ws-ticket`); chấp nhận được vì `web/` là client duy nhất và được sửa cùng phase.

### Bước 1 — Thấy lỗi bằng ba process thật (RED)

`tsc` và `next build` không phát hiện được lời gọi *sai đích* (địa chỉ chỉ là chuỗi). Cách duy nhất để chắc là chạy thật. Ta dựng một **kịch bản kiểm** nhỏ, đặt ở `/tmp` (không thuộc repo): bật auth-service, chat-service, và `next dev` của `web/`; đăng ký một user ở auth-service; rồi mở `/chat` bằng một **access token hỏng nhưng refresh token hợp lệ** — đúng tình huống người dùng quay lại sau khi access token (15 phút) đã hết hạn. Kỳ vọng: middleware tự làm mới token và trang `/chat` render được (200, kèm `Set-Cookie` token mới).

```bash run
cat > /tmp/phase4-bff-check.sh <<'EOF'
#!/usr/bin/env bash
# usage: phase4-bff-check.sh <repo-root>
# Boots auth-service (3010), chat-service (3000) and the Next dev server (3001) on the TEST databases,
# then opens /chat with a broken access token + a valid refresh token.
set -euo pipefail
cd "$1"
for port in 3000 3001 3010; do
  if curl -s -o /dev/null --max-time 2 "http://localhost:$port/"; then echo "PORT $port IS BUSY - stop the process using it first"; exit 3; fi
done
set -a; . ./.env.test; set +a
CHAT_DB="$DATABASE_URL"; unset DATABASE_URL
(cd auth-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >/dev/null)
AUTH_DB="$(grep '^DATABASE_URL=' auth-service/.env.test | cut -d'"' -f2)"
KEY="$(./scripts/gen-jwt-keys.sh | cut -d'"' -f2)"
npm run build >/dev/null
(cd auth-service && npm run build >/dev/null)

pidfiles=()
cleanup() {
  for f in "${pidfiles[@]:-}"; do
    [ -s "$f" ] || continue
    p="$(cat "$f")"
    kill -TERM -- "-$p" 2>/dev/null || kill -TERM "$p" 2>/dev/null || true   # whole process group
  done
  wait 2>/dev/null || true
  rm -f "${pidfiles[@]:-}"
}
trap cleanup EXIT
# Each service runs in its own session/process group; its leader writes its own PID to a file,
# so the trap can kill the whole group (next dev forks children).
start() {
  local f; f="$(mktemp)"; pidfiles+=("$f")
  setsid bash -c 'echo $$ > "$0"; exec "$@"' "$f" "$@" >>/tmp/phase4-bff.log 2>&1 &
}

: > /tmp/phase4-bff.log
PORT=3010 DATABASE_URL="$AUTH_DB" JWT_PRIVATE_KEY="$KEY" start node auth-service/dist/main.js
PORT=3000 DATABASE_URL="$CHAT_DB" AUTH_JWKS_URL="http://localhost:3010/.well-known/jwks.json" start node dist/main.js
NEXT_TELEMETRY_DISABLED=1 start bash -c 'cd web && exec npx next dev -p 3001'

for url in localhost:3010/.well-known/jwks.json localhost:3000/rooms localhost:3001/login; do
  ready=
  for _ in $(seq 1 90); do
    if curl -s -o /dev/null --max-time 5 "http://$url"; then ready=1; break; fi
    sleep 1
  done
  if [ -z "$ready" ]; then echo "NOT READY: $url"; tail -20 /tmp/phase4-bff.log; exit 2; fi
done

EMAIL="bff-$(date +%s)@example.com"
TOKENS="$(curl -s -X POST localhost:3010/auth/register -H 'Content-Type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"password123\",\"displayName\":\"Bff\"}")"
REFRESH="$(printf '%s' "$TOKENS" | node -pe 'JSON.parse(require("fs").readFileSync(0)).refreshToken')"

curl -s -i --max-time 120 -o /tmp/phase4-bff.out localhost:3001/chat \
  -H "Cookie: access_token=broken; refresh_token=$REFRESH" || true
STATUS="$(head -1 /tmp/phase4-bff.out 2>/dev/null | tr -d '\r')"
if echo "$STATUS" | grep -q ' 200' && grep -qi '^set-cookie: access_token=' /tmp/phase4-bff.out; then
  echo "BFF_REFRESH=ok ($STATUS)"
else
  echo "BFF_REFRESH=redirected-to-login ($STATUS)"
  exit 1
fi
EOF
chmod +x /tmp/phase4-bff-check.sh
echo "helper written"
```

Hai việc kịch bản làm mà bạn cần hiểu. (1) Mỗi process nền chạy dưới `setsid` — một **nhóm tiến trình riêng** — và tự ghi PID của mình vào một file; `trap … EXIT` đọc PID đó rồi `kill -- -PID` để tắt **cả nhóm**, vì `next dev` đẻ thêm tiến trình con (`next-server`) và chỉ tắt tiến trình cha thì cổng 3001 vẫn bị giữ. (2) Nó **chờ từng cổng sẵn sàng** bằng vòng lặp thăm dò thay vì `sleep` cố định.

Chạy nó **trước khi sửa `web/`**. Lúc này `web/middleware.ts` vẫn gọi `NEST_URL/auth/refresh` — địa chỉ chat-service không còn:

```bash run expect=fail match="BFF_REFRESH=redirected-to-login \(HTTP/1.1 307" timeout=600
/tmp/phase4-bff-check.sh "$PWD"
```

**Vì sao đỏ, và đỏ đúng lý do?** Middleware thấy access token hỏng, gửi `POST {NEST_URL}/auth/refresh` tới chat-service → `404` (Task 6 đã xoá route) → middleware coi như refresh thất bại và "để trang tự redirect"; trang `/chat` gọi chat-service với token hỏng → 401 → `redirect('/login')` → HTTP `307`. Người dùng thật cũng thấy đúng như vậy: **quay lại sau 15 phút là bị đá ra trang đăng nhập** dù refresh token còn hạn 7 ngày.

### Bước 2 — Trỏ `web/` vào hai backend (GREEN, phần dễ)

`AUTH_URL` — một hằng số, đọc từ biến môi trường, có mặc định cho máy dev:

**Tạo file** `web/lib/auth.ts`:

```typescript file=web/lib/auth.ts
export const AUTH_URL = process.env.AUTH_URL ?? 'http://localhost:3010';
```

Đăng ký / đăng nhập đổi từ `NEST_URL` sang `AUTH_URL` (phần còn lại của hai file giữ nguyên):

**Sửa file** `web/app/api/login/route.ts`:

```edit file=web/app/api/login/route.ts
<<<<<<< SEARCH
import { NextRequest, NextResponse } from 'next/server';
import { NEST_URL } from '../../../lib/nest';

export async function POST(request: NextRequest) {
  const body = await request.json();
  const nestResponse = await fetch(`${NEST_URL}/auth/login`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
=======
import { NextRequest, NextResponse } from 'next/server';
import { AUTH_URL } from '../../../lib/auth';

export async function POST(request: NextRequest) {
  const body = await request.json();
  const nestResponse = await fetch(`${AUTH_URL}/auth/login`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
>>>>>>> REPLACE
```

**Sửa file** `web/app/api/register/route.ts`:

```edit file=web/app/api/register/route.ts
<<<<<<< SEARCH
import { NextRequest, NextResponse } from 'next/server';
import { NEST_URL } from '../../../lib/nest';

export async function POST(request: NextRequest) {
  const body = await request.json();
  const nestResponse = await fetch(`${NEST_URL}/auth/register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
=======
import { NextRequest, NextResponse } from 'next/server';
import { AUTH_URL } from '../../../lib/auth';

export async function POST(request: NextRequest) {
  const body = await request.json();
  const nestResponse = await fetch(`${AUTH_URL}/auth/register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
>>>>>>> REPLACE
```

`nestFetch` — hàm mà mọi route proxy dùng — gọi chat-service bằng `NEST_URL`, nhưng khi bị `401` thì làm mới token ở **auth-service**:

**Sửa file** `web/lib/nest-fetch.ts`:

```edit file=web/lib/nest-fetch.ts
<<<<<<< SEARCH
import { cookies } from 'next/headers';
import { NEST_URL } from './nest';

// nestFetch is only ever called from inside Next.js Route Handlers
// (web/app/api/.../route.ts), where cookies() from next/headers is writable:
=======
import { cookies } from 'next/headers';
import { NEST_URL } from './nest';
import { AUTH_URL } from './auth';

// nestFetch is only ever called from inside Next.js Route Handlers
// (web/app/api/.../route.ts), where cookies() from next/headers is writable:
>>>>>>> REPLACE
<<<<<<< SEARCH
  let response = await doFetch(accessToken);

  if (response.status === 401 && refreshToken) {
    const refreshRes = await fetch(`${NEST_URL}/auth/refresh`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ refreshToken }),
=======
  let response = await doFetch(accessToken);

  if (response.status === 401 && refreshToken) {
    const refreshRes = await fetch(`${AUTH_URL}/auth/refresh`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ refreshToken }),
>>>>>>> REPLACE
```

Ticket WebSocket nay do chat-service cấp ở `/ws-ticket`:

**Sửa file** `web/app/api/ws-ticket/route.ts`:

```edit file=web/app/api/ws-ticket/route.ts
<<<<<<< SEARCH
import { nestFetch } from '../../../lib/nest-fetch';

export async function GET() {
  const nestResponse = await nestFetch('/auth/ws-ticket', { method: 'POST' });
  if (!nestResponse.ok) {
    return NextResponse.json({ error: 'Not authenticated' }, { status: 401 });
  }
=======
import { nestFetch } from '../../../lib/nest-fetch';

export async function GET() {
  const nestResponse = await nestFetch('/ws-ticket', { method: 'POST' });
  if (!nestResponse.ok) {
    return NextResponse.json({ error: 'Not authenticated' }, { status: 401 });
  }
>>>>>>> REPLACE
```

- **Vì sao `nestFetch` vẫn ghi lại cặp token mới vào cookie ngay khi refresh?** (Mã đó có từ Phase 2.) Refresh token là **dùng một lần** (xoay vòng). Nếu không lưu cặp mới, lần gọi kế tiếp sẽ trình lại token cũ đã bị thu hồi → reuse detection (Phase 1) coi là bị đánh cắp và **thu hồi mọi phiên của user**. Việc đổi đích sang auth-service không làm thay đổi ràng buộc này.

### Bước 3 — Sửa cả `middleware.ts`

#### ⚠ Lỗi hay gặp: quên `web/middleware.ts` ⇒ vào `/chat` sau 15 phút bị đá về `/login`

- **Triệu chứng.** Mọi thứ trông ổn: `tsc` sạch, `next build` thành công, đăng ký/đăng nhập/gửi tin hoạt động. Nhưng sau khi access token hết hạn (15 phút) mà refresh token vẫn còn, **tải lại `/chat` đưa người dùng về `/login`**. Trong kịch bản Bước 1 là `BFF_REFRESH=redirected-to-login (HTTP/1.1 307 …)`. Lệnh kiểm "không còn gọi `/auth` của chat-service" trong plan cũ (`grep -rn "NEST_URL}/auth" web/app web/lib`) cũng **báo sạch** nên không ai nghi ngờ.
- **Nguyên nhân gốc.** `web/` có **hai nơi** làm mới token: `lib/nest-fetch.ts` (dùng trong các Route Handler) và `middleware.ts` (chạy *trước* khi Server Component `app/chat/page.tsx` render, vì Server Component không ghi được cookie). Plan cũ chỉ liệt kê `nest-fetch.ts`. `middleware.ts` nằm ở **gốc `web/`**, không thuộc `web/app` hay `web/lib` nên lệnh `grep` kiểm tra cũng không quét tới. Đây là lỗi mà **review toàn nhánh bắt được** (commit `335796e`, ghi chú P4-R12/R13 trong ledger), sau đó được kiểm lại bằng chạy ba process thật. Lệnh `tsc` không bắt được vì URL chỉ là chuỗi.
- **Các phương án.**
  - **A. Đổi middleware sang `AUTH_URL`** (đã chọn): cùng cách `nest-fetch.ts` làm; mỗi lời gọi đi đúng chủ sở hữu.
  - **B. Giữ một route `/auth/refresh` ở chat-service chuyển tiếp sang auth-service:** web không phải sửa, nhưng chat-service lại biết về auth — phá chính ranh giới mà phase này dựng lên, và thêm một hop mạng cho mỗi lần refresh.
  - **C. Bỏ việc refresh trong middleware**, để trang tự redirect `/login`: mất tính năng "đừng bắt đăng nhập lại mỗi 15 phút".
  - **D. Chờ Phase 5 (gateway) hợp nhất mọi lời gọi:** không sửa gì bây giờ, nhưng để `web/` hỏng đến lúc đó — không chấp nhận được trong một phase tự nhận là hoàn chỉnh.
- **Chọn gì & vì sao.** **A.** Nhỏ nhất, đúng ranh giới. Bài học rộng hơn: khi *đổi đích* một lời gọi, hãy tìm **mọi** chỗ gọi nó (`grep` toàn `web/`, không chỉ hai thư mục quen thuộc), và đừng coi `tsc`/`build` là bằng chứng cho lỗi *định tuyến*.
- **Cách sửa.**

**Sửa file** `web/middleware.ts`:

```edit file=web/middleware.ts
<<<<<<< SEARCH
import { NextRequest, NextResponse } from 'next/server';
import { NEST_URL } from './lib/nest';

// Protects routes that render via a Server Component reading cookies()
// directly (e.g. app/chat/page.tsx). Server Components cannot write cookies
=======
import { NextRequest, NextResponse } from 'next/server';
import { AUTH_URL } from './lib/auth';

// Protects routes that render via a Server Component reading cookies()
// directly (e.g. app/chat/page.tsx). Server Components cannot write cookies
>>>>>>> REPLACE
<<<<<<< SEARCH
    return NextResponse.next();
  }

  const refreshRes = await fetch(`${NEST_URL}/auth/refresh`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ refreshToken }),
=======
    return NextResponse.next();
  }

  const refreshRes = await fetch(`${AUTH_URL}/auth/refresh`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ refreshToken }),
>>>>>>> REPLACE
```

- **Cách kiểm chứng.** Chạy lại kịch bản Bước 1 (xem Bước 4): từ đỏ `redirected-to-login` thành `BFF_REFRESH=ok`.

### Bước 4 — Kiểm chứng (GREEN)

Kiểu và build của `web/`, rồi bảo đảm **toàn bộ** `web/` (kể cả `middleware.ts`) không còn gọi `/auth/*` vào chat-service:

```bash run timeout=600
(cd web && npx tsc --noEmit && npm run build)
if grep -rn 'NEST_URL}/auth' web/app web/lib web/middleware.ts; then
  echo "leftover chat-service auth calls"; exit 1
fi
echo "no leftover chat-service auth calls"
```

Rồi chạy lại kịch bản ba process — lần này **phải xanh**:

```bash run match="BFF_REFRESH=ok" timeout=600
/tmp/phase4-bff-check.sh "$PWD"
```

Kịch bản tự dọn bằng `trap`; kiểm cả ba cổng đã được trả và xoá file tạm:

```bash run
for p in 3000 3001 3010; do
  if curl -s -o /dev/null --max-time 2 "http://localhost:$p/"; then echo "port $p still in use"; exit 1; fi
done
rm -f /tmp/phase4-bff-check.sh /tmp/phase4-bff.log /tmp/phase4-bff.out
echo "ports 3000/3001/3010 free"
```

### Bước 5 — Commit

```bash run
git add -A && git commit -qm "feat(web): call auth-service for register/login/refresh and chat-service for ws-ticket"
```

> **Lưu ý về lịch sử git.** Trong lịch sử thật, việc sửa `middleware.ts` nằm ở commit *cuối phase* (`335796e`, cùng guard migration và snapshot) vì review mới phát hiện. Plan này đặt nó ngay trong Task 8 để mọi task đều "làm đúng ngay từ đầu" — bạn không cần cố ý làm sai rồi sửa.

---

## Task 9: Smoke test hai process thật

**Mục tiêu.** Một script chạy **auth-service (cổng 3010) và chat-service (cổng 3000) như hai process thật**, đi hết luồng người dùng đầu-cuối bằng HTTP/WebSocket thật. **Vì sao ở lúc này:** các test tích hợp (Task 2–7) kiểm từng mảnh; riêng JwksService còn được kiểm bằng *server JWKS giả* (Task 5). Chưa có gì chứng minh "auth-service **thật** phát token, chat-service **thật** chấp nhận nó qua mạng". Đây là khoảng trống cuối cùng — và là nơi lộ ra các lỗi cấu hình (sai cổng, thiếu biến môi trường) mà test đơn vị không thấy.

**File:** Tạo `scripts/smoke-phase4.sh`.

**Hợp đồng tạo ra:** `./scripts/smoke-phase4.sh` thoát mã `0` và in sáu dòng `ok …` khi hệ thống đúng; in `FAIL …` và thoát `1` khi sai. Script tự tắt hai process khi xong.

### Bước 1 — Viết script

```
chat-service từ chối request không có token (401)
→ đăng ký ở auth-service → nhận access token (RS256)
→ chat-service CHẤP NHẬN token đó (200)      ← bằng chứng JWKS hoạt động qua mạng thật
→ tạo phòng ở chat-service
→ xin ws-ticket → mở WebSocket bằng ticket
→ auth-service GET /auth/me (200)
```

**Tạo file** `scripts/smoke-phase4.sh`:

```bash file=scripts/smoke-phase4.sh exec
#!/usr/bin/env bash
# Boots auth-service (3010) and chat-service (3000) as real processes against the test
# databases and walks the whole flow. Requires: ./scripts/test-infra.sh, both projects built.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

set -a; . ./.env.test; set +a
CHAT_DB="$DATABASE_URL"
unset DATABASE_URL
(cd auth-service && set -a && . ./.env.test && set +a && npx prisma migrate deploy >/dev/null)

AUTH_DB="$(grep '^DATABASE_URL=' auth-service/.env.test | cut -d'"' -f2)"
KEY="$(./scripts/gen-jwt-keys.sh | cut -d'"' -f2)"
FAIL=0
pids=()
cleanup() { for p in "${pids[@]:-}"; do kill -TERM "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

PORT=3010 DATABASE_URL="$AUTH_DB" JWT_PRIVATE_KEY="$KEY" node auth-service/dist/main.js >/tmp/smoke-auth.log 2>&1 &
pids+=($!)
PORT=3000 DATABASE_URL="$CHAT_DB" AUTH_JWKS_URL="http://localhost:3010/.well-known/jwks.json" node dist/main.js >/tmp/smoke-chat.log 2>&1 &
pids+=($!)
sleep 6

check() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1 (expected $2, got $3)"; FAIL=1; fi; }
EMAIL="smoke-$(date +%s)@example.com"

code=$(curl -s -o /dev/null -w '%{http_code}' localhost:3000/rooms)
check "chat rejects anonymous" 401 "$code"

TOKENS=$(curl -s -X POST localhost:3010/auth/register -H 'Content-Type: application/json' \
  -d "{\"email\":\"$EMAIL\",\"password\":\"password123\",\"displayName\":\"Smoke\"}")
ACCESS=$(printf '%s' "$TOKENS" | node -pe 'JSON.parse(require("fs").readFileSync(0)).accessToken')
check "register returns access token" true "$([ -n "$ACCESS" ] && echo true || echo false)"

code=$(curl -s -o /dev/null -w '%{http_code}' localhost:3000/rooms -H "Authorization: Bearer $ACCESS")
check "chat accepts auth-service token (JWKS)" 200 "$code"

ROOM=$(curl -s -X POST localhost:3000/rooms -H "Authorization: Bearer $ACCESS" \
  -H 'Content-Type: application/json' -d '{"name":"smoke"}')
ROOM_ID=$(printf '%s' "$ROOM" | node -pe 'JSON.parse(require("fs").readFileSync(0)).id')
check "create room" true "$([ -n "$ROOM_ID" ] && echo true || echo false)"

TICKET=$(curl -s -X POST localhost:3000/ws-ticket -H "Authorization: Bearer $ACCESS" \
  | node -pe 'JSON.parse(require("fs").readFileSync(0)).ticket')
RESULT=$(node -e '
const { io } = require("socket.io-client");
const s = io("http://localhost:3000", { transports: ["websocket"], auth: { ticket: process.argv[1] }, reconnection: false });
s.on("connect", () => { console.log("connected"); s.disconnect(); });
s.on("connect_error", (e) => { console.log("error:" + e.message); process.exit(0); });
' "$TICKET")
check "websocket connects with ticket" connected "$RESULT"

code=$(curl -s -o /dev/null -w '%{http_code}' localhost:3010/auth/me -H "Authorization: Bearer $ACCESS")
check "auth-service /auth/me" 200 "$code"

exit $FAIL
```

Giải thích các điểm đáng chú ý:

- **Nạp `.env.test` rồi `unset DATABASE_URL`.** Script dùng **database test** (`chat_test`, `auth_test`) để không làm bẩn dữ liệu dev. `DATABASE_URL` của chat-service và của auth-service khác nhau nên script lưu cái của chat vào `CHAT_DB`, bỏ biến chung, rồi truyền từng giá trị *riêng* cho từng process bằng tiền tố `DATABASE_URL=… node …`. Nếu không tách, cả hai process sẽ dùng chung một DB — lỗi rất khó thấy.
- **Sinh key mới mỗi lần chạy** (`gen-jwt-keys.sh`): chứng minh khoá đi từ biến môi trường của auth-service → JWKS → chat-service; không dựa vào file key cố định nào.
- **Chat-service chỉ được cho `AUTH_JWKS_URL`**, không có `JWT_SECRET` hay private key — nó *không thể* ký hay giả được token; nó chỉ chấp nhận được token nếu tải được public key từ auth-service thật.
- **`trap cleanup EXIT`** gửi `SIGTERM` cho cả hai process kể cả khi script lỗi giữa chừng — không để cổng 3000/3010 bị chiếm.
- **`sleep 6` chờ khởi động** là cách đơn giản nhưng mong manh (xem hộp bên dưới và "Giới hạn đã biết").

#### ⚠ Điểm yếu đã biết: smoke test có thể báo `FAIL` ngay dòng đầu vì process chưa kịp lên (hoặc cổng đã bị chiếm)

- **Triệu chứng.** *(Suy luận từ mã và từ ghi chú review — khi replay trên máy này script chưa đỏ lần nào.)* `FAIL chat rejects anonymous (expected 401, got 000)` — mã `000` là `curl` không kết nối được. Hoặc process chết ngay vì `EADDRINUSE: address already in use :::3000` (xem `/tmp/smoke-chat.log`).
- **Nguyên nhân gốc.** (1) Script chỉ `sleep 6` rồi gọi luôn; trên máy chậm hoặc lần đầu (biên dịch lạnh, kết nối DB/Redis) hai Nest app cần lâu hơn 6 giây. (2) Một process cũ (một lần chạy dở, `npm run start:dev`…) vẫn giữ cổng 3000/3010.
- **Các phương án.**
  - **A. Giữ `sleep` cố định** (script ở commit cuối): đơn giản, đúng trên máy bình thường; nhược: có thể đỏ oan hoặc chờ thừa.
  - **B. Thăm dò sẵn sàng** (`until curl …; do sleep 0.5; done`, có giới hạn thời gian): chính xác và nhanh hơn; thêm vài dòng mã.
  - **C. Dùng `wait-on`/công cụ ngoài:** thêm dependency cho một script chạy tay.
- **Chọn gì & vì sao.** Plan giữ **A** để *khớp đúng mã đã review* ở commit cuối; ghi nhận B là cải tiến hợp lý (review đã liệt kê "smoke-script readiness polling" là việc chưa làm, mức nhỏ). Nếu bạn gặp lỗi này: kiểm tra cổng trống trước khi chạy (lệnh ở Bước 2) và, nếu máy chậm, tăng `sleep`.
- **Cách sửa.** Giải phóng cổng; nếu cần, sửa `sleep 6` thành vòng thăm dò. *(Không thay đổi file ở trên — xem lý do.)*
- **Cách kiểm chứng.** Chạy lại script, sáu dòng `ok`.

### Bước 2 — Chạy smoke test

Smoke chạy bản **đã build** (`dist/`) của cả hai service; và nó cần cổng 3000 / 3010 trống:

```bash run timeout=600
for p in 3000 3010; do
  if curl -s -o /dev/null --max-time 2 "http://localhost:$p/"; then echo "port $p is busy"; exit 1; fi
done
npm run build
(cd auth-service && npm run build)
./scripts/smoke-phase4.sh | tee /tmp/phase4-smoke.out
test "$(grep -c '^ok ' /tmp/phase4-smoke.out)" = 6
! grep -q '^FAIL' /tmp/phase4-smoke.out
echo "SMOKE OK"
```

Sáu dòng `ok` tương ứng sáu `check` trong script. Hai file log `/tmp/smoke-auth.log` và `/tmp/smoke-chat.log` không được chứa stack trace; kiểm và dọn:

```bash run
! grep -qE '^\s+at |Unhandled|EADDRINUSE' /tmp/smoke-auth.log /tmp/smoke-chat.log
rm -f /tmp/smoke-auth.log /tmp/smoke-chat.log /tmp/phase4-smoke.out
for p in 3000 3010; do
  if curl -s -o /dev/null --max-time 2 "http://localhost:$p/"; then echo "port $p still in use"; exit 1; fi
done
echo "ports 3000/3010 free"
```

### Bước 3 — Commit

```bash run
git add -A && git commit -qm "docs: add Phase 4 smoke test and mark completion criteria"
```

> Commit thật ở lịch sử còn đánh dấu các mục hoàn thành trong spec; ở plan này phần đó là **Checklist** của Task 10.

---

## Task 10: Nghiệm thu

**Mục tiêu.** Chứng minh toàn bộ Phase 4 đúng *cùng lúc* — không chỉ từng task xanh riêng lẻ. **Vì sao ở lúc này:** mỗi task trước chỉ kiểm phần của nó; ở đây ta kiểm sự **tương tác** (chat-service + auth-service + web + hai DB) và dọn sạch hạ tầng tạm.

### Bước 1 — Kiểu và build của cả ba project

```bash run timeout=900
npx tsc --noEmit
(cd auth-service && npx tsc --noEmit)
(cd web && npx tsc --noEmit)
npm run build
(cd auth-service && npm run build)
test -f dist/main.js && test -f auth-service/dist/main.js
echo "typecheck + build ok"
```

### Bước 2 — Toàn bộ test của hai service (hai lượt mỗi bên)

Mỗi service có Jest riêng và DB test riêng. Chạy **hai lượt** để chắc không có test phụ thuộc dữ liệu dư hay thứ tự:

```bash run match="Tests:\s+\d+ passed" timeout=900
npx jest
npx jest
```

```bash run match="Tests:\s+\d+ passed" timeout=900
cd auth-service
npx jest
npx jest
```

### Bước 3 — Smoke test hai process thật

```bash run timeout=600
./scripts/smoke-phase4.sh | tee /tmp/phase4-smoke.out
test "$(grep -c '^ok ' /tmp/phase4-smoke.out)" = 6
rm -f /tmp/phase4-smoke.out /tmp/smoke-auth.log /tmp/smoke-chat.log
echo "SMOKE OK"
```

### Bước 4 — Không để lại rác

Không còn process giữ cổng, và không còn database tạm của diễn tập (Task 7):

```bash run
for p in 3000 3001 3010; do
  if curl -s -o /dev/null --max-time 2 "http://localhost:$p/"; then echo "port $p still in use"; exit 1; fi
done
test -z "$(psql postgresql://postgres:postgres@localhost:5432/postgres -Atc "select datname from pg_database where datname like '%rehearsal%'")"
echo "no leftover ports or rehearsal databases"
```

### Checklist tiêu chí hoàn thành (từ spec)

- [x] `auth-service/` chạy độc lập với `auth_db`; register/login/refresh/logout/me hoạt động như Phase 1 (xoay vòng và reuse detection còn nguyên) — Task 3.
- [x] Access token ký **RS256** có `kid`, `iss`, `aud`; `GET /.well-known/jwks.json` công bố public key và **không** lộ thành phần private — Task 2, 3.
- [x] chat-service chỉ verify bằng JWKS (không gọi auth-service mỗi request); từ chối token sai chữ ký / hết hạn / sai `iss` / sai `aud` / `alg: none` / HS256 giả mạo — Task 5, 6.
- [x] `kid` lạ chỉ kích hoạt refetch có giới hạn tần suất; rotate key hoạt động; auth-service chết thì chat-service vẫn phục vụ token đã có key trong cache — Task 5.
- [x] Chat DB không còn bảng `User`/`RefreshToken` và FK; dữ liệu cũ chép sang `auth_db` và đối soát khớp; migration drop có chốt chặn — Task 4, 7.
- [x] `POST /ws-ticket` ở chat-service thay `POST /auth/ws-ticket`; WebSocket vẫn chạy với multi-instance + presence (Phase 3) — Task 6.
- [x] `web/` chạy đầu-cuối với hai backend, kể cả middleware làm mới token — Task 8.
- [x] `tsc` sạch cho cả ba project; mọi test của hai service xanh trên Postgres + Redis thật; smoke hai process xanh — Task 9, 10.

---

## Bảng quyết định thiết kế

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| Tách `auth-service/` thành project độc lập (`package.json`, Prisma, `.env` riêng) | Ép ranh giới ở cấp project: không thể `import` chéo vì chỉ thấy `node_modules` của chính nó | Nest monorepo `apps/*` (phải dời `src/` của chat, dễ import chéo) |
| RS256 + JWKS thay HS256 dùng chung secret | Chỉ auth-service giữ private key; service khác lộ cũng không ký được token; đổi key không cần redeploy đồng loạt | HS256 chung secret; RS256 nhưng chép public key qua biến môi trường |
| `kid` = thumbprint SHA-256 (RFC 7638) tự tính | Không thể cấu hình sai (cùng key ⇒ cùng `kid` ở mọi máy) | Đặt `kid` bằng tay |
| `algorithms: ['RS256']` + `iss` + `aud` + hạn khi verify | Chặn `alg: none`, algorithm confusion, token của hệ khác, token hết hạn | Mặc định của thư viện |
| Đọc `kid` từ header chưa kiểm chứng | Chỉ để chọn khoá; việc kiểm là bước sau với khoá đã chọn | Bỏ `kid`, thử mọi khoá |
| Thiếu/sai private key ⇒ không khởi động (`KeyService` ném lỗi trong constructor) | Lỗi cấu hình lộ lúc deploy, không phải lúc ký token đầu tiên | Lỗi muộn khi ký |
| `JwksService`: cache + single-flight + rate-limit refetch + stale-on-error | Không gọi auth mỗi request; không bị dội bởi `kid` ngẫu nhiên; auth chết không kéo chat chết | Gọi mỗi request; không cache; ném 500 khi lỗi |
| `fetchKeys` nuốt lỗi (chỉ ghi log) | Mọi kết cục quy về "có key không?" ⇒ 401, không bao giờ 500 vì auth chậm | Ném lỗi lên người gọi |
| Test JWKS bằng **server HTTP thật** (loopback) | Chạy thật logic fetch/cache/verify và đếm được số lần gọi (`hits()`) | Mock `fetch` |
| Giữ nguyên `id` user khi chép | `Message.senderId`, `RoomMember.userId` đang trỏ tới `id` cũ | Cấp `id` mới (mọi dữ liệu chat mất chủ) |
| Script chép đọc nguồn bằng `pg` thô, một snapshot `REPEATABLE READ` | Prisma của auth không biết chat DB; snapshot giữ hai bảng nhất quán với nhau | Prisma cho nguồn; hai `SELECT` rời; khoá bảng |
| `createMany({ skipDuplicates })` + **đối soát** theo `id` | Idempotent; và đối soát để `skipDuplicates` không che mất hàng bị bỏ qua | Không đối soát |
| Bỏ FK ở chat DB | Không có khoá ngoại xuyên database | Giữ bản sao `User` ở chat (phải đồng bộ hai nơi) |
| Migration drop có **guard** + bảng cờ | Xoá không đảo ngược; biến "nhớ chạy script" thành "migration từ chối chạy" | Chỉ chú thích; guard truy vấn DB khác (không làm được); drop bằng tay |
| `POST /ws-ticket` ở chat-service | Ticket sống trong Redis và gateway tiêu thụ nó — cùng chat-service | Giữ ở auth-service (phải cho auth nói chuyện với Redis của chat) |
| `web/`: `AUTH_URL` cho auth, `NEST_URL` cho còn lại; sửa cả middleware | Mỗi lời gọi đi đúng chủ sở hữu; (Phase 5 sẽ gộp qua gateway) | Chat-service chuyển tiếp `/auth/refresh` (phá ranh giới) |
| Smoke test chạy hai process thật trên DB test | Chứng minh "auth thật ⇒ chat thật" mà server JWKS giả không chứng minh được | Chỉ dựa vào test tích hợp |
| Thứ tự copy → chuyển traffic → drop | Hỏng ở bước nào, bản gốc vẫn còn | Drop trước rồi chép |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Kịch bản | Kết quả |
|---|---|
| auth-service chết, chat-service **đã** có key trong cache | Vẫn verify bình thường (stale-on-error); chỉ không đăng nhập/đăng ký/refresh được |
| auth-service chết **trước** khi chat-service khởi động | chat-service vẫn lên; mọi request có token trả `401` cho tới khi JWKS tải được (không phải 500) |
| Kẻ tấn công gửi hàng loạt token với `kid` ngẫu nhiên | Tối đa **1 lần / 10 giây** gọi auth-service; còn lại `401` ngay từ cache |
| Rotate key: key mới đã ký token, chat-service chưa biết `kid` mới | Refetch nếu đã ≥ 10 giây từ lần thử trước ⇒ chấp nhận; trong cửa sổ 10 giây có thể `401` ngắn |
| Token ký bằng key khác nhưng mượn `kid` đúng | `401` (chữ ký sai) |
| Token `alg: none` / HS256 ký bằng public key | `401` (whitelist `RS256`) |
| Token đúng chữ ký nhưng sai `iss` hoặc `aud` | `401` |
| Private key bị lộ | Phải đổi key; đưa public key cũ vào `JWT_PREVIOUS_PUBLIC_KEYS` trong ≤ 15 phút cho token cũ rồi gỡ. Lộ **public** key thì không sao |
| Một service (không phải auth) bị chiếm | Kẻ tấn công chỉ có public key ⇒ không ký được token |
| Logout / reuse detection | Chỉ thu hồi **refresh token**; access token đã phát còn dùng được đến ≤ 15 phút (đánh đổi của verify stateless) |
| Áp migration drop khi `User` còn dữ liệu và chưa có cờ | **Guard từ chối** (`Refusing to drop "User"`), chưa xoá gì; sau đó Prisma kẹt `P3009` đến khi `migrate resolve --rolled-back` |
| Chạy script chép hai lần | Idempotent: không nhân đôi |
| Email của user cũ đã bị chiếm ở `auth_db` bởi `id` khác | Đối soát lệch ⇒ script thoát mã ≠ 0, các hàng còn lại đã ghi, chạy lại được sau khi xử lý xung đột |
| Người dùng vào `/chat` khi access token hết hạn, refresh token còn hạn | Middleware làm mới qua auth-service, trang render, cookie mới được đặt (Task 8) |
| Gọi `POST /auth/ws-ticket` (route cũ) ở chat-service | `404` |

---

## Giới hạn đã biết

**Cố ý chưa làm:** tự động xoay key theo lịch (mới có *cơ chế*: JWKS nhiều key + `JWT_PREVIOUS_PUBLIC_KEYS`); thu hồi access token trước hạn; gateway (Phase 5); message broker (Phase 6); xoá user kéo theo dữ liệu chat.

1. **Không thu hồi sớm access token** (≤ 15 phút) — đánh đổi cố hữu của verify stateless.
2. **JWKS là phụ thuộc lúc chạy.** Đã giảm bằng cache, stale-on-error, rate-limit; chưa có metric/cảnh báo. Timeout 3 giây của lần tải **chưa có test**.
3. **Mất toàn vẹn FK.** User bị xoá ở auth không kéo theo dữ liệu chat; cần sự kiện/broker khi có tính năng xoá user.
4. **Migration drop không đảo ngược** nếu thiếu backup — luôn `pg_dump` trước. Guard chỉ tin lời khai của người vận hành (bảng cờ), không tự kiểm `auth_db`.
5. **Snapshot không thay cho việc đóng băng ghi:** user đăng ký sau lúc chép sẽ mất khi `User` bị drop.
6. **Đối soát chỉ theo `id`**, chưa so nội dung từng cột.
7. **Quan sát thêm (suy ra từ mã):** `JwksService` chuyển *mọi* JWK RSA thành PEM trong một vòng lặp, không `try/catch` từng key và không lọc `use`/`alg` — một JWK hỏng sẽ khiến lần làm mới đó thất bại (giữ nguyên key cũ) thay vì chỉ bỏ qua key hỏng; chưa có test.
8. **Quan sát thêm:** `GET /auth/me` dùng `findUniqueOrThrow` — user không tồn tại cho ra `500` thay vì `404` (hiếm vì token hợp lệ ⇒ user tồn tại).
9. **Quan sát thêm:** `iss`/`aud` mặc định được viết cứng ở cả hai phía qua biến môi trường; lệch cấu hình giữa hai service ⇒ `401` hàng loạt. Chưa có test cấu hình lúc deploy.
10. **Cuộc đua tiềm ẩn khi tắt chat-service:** `EventsGateway.broadcastPresence` publish qua Redis adapter có thể bị từ chối nếu Redis đóng trong lúc còn sự kiện ngắt kết nối; lỗi nằm trong handler của adapter nên người gọi không bắt được (Task 6 chỉ giảm nhẹ ở test).
11. **`web/` không có test tự động** (BFF miễn TDD); lỗi định tuyến như ở Task 8 chỉ lộ khi chạy thật.
12. **Smoke test dùng `sleep 6`** thay vì thăm dò sẵn sàng.

**Những điều sẽ đổi ở phase sau** (chỉ để bạn không ngạc nhiên khi mở code mới): Phase 5 đặt một gateway ở giữa nên `web/` sẽ gọi một `GATEWAY_URL` thay cho `AUTH_URL`/`NEST_URL`.

---

## Tự kiểm tra

1. Vì sao RS256 an toàn hơn HS256 khi có nhiều service? Một service bị chiếm thì kẻ tấn công làm được gì với mỗi cách?
2. `kid` dùng để làm gì? Vì sao tính bằng thumbprint thay vì đặt tay?
3. `algorithms: ['RS256']` chặn hai kiểu tấn công nào? Mô tả cách "algorithm confusion" hoạt động.
4. Vì sao đọc `kid` từ header **chưa kiểm chứng** vẫn an toàn?
5. `JwksService` có những lớp chống dội auth-service nào? Mỗi lớp được test thế nào, và lớp nào chưa có test?
6. Vì sao `fetchKeys` nuốt lỗi thay vì ném?
7. Vì sao phải chép user **trước** khi drop? Guard giải quyết rủi ro nào, và nó **không** bảo đảm điều gì?
8. `skipDuplicates` giúp gì và tại sao vẫn cần đối soát? Vì sao đọc hai bảng trong một snapshot mà vẫn phải đóng băng ghi?
9. Vì sao bỏ FK ở chat DB là bắt buộc? Hệ quả về toàn vẹn dữ liệu và ai gánh trách nhiệm đó bây giờ?
10. Vì sao logout không vô hiệu hoá được access token ngay?
11. Plan cũ quên sửa chỗ nào ở `web/`? Vì sao `tsc`, `next build` và `grep` cũ đều không bắt được?
12. `JWT_PREVIOUS_PUBLIC_KEYS` để làm gì? Chuyện gì xảy ra nếu bỏ qua khi xoay key?
13. Vì sao test `KeyService` không dùng `new ConfigService({...})` mà tự viết `get`? Điều gì xảy ra nếu dùng?
14. Sau khi guard từ chối, vì sao Prisma kẹt `P3009` và cách thoát an toàn là gì? Vì sao không dùng `migrate reset`?
