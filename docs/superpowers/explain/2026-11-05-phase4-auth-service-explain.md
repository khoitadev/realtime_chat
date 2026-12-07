# Phase 4 — Giải thích chi tiết: Tách auth-service (RS256 + JWKS)

> Bản đọc hiểu của plan
> [`2026-11-05-phase4-auth-service-plan.md`](../plans/2026-11-05-phase4-auth-service-plan.md)
> (spec: [`design`](../specs/2026-11-05-phase4-auth-service-design.md)).
>
> Với mỗi đoạn code: **nó nghĩa là gì → tại sao cần → tại sao chọn cách này → hoạt động thế nào.**
> Nên đọc [`phase1-explain`](./2026-10-11-phase1-auth-rooms-messages-explain.md) trước (JWT, refresh token rotation, reuse detection).
>
> ⚠️ Đã đối chiếu plan với git. Plan khớp code thật ở hầu hết chỗ; có vài điều chỉnh (migration có **guard**,
> snapshot khi đọc DB cũ, web middleware refresh qua auth-service) — xem
> [Điều chỉnh sau khi triển khai](#điều-chỉnh-sau-khi-triển-khai).

---

## Mục lục

0. [Bài toán Phase 4 giải quyết](#0-bài-toán-phase-4-giải-quyết)
1. [Khái niệm cần nắm](#1-khái-niệm-cần-nắm)
2. [Bức tranh tổng thể](#2-bức-tranh-tổng-thể)
3. [Vì sao RS256 + JWKS thay vì HS256 dùng chung secret](#3-vì-sao-rs256--jwks-thay-vì-hs256-dùng-chung-secret)
4. [Task 1 — Dựng khung `auth-service/`](#task-1--dựng-khung-auth-service)
5. [Task 2 — KeyService và JWKS endpoint](#task-2--keyservice-và-jwks-endpoint)
6. [Task 3 — Chuyển auth sang service mới, ký RS256](#task-3--chuyển-auth-sang-service-mới-ký-rs256)
7. [Task 4 — Script migrate user](#task-4--script-migrate-user)
8. [Task 5 — JwksService + helper test JWT](#task-5--jwksservice--helper-test-jwt)
9. [Task 6 — chat-service chuyển sang verify bằng JWKS](#task-6--chat-service-chuyển-sang-verify-bằng-jwks)
10. [Task 7 — Xoá User/RefreshToken và FK khỏi chat DB](#task-7--xoá-userrefreshtoken-và-fk-khỏi-chat-db)
11. [Task 8 — web/ gọi hai service](#task-8--web-gọi-hai-service)
12. [Task 9 — Smoke test](#task-9--smoke-test)
13. [Điều chỉnh sau khi triển khai](#điều-chỉnh-sau-khi-triển-khai)
14. [Bảng quyết định thiết kế](#bảng-quyết-định-thiết-kế)
15. [Chuyện gì xảy ra khi… (kịch bản)](#chuyện-gì-xảy-ra-khi-kịch-bản)
16. [Giới hạn đã biết](#giới-hạn-đã-biết)
17. [Tự kiểm tra](#tự-kiểm-tra)

---

## 0. Bài toán Phase 4 giải quyết

Đến Phase 3, mọi thứ nằm trong **một** app NestJS (chat-service): đăng ký, đăng nhập, phòng, tin nhắn, WebSocket,
presence, cùng **một** database. Phase 4 tách phần **xác thực** thành **auth-service** riêng:

| Trước | Sau |
|---|---|
| Một app, một DB (`chat`), bảng `User` + `RefreshToken` cạnh `Room`, `Message` | `auth-service` + DB riêng `auth_db` (User, RefreshToken). chat DB **không còn** bảng user |
| JWT ký **HS256** bằng một secret dùng chung | JWT ký **RS256**: auth-service giữ **private key**, các service khác chỉ giữ **public key** |
| `POST /auth/ws-ticket` nằm trong AuthController | `POST /ws-ticket` chuyển sang chat-service |
| Mỗi request: kiểm tra token = tự verify tại chỗ | Vẫn tự verify, nhưng public key lấy từ **JWKS** (không gọi auth-service mỗi request) |

Lý do cốt lõi (đáng nhớ): đây là **data ownership** chứ không chỉ cô lập lỗi.
**Chỉ** auth-service sở hữu dữ liệu người dùng và **chỉ** nó có khả năng tạo token. Nếu dùng HS256 chung secret,
service nào bị lộ secret cũng ký được token cho **bất kỳ ai** → RS256 loại rủi ro này (kẻ trộm public key chỉ
verify được, không ký được).

---

## 1. Khái niệm cần nắm

| Thuật ngữ | Nghĩa |
|---|---|
| **HS256** | Ký đối xứng: một secret vừa ký vừa verify. Ai biết secret là ký được |
| **RS256** | Ký bất đối xứng RSA + SHA-256: **private key ký**, **public key verify** |
| **PEM** | Định dạng văn bản của key (`-----BEGIN PRIVATE KEY-----...`) |
| **pkcs8 / spki** | Chuẩn mã hoá private key / public key khi xuất ra PEM |
| **JWK** | Một key viết dưới dạng JSON: `{kty:'RSA', n, e, kid, use:'sig', alg:'RS256'}` (n, e = hai số của public key) |
| **JWKS** | JSON Web Key **Set**: `{ keys: [jwk, jwk...] }`, công khai tại `/.well-known/jwks.json` |
| **`kid`** | Key ID — nằm trong **header** của JWT, cho biết "token này ký bằng key nào" để verifier chọn đúng public key |
| **Thumbprint (RFC 7638)** | Băm SHA-256 của `{"e","kty","n"}` → `kid` ổn định, suy ra từ chính key (không cấu hình tay) |
| **`iss` / `aud`** | Claim "ai phát hành" / "dành cho ai". Verifier kiểm tra để chặn token của hệ thống khác |
| **Stateless verify** | Kiểm token chỉ bằng toán học (chữ ký + hạn), không tra DB/gọi service |
| **Algorithm confusion** | Tấn công: đổi header thành `HS256` và ký bằng **public key** (vốn công khai) làm secret; verifier ngây thơ dùng public key làm secret HMAC → chấp nhận. Chặn bằng `algorithms: ['RS256']` |
| **`alg: none`** | Token "không chữ ký" — verifier lỏng lẻo chấp nhận. Chặn bằng cùng whitelist thuật toán |
| **Key rotation** | Đổi key định kỳ. Cần JWKS chứa **nhiều key** để token cũ còn sống vẫn verify được |
| **Stale-on-error** | Lấy mới thất bại thì **dùng tiếp bản cũ** thay vì sập |
| **Single-flight** | Nhiều caller cùng cần → chỉ **một** request thật, mọi người chờ chung kết quả |
| **Data ownership** | Mỗi dữ liệu có đúng một service chủ sở hữu |
| **FK (khoá ngoại)** | Ràng buộc DB "userId phải tồn tại". Không thể có FK **xuyên database** |

---

## 2. Bức tranh tổng thể

```
 Trình duyệt ──► Next.js BFF (web/) ──┬─► auth-service :3010  ── auth_db (User, RefreshToken)
                                       │      POST /auth/register|login|refresh|logout, GET /auth/me
                                       │      GET /.well-known/jwks.json   ← public key
                                       │             ▲
                                       │             │ (fetch + cache, ít khi gọi)
                                       └─► chat-service :3000 ── chat DB (Room, RoomMember, Message)
                                              JwksService: kid → public key  →  verify RS256
                                              POST /ws-ticket, /rooms, WebSocket...
```

Luồng token: login ở auth-service → nhận `accessToken` (RS256, 15 phút) → BFF mang token tới chat-service →
chat-service đọc `kid` ở header → lấy public key từ cache JWKS → verify → biết `sub` = userId.
**chat-service không bao giờ gọi auth-service trong lúc xử lý request** (chỉ thỉnh thoảng làm mới JWKS).

---

## 3. Vì sao RS256 + JWKS thay vì HS256 dùng chung secret

| Tiêu chí | HS256 chung secret | RS256 + JWKS |
|---|---|---|
| Ai ký được token? | **Mọi service** biết secret | **Chỉ auth-service** (giữ private key) |
| Service bị hack thì? | Kẻ tấn công ký token cho bất kỳ user | Chỉ lấy được public key — vô hại |
| Đổi key? | Phải redeploy mọi service cùng lúc | Publish key mới vào JWKS, verifier tự lấy |
| Phân phối key | Copy secret qua mọi service (rủi ro lộ) | Public key tải công khai qua HTTP |

**Vì sao không đưa public key qua biến môi trường?** (phương án bị loại) — đổi key phải redeploy mọi service.
JWKS tự cập nhật khi rotate.

**Vì sao không gọi auth-service mỗi request để hỏi "token này hợp lệ không"?** Biến auth-service thành điểm nghẽn
và điểm chết duy nhất. Stateless verify nhanh và chịu lỗi tốt hơn; đánh đổi: **không thu hồi sớm được access
token** (xem "Giới hạn").

---

## Task 1 — Dựng khung `auth-service/`

Một project NestJS **độc lập**: `package.json`, `tsconfig`, `jest.config.js`, Prisma schema và test riêng. `src/`
gốc vẫn là chat-service (không di chuyển) — nên không phải sửa import của code cũ.

*Vì sao thư mục độc lập mà không dùng Nest monorepo (`apps/*`)?* Monorepo yêu cầu dời toàn bộ `src/`, dễ vô tình
import chéo giữa service (phá ranh giới sở hữu dữ liệu). Thư mục riêng ép ranh giới ở cấp project.

### Prisma schema của auth-service

`User` và `RefreshToken` giống hệt Phase 1 (cùng cột), **có FK** `RefreshToken.userId → User.id` — vì giờ chúng
cùng nằm trong **một** DB nên FK hợp lệ.

### `test/jest.env.ts`

```ts
if (!process.env.JWT_PRIVATE_KEY) {
  const { privateKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
  process.env.JWT_PRIVATE_KEY = privateKey.export({ type: 'pkcs8', format: 'pem' });
}
```

Test không cần file key: tự sinh cặp RSA tạm mỗi lần chạy. `2048` bit là mức tối thiểu hiện nay cho RSA.

### `scripts/gen-jwt-keys.sh`

Sinh private key bằng `openssl`, in ra **một dòng** `JWT_PRIVATE_KEY="-----BEGIN...\n...\n-----END..."` (xuống dòng
thay bằng chuỗi literal `\n`) để dán vào file `.env` (file `.env` không chứa nhiều dòng thuận tiện). `KeyService` sẽ đổi
`\n` ngược lại (Task 2).

### `scripts/test-infra.sh` + `docker-compose.yml`

Thêm hai DB `auth_dev`, `auth_test`; sinh `auth-service/.env.test` và `auth-service/.env` (kèm key mới) nếu chưa có.
Docker thêm hai Postgres (cổng 5435, 5436).

### Loại `auth-service` khỏi `tsconfig` gốc

`"exclude": [..., "auth-service"]` — nếu không, `tsc` của chat-service sẽ cố biên dịch cả auth-service (khác
dependency) và báo lỗi.

---

## Task 2 — KeyService và JWKS endpoint

### `KeyService`

Việc của nó: nạp private key → suy ra public key + `kid` → xuất JWKS.

```ts
const privateKey = createPrivateKey(raw.replace(/\\n/g, '\n'));        // chấp nhận PEM một dòng kiểu .env
if (privateKey.asymmetricKeyType !== 'rsa') throw new Error('... must be an RSA key (RS256)');
const publicKey = createPublicKey(privateKey);                           // public SUY RA từ private
```

- **Fail fast:** thiếu key / key sai / không phải RSA → ném lỗi **ngay khi khởi động**, không để app chạy rồi mới
  hỏng khi ký token đầu tiên.
- **Suy public từ private** → không bao giờ lệch cặp.

### `toJwk` và `kid`

```ts
const { kty, n, e } = publicKey.export({ format: 'jwk' });
const kid = createHash('sha256').update(JSON.stringify({ e, kty, n })).digest('base64url');
return { kty, n, e, kid, use: 'sig', alg: 'RS256' };
```

- Thứ tự key trong `JSON.stringify({ e, kty, n })` là **alphabet** (đúng chuẩn RFC 7638) → cùng key luôn ra cùng `kid`.
- `kid` được **tính từ key**, không cấu hình tay → không thể "khai báo sai kid".
- `export({ format: 'jwk' })` của public key chỉ có `n`, `e` — **không có** `d, p, q...` (thành phần private). Test
  kiểm rõ: các key của JWK chỉ là `['alg','e','kid','kty','n','use']`.

### Key cũ khi rotate: `JWT_PREVIOUS_PUBLIC_KEYS`

Khi đổi key, token ký bằng key cũ còn sống tới 15 phút. Nếu JWKS chỉ còn key mới → token cũ bị từ chối oan.
Biến này cho **vẫn công bố** các public key cũ: `JWKS = [key hiện tại, ...key cũ]` (khử trùng theo `kid`; key hiện
tại luôn đứng đầu). Chuỗi regex `split(/(?=-----BEGIN PUBLIC KEY-----)/)` tách nhiều PEM nối nhau (lookahead — tách
nhưng giữ lại dòng `BEGIN`).

Phase 4 **chưa tự động rotate theo lịch** — chỉ có cơ chế (JWKS nhiều key + `kid`).

### `JwksController`

```ts
@Controller('.well-known')   @Get('jwks.json')
res.setHeader('Cache-Control', 'public, max-age=300');
return this.keys.getJwks();
```

`/.well-known/jwks.json` là đường dẫn chuẩn để mọi client/service biết chỗ lấy key. `max-age=300` cho phép proxy/CDN
cache 5 phút.

### Test (8 + 2)

- `kid` ổn định: cùng key → cùng kid, khác key → khác kid.
- JWK **không có thành phần private**.
- Token ký bằng private verify được bằng public lấy từ JWKS (vòng khép kín).
- PEM một dòng `\n` literal được chấp nhận.
- Key cũ đứng sau key hiện tại, không trùng.
- Thiếu key / không phải PEM / không phải RSA (ed25519) → lỗi.

---

## Task 3 — Chuyển auth sang service mới, ký RS256

Quy trình: **copy** code Phase 1 sang `auth-service/` rồi chỉnh tối thiểu. `auth.service.ts` và
`jwt-auth.guard.ts` **không phải sửa gì** — vì cách ký/verify do **cấu hình `JwtModule`** quyết định, không hardcode
trong service.

### `AuthModule` — nơi chọn RS256

```ts
JwtModule.registerAsync({
  inject: [ConfigService, KeyService],
  useFactory: (config, keys) => ({
    privateKey: keys.privatePem,
    publicKey: keys.publicPem,
    signOptions: { algorithm: 'RS256', keyid: keys.kid, issuer: ..., audience: ..., expiresIn: '15m' },
  }),
})
```

- `algorithm: 'RS256'` + `privateKey` → mọi `signAsync({ sub })` tự ký RS256.
- `keyid: keys.kid` → header JWT có `kid`.
- `issuer`/`audience` mặc định `auth-service` / `realtime-chat` (đổi được bằng env).
- `registerAsync` vì phải chờ `KeyService` đã nạp key.
- `exports: [AuthService, KeysModule]` → test lấy được `KeyService` qua `AuthModule`.

### `JwtStrategy` của auth-service

```ts
algorithms: ['RS256'],              // chặn alg:none và HS256 confusion
secretOrKey: keys.publicPem,         // service này biết thẳng public key của chính nó
issuer, audience
```

Dùng cho `GET /auth/me` (guard của chính auth-service). **`algorithms: ['RS256']` là dòng bảo mật quan trọng nhất** —
không có thì thư viện có thể chấp nhận thuật toán do **kẻ tấn công** chọn trong header.

### Test mới

- Token là RS256, header có `kid` đúng, payload có `iss`/`aud`/`sub`, verify được bằng JWK công bố.
- **Không verify được bằng key khác.**
- Controller HTTP: register/login/refresh/logout/me, 400/409/401, và **reuse detection còn nguyên**
  (dùng lại refresh token cũ → 401 + thu hồi mọi phiên). Plan dặn: *không được làm yếu test reuse*.

---

## Task 4 — Script migrate user

**Bài toán:** user đang nằm trong chat DB. Phải chép sang `auth_db` (giữ **nguyên `id`** — vì `Room.createdBy`,
`Message.senderId` đang trỏ tới các id đó) **trước khi** xoá bảng ở chat DB.

Thứ tự **copy → chuyển traffic → drop** (không bao giờ drop trước):

1. Tạo `auth_db`, chạy migration schema.
2. Chạy script chép dữ liệu + đối soát.
3. Chỉ sau đó mới áp migration xoá bảng ở chat DB.

### `migrateUsers(sourceUrl, target)`

```ts
const source = new Client({ connectionString: sourceUrl });     // `pg` đọc thẳng DB cũ
... SELECT từ "User" và "RefreshToken"
await target.$transaction([
  target.user.createMany({ data: users, skipDuplicates: true }),
  target.refreshToken.createMany({ data: tokens, skipDuplicates: true }),
]);
// đối soát: mọi id nguồn phải có ở đích
if (migratedUsers !== users.length || migratedTokens !== tokens.length) throw new Error('Reconciliation failed ...');
```

- **Vì sao dùng `pg` thô để đọc nguồn?** Schema Prisma của chat đã/ sẽ bị xoá `User` — client Prisma của auth-service
  không biết DB cũ. `pg` + SQL tường minh độc lập schema.
- **`skipDuplicates: true` → idempotent:** chạy lại lần 2 không nhân đôi bản ghi (test kiểm).
- **Đối soát theo `id`** (đếm số id nguồn tồn tại ở đích): lệch → exit code ≠ 0. Ví dụ email đã bị người khác chiếm
  ở đích → `createMany` **lặng lẽ bỏ qua** hàng đó → đối soát mới bắt được. (Test "squatter".)
- Giữ cả **trạng thái revoked** của refresh token (test: `revokedAt` giữ nguyên).
- Giới hạn đã ghi trong plan: transaction vẫn commit các hàng khác khi đối soát lệch — chấp nhận được vì script
  thoát lỗi và chạy lại được sau khi gỡ xung đột.

### CLI

`scripts/migrate-users-from-chat.ts` đọc `SOURCE_DATABASE_URL` + `DATABASE_URL`, in số bản ghi đã chép; lỗi → `process.exit(1)`.
Cần **đóng băng ghi** (không đăng ký/đăng nhập) ở chat-service suốt cửa sổ migrate; user tạo sau lần copy sẽ mất khi drop.

---

## Task 5 — JwksService + helper test JWT

### Helper `test/jwt.ts` (hạ tầng test, không mock)

| Hàm | Dùng để |
|---|---|
| `generateTestKey()` / `defaultKey` | Cặp key RSA + `kid` + JWK cho test |
| `signToken(userId, opts)` | Ký RS256 giống auth-service (cho phép ghi đè `kid`, `iss`, `aud`, hạn) |
| `signHs256WithPublicKey` | **Giả mạo kinh điển**: HS256 ký bằng public key |
| `unsignedToken` | Token `alg: none` |
| `startJwksServer(keys)` | **HTTP server thật** phục vụ JWKS, có `hits()` đếm request, `setKeys`, `setDown(true)` → 503 |
| `acquireJwksServer/release` | Server dùng chung có đếm tham chiếu, tự đặt `AUTH_JWKS_URL` |

*Vì sao không mock?* Quy ước dự án: không mock logic verify. Server HTTP thật ở tầng mạng là **hạ tầng test**,
còn toàn bộ logic fetch/cache/verify chạy thật. `hits()` cho phép **chứng minh bằng số** "không gọi lại server".

### `JwksService.getPublicKeyPem(kid)`

Trạng thái: `keys: Map<kid, PEM>`, `lastSuccessAt`, `lastAttemptAt`, `inflight`.

```
getPublicKeyPem(kid):
  không có kid → 401 (không gọi server)
  có trong cache VÀ còn tươi (< ttlMs) → trả luôn
  nếu đã ≥ minRefetchMs kể từ lần thử trước → refresh()
  else nếu đang có fetch dở → chờ nó
  tra lại cache: có → trả; không → 401 'Unknown signing key'
```

Các cơ chế phòng thủ và lý do:

| Cơ chế | Chống gì | Test |
|---|---|---|
| **Cache** (TTL 10 phút) | Gọi auth-service mỗi request | 3 lần lookup → 1 hit |
| **Single-flight** (`inflight`) | 5 request đồng thời cùng gây 5 lần fetch | 5 song song → 1 hit |
| **Rate-limit refetch** (`minRefetchMs` = 10s) | Kẻ tấn công gửi token với `kid` ngẫu nhiên để **dội** auth-service | unknown-1, unknown-2 trong cửa sổ → 0 fetch thêm; sau cửa sổ → đúng 1 |
| **Refetch khi `kid` lạ** | Rotate: key mới chưa có trong cache | Sau cửa sổ, kid mới được chấp nhận |
| **Làm mới theo TTL, bỏ key không còn công bố** | Key bị thu hồi vẫn dùng mãi | Key cũ → 401 sau TTL |
| **Stale-on-error** | auth-service chết tạm thời làm sập cả chat | Server down + cache còn → vẫn trả key |
| **Không crash khi chưa có cache** | Khởi động chat-service lúc auth-service chưa lên | Down + rỗng → `401`, app vẫn chạy |
| **Timeout 3s** (`AbortSignal.timeout`) | JWKS endpoint treo làm treo request | — |

Chi tiết: `fetchKeys` **nuốt lỗi** (chỉ `logger.warn`) nên không bao giờ làm throw/ném lỗi 500; kết quả cuối
cùng luôn là "có key hay không". `createPublicKey({ key: jwk, format: 'jwk' })` đổi JWK về PEM (spki) để `passport-jwt` dùng.
`jwk.kty !== 'RSA'` hoặc thiếu `kid` → bỏ qua.

---

## Task 6 — chat-service chuyển sang verify bằng JWKS

### `JwtStrategy` mới

```ts
algorithms: ['RS256'], issuer, audience, ignoreExpiration: false,
secretOrKeyProvider: (_req, rawJwt, done) => {
  jwks.getPublicKeyPem(readKid(rawJwt)).then(pem => done(null, pem), err => done(err));
}
```

- `secretOrKeyProvider` cho phép chọn key **theo từng token** (theo `kid`) thay vì một key cố định.
- `readKid` đọc header **chưa kiểm chứng** để biết *dùng key nào*; việc *kiểm chứng* chữ ký diễn ra sau đó, bằng key
  vừa lấy. Đọc `kid` chưa xác thực là an toàn vì nếu `kid` giả/không có trong JWKS → không có key → 401; nếu
  `kid` đúng nhưng chữ ký giả → verify thất bại.
- Lỗi từ `getPublicKeyPem` (401 do `UnauthorizedException`) được truyền qua `done(err)`.
- `validate(payload)` trả `{ id: payload.sub }` → `JwtAuthGuard` và mọi controller/gateway cũ dùng `req.user.id`
  **không đổi**.

### `AuthModule` (chat-service) — chỉ còn verify

Cung cấp `JWKS_OPTIONS` (`AUTH_JWKS_URL` mặc định `http://localhost:3010/.well-known/jwks.json`, `ttlMs` 10 phút,
`minRefetchMs` 10s), `JWT_VERIFY_OPTIONS`. Xoá `AuthService`, `AuthController`, DTO, và `npm uninstall bcrypt`
(chat-service không còn băm mật khẩu).

### `POST /ws-ticket`

`WsTicketController` mới: `JwtAuthGuard` → `WsTicketService.issue` → `{ ticket, expiresIn: 30 }`. Route cũ
`POST /auth/ws-ticket` **trả 404** (test kiểm — chứng minh đã chuyển hẳn).

### Test `jwt-auth.spec.ts` — 10 loại token

| Token | Kết quả | Chặn tấn công |
|---|---|---|
| Hợp lệ | 200 | — |
| Không có / rác | 401 | — |
| `kid` không công bố | 401 | Key lạ |
| `kid` đúng nhưng ký bằng private key **khác** | 401 | Giả mạo chữ ký |
| Hết hạn | 401 | Replay token cũ |
| Sai `iss` | 401 | Token của service khác |
| Sai `aud` | 401 | Token dành cho app khác |
| `alg: none` | 401 | Token không chữ ký |
| HS256 ký bằng public key | 401 | **Algorithm confusion** |

Mỗi hàng là một cuộc tấn công thật được mô phỏng. Đây là bộ test quan trọng nhất của phase.

### `test/instance.ts`

`createInstance()` gọi `acquireJwksServer()` trước khi dựng app (để `AUTH_JWKS_URL` đã có), `releaseJwksServer()` sau khi đóng.

---

## Task 7 — Xoá `User`/`RefreshToken` và FK khỏi chat DB

### Schema

Xoá model `User`, `RefreshToken`; bỏ relation `RoomMember.user` và `Message.sender`. Các cột `userId`, `senderId`,
`createdBy` vẫn là `String` (UUID) — **chỉ không còn FK**.

**Vì sao phải bỏ FK?** Không thể có khoá ngoại **xuyên database**. Hệ quả: DB không còn ép "userId tồn tại" → tính toàn vẹn chuyển lên **tầng ứng dụng**:
chỉ token do auth-service ký mới có `sub` hợp lệ. Đánh đổi chấp nhận (xoá user ở auth không kéo theo dữ liệu chat; chưa có luồng xoá user).

### Migration viết tay

```sql
ALTER TABLE "RoomMember" DROP CONSTRAINT "RoomMember_userId_fkey";
ALTER TABLE "Message"    DROP CONSTRAINT "Message_senderId_fkey";
DROP TABLE "RefreshToken";
DROP TABLE "User";
```

Thứ tự quan trọng: phải bỏ FK trước khi `DROP TABLE "User"`. **Không thể đảo ngược** nếu không có backup.
Bản thật có thêm **guard** — xem phần Điều chỉnh.

### Sửa test

`createUser` trong các spec đổi thành `{ id: randomUUID(), email, displayName }` — **không còn tạo hàng DB**.
`cleanDatabase` chỉ xoá `message`, `roomMember`, `room`. Số test giữ nguyên (86) — dấu hiệu refactor không làm mất test nào.

---

## Task 8 — web/ gọi hai service

| Lời gọi | Đích |
|---|---|
| `POST /api/register`, `/api/login` | `{AUTH_URL}/auth/register|login` |
| refresh token (trong `nest-fetch.ts`) | `{AUTH_URL}/auth/refresh` |
| `GET /api/ws-ticket` | `{NEST_URL}/ws-ticket` |
| rooms, messages, presence | `{NEST_URL}/...` (không đổi) |

`web/lib/auth.ts`: `AUTH_URL = process.env.AUTH_URL ?? 'http://localhost:3010'`. Kiểm bằng `tsc`, `next build`, và
`grep "NEST_URL}/auth"` không còn kết quả. (Phase 5 sẽ gộp tất cả thành một `GATEWAY_URL`.)

Đây là **thay đổi phá vỡ API công khai** (`/auth/*` đổi cổng; `/auth/ws-ticket` → `/ws-ticket`) — chấp nhận vì `web/` được sửa đồng bộ.

---

## Task 9 — Smoke test

`scripts/smoke-phase4.sh` chạy **hai process thật** (auth :3010, chat :3000), đi hết luồng:

```
chat từ chối anonymous (401)
→ register ở auth-service → access token
→ chat chấp nhận token của auth-service (200)   ← chứng minh JWKS hoạt động qua mạng thật
→ tạo room → xin ticket → WebSocket connect bằng ticket
→ auth-service /auth/me (200)
```

Sinh key mới bằng `gen-jwt-keys.sh` cho lần chạy → xác nhận key đi từ env → JWKS → chat-service. Kỳ vọng 7 dòng `ok`, không stack trace.

---

## Điều chỉnh sau khi triển khai

Đối chiếu với commit `335796e`, `ebe951a` và code thật:

| # | Plan | Code thật | Vì sao |
|---|---|---|---|
| 1 | Migration drop chỉ gồm 4 lệnh `DROP` | Thêm khối `DO $$ ... RAISE EXCEPTION` **guard**: nếu `"User"` còn dữ liệu mà chưa có bảng cờ `_users_migrated_to_auth` thì **từ chối chạy**; migration tự xoá bảng cờ khi xong | Migration là destructive: nếu ai đó quên chạy script migrate thì áp migration sẽ mất sạch user. Guard buộc đúng quy trình (freeze → migrate → xác nhận → mới drop). DB rỗng/test không bị ảnh hưởng (không có hàng → guard bỏ qua) |
| 2 | `migrateUsers` đọc hai bảng bằng hai `SELECT` riêng | Bọc trong `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY ... COMMIT` | Một **snapshot** nhất quán: user và token của họ không bị lệch nếu có ghi xen giữa hai câu `SELECT` (vd. token mới có `userId` mà user chưa được đọc). Vẫn cần đóng băng ghi cho cả cửa sổ migrate |
| 3 | `web/middleware.ts` (refresh khi access token hết hạn trước khi render `/chat`) vẫn gọi `NEST_URL/auth/refresh` | Đổi sang `AUTH_URL/auth/refresh` | Plan Task 8 chỉ sửa `nest-fetch.ts` và quên middleware → sau khi chat-service hết `/auth/refresh`, middleware sẽ refresh thất bại và đẩy user về login. Sửa ở commit `335796e`; spec ghi đã kiểm lại bằng ca "access token hỏng + refresh token hợp lệ" (middleware refresh qua auth-service) |
| 4 | Spec ghi script ở `scripts/migrate-users-to-auth-db.ts`, `JwksService.getKey` | Thực tế `auth-service/src/migration/migrate-users.ts` + CLI `auth-service/scripts/migrate-users-from-chat.ts`; hàm là `getPublicKeyPem` (trả PEM spki) | Đã sửa spec ở Task 9 Step 4 |

---

## Bảng quyết định thiết kế

| Quyết định | Lựa chọn | Lý do | Đã loại |
|---|---|---|---|
| Ký/verify | RS256 + JWKS | Chỉ auth-service ký được; rotate không redeploy | HS256 chung secret; RS256 + public key qua env |
| Cấu trúc repo | Thư mục `auth-service/` độc lập | Ép ranh giới, không import chéo | Nest monorepo `apps/*` |
| Dữ liệu cũ | Migrate bằng script, giữ `id`, rồi drop (có guard) | Không mất user; id vẫn khớp `Message.senderId` | Reset dữ liệu; giữ bản sao `User` ở chat DB (cần sync) |
| Gọi giữa service | Chỉ JWKS (chat → auth) | Đơn giản, ít phụ thuộc runtime | Endpoint nội bộ lookup user |
| `kid` | Thumbprint SHA-256 tự tính | Không thể cấu hình sai | Đặt tay |
| Verify | `algorithms: ['RS256']` + `iss` + `aud` | Chặn `none`, HS256 confusion, token hệ khác | Mặc định của thư viện |
| JWKS client | Cache + single-flight + rate-limit + stale-on-error | Chịu lỗi, chống dội auth-service | Gọi mỗi request; không cache |
| Test JWKS | HTTP server thật | Không mock logic verify | Mock `fetch` |
| Fail-fast | Thiếu/sai key → lỗi lúc khởi động | Lỗi lộ sớm | Lỗi lúc ký token đầu tiên |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Kịch bản | Kết quả |
|---|---|
| auth-service chết, chat-service đã có key trong cache | Vẫn verify bình thường (stale-on-error) |
| auth-service chết **trước** khi chat-service khởi động | chat-service vẫn lên; mọi request có token → 401 cho tới khi JWKS lấy được |
| Kẻ tấn công gửi hàng loạt token với `kid` ngẫu nhiên | Chỉ **tối đa 1 lần / 10s** gọi auth-service; còn lại 401 ngay từ cache |
| Rotate key: key mới đã ký token, chat-service chưa biết `kid` mới | Refetch (nếu ≥10s kể từ lần trước) → chấp nhận. Trong cửa sổ 10s có thể 401 ngắn |
| Private key bị lộ | Phải đổi key + (tuỳ) bỏ key cũ khỏi `JWT_PREVIOUS_PUBLIC_KEYS`; token cũ còn sống ≤15 phút. Public key lộ thì không sao |
| Một service bị hack | Kẻ tấn công chỉ có public key → không ký được token |
| Logout / bị phát hiện trộm refresh token | Chỉ thu hồi **refresh token**; access token đã phát còn dùng được ≤15 phút (đánh đổi của stateless) |
| Chạy migration drop khi chưa migrate user | **Guard từ chối** (`RAISE EXCEPTION`) |
| Chạy script migrate hai lần | Idempotent — không nhân đôi |
| Email của user cũ đã bị chiếm ở `auth_db` | Đối soát lệch → script thoát lỗi, đã ghi những hàng còn lại, chạy lại được sau khi xử lý |

---

## Giới hạn đã biết

- **Không thu hồi sớm access token** (≤ 15 phút) — đánh đổi cố hữu của verify stateless.
- **JWKS là phụ thuộc lúc chạy**: đã giảm bằng cache/stale-on-error/rate-limit; chưa có metric/alert (Phase 9). (Phase 9: không làm metric/alert; readiness của gateway cố ý không kiểm JWKS — xem [`phase9-explain`](./2026-12-07-phase9-health-readiness-explain.md).)
- **Mất toàn vẹn FK**: user bị xoá ở auth không kéo theo dữ liệu chat; cần sự kiện/broker (Phase 6+) khi có tính năng xoá user.
- **Migration drop không đảo ngược** nếu thiếu backup — luôn `pg_dump` trước.
- Chưa tự động rotate key theo lịch.
- *Quan sát thêm:* `GET /auth/me` ở auth-service gọi `findUniqueOrThrow` — user không tồn tại sẽ ra lỗi 500 thay vì 404 (hiếm vì token hợp lệ ⇒ user tồn tại, trừ khi user bị xoá).
- *Quan sát thêm:* `iss`/`aud` mặc định hardcode ở cả hai phía qua env — sai lệch cấu hình giữa service sẽ cho ra 401 hàng loạt (nên có test cấu hình khi deploy, Phase 9). (Phase 9: hoãn deploy; vẫn mở.)

---

## Tự kiểm tra

1. Vì sao RS256 an toàn hơn HS256 khi có nhiều service?
2. `kid` dùng để làm gì và vì sao tính bằng thumbprint?
3. `algorithms: ['RS256']` chặn hai kiểu tấn công nào? Mô tả cách "algorithm confusion" hoạt động.
4. Vì sao đọc `kid` từ header **chưa xác thực** vẫn an toàn?
5. `JwksService` có những lớp chống dội auth-service nào? Mỗi lớp được test thế nào?
6. Vì sao `fetchKeys` nuốt lỗi thay vì ném?
7. Vì sao phải migrate **trước** khi drop? Guard ở migration giải quyết rủi ro nào?
8. `skipDuplicates` giúp gì và tại sao vẫn cần bước đối soát?
9. Vì sao bỏ FK ở chat DB là bắt buộc, và hệ quả về toàn vẹn dữ liệu là gì?
10. Vì sao logout không vô hiệu hoá được access token ngay?
11. Plan quên sửa chỗ nào ở `web/`, và hậu quả nếu không sửa là gì?
12. `JWT_PREVIOUS_PUBLIC_KEYS` để làm gì? Chuyện gì xảy ra nếu bỏ qua khi rotate?
