# Phase 1 — Giải thích chi tiết: Auth + Rooms + Messages

> Bản đọc hiểu của plan
> [`2026-10-11-phase1-auth-rooms-messages-plan.md`](../plans/2026-10-11-phase1-auth-rooms-messages-plan.md)
> (spec: [`design`](../specs/2026-10-11-phase1-auth-rooms-messages-design.md),
> roadmap: [`roadmap`](../specs/2026-10-10-realtime-chat-v2-roadmap-design.md)).
>
> Với mỗi đoạn code: **nó nghĩa là gì → tại sao cần → tại sao chọn cách này → hoạt động thế nào.**
> Phase 1 là nền của mọi phase sau, nên giải thích kỹ hơn ở các khái niệm cơ bản (JWT, refresh token, cursor pagination).

---

## Mục lục

0. [Bài toán Phase 1 giải quyết](#0-bài-toán-phase-1-giải-quyết)
1. [Khái niệm cần nắm](#1-khái-niệm-cần-nắm)
2. [Bức tranh tổng thể](#2-bức-tranh-tổng-thể)
3. [Task 1 — Scaffold dự án](#task-1--scaffold-dự-án)
4. [Task 2 — Postgres, Prisma schema](#task-2--postgres-prisma-schema)
5. [Task 3 — PrismaService và nối Jest với DB test](#task-3--prismaservice-và-nối-jest-với-db-test)
6. [Task 4 — DTO và JwtModule](#task-4--dto-và-jwtmodule)
7. [Task 5–6 — register và login](#task-56--register-và-login)
8. [Task 7–10 — refresh token: xoay vòng, phát hiện dùng lại, hết hạn](#task-710--refresh-token-xoay-vòng-phát-hiện-dùng-lại-hết-hạn)
9. [Task 11 — logout](#task-11--logout)
10. [Task 12 — JwtStrategy, Guard, AuthController](#task-12--jwtstrategy-guard-authcontroller)
11. [Task 13–16 — Rooms: tạo, tham gia, liệt kê, gửi tin](#task-1316--rooms-tạo-tham-gia-liệt-kê-gửi-tin)
12. [Task 17–18 — Phân trang bằng cursor](#task-1718--phân-trang-bằng-cursor)
13. [Task 19 — RoomsController](#task-19--roomscontroller)
14. [Task 20 — Nghiệm thu thủ công](#task-20--nghiệm-thu-thủ-công)
15. [Bảng quyết định thiết kế](#bảng-quyết-định-thiết-kế)
16. [Chuyện gì xảy ra khi… (kịch bản)](#chuyện-gì-xảy-ra-khi-kịch-bản)
17. [Giới hạn và điều cần lưu ý](#giới-hạn-và-điều-cần-lưu-ý)
18. [Tự kiểm tra](#tự-kiểm-tra)

---

## 0. Bài toán Phase 1 giải quyết

Dựng **một NestJS monolith phẳng**: đăng ký / đăng nhập / làm mới phiên / đăng xuất, tạo & tham gia phòng,
gửi & đọc tin nhắn — chạy trên Postgres qua Prisma. Chưa có WebSocket, Redis, role, hay tách service.

**Vì sao bắt đầu từ monolith?** Nguyên tắc của roadmap: *chỉ tách service khi có lý do thật* (scale độc lập,
ranh giới dữ liệu rõ, công nghệ lưu trữ khác nhau). Bắt đầu nhỏ để hiểu từng quyết định rồi tách dần ở các
phase sau (auth-service ở Phase 4, gateway ở Phase 5…).

Phase này còn **sửa đúng từ đầu hai lỗi** của hệ thống gốc:

| # | Lỗi bản gốc | Cách làm đúng ở Phase 1 | Task |
|---|---|---|---|
| 1 | Refresh token bị **dùng lại** nhưng chỉ thu hồi đúng token đó → kẻ trộm vẫn giữ được các phiên khác | Phát hiện dùng lại → thu hồi **toàn bộ** phiên của user | 9 |
| 2 | Phân trang bằng `OFFSET`: tin mới chen vào giữa hai lần gọi làm **lặp hoặc sót** tin | Phân trang bằng **cursor `(createdAt, id)`**, không bao giờ `OFFSET` | 17, 18 |

---

## 1. Khái niệm cần nắm

### Xác thực (authentication)

| Thuật ngữ | Giải thích |
|---|---|
| **Access token (JWT)** | "Thẻ ra vào" ngắn hạn (15 phút). Server **không lưu** — chỉ cần kiểm chữ ký là biết hợp lệ (*stateless*) |
| **JWT** | JSON Web Token: 3 phần `header.payload.signature`. Payload ở đây chỉ có `{ sub: userId }`. Chữ ký tạo bằng `JWT_SECRET`, sửa payload là chữ ký sai |
| **Refresh token** | "Thẻ đổi thẻ" dài hạn (7 ngày): dùng để xin access token mới khi cái cũ hết hạn. Ở đây là chuỗi **ngẫu nhiên đục (opaque)**, server **có lưu** (*stateful*) |
| **Vì sao hai loại token?** | Access token ngắn hạn nên bị lộ cũng chỉ nguy hiểm ~15 phút; còn quyền "đăng nhập lâu dài" nằm ở refresh token — thứ server kiểm soát và thu hồi được |
| **Rotation (xoay vòng)** | Mỗi lần dùng refresh token, token cũ bị **thu hồi** và cấp token mới. Token chỉ dùng được **một lần** |
| **Reuse detection** | Nếu một token **đã thu hồi** lại được đem ra dùng ⇒ có người đang dùng bản sao (token bị đánh cắp). Phản ứng: thu hồi mọi phiên |
| **Hash** | Biến chuỗi thành "dấu vân tay" một chiều. Lưu hash thay vì token gốc |
| **bcrypt** | Hàm hash **chậm có chủ đích** cho mật khẩu (chống dò mật khẩu hàng loạt) |
| **Guard / Passport / Strategy** | Cơ chế NestJS chặn request chưa xác thực. Strategy mô tả *cách* xác thực (ở đây: đọc Bearer JWT) |

### Dữ liệu và kiểm thử

| Thuật ngữ | Giải thích |
|---|---|
| **Prisma** | ORM: khai báo bảng bằng `schema.prisma`, sinh client TypeScript có kiểu |
| **Migration** | File SQL ghi lại thay đổi cấu trúc DB, áp dụng lần lượt |
| **DTO** | Lớp mô tả hình dạng dữ liệu đầu vào + luật kiểm tra (`class-validator`) |
| **Cursor pagination** | Phân trang theo "điểm đánh dấu" (bản ghi cuối trang trước) thay vì theo số thứ tự |
| **OFFSET pagination** | "Bỏ qua N dòng đầu" — dễ sai khi dữ liệu thay đổi giữa hai lần gọi, và chậm khi N lớn |
| **TDD** | Viết test thất bại trước → viết code tối thiểu cho pass → (refactor) |
| **Test với DB thật** | Không mock Prisma; chạy trên Postgres thật (cổng riêng) để bắt lỗi ở biên DB |

---

## 2. Bức tranh tổng thể

```
 Client
   │
   ├── POST /auth/register | /auth/login | /auth/refresh | /auth/logout     (không cần token, trừ logout nhận refresh token)
   ├── GET  /auth/me                                                          (cần Bearer access token)
   │
   └── (cần Bearer access token)
        POST /rooms                       tạo phòng (người tạo tự thành thành viên)
        POST /rooms/:roomId/join          tham gia phòng
        GET  /rooms                       phòng mình đã tham gia
        POST /rooms/:roomId/messages      gửi tin   (403 nếu không phải thành viên)
        GET  /rooms/:roomId/messages      đọc tin, cursor pagination (403 nếu không phải thành viên)

 NestJS app (một process)
   AuthModule ──┐
                ├── PrismaModule (@Global) ──► Postgres (chat_dev / chat_test)
   RoomsModule ─┘
```

Năm model: `User`, `RefreshToken`, `Room`, `RoomMember`, `Message`.

**Thứ tự Task** (và nhịp TDD): Task 1–4 là hạ tầng/scaffold (**không TDD**: không có logic để test). Task 5–11 là
`AuthService` (TDD từng hàm). Task 12 là controller (scaffold). Task 13–18 là `RoomsService` (TDD). Task 19 là
controller. Task 20 là nghiệm thu. Quy tắc của plan: **chỉ TDD cho `AuthService.refresh()` và `RoomsService.getMessages()`**
*bắt buộc*; schema, controller, DTO không cần viết test trước.

---

## Task 1 — Scaffold dự án

**Mục tiêu:** một app NestJS trống chạy được, có `npm test` và `npm run build`.

| File | Vai trò |
|---|---|
| `package.json` | Dependency: NestJS 10, Prisma, `@nestjs/jwt` + `passport-jwt`, `bcrypt`, `class-validator`/`class-transformer`, Jest + `ts-jest` |
| `tsconfig.json` | `emitDecoratorMetadata` + `experimentalDecorators` (**bắt buộc** để NestJS DI hoạt động), `strictNullChecks`, `noImplicitAny` |
| `tsconfig.build.json` | Khi build **loại** `*spec.ts` và `test/` ra khỏi bản chạy thật |
| `.gitignore` | Có `.env` và `.env.test` — **không commit bí mật** |
| `src/main.ts` | Khởi động app, đăng ký `ValidationPipe` toàn cục |

```ts
app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
```

- `ValidationPipe` tự kiểm tra mọi request body theo DTO (xem Task 4).
- `whitelist: true`: **loại bỏ field thừa** không khai báo trong DTO. Chặn việc client nhét thêm field (ví dụ `isAdmin: true`) mà code không biết.
- `transform: true`: tự đổi dữ liệu thô thành instance của lớp DTO.
- Cổng: `process.env.PORT ?? 3000`.

**Flat monolith, không `apps/*`** (workspace): cố ý, để tránh phức tạp quá sớm.

---

## Task 2 — Postgres, Prisma schema

**Mục tiêu:** hai Postgres (dev + test) và các bảng.

### 2.1 `docker-compose.yml`

Hai container Postgres 16: `postgres-dev` cổng **5432** (DB `chat_dev`), `postgres-test` cổng **5433** (DB `chat_test`).
**Vì sao tách DB test, cổng khác?** Test sẽ xóa sạch dữ liệu trước mỗi case (`cleanDatabase`); nếu chung DB với dev
thì mỗi lần chạy test là xóa dữ liệu bạn đang dùng. Hai DB khác cổng ⇒ không thể nhầm.

`.env` / `.env.test` giữ `DATABASE_URL`, `JWT_SECRET`, `PORT` — gitignore, nên giá trị được ghi trong plan để người khác tạo lại.

### 2.2 Các model

| Model | Trường chính | Vì sao |
|---|---|---|
| `User` | `email @unique`, `passwordHash`, `displayName` | `@unique` ⇒ DB tự chặn trùng email; chỉ lưu **hash** mật khẩu |
| `RefreshToken` | `tokenHash @unique`, `revokedAt?`, `expiresAt`, `userId` (+ index) | Lưu **hash** token; `revokedAt` null = còn hiệu lực; index theo `userId` để thu hồi hàng loạt nhanh |
| `Room` | `name`, `createdBy` | |
| `RoomMember` | khóa chính **kép** `(roomId, userId)` | Mỗi người chỉ là thành viên một lần mỗi phòng — DB đảm bảo |
| `Message` | `roomId`, `senderId`, `content`, `createdAt`, **index `(roomId, createdAt, id)`** | Index khớp đúng thứ tự dùng trong phân trang cursor (Task 17) |

`@default(uuid())` cho id: không đoán được, không tiết lộ số lượng bản ghi.

### 2.3 Migration

```bash
npx prisma migrate dev --name init     # tạo file migration + áp vào chat_dev + sinh Prisma Client
npm run prisma:migrate:test            # áp CÙNG migration vào chat_test (migrate deploy qua .env.test)
```

`migrate dev` dành cho **phát triển** (có thể tạo migration mới); `migrate deploy` chỉ **áp dụng** migration có sẵn, không tạo mới — dùng cho DB test/production.

---

## Task 3 — PrismaService và nối Jest với DB test

**Mục tiêu:** một client Prisma dùng chung cho cả app, và Jest chạy trên DB test.

### 3.1 `PrismaService`

```ts
@Injectable()
export class PrismaService extends PrismaClient implements OnModuleInit, OnModuleDestroy {
  async onModuleInit() { await this.$connect(); }
  async onModuleDestroy() { await this.$disconnect(); }
}
```

Kế thừa `PrismaClient` để mọi service gọi `this.prisma.user...` trực tiếp. `onModuleInit/Destroy` mở/đóng kết nối đúng vòng đời app (đóng để Jest không treo).

### 3.2 `PrismaModule` — `@Global()`

Đánh dấu global nên `AuthModule`, `RoomsModule` dùng `PrismaService` mà **không phải import lại**. Lợi ích: một client = một connection pool cho cả app.

### 3.3 Jest nối với DB test

- `test/jest.env.ts` nạp `.env.test` bằng `dotenv` — chạy qua `setupFiles` **trước** khi bất kỳ file test nào import module, để `DATABASE_URL` trỏ đúng DB test.
- `test/db-cleanup.ts` — `cleanDatabase(prisma)` xóa theo thứ tự **an toàn khóa ngoại**:

```ts
await prisma.message.deleteMany();       // bảng con trước
await prisma.roomMember.deleteMany();
await prisma.refreshToken.deleteMany();
await prisma.room.deleteMany();
await prisma.user.deleteMany();          // bảng cha sau cùng
```

Xóa bảng cha trước sẽ vi phạm khóa ngoại. Gọi trong `beforeEach` ⇒ mỗi test bắt đầu từ DB trống, **độc lập** nhau.

- **Test "sanity" tạm thời:** viết một spec chỉ để xác nhận kết nối DB test rồi **xóa đi** — kiểm hạ tầng, không phải test vĩnh viễn.

---

## Task 4 — DTO và JwtModule

### 4.1 DTO

```ts
export class RegisterDto {
  @IsEmail()            email!: string;
  @MinLength(8)         password!: string;
  @IsString() @MinLength(1) displayName!: string;
}
```

DTO là **hàng rào đầu vào**: kết hợp với `ValidationPipe` (Task 1), request sai định dạng bị chặn bằng `400` *trước khi* vào service. `!` sau tên field báo TypeScript "field này chắc chắn có giá trị" (do pipe gán).
`LoginDto` (email + password), `RefreshDto` (`refreshToken`).

### 4.2 `JwtModule.registerAsync`

```ts
secret: config.get<string>('JWT_SECRET'),
signOptions: { expiresIn: '15m' },
```

- `registerAsync` + `ConfigService`: đọc secret từ biến môi trường **lúc chạy** (không hard-code trong code).
- `expiresIn: '15m'`: access token sống 15 phút.
- `ConfigModule.forRoot({ isGlobal: true })` thêm vào `AppModule`.

> Task này tham chiếu `AuthService` chưa tồn tại nên **dự án chưa biên dịch** cho tới Task 5; plan dặn không chạy `typecheck` trước đó.

---

## Task 5–6 — register và login

### 5.1 `issueTokens(userId)` — hàm dùng chung

```ts
const accessToken  = await this.jwtService.signAsync({ sub: userId });
const refreshToken = randomBytes(48).toString('hex');                       // 96 ký tự hex, ngẫu nhiên mật mã học
const tokenHash    = createHash('sha256').update(refreshToken).digest('hex');
const expiresAt    = new Date(Date.now() + 7 * 24 * 60 * 60 * 1000);        // +7 ngày
await this.prisma.refreshToken.create({ data: { userId, tokenHash, expiresAt } });
return { accessToken, refreshToken };
```

| Chi tiết | Vì sao |
|---|---|
| `randomBytes(48)` | Ngẫu nhiên an toàn (CSPRNG), 384 bit — không đoán được. **Không dùng `Math.random`** |
| Chỉ lưu `sha256(token)` | Nếu DB bị lộ, kẻ tấn công **không có token dùng được** (chỉ có hash một chiều). Token gốc chỉ tồn tại ở client |
| **SHA-256, không phải bcrypt** | Mật khẩu do con người đặt (entropy thấp) → cần hash chậm bcrypt để chống dò. Refresh token đã là **384 bit ngẫu nhiên**, không thể dò → hash nhanh là đủ, và tra cứu theo hash cần nhanh (`@unique` index) |
| Payload JWT chỉ `{ sub }` | Càng ít thông tin càng tốt; `sub` (subject) là userId theo chuẩn JWT |

### 5.2 `register`

```ts
existing → ConflictException('Email already registered')   // 409
passwordHash = await bcrypt.hash(dto.password, 10)         // cost 10
user = prisma.user.create(...)
return this.issueTokens(user.id)                           // đăng ký xong đăng nhập luôn
```

- `bcrypt` có **salt tự động** (mỗi lần hash ra kết quả khác nhau) và **cost 10** (độ chậm: 2¹⁰ vòng). Test khẳng định `passwordHash !== 'password123'`.
- Trả luôn cặp token: người dùng không phải đăng nhập lại sau khi đăng ký.

### 6.1 `login`

```ts
user = findUnique(email); if (!user) throw new UnauthorizedException('Invalid credentials');
valid = await bcrypt.compare(password, user.passwordHash); if (!valid) throw new UnauthorizedException('Invalid credentials');
return this.issueTokens(user.id);
```

**Cùng một thông báo `Invalid credentials` cho cả "email không tồn tại" và "sai mật khẩu".** Nếu hai trường hợp trả khác nhau, kẻ tấn công dò được email nào có tài khoản (*user enumeration*). `bcrypt.compare` so sánh hash an toàn.

(Lưu ý: `register` trả `409` khi trùng email nên *có* lộ email đã đăng ký — đánh đổi quen thuộc giữa UX và riêng tư; ngoài phạm vi phase này.)

---

## Task 7–10 — refresh token: xoay vòng, phát hiện dùng lại, hết hạn

Đây là phần **quan trọng nhất** của Phase 1 (và là lỗi #1 cần sửa). Plan xây dần qua 4 task theo TDD; đây là hàm cuối cùng:

```ts
async refresh(refreshToken) {
  const tokenHash = sha256(refreshToken);
  const stored = await prisma.refreshToken.findUnique({ where: { tokenHash } });

  if (!stored) throw new UnauthorizedException('Invalid refresh token');            // ① không biết token này

  if (stored.revokedAt) {                                                            // ② token ĐÃ thu hồi mà vẫn bị dùng
    await prisma.refreshToken.updateMany({ where: { userId: stored.userId, revokedAt: null },
                                           data: { revokedAt: new Date() } });         //    thu hồi TẤT CẢ phiên còn lại
    throw new UnauthorizedException('Session revoked — please log in again');
  }

  if (stored.expiresAt < new Date()) throw new UnauthorizedException('Refresh token expired');   // ③ hết hạn

  await prisma.refreshToken.update({ where: { id: stored.id }, data: { revokedAt: new Date() } }); // ④ thu hồi token cũ
  return this.issueTokens(stored.userId);                                            // ⑤ cấp cặp mới
}
```

### 7.1 Vì sao cần *xoay vòng* (Task 7)?

Mỗi refresh token chỉ dùng **một lần**: dùng xong thì bị đánh dấu `revokedAt`, và client nhận token mới. Nhờ vậy cửa sổ nguy hiểm của một token bị lộ rất hẹp — và (quan trọng hơn) **việc dùng lại trở thành dấu hiệu phát hiện được**.

Task 7 chỉ làm đường "hạnh phúc" (cố tình chưa đủ): test khẳng định token cũ có `revokedAt` khác null, token mới `revokedAt` là null, và token mới khác token cũ.

### 7.2 Task 8 — chỉ khóa thông báo lỗi

Không thêm code; thêm test `'Invalid refresh token'` để **ghim thông điệp lỗi** làm rào chắn hồi quy. Plan nói rõ: test này pass ngay vì nhánh `!stored` đã có từ Task 7 — có chủ đích.

### 7.3 Task 9 — phát hiện dùng lại và thu hồi **toàn bộ** (sửa lỗi #1)

**Kịch bản tấn công:**

```
1. Kẻ trộm lấy được refresh token T1 của Erin.
2. Erin dùng T1 → cấp T2, T1 bị thu hồi.
3. Kẻ trộm đem T1 (đã thu hồi) ra dùng.
   → Server thấy token ĐÃ thu hồi bị dùng lại  ⇒ chắc chắn có 2 bên cùng giữ T1  ⇒ đã bị đánh cắp.
   → Phản ứng: thu hồi mọi phiên của Erin (cả T2 và các phiên ở thiết bị khác).
```

Vì sao **thu hồi tất cả** mà không chỉ token vừa dùng lại? Server **không phân biệt được ai là Erin thật, ai là kẻ trộm** — cả hai cùng cầm T1. Cách an toàn duy nhất là buộc mọi người đăng nhập lại bằng mật khẩu. Bản gốc chỉ thu hồi đúng token được dùng lại nên kẻ trộm vẫn giữ T2 → lỗ hổng.

Test (có hai phiên A và B của cùng user): xoay A một lần → dùng lại A cũ → phải báo `Session revoked` → và **B, chưa từng bị dùng lại, cũng phải chết** (`refresh(sessionB)` cũng ném `Session revoked`). Lần chạy đầu test này **đỏ ở khẳng định thứ hai** vì `sessionB` vẫn refresh được — đúng nhịp TDD.

`updateMany({ where: { userId, revokedAt: null } })`: chỉ thu hồi các token **còn hiệu lực** của user đó.

### 7.4 Task 10 — token hết hạn

`if (stored.expiresAt < new Date())` đặt **sau** kiểm tra `revokedAt` và **trước** bước xoay. Test tạo trực tiếp một token có `expiresAt` 1 giây trong quá khứ (không chờ 7 ngày thật) rồi khẳng định `'Refresh token expired'`.

Thứ tự kiểm tra có ý nghĩa: *đã thu hồi* ⇒ nghi bị trộm (nặng hơn) nên kiểm trước; *hết hạn* chỉ là hết hạn tự nhiên, không thu hồi gì thêm.

### 7.5 Ba thông báo lỗi khác nhau — vì sao?

| Tình huống | Thông báo | Ý nghĩa với client |
|---|---|---|
| Token không tồn tại | `Invalid refresh token` | Gửi sai / giả mạo |
| Đã thu hồi (dùng lại) | `Session revoked — please log in again` | Bị phát hiện đánh cắp; phải đăng nhập lại |
| Hết hạn | `Refresh token expired` | Hết phiên bình thường |

Phân biệt để client hiển thị đúng và để log/giám sát nhận ra sự cố bảo mật.

### 7.6 Lưu ý (quan sát thêm, ngoài plan)

`refresh()` làm "tìm → cập nhật" thành nhiều bước không nằm trong một transaction. Nếu hai request **cùng lúc** gửi cùng một token chưa thu hồi, cả hai có thể cùng qua kiểm tra rồi cùng cấp token mới. Plan không đề cập tình huống này; cần biết nếu sau này gặp client gọi refresh trùng lặp.

---

## Task 11 — logout

```ts
await prisma.refreshToken.updateMany({ where: { tokenHash, revokedAt: null }, data: { revokedAt: new Date() } });
return { success: true };
```

- Thu hồi **đúng một token** được gửi lên — không thu hồi hàng loạt (khác với phát hiện dùng lại). Đăng xuất ở thiết bị này không đá thiết bị khác ra.
- `updateMany` (không phải `update`) và **luôn trả `{ success: true }`**: logout là *idempotent* — token không tồn tại hoặc đã thu hồi cũng không báo lỗi, không tiết lộ token có hợp lệ hay không.
- Test: đăng xuất phiên A → A bị thu hồi, **phiên B vẫn refresh được**.
- `@HttpCode(200)` trong controller: POST mặc định trả 201, nhưng logout không "tạo" gì nên trả 200.

---

## Task 12 — JwtStrategy, Guard, AuthController

### 12.1 `JwtStrategy`

```ts
super({ jwtFromRequest: ExtractJwt.fromAuthHeaderAsBearerToken(),   // đọc "Authorization: Bearer <token>"
        ignoreExpiration: false,                                      // token hết hạn → từ chối
        secretOrKey: config.get<string>('JWT_SECRET')! });
async validate(payload: { sub: string }) { return { id: payload.sub }; }
```

Passport kiểm chữ ký + hạn rồi gọi `validate`; giá trị trả về được gắn vào `req.user`. Vì token **stateless**, `validate` **không truy vấn DB** — nhanh, và là nền của Phase 4 (verify JWT mà không gọi lại auth-service). Đổi lại: access token đã phát hành **không thu hồi được** trong 15 phút của nó (đánh đổi cố hữu của JWT).

### 12.2 `JwtAuthGuard`

`class JwtAuthGuard extends AuthGuard('jwt')` — bọc strategy thành guard dùng được bằng `@UseGuards(JwtAuthGuard)`. Thiếu/sai token ⇒ `401`.

### 12.3 `AuthController`

| Route | Bảo vệ | Ghi chú |
|---|---|---|
| `POST /auth/register`, `/login`, `/refresh` | không | (là các route để lấy token) |
| `POST /auth/logout` | không (nhận refresh token trong body) | `200` |
| `GET /auth/me` | `JwtAuthGuard` | Trả `{ id, email, displayName }` — **không trả `passwordHash`** |

Controller **chỉ nối HTTP với service** (nguyên tắc "mỗi file một trách nhiệm"), không chứa logic nghiệp vụ.

---

## Task 13–16 — Rooms: tạo, tham gia, liệt kê, gửi tin

### 13. `createRoom`

```ts
prisma.room.create({ data: { name, createdBy: userId, members: { create: { userId } } } });
```

**Nested write:** tạo phòng và tạo luôn dòng `RoomMember` của người tạo **trong một thao tác** (Prisma bọc trong một transaction). Không thể xảy ra tình trạng "phòng có mà người tạo không phải thành viên".

### 14. `joinRoom`

```ts
room = findUnique(roomId); if (!room) throw new NotFoundException('Room not found');   // 404
return prisma.roomMember.upsert({ where: { roomId_userId: {...} }, create: {...}, update: {} });
```

- `upsert` với `update: {}`: đã là thành viên thì **không làm gì và không lỗi** — *idempotent*. Gọi join hai lần vẫn ổn (test riêng).
- `roomId_userId` là tên Prisma tự sinh cho khóa chính kép.
- Phòng ở Phase 1 là **công khai**: ai biết `roomId` cũng join được (không có lời mời/quyền — role để dành Phase 10).

### 15. `listRooms`

Lấy các `RoomMember` của user rồi `include: { room: true }` và `map` ra `Room`. Test: chỉ thấy phòng mình đã tham gia, không thấy phòng của người khác.

### 16. `sendMessage` và `assertMember`

```ts
private async assertMember(userId, roomId) {
  const membership = await prisma.roomMember.findUnique({ where: { roomId_userId: { roomId, userId } } });
  if (!membership) throw new ForbiddenException('Not a member of this room');   // 403
}
```

- **Một hàm kiểm tra quyền dùng chung** cho `sendMessage` và `getMessages` (và về sau cả `markRead` ở Phase 7) — tránh lặp và tránh quên.
- **403 (Forbidden) chứ không phải 404:** người dùng *đã đăng nhập* nhưng *không có quyền* với phòng này.
- `sendMessage` kiểm tra thành viên **trước** khi tạo tin.

---

## Task 17–18 — Phân trang bằng cursor

Đây là lỗi #2: bản gốc dùng `OFFSET`.

### 17.1 Vì sao `OFFSET` sai?

```
Trang 1 (limit=2, OFFSET 0)  → lấy 2 tin mới nhất: [m5, m4]
   ... có tin m6 mới chen vào ...
Trang 2 (limit=2, OFFSET 2)  → danh sách giờ là [m6, m5, m4, m3, ...], bỏ 2 đầu → [m4, m3]
                                                                       m4 bị LẶP, và có thể sót tin khác
```
Thêm nữa, `OFFSET N` buộc DB **đếm qua N dòng** nên càng về sau càng chậm.

### 17.2 Cursor là gì và hoạt động thế nào

Cursor = **vị trí của bản ghi cuối cùng của trang trước**, dạng chuỗi `` `${createdAt.toISOString()}|${id}` ``.
Trang kế tiếp lấy "những tin **cũ hơn** vị trí đó":

```ts
where.OR = [
  { createdAt: { lt: cursorCreatedAt } },                       // cũ hơn hẳn
  { createdAt: cursorCreatedAt, id: { lt: cursorId } },         // cùng thời điểm nhưng id nhỏ hơn
];
orderBy: [{ createdAt: 'desc' }, { id: 'desc' }],
take: limit + 1,
```

Vì sao khóa là **cặp `(createdAt, id)`** mà không chỉ `createdAt`? Hai tin có thể có **cùng `createdAt`** (độ phân giải mili-giây, đặc biệt khi gửi đồng thời). Nếu chỉ so `createdAt`, dùng `<` sẽ **bỏ sót** tin cùng thời điểm; dùng `<=` sẽ **lặp**. Thêm `id` làm *tiêu chí phá hòa* cho thứ tự **toàn phần**: không bao giờ hai tin "bằng nhau". Index `(roomId, createdAt, id)` khớp đúng thứ tự này nên truy vấn hiệu quả.

### 17.3 `take: limit + 1` — mẹo biết còn trang nữa không

Lấy dư **một** dòng. Nếu nhận về nhiều hơn `limit` ⇒ **còn trang sau** (`hasMore`), bỏ dòng dư đi, và `nextCursor` lấy từ dòng cuối của trang. Không cần một truy vấn `COUNT` riêng.

```ts
const hasMore = rows.length > limit;
const page = hasMore ? rows.slice(0, limit) : rows;
const last = page[page.length - 1];                       // bản ghi CŨ NHẤT của trang (vì đang sắp giảm dần)
const nextCursor = hasMore ? `${last.createdAt.toISOString()}|${last.id}` : null;
return { items: page.reverse(), nextCursor };             // đảo lại: trả cũ → mới
```

- DB trả **mới → cũ** (để lấy "N tin mới nhất" trước), nhưng API trả mỗi trang theo **cũ → mới** (thứ tự đọc tự nhiên). Hàm `reverse()` thực hiện điều đó.
- `cursor.lastIndexOf('|')`: tách ở dấu `|` **cuối cùng** (ISO date không chứa `|`).
- Hết dữ liệu ⇒ `nextCursor = null`.

### 17.4 Test Task 17

Seed 5 tin (`message-0..4`, `createdAt` tăng dần), limit 2: trang 1 = `[message-3, message-4]` (có `nextCursor`), trang 2 = `[message-1, message-2]`, trang 3 = `[message-0]` với `nextCursor = null`. Cũng có test **403 khi không phải thành viên**.

### 18. Task 18 — hai ca "độc" (chỉ thêm test)

Plan nói rõ: không đổi code — đây là **kiểm chứng hồi quy**: nếu fail thì là do viết sai Task 17 (ví dụ dùng `<=` hoặc quên phá hòa bằng `id`), **không được** sửa test cho dễ.

1. **Cùng `createdAt`:** tạo hai tin cùng một `Date`, kiểm trang 1 trả tin có `id` lớn hơn, trang 2 trả tin có `id` nhỏ hơn — **không sót, không lặp**.
2. **Chèn giữa hai lần gọi:** lấy trang 1, **chèn một tin mới** (mới hơn tất cả), rồi lấy trang 2 bằng cursor → kết quả trang 2 **không bị dịch** (vẫn là `message-0, message-1`). Đây chính là điểm `OFFSET` thất bại mà cursor chống được, vì cursor neo vào *một bản ghi cụ thể*, không phải *vị trí tương đối*.

---

## Task 19 — RoomsController

```ts
@Controller('rooms') @UseGuards(JwtAuthGuard)   // áp guard cho TOÀN BỘ controller
```

Năm route (xem sơ đồ ở Phần 2). Chi tiết:

- `getMessages` đọc `cursor` và `limit` từ query string; `limit` đi qua `parseInt(limit, 10)`, mặc định 20.
- `@Req() req: { user: { id: string } }`: `req.user` do `JwtStrategy.validate` gắn.
- `RoomsModule` import `PassportModule`; `AppModule` import `RoomsModule`.
- Kết quả xác nhận: `typecheck` + `npm test` — **21 test** (10 auth + 11 rooms).

---

## Task 20 — Nghiệm thu thủ công

Chạy app thật trên **DB dev** và kiểm bằng `curl`:

| Bước | Mong đợi |
|---|---|
| `register` | `201` + `{accessToken, refreshToken}` |
| `/auth/me` có/không token | `200` có thông tin / `401` |
| `refresh` token gốc | `200` + cặp mới (lưu là `<rotated>`) |
| `refresh` lại token gốc | `401 Session revoked — please log in again` |
| `refresh` `<rotated>` | `401` — **xác nhận thu hồi hàng loạt trên DB thật** |
| Tạo phòng, gửi tin, đọc tin | `201`, `201`, `200` với `{items, nextCursor: null}` |
| Người khác chưa join gửi/đọc | `403` |
| `typecheck` + `npm test` | sạch, 21 test |

Mục đích: unit/integration test xanh **chưa đủ** — cần chứng kiến chuỗi hoạt động thật trên một server thật.

---

## Bảng quyết định thiết kế

| Quyết định | Vì sao | Phương án đã loại |
|---|---|---|
| Monolith phẳng (không `apps/*`) | Tránh phức tạp sớm; tách khi có lý do thật | Tách 6 service ngay từ đầu |
| Access JWT ngắn hạn (15m) + refresh opaque dài hạn (7d) | Rủi ro lộ access token hẹp; quyền lâu dài do server kiểm soát | Một token dài hạn; JWT cho cả hai |
| Refresh token ngẫu nhiên 48 byte, lưu **SHA-256** | DB lộ cũng không có token dùng được; token đã đủ entropy nên hash nhanh là đủ | Lưu token gốc; dùng bcrypt cho token |
| Xoay vòng mỗi lần dùng | Token dùng một lần ⇒ dùng lại là tín hiệu phát hiện | Token giữ nguyên đến khi hết hạn |
| Phát hiện dùng lại ⇒ thu hồi **tất cả** phiên | Không phân biệt được kẻ trộm với chủ thật | Chỉ thu hồi token bị dùng lại (lỗi #1 của bản gốc) |
| `logout` thu hồi đúng một token | Đăng xuất một thiết bị không ảnh hưởng thiết bị khác | Thu hồi mọi phiên |
| Cùng thông báo cho "sai email" và "sai mật khẩu" | Chống dò tài khoản tồn tại | Thông báo riêng từng trường hợp |
| Cursor `(createdAt, id)` | Không lặp/sót khi có insert; có phá hòa; dùng index hiệu quả | `OFFSET`/`skip` (lỗi #2); cursor chỉ `createdAt` |
| `take: limit + 1` | Biết còn trang sau không cần `COUNT` | Truy vấn đếm riêng |
| `assertMember` dùng chung, ném `403` | Một nơi duy nhất kiểm quyền; người đã đăng nhập nhưng thiếu quyền ⇒ 403 | Lặp kiểm tra trong từng hàm |
| `ValidationPipe` `whitelist` + DTO | Chặn đầu vào sai và field thừa | Tin body từ client |
| Test với **Postgres thật**, DB test cổng riêng | Bug thật ở biên DB; không xóa nhầm dữ liệu dev | Mock Prisma |
| Chỉ TDD bắt buộc cho `refresh()` và `getMessages()` | Chỗ có logic dễ sai; schema/controller/DTO không cần test trước | TDD mọi thứ |

---

## Chuyện gì xảy ra khi… (kịch bản)

| Tình huống | Kết quả |
|---|---|
| Đăng ký email đã có | `409 Email already registered` |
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

---

## Giới hạn và điều cần lưu ý

**Nằm trong phạm vi bị hoãn có chủ đích** (plan/Global Constraints): WebSocket/realtime, presence/Redis, tách service, role trong phòng, rate limit, tìm kiếm, thông báo, analytics.

**Quan sát thêm** (không có trong spec — tôi rút ra khi đọc plan, cần kiểm lại nếu quan trọng):

1. **Access token không thu hồi được** trong 15 phút còn lại (bản chất stateless JWT). Khi reuse detection thu hồi mọi phiên, access token đã phát hành vẫn dùng được đến lúc hết hạn.
2. **`refresh()` không atomic:** hai request cùng lúc với cùng một token có thể cùng thành công (xem 7.6).
3. **`limit` không được kiểm tra chặn trên/dưới:** `parseInt` có thể ra `NaN`, âm, hoặc rất lớn. Plan không đặt giới hạn.
4. **Phòng công khai:** ai biết `roomId` đều `join` được.
5. **Không giới hạn tần suất** đăng nhập/đăng ký (chống dò mật khẩu).
6. **`register` lộ email đã tồn tại** qua `409`.

---

## Tự kiểm tra

1. Vì sao dùng **hai** loại token thay vì một? Mỗi loại stateful hay stateless, và vì sao?
2. Vì sao lưu `sha256(refreshToken)` mà không lưu token gốc? Vì sao SHA-256 mà không bcrypt cho token nhưng lại dùng bcrypt cho mật khẩu?
3. Mô tả kịch bản tấn công mà reuse detection chặn được. Vì sao phải thu hồi **tất cả** phiên chứ không chỉ token bị dùng lại?
4. Vì sao kiểm tra `revokedAt` đặt trước kiểm tra `expiresAt`?
5. Vì sao `login` trả cùng một lỗi cho sai email và sai mật khẩu?
6. `OFFSET` hỏng ở đâu khi có tin mới chen vào? Cursor khắc phục bằng cách nào?
7. Vì sao cursor cần cặp `(createdAt, id)` thay vì chỉ `createdAt`? Điều gì xảy ra với `<` và `<=` nếu chỉ dùng `createdAt`?
8. `take: limit + 1` dùng để làm gì? Vì sao phải `reverse()` ở cuối?
9. Vì sao `createRoom` dùng nested write? Điều gì có thể hỏng nếu tạo phòng và thành viên bằng hai lệnh riêng?
10. Vì sao `joinRoom` dùng `upsert` với `update: {}`?
11. Vì sao `cleanDatabase` xóa theo thứ tự `message → roomMember → refreshToken → room → user`?
12. Task 8 và Task 18 không thêm code mà chỉ thêm test — vì sao vẫn đáng làm?
