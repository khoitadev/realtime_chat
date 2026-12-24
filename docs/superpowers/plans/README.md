# Cách viết và kiểm chứng plan ("plan thực thi")

Thư mục này chứa **plan từng phase**. Mỗi plan là **một tài liệu duy nhất** gộp hai thứ trước đây tách rời:

- **plan** (các bước làm, code đầy đủ), và
- **explain** (giải thích: nó nghĩa là gì, vì sao cần, vì sao chọn cách này, hoạt động thế nào).

Mục tiêu: một người đọc plan **từ trên xuống dưới, làm đúng từng bước**, sẽ ra đúng code của phase đó và mọi test xanh — **không cần biết lịch sử git**, không đụng lỗi mà người đi trước đã gặp.

Plan được **kiểm chứng bằng máy** (xem [§7](#7-kiểm-chứng-bằng-máy-replay)): một công cụ áp dụng plan lần lượt lên commit nền của phase, chạy lệnh thật (Postgres/Redis/RabbitMQ/Elasticsearch thật, không mock), rồi so kết quả với commit cuối phase. Plan chỉ được coi là xong khi replay xanh.

---

## 1. Bố cục một file plan

Tên file: `YYYY-MM-DD-phaseN-<chủ-đề>-plan.md`. Dòng đầu tiên sau tiêu đề là **header replay** (comment HTML, người đọc không thấy):

```
<!-- replay: base=<sha> end=<sha> [ignore=glob1,glob2] -->
```

- `base` = commit cuối của phase trước (trạng thái code người đọc bắt đầu).
- `end` = commit code cuối của phase này (kết quả phải khớp).
- `ignore` = thêm glob muốn bỏ qua khi so sánh (mặc định đã bỏ qua `docs/**`, `package-lock.json`, `dist`, `node_modules`, `*.tsbuildinfo`; `package.json` chỉ so tên dependency, không so số phiên bản).

Các mục, theo thứ tự (đánh số `0, 1, 2…` như explain cũ):

| Mục | Nội dung |
|---|---|
| Đầu trang | Tên phase; 1 đoạn "phase này làm gì"; liên kết spec; **trạng thái xác minh** (ngày replay xanh, commit base/end); điều kiện đọc trước (phase trước) |
| **0. Bài toán** | Vấn đề thật mà phase giải, bảng *vấn đề → cách giải*; vì sao phải làm lúc này |
| **1. Khái niệm cần nắm** | Bảng thuật ngữ ngắn (nghĩa đơn giản, liên hệ code) |
| **2. Bức tranh tổng thể** | Sơ đồ ASCII luồng dữ liệu, cây thư mục sau phase, ai gọi ai |
| **3. Quy ước & ràng buộc** | Những luật không được phá (TDD I/O thật, không mock, format event, v.v.) |
| **4. Chuẩn bị môi trường** | Phiên bản công cụ, hạ tầng cần chạy, cài dependency của các project đã có |
| **Task 1 … Task K** | Các bước làm (xem §3) — mỗi task tự đủ: mục tiêu, file, bước RED → GREEN → commit, giải thích, lỗi hay gặp |
| **Task cuối: Nghiệm thu** | Typecheck, build, toàn bộ test, smoke test, checklist tiêu chí hoàn thành |
| **Bảng quyết định thiết kế** | Quyết định → phương án đã loại → lý do (cô đọng, tra cứu nhanh) |
| **Chuyện gì xảy ra khi… (kịch bản)** | Các tình huống lỗi/biên và hệ thống phản ứng thế nào |
| **Giới hạn đã biết** | Những gì cố ý chưa làm / đánh đổi đã chấp nhận |
| **Tự kiểm tra** | Vài câu hỏi để người học tự trả lời |

Tiêu đề task **bắt buộc** có dạng `## Task N: <tên>` (công cụ replay dựa vào đó để biết bước thuộc task nào).

Các khối `run` đứng **trước** `## Task 1` (mục 4 "Chuẩn bị môi trường") thuộc *task 0*: replay vẫn chạy chúng, và `--from 0` / `--only 0` chạy lại riêng phần này.

## 2. Viết bằng tiếng Việt, giải thích để hiểu — không chỉ để chép

- Văn bản tiếng Việt; **code, tên file, lệnh, comment trong code giữ tiếng Anh ngắn gọn** (theo quy ước dự án).
- Với mỗi đoạn code đáng chú ý, trả lời 4 câu: **(1) nó nghĩa là gì → (2) tại sao cần → (3) tại sao chọn cách này (và không chọn cách khác) → (4) hoạt động thế nào** (khi chạy, theo thứ tự nào). Đoạn code hiển nhiên thì chỉ cần 1–2 câu.
- Không viết "tương tự như trên", "...", "TODO", "để bạn tự điền". Mọi file được viết **đầy đủ** hoặc sửa bằng khối `edit` chính xác.
- Giải thích dựa trên **code thật**, không suy đoán. Số dòng, tên hàm, thông báo lỗi phải đúng với code.

## 3. Cấu trúc một Task

````markdown
## Task N: <tên ngắn gọn, nói kết quả>

**Mục tiêu.** 1–2 câu. **Vì sao ở lúc này:** vì task trước đã tạo X nên giờ mới làm được Y.

**File:** Tạo `a.ts`, `a.spec.ts`; Sửa `b.ts`.

**Hợp đồng (interface) tạo ra / dùng:** hàm, token, endpoint, event mà task sau sẽ dùng.

### Bước 1 — Viết test trước (RED)
(giải thích test kiểm cái gì, vì sao các case này)
```typescript file=src/a.spec.ts
...đầy đủ...
```
```bash run expect=fail match="Cannot find module"
npx jest src/a
```
(giải thích: vì sao phải đỏ, đỏ vì lý do gì)

### Bước 2 — Viết code (GREEN)
```typescript file=src/a.ts
...
```
```bash run
npx jest src/a && npx tsc --noEmit
```

### Bước 3 — Commit
```bash run
git add -A && git commit -qm "feat: …"
```

### ⚠ Lỗi hay gặp (nếu có)
(xem §5)
````

Quy tắc:

1. **TDD thật**: bước RED chạy ra đỏ **đúng lý do** (dùng `expect=fail` + `match=` để máy kiểm). Đỏ vì thiếu file/hàm thì `match` là thông báo của TypeScript/Jest (`Cannot find module`, `TS2307`, `Received promise resolved instead of rejected`…). **Đừng** dùng `match` là chuỗi cũng xuất hiện trong chính mã test (ví dụ tên case, thông báo lỗi mong đợi) — nó luôn khớp nên không chứng minh gì. `replay --check` cảnh báo khi RED không có `match`.
2. **I/O thật**: Postgres, Redis, RabbitMQ, Elasticsearch, Socket.IO, HTTP đều thật. Không mock Prisma/Redis/socket/broker. Server giả ở tầng mạng (JWKS, webhook sink) là hạ tầng test hợp lệ, phải ghi rõ vì sao.
3. **Mỗi bước kết thúc ở trạng thái xanh** (trừ RED có chủ đích): không để repo hỏng giữa hai task. Nếu lịch sử git cho thấy một commit từng làm repo không biên dịch (ví dụ module tham chiếu file chưa tồn tại), **đổi thứ tự bước** trong plan để mọi task đều xanh — và ghi lý do trong hộp lỗi. Plan là bản "làm đúng", không phải bản ghi lại từng commit.
4. **Commit** là một bước chạy được (`git add -A && git commit`); thông điệp commit giữ nguyên tinh thần commit thật. **Không** thêm dòng `Co-Authored-By`.
5. Task nhỏ vừa đủ để một người làm trong một lần ngồi và có thể kiểm chứng độc lập.

## 4. Khối lệnh máy đọc được

Chỉ các khối code có **dấu hiệu máy** mới được replay chạy; các khối khác là minh hoạ.

| Khối | Ý nghĩa |
|---|---|
| ` ```ts file=đường/dẫn.ts ` | Ghi **toàn bộ** file (tạo mới hoặc ghi đè). Thêm cờ `exec` để `chmod +x`, `append` để nối thêm, `noeol` khi file **không** có dấu xuống dòng cuối (ví dụ `migration_lock.toml`). Mặc định nội dung = khối + `\n` cuối. |
| ` ```diff file=đường/dẫn ` | Sửa file có sẵn, **viết dạng diff dễ đọc**: dòng `-` xoá, dòng `+` thêm, dòng bắt đầu bằng một dấu cách là ngữ cảnh giữ nguyên (bên dưới). **Dạng chuẩn.** |
| ` ```edit file=đường/dẫn ` | Dạng cũ SEARCH/REPLACE, vẫn chạy được nhưng khó đọc; không dùng cho plan mới. |
| ` ```delete ` | Mỗi dòng là một đường dẫn bị xoá. |
| ` ```bash run ` | Chạy lệnh (bash, `-e -o pipefail`). Thuộc tính: `cwd=thư-mục`, `expect=pass\|fail` (mặc định pass), `match="regex"` (output phải khớp), `nomatch="regex"`, `timeout=giây` (mặc định 600). |
| ` ```bash ` (không `run`) | Chỉ để đọc (ví dụ đường Docker, lệnh tuỳ chọn). |
| ` ```typescript ` (không `file=`) | Minh hoạ/so sánh (ví dụ code lỗi so với code đúng). Không được áp dụng. |

Hunk của khối `diff` (đọc như `git diff`):

```
@@
 dòng giữ nguyên (ngữ cảnh, bắt đầu bằng 1 dấu cách)
-dòng bị xoá
+dòng được thêm
 dòng giữ nguyên
@@
 hunk thứ hai ở chỗ khác trong cùng file
-...
+...
```

- Mỗi `@@` mở một hunk. Replay ghép các dòng ngữ cảnh + dòng `-` thành đoạn cần tìm, ngữ cảnh + dòng `+` thành đoạn thay; đoạn cần tìm phải khớp **từng ký tự** và xuất hiện **đúng một lần** trong file.
- Dùng `diff` khi file đã có từ task trước và chỉ đổi một phần; dùng `file=` khi tạo mới hoặc đổi gần hết. Mỗi hunk cần ít nhất một dòng ngữ cảnh hoặc dòng `-` để định vị.
- Chuyển khối `edit` cũ sang `diff` tự động bằng `node scripts/plan-replay/convert-edits.mjs <plan.md>` (tự chọn lượng ngữ cảnh nhỏ nhất vẫn duy nhất và kiểm tra kết quả giống hệt khối cũ).
- Muốn đưa khối ` ``` ` vào trong nội dung file/markdown, bọc ngoài bằng 4 dấu backtick (` ```` `).

## 5. Lỗi đã gặp & cách sửa — phần quan trọng nhất của bản viết lại

Plan cũ thiếu các bước sửa lỗi nên người làm theo bị vỡ. Plan mới phải đưa chúng vào, theo hai cách tuỳ bản chất:

**(a) Lỗi nằm trong code mẫu của plan cũ** (plan viết thế này thì không chạy): plan mới chứa **code đã sửa** ngay trong task, kèm hộp `⚠ Lỗi hay gặp` ở task đó.

**(b) Hardening/sửa lỗi phát hiện khi review hoặc chạy thật** (lỗ hổng, race, rò rỉ… sau khi code đã chạy): thành **Task riêng** (ví dụ `Task 11: Củng cố sau review`) có đủ RED → GREEN → commit, vì đó là bước thật mà người đọc phải làm.

Mỗi hộp `⚠ Lỗi` hoặc task hardening **bắt buộc** có:

| Mục | Nội dung |
|---|---|
| **Triệu chứng** | Người làm sẽ thấy gì (thông báo lỗi, test đỏ, hành vi sai) — copy đúng chuỗi lỗi nếu có |
| **Nguyên nhân gốc** | Vì sao xảy ra, ở tầng nào (không dừng ở triệu chứng) |
| **Các phương án** | Ít nhất 2 phương án (A/B/C) kèm ưu/nhược |
| **Chọn phương án nào & vì sao** | Lý do cụ thể, đánh đổi chấp nhận |
| **Cách sửa** | Khối `edit`/`file=` đúng với code cuối cùng |
| **Cách kiểm chứng** | Test hoặc lệnh chứng tỏ đã hết lỗi (ưu tiên có test regression) |

Nguồn để tìm các lỗi này: `git log <base>..<end>` (commit `fix:`/`test:`/`chore:` đi sau commit tính năng), thông điệp commit, các mục "Điều chỉnh sau khi triển khai" và "Giới hạn đã biết" trong explain cũ, ledger/Ruling, commit chỉnh plan cũ (`docs:` sửa plan).

## 6. Quy tắc để plan tái lập được

1. **Ghim phiên bản dependency chính xác** trong `package.json` (không `^`/`~`) bằng số lấy từ lockfile của commit cuối: `node scripts/plan-replay/pins.mjs <end> [thư-mục-project]`. Lý do: ví dụ `amqplib` đã ra bản 2.x phá API trong khi code viết cho 0.10 — dùng khoảng `^` thì người làm sau này sẽ nhận bản khác. Công cụ so sánh bỏ qua phần số phiên bản nên không báo lệch.
2. **Migration Prisma viết thẳng thành file** (đúng tên thư mục, đúng SQL như commit cuối) rồi chạy `prisma migrate deploy` — không dùng `migrate dev` (nó sinh tên thư mục theo giờ, mỗi người một khác). Giải thích trong plan rằng Prisma sẽ sinh file này khi bạn chạy `migrate dev`.
3. **Tệp `.env*`** (đã bị git bỏ qua) vẫn viết bằng khối `file=` — có thể kèm khối minh hoạ cho phiên bản Docker.
4. **Hạ tầng hai đường**: *Docker* (`docker compose up -d …`, cổng như `docker-compose.yml`) và *Linux native* (`./scripts/test-infra.sh` từ Phase 3; trước đó là lệnh `createdb` trực tiếp). Replay chạy **đường native**; đường Docker để dạng `bash` minh hoạ. Cả hai phải đúng.
5. **Không phụ thuộc trạng thái ngầm**: mỗi tiến trình nền do plan bật (smoke test, dev server) phải do chính plan tắt; không để cổng/queue/connection thừa.
6. **Thời gian**: test dựa vào sleep thật phải ghi rõ ngưỡng và lý do; nếu từng flaky, nêu trong hộp lỗi.
7. **Không** đưa vào plan nội dung ngoài phạm vi phase (ví dụ UI redesign sau Phase 9) — để người dùng tự thêm Phase 10, 11.

## 6b. Test có tính ngẫu nhiên / phụ thuộc thời gian

Lỗi chỉ hiện ngẫu nhiên (race, DB dùng chung giữa các worker…) thì bước RED phải **tái hiện được**: viết vòng lặp lệnh có giới hạn số lần và `expect=fail`, ví dụ

````markdown
```bash run expect=fail match="Foreign key constraint"
for i in $(seq 1 15); do npx jest --maxWorkers=2 || exit 1; done
```
````

Nêu rõ trong hộp lỗi tỉ lệ đỏ đã quan sát được. Test dùng `sleep` thật phải nêu ngưỡng và lý do (xem §6.6).

## 7. Kiểm chứng bằng máy (replay)

Điều kiện: Postgres, Redis, RabbitMQ (và Elasticsearch từ Phase 8) đang chạy. Dựng bằng `./scripts/plan-replay/infra.sh`.

```bash
# Kiểm cú pháp/bố cục, không chạy gì
node scripts/plan-replay/replay.mjs docs/superpowers/plans/<plan>.md --check

# Replay đầy đủ: tạo worktree từ `base`, áp dụng/chạy từng bước, so với `end`
node scripts/plan-replay/replay.mjs docs/superpowers/plans/<plan>.md

# Chạy lại riêng một task trong worktree đã có (không so với commit cuối)
node scripts/plan-replay/replay.mjs <plan> --resume --only 7
# hoặc một khoảng: --resume --from 7 --to 9
```

- Mặc định replay giữ một **khoá toàn cục** (`.git/plan-replay.lock`) vì mọi phase dùng chung Postgres/Redis/RabbitMQ/cổng — các replay chạy lần lượt.
- Worktree nằm ở `../.plan-replay/<tên-plan>` (ngoài repo). Khi một bước thất bại, replay in lệnh, vấn đề và 60 dòng output cuối rồi **giữ nguyên thư mục** để điều tra.
- Sau khi mọi bước xanh, replay `git add -A` rồi so cây file với commit `end`: báo file **thiếu / thừa / khác nội dung**. Chỉ khi cây khớp (bỏ qua các mục ignore) mới in `REPLAY OK`.
- Công cụ có test riêng: `node --test scripts/plan-replay/test/*.test.mjs`.

## 7b. Công cụ hỗ trợ viết plan (đừng gõ code bằng tay)

Code trong plan phải **bằng đúng** code trong git. Dùng bộ sinh plan:

```bash
node scripts/plan-replay/build-plan.mjs <thư-mục-parts> <file-plan-đầu-ra>
```

Mỗi file `*.md` trong thư mục *parts* là một đoạn văn bản viết tay (tiếng Việt, giải thích); nối theo tên file. Một dòng chỉ chứa macro sẽ được thay bằng khối code lấy từ git:

| Macro | Sinh ra |
|---|---|
| `@@FILE <commit> <đường-dẫn> [exec\|append]` | khối `file=` với nội dung file tại `<commit>` (tự thêm `noeol` nếu cần) |
| `@@EDIT <commit> <đường-dẫn>` | khối `edit` cho thay đổi `<commit>^ → <commit>` (tự nới ngữ cảnh đến khi SEARCH duy nhất) |
| `@@EDIT <từ>..<đến> <đường-dẫn>` | khối `edit` cho thay đổi giữa hai commit bất kỳ (trạng thái file trong replay phải bằng `<từ>`) |
| `@@PKG <project-dir> <commit>` | `package.json` của project tại `<commit>` với phiên bản **ghim chính xác** từ lockfile |

Sửa plan = sửa *parts* rồi sinh lại. `pins.mjs` in bảng phiên bản; `replay.mjs --check` kiểm bố cục.

## 8. Checklist trước khi coi một plan là xong

- [ ] `replay.mjs --check` sạch; `replay.mjs` in `REPLAY OK` và `COMPARE: tree matches`.
- [ ] Không còn `...`/`TODO`/"tương tự trên"; mọi file đủ nội dung.
- [ ] Mọi lỗi đã gặp ở `git log base..end` (các commit `fix`) đều có chỗ đứng: hộp `⚠` hoặc task hardening, với đủ 6 mục của §5.
- [ ] Mỗi task có phần giải thích 4 câu cho các đoạn code quan trọng, và bảng quyết định cuối plan.
- [ ] Phiên bản dependency đã ghim; migration viết thẳng; hạ tầng có cả đường Docker lẫn native.
- [ ] Đã xoá bản plan trùng lặp (Phase 8 có hai bản cũ, chỉ giữ một).

---

## 9. Danh sách plan (đã replay xanh)

Cả 9 plan đã được replay từ commit nền, mọi bước chạy thật (Postgres, Redis, RabbitMQ, Elasticsearch) và cây file khớp commit cuối phase. Làm theo thứ tự — mỗi phase bắt đầu từ trạng thái cuối của phase trước.

| Phase | Plan | Số task | Commit nền → cuối |
|---|---|---|---|
| 1 | [Auth + Rooms + Messages (NestJS monolith)](./2026-10-11-phase1-auth-rooms-messages-plan.md) | 21 | `e890cc9` → `aff4e97` |
| 2 | [Realtime qua Socket.IO + BFF ticket](./2026-11-01-phase2-realtime-websocket-plan.md) | 17 | `aff4e97` → `9fbe2bc` |
| 3 | [Redis adapter + presence bằng Redis Set](./2026-11-03-phase3-redis-scale-readiness-plan.md) | 12 | `9fbe2bc` → `ebe951a` |
| 4 | [Tách auth-service (RS256 + JWKS)](./2026-11-05-phase4-auth-service-plan.md) | 10 | `ebe951a` → `335796e` |
| 5 | [Tách gateway (WS + HTTP proxy)](./2026-11-05-phase5-gateway-plan.md) | 26 | `335796e` → `c3d3bb5` |
| 6 | [RabbitMQ + notification-service](./2026-11-08-phase6-rabbitmq-notification-plan.md) | 13 | `c3d3bb5` → `4fba247` |
| 7 | [analytics-service + read receipts](./2026-12-02-phase7-analytics-read-receipts-plan.md) | 12 | `4fba247` → `47df049` |
| 8 | [search-service (Elasticsearch) + cache-aside](./2026-12-07-phase8-search-service-cache-aside-plan.md) | 17 | `47df049` → `21314c6` |
| 9 | [Health / readiness xuyên suốt](./2026-12-07-phase9-health-readiness-plan.md) | 13 | `21314c6` → `bd25d34` |

Thay đổi sau Phase 9 (redesign UI, `GET /auth/users`, …) không nằm trong các plan này; thêm Phase 10, 11… theo cùng định dạng khi cần.
