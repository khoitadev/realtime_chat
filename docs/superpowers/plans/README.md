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

1. **TDD thật**: bước RED chạy ra đỏ **đúng lý do** (dùng `expect=fail` + `match=` để máy kiểm). Đỏ vì thiếu file/hàm thì `match` là thông báo TypeScript/Jest tương ứng.
2. **I/O thật**: Postgres, Redis, RabbitMQ, Elasticsearch, Socket.IO, HTTP đều thật. Không mock Prisma/Redis/socket/broker. Server giả ở tầng mạng (JWKS, webhook sink) là hạ tầng test hợp lệ, phải ghi rõ vì sao.
3. **Mỗi bước kết thúc ở trạng thái xanh** (trừ RED có chủ đích): không để repo hỏng giữa hai task.
4. **Commit** là một bước chạy được (`git add -A && git commit`); thông điệp commit giữ nguyên tinh thần commit thật. **Không** thêm dòng `Co-Authored-By`.
5. Task nhỏ vừa đủ để một người làm trong một lần ngồi và có thể kiểm chứng độc lập.

## 4. Khối lệnh máy đọc được

Chỉ các khối code có **dấu hiệu máy** mới được replay chạy; các khối khác là minh hoạ.

| Khối | Ý nghĩa |
|---|---|
| ` ```ts file=đường/dẫn.ts ` | Ghi **toàn bộ** file (tạo mới hoặc ghi đè). Thêm cờ `exec` để `chmod +x`, cờ `append` để nối thêm. Nội dung = file, thêm `\n` cuối. |
| ` ```edit file=đường/dẫn ` | Sửa file có sẵn bằng một hoặc nhiều hunk (bên dưới). |
| ` ```delete ` | Mỗi dòng là một đường dẫn bị xoá. |
| ` ```bash run ` | Chạy lệnh (bash, `-e -o pipefail`). Thuộc tính: `cwd=thư-mục`, `expect=pass\|fail` (mặc định pass), `match="regex"` (output phải khớp), `nomatch="regex"`, `timeout=giây` (mặc định 600). |
| ` ```bash ` (không `run`) | Chỉ để đọc (ví dụ đường Docker, lệnh tuỳ chọn). |
| ` ```typescript ` (không `file=`) | Minh hoạ/so sánh (ví dụ code lỗi so với code đúng). Không được áp dụng. |

Hunk của khối `edit`:

```
<<<<<<< SEARCH
đoạn văn bản chính xác cần thay (phải xuất hiện đúng 1 lần trong file)
=======
đoạn thay thế
>>>>>>> REPLACE
```

- Dùng `edit` khi file đã có từ task trước và chỉ đổi một phần; dùng `file=` khi tạo mới hoặc đổi gần hết.
- `SEARCH` phải khớp **từng ký tự** (kể cả khoảng trắng) và chỉ xuất hiện **một lần**; nếu không, replay báo lỗi. Chọn đoạn đủ dài để duy nhất.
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

## 7. Kiểm chứng bằng máy (replay)

Điều kiện: Postgres, Redis, RabbitMQ (và Elasticsearch từ Phase 8) đang chạy. Dựng bằng `./scripts/plan-replay/infra.sh`.

```bash
# Kiểm cú pháp/bố cục, không chạy gì
node scripts/plan-replay/replay.mjs docs/superpowers/plans/<plan>.md --check

# Replay đầy đủ: tạo worktree từ `base`, áp dụng/chạy từng bước, so với `end`
node scripts/plan-replay/replay.mjs docs/superpowers/plans/<plan>.md

# Sửa một task ở giữa mà không làm lại từ đầu
node scripts/plan-replay/replay.mjs <plan> --resume --from 7 --to 7 --no-compare
```

- Mặc định replay giữ một **khoá toàn cục** (`.git/plan-replay.lock`) vì mọi phase dùng chung Postgres/Redis/RabbitMQ/cổng — các replay chạy lần lượt.
- Worktree nằm ở `../.plan-replay/<tên-plan>` (ngoài repo). Khi một bước thất bại, replay in lệnh, vấn đề và 60 dòng output cuối rồi **giữ nguyên thư mục** để điều tra.
- Sau khi mọi bước xanh, replay `git add -A` rồi so cây file với commit `end`: báo file **thiếu / thừa / khác nội dung**. Chỉ khi cây khớp (bỏ qua các mục ignore) mới in `REPLAY OK`.
- Công cụ có test riêng: `node --test scripts/plan-replay/test/*.test.mjs`.

## 8. Checklist trước khi coi một plan là xong

- [ ] `replay.mjs --check` sạch; `replay.mjs` in `REPLAY OK` và `COMPARE: tree matches`.
- [ ] Không còn `...`/`TODO`/"tương tự trên"; mọi file đủ nội dung.
- [ ] Mọi lỗi đã gặp ở `git log base..end` (các commit `fix`) đều có chỗ đứng: hộp `⚠` hoặc task hardening, với đủ 6 mục của §5.
- [ ] Mỗi task có phần giải thích 4 câu cho các đoạn code quan trọng, và bảng quyết định cuối plan.
- [ ] Phiên bản dependency đã ghim; migration viết thẳng; hạ tầng có cả đường Docker lẫn native.
- [ ] Đã xoá bản plan trùng lặp (Phase 8 có hai bản cũ, chỉ giữ một).
