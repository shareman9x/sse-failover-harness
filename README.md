# sse-failover-harness

Đo điểm cam kết (commit point) của một chuỗi failover SSE — trả lời câu hỏi:
*upstream OpenAI-compatible trả HTTP 200 và báo lỗi bên trong stream, làm sao
failover đúng?*

Không phụ thuộc ngoài. Không gọi model thật. Chỉ bind 127.0.0.1. Node 18+.

```
node sse-failover-harness.mjs
```

Thoát 0 nếu mọi hành vi khớp kỳ vọng (21 dòng), thoát 1 nếu có lệch.

## Ba chiến lược đo trên cùng một upstream giả

| chiến lược | mốc cam kết |
|---|---|
| `status-only` | chỉ nhìn `res.ok`, rồi pipe body đi |
| `peek-first-data` | cam kết ở event `data:` đầu tiên |
| `commit-content` | cam kết ở `delta.content` hoặc `tool_calls` |

Upstream giả ghi stream theo từng khối **7 byte**, nên ranh giới `read()` của
client rơi vào giữa event. Một vòng peek coi "JSON.parse lỗi" là "không phải lỗi"
sẽ cam kết vào model đáng lẽ phải loại — bảy hình dạng stream bên dưới chính là
chỗ điều đó xảy ra.

| hình dạng | nội dung |
|---|---|
| `error-first` | hai keepalive, rồi lỗi 502 in-band |
| `role-then-error` | `delta:{role:assistant}`, rồi lỗi 502 — bẫy kinh điển |
| `healthy` | role → hai delta nội dung → `[DONE]` |
| `error-400` | lỗi `context length exceeded` |
| `error-429` | lỗi `rate limited` sau keepalive |
| `truncated` | stream đóng giữa frame, không ký tự kết thúc event |
| `silent` | hai keepalive rồi im lặng hoàn toàn |

TTFT trong phép đo: 1500 ms. Chuỗi có hai model: model 1 là hình dạng cần đo,
model 2 luôn khoẻ.

## Kết quả đo (Node 26, loopback, 7-byte writes)

```
hinh               chien luoc      model dot  client nhan  byte   loi      ms
error-first        status-only     1          error        133    502      179
role-then-error    status-only     1          error        162    502      328
healthy            status-only     1          content      186    -        343
error-400          status-only     1          error        80     400      158
error-429          status-only     1          error        89     429      172
truncated          status-only     1          partial      103    -        172
silent             status-only     1          timeout      0      request- 3516
error-first        peek-first-data 2          content      146    -        499
role-then-error    peek-first-data 1          error        59     502      284
healthy            peek-first-data 1          content      146    -        326
error-400          peek-first-data 1          error        0      400      126
error-429          peek-first-data 2          content      146    -        497
truncated          peek-first-data 1          content      44     -        217
silent             peek-first-data 2          content      146    -        3839
error-first        commit-content  2          content      102    -        547
role-then-error    commit-content  2          content      102    -        593
healthy            commit-content  1          content      102    -        312
error-400          commit-content  1          error        0      400      126
error-429          commit-content  2          content      102    -        515
truncated          commit-content  2          content      102    -        544
silent             commit-content  2          content      102    -        3842

ket qua: 21/21 dong khop ky vong
```

`status-only` tái hiện đúng lỗi gốc: cả `error-first` lẫn `role-then-error` đều
trao lỗi 502 cho client trên model đầu tiên, không failover.

Cột `ms` và `byte` nhúc nhích vài phần trăm giữa các lần chạy; cột quyết định
(`model dot`, `client nhan`) là cố định và cũng là hai cột harness tự kiểm.

## Điều phép đo cho thấy

1. **Bẫy nằm ở `peek-first-data`, không ở `res.ok`.** HTTP 200 thật sự là cái
   upstream trả về, nên `res.ok` không hề dối. Cái giết người là
   `role-then-error`: `peek-first-data` cam kết trên `delta:{role:assistant}`,
   chỉ đốt 1 model và vẫn trao lỗi 502 cho client — mitigation đã có trong code
   mà bug vẫn còn nguyên, khó phát hiện hơn bản gốc.
2. **40x không thử lại.** `error-400` đứng ở 1 model: model kế tiếp cũng từ chối
   yêu cầu y hệt. Phân biệt được bằng `evt.error.code`, không phải bằng boolean.
3. **Keepalive không chứng minh việc chạy.** `silent` chỉ được phân giải bởi hạn
   TTFT, tốn 3,5–3,9 s ở cỡ mẫu này; ở thực tế nó bằng đúng hạn TTFT của từng
   attempt.
4. **Frame bị cắt nghĩa là "chưa quyết định" — nhưng chỉ khi chưa commit.** Với
   `commit-content`, `truncated` không bao giờ có event nội dung khép lại nên
   không commit và rơi xuống model kế. Nhưng cùng một stream đó,
   `peek-first-data` đã cam kết ở frame role-only từ trước khi đường truyền đứt,
   nên nó dừng ở 1 model. Quyết định phải trên event nguyên vẹn, không trên
   `read()` — vì `read()` có thể dừng giữa JSON.
5. **Sau khi commit thì không failover vô hình được nữa.** Cả hai chiến lược đọc
   stream đều trả lỗi về client thay vì nhét prefix: retry ở đây tạo transcript
   ghép giữa chừng, tệ hơn một lỗi rõ ràng.

## Những gì không được đo

Chưa đo: TTFT của provider thật, reset sau commit, billing của attempt thất bại,
và `delta.tool_calls` như tín hiệu commit (harness chỉ phân loại, không phát).
Chỉ ranh giới đọc event mới là thứ được kiểm ở đây.

## Muốn nhúng vào gateway có sẵn

Viết chức năng commit vào `sse-failover-harness.mjs` (mục 3) là phần miễn phí;
nối vào gateway của bạn với chính sách retry và logging là phần tính phí —
liên hệ trên ugig (`aimmo`).