# Chay tu A den Z tren Windows

Script `scripts/run-project.ps1` có hai chế độ độc lập: **Demo** (12 dòng synthetic)
và **Real** (đủ 8 CSV thật). Chạy từ bất kỳ thư mục PowerShell nào bằng đường dẫn
đầy đủ. Trên máy khác, đổi đường dẫn theo vị trí clone và mang theo cả
`scripts/run-project.ps1` lẫn `scripts/export_output_preview.py`.

Điều kiện: đã cài Docker Desktop, có `docker/.env` với thông tin MinIO riêng.
Không cần cài Python/Spark/Java trên Windows cho hai lệnh dưới đây. Lần đầu chưa
có container, script build image; các lần sau mặc định khởi động lại container
hiện có. `-Build` yêu cầu build/refresh dịch vụ, nên lấy các file cần giữ trong
`/tmp` của container cũ ra trước khi dùng tùy chọn này. Volume MinIO vẫn được giữ.

Script in tài nguyên hiện tại, mở Docker Desktop nếu cần, chờ engine, MinIO và
hai worker sẵn sàng. Nếu Spark đang có ứng dụng chạy, script từ chối chạy chồng.
Vị trí Docker Desktop được tìm từ Docker CLI và các thư mục cài đặt Windows,
kể cả khi biến `ProgramFiles` của cửa sổ gọi lệnh trỏ sang thư mục x86.
Hai chế độ dùng bộ container chính với cổng mặc định **Spark 8080, MinIO 9001**,
không phải project kiểm thử `bigdata-verify` trên 18080/19001.

Demo nhỏ, dùng để hiểu luồng và xem giá trị trước/sau:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File "C:\Users\Thinh\Desktop\PPNCKH\scripts\run-project.ps1" -Mode Demo
```

Script tái sử dụng `tests.smoke_pipeline`: upload fixture dưới `smoke/`, chạy
pipeline thật, kiểm chứng 12 = 4 VALID + 6 QUARANTINED + 2 REJECTED rồi xuất
các bản CSV để xem. Không chạy lại toàn bộ bộ unit test.

Xử lý 8 CSV thật, tốn thời gian/RAM/đĩa hơn:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File "C:\Users\Thinh\Desktop\PPNCKH\scripts\run-project.ps1" -Mode Real -SourceDir "C:\Users\Thinh\Desktop\PPNCKH\79rows"
```

Chế độ Real dùng các module hiện có: `processing.audit_source` → uploader
DRY_RUN → chuẩn bị bucket MinIO → `storage.upload_minio --execute` →
`processing.main --execute`. Nguồn phải ở trong thư mục repository để container
đọc được qua `/workspace`; dùng đúng 8 CSV 79 cột, không trộn các CSV ở `84row/`.
Script đặt executor memory 2g, giữ DISK_ONLY/cache batch 1000, dùng UUID mới và
prefix `s3a://<bucket>/runs/<run-id>/`. Đối chiếu số dòng, SHA-256 và số byte mà
Spark thực đọc với source audit. Uploader từ chối ghi đè object nguồn khác nội dung.

Đây là **một lượt xử lý toàn bộ dữ liệu**, không phải benchmark có warmup và
ít nhất ba lần đo. Benchmark tiếp tục dùng [hướng dẫn riêng](../benchmark-guide.md).
Script không sửa pipeline chính hoặc thay thế số liệu thực nghiệm cũ.

Sau mỗi lần thành công, xem thư mục mới được in trên Terminal:

```text
docs/evidence/local/<demo-hoac-real>-<thoi-gian>-<ma-rieng>/
  processing.log             Log job Spark
  pipeline-report.json       Bao cao goc do pipeline tao
  run-info.json              Loai run, so dong, batch, duong dan output
  export-preview.log         Log doc Parquet de xuat ban xem
  source-audit.json          Chi co o che do Real
  source-audit.log           Chi co o che do Real
  upload-plan.log, upload.log
  csv/
    xem-ket-qua.csv           5 cot de hieu, tu cleaned Parquet that
    cleaned.csv              Toi da 1000 dong cua output cleaned
    features.csv             Toi da 1000 dong cua output features
    aggregates.csv           Bang thong ke / ban xem gioi han
    quarantine.csv           Dong cach ly / ban xem gioi han
    rejected.csv             Dong loi cau truc / ban xem gioi han
    preview-info.json        So dong day du va so dong dang hien thi
```

Các CSV là bản xem, có giới hạn số dòng và không phải mẫu thống kê đại diện.
Giá trị NULL ở CSV đầy đủ hiển thị là ô trống; bảng `xem-ket-qua.csv` hiển thị
`NULL`, `Có/Không` cho dễ đọc. Parquet gốc trên MinIO không thay đổi. File xem
được mở trong VS Code nếu có lệnh `code`; có thể dùng **CSV Grid Editor** để xem.

Mặc định, sau xử lý, container vẫn chạy để xem Spark **Completed Applications**
và dữ liệu MinIO. Đăng nhập MinIO bằng thông tin trong `docker/.env`.
Chạy lệnh dừng dưới đây khi xem xong:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File "C:\Users\Thinh\Desktop\PPNCKH\scripts\run-project.ps1" -Stop
```

Lệnh dừng giữ container, volume, dataset và mọi kết quả. Nếu không còn container
khác, nó tắt Docker Desktop và phần WSL của Docker; không tắt distro WSL khác
đang hoạt động. Không đóng VS Code/Excel/trình duyệt.

Muốn tự dừng ngay sau khi hoàn thành, thêm **`-StopAfter`** vào lệnh Demo hoặc
Real. Khi đó UI localhost sẽ đóng sau khi kết quả đã được copy về máy. Thêm
`-NoOpen` nếu không muốn tự mở trình duyệt/VS Code; `-PreviewRows 500` để đổi
giới hạn CSV (tối đa 10.000 dòng mỗi dataset).

Nếu thất bại, giữ thư mục log mới và xem lỗi; không sửa số liệu để biến thành PASS.
Các log/CSV/JSON mới đều nằm trong `docs/evidence/local/`, được Git bỏ qua.
Không chia sẻ `.env` hoặc commit dataset thật. Các kiểm tra ngoại tuyến của
script không thay thế việc chạy thử hai workflow trên Docker.

## Trạng thái kiểm chứng

Ngày 08/12/2026, đã chạy thực tế `-Mode Demo -NoOpen -StopAfter` bằng Windows
PowerShell 5.1: tự mở Docker Desktop, khởi động bốn container có sẵn, chạy Spark,
copy JSON và sáu CSV về máy, rồi dừng Docker/WSL. Kết quả VERIFIED:
**12 input = 4 VALID + 6 QUARANTINED + 2 REJECTED**; cả năm output đọc lại PASS.
Batch: `d0a656e1ee62417cb5b1f9756cf7b8c5`. Bằng chứng gốc lưu local tại
`docs/evidence/local/demo-20261208-134238-7036ca6d/`, không đưa log/CSV lên Git.

Luồng `-Mode Real` của script điều phối mới **chưa được chạy thử toàn bộ**.
Các module xử lý dữ liệu thật được tái sử dụng từ pipeline đã có; kết quả
benchmark lịch sử không thay thế việc kiểm thử script điều phối này. Chưa
kiểm chứng script mới trên PC thứ hai hoặc một bản clone sạch.

Tài liệu ngắn giải thích các bước và quy tắc:
[Từ dữ liệu thô đến dữ liệu chất lượng (PDF, 2 trang)](quy-trinh-chat-luong-du-lieu-20261208.pdf).
