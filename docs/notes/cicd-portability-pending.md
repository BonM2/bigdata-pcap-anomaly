# Ghi chú công việc còn lại: CI/CD và chạy trên nhiều PC

Ngày cập nhật: 02/12/2026

## Trạng thái hiện tại

Đây là bản **work in progress** được push tạm thời. Mục tiêu là giúp dự án chạy thống nhất trên Windows, Linux và macOS bằng Docker Compose, đồng thời tự kiểm tra bằng GitHub Actions.

Đã thực hiện:

- Tách dependency dùng chung sang `requirements-runtime.txt` và loại bỏ xung đột giữa môi trường Big Data với phần đánh giá mô hình PPNCKH.
- Pin phiên bản tương thích với Python 3.8 trong image Spark 3.5.0 và Python 3.11 trên máy host/CI.
- Cài dependency pipeline và ML vào image Spark.
- Chuyển Docker build context để image có thể đọc các file requirements ở thư mục gốc.
- Bỏ `container_name` cố định và cho phép đổi host port bằng biến môi trường.
- Thêm script kiểm tra cho Windows (`scripts/verify.ps1`) và Linux/macOS (`scripts/verify.sh`).
- Thêm workflow GitHub Actions tại `.github/workflows/ci.yml`.
- Cập nhật README về cách chạy trên PC khác.

Đã kiểm tra cục bộ:

- `docker compose ... config --quiet`: đạt.
- `scripts/verify.ps1` ở chế độ chỉ kiểm tra cấu hình: đạt.
- Xác nhận image `apache/spark:3.5.0` dùng Python 3.8.10 và Java 11.
- `git diff --check`: không có lỗi whitespace; chỉ có cảnh báo chuẩn hóa CRLF/LF.

## Việc chưa hoàn thành

1. Chưa build xong hai image tùy chỉnh `bigdata-spark` và `bigdata-minio` sau thay đổi mới.
2. Chưa chạy `scripts/verify.ps1 -Smoke` end-to-end.
3. Chưa chạy lại toàn bộ unit test, model test và smoke pipeline MinIO/Spark trong image mới.
4. Chưa kiểm tra trực tiếp `scripts/verify.sh` vì máy hiện tại không có Bash/WSL khả dụng.
5. Chưa xác nhận hai job GitHub Actions xanh sau lần push này; nếu CI đỏ cần đọc log và sửa tiếp.
6. Chưa bật branch protection và required status checks cho nhánh mặc định `master`.
7. Chưa kiểm thử clone sạch trên một PC thứ hai.

## Lệnh tiếp tục công việc

Trên Windows:

```powershell
powershell -ExecutionPolicy Bypass -File scripts/verify.ps1 -Smoke
```

Trên Linux/macOS:

```bash
./scripts/verify.sh --smoke
```

Sau khi push, theo dõi workflow tại:

<https://github.com/BonM2/bigdata-pcap-anomaly/actions/workflows/ci.yml>

Chỉ coi phần CI/CD hoàn tất khi toàn bộ unit test và Docker smoke test đều xanh trên GitHub Actions, sau đó clone sạch và chạy thành công trên ít nhất một máy khác.
