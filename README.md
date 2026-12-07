# Big Data Storage → Processing

[![CI](https://github.com/BonM2/bigdata-pcap-anomaly/actions/workflows/ci.yml/badge.svg)](https://github.com/BonM2/bigdata-pcap-anomaly/actions/workflows/ci.yml)

**Bàn giao kiểm thử máy khác (07/12/2026):** dùng nhánh `feat/velocity-benchmark-report-20261110`. Xem [việc đã làm, việc còn lại, tài nguyên có/chưa có và lệnh kiểm thử có lưu log/JSON](docs/notes/cicd-portability-pending.md). Mã sửa đã qua 64 test và smoke Spark/MinIO trên Windows cùng CI Linux; PC thứ hai và macOS còn chờ kiểm thử. Nhánh này chưa merge vào `master`.

Đồ án môn **Nhập môn Dữ liệu lớn**, thực hiện quy trình **Storage → Processing** trên bộ dữ liệu network flow **CICIDS2017** bằng **Apache Spark/PySpark 3.5.0** và **MinIO**.

Hệ thống đọc CSV, chuẩn hóa và làm sạch dữ liệu, tạo đặc trưng, tổng hợp và lưu kết quả dưới dạng **Parquet + Snappy**.

Pipeline đã được kiểm chứng end-to-end với dữ liệu **synthetic** và **8 CSV CICIDS2017 thật**. Đợt ngày 10/11/2026 đã upload nguồn, chạy benchmark gồm ghi và đọc lại Parquet trên MinIO, với 1 warmup mỗi invocation và 3 lần đo mỗi cấu hình. Xem [báo cáo benchmark dữ liệu thật](docs/benchmarks/real-20261110-141211/README.md); hồ sơ chỉ đọc trước đây vẫn được giữ nguyên theo thời điểm thực nghiệm.

## 1. Yêu cầu môi trường

- Windows, Linux hoặc macOS và Git.
- Docker Desktop hoặc Docker Engine và Docker Compose v2.
- Máy có đủ RAM, dung lượng đĩa và kết nối mạng để build Docker images. Môi trường thực nghiệm đã cấp khoảng 8 GiB RAM cho Docker; đây **không phải** cấu hình tối thiểu.
- Không cần cài Spark, Java hay Python riêng trên máy host để thực hiện các lệnh Docker bên dưới.

## 2. Cấu trúc thư mục

```text
bigdata-pcap-anomaly/
├── README.md
├── requirements.txt
├── data/          # Dữ liệu mẫu, CSV nguồn và Data Contract
├── docker/        # Docker Compose, Dockerfiles và cấu hình môi trường
├── processing/    # Pipeline Spark: ingestion, validation, cleaning, output
├── storage/       # Upload dữ liệu lên MinIO
├── experiments/   # Benchmark hiệu năng
├── tests/         # Unit tests và synthetic smoke test
├── docs/          # Tài liệu và kết quả thực nghiệm
└── extraction/    # Mã khung ngoài phạm vi pipeline hiện tại
```

## 3. Cài đặt và khởi động

**Bước 1: Clone repository** và mở thư mục dự án trong PowerShell:

```powershell
git clone https://github.com/BonM2/bigdata-pcap-anomaly.git
cd bigdata-pcap-anomaly
```

**Bước 2: Tạo và chỉnh sửa cấu hình MinIO:**

```powershell
if (-not (Test-Path docker/.env)) { Copy-Item docker/.env.example docker/.env }
notepad docker/.env
```

Đặt `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` theo môi trường local; giữ `MINIO_BUCKET=bigdata-network` để sử dụng các đường dẫn ví dụ. **Không chia sẻ hoặc commit file `.env`.**

**Bước 3: Build và chạy Docker:**

```powershell
docker compose --env-file docker/.env -f docker/docker-compose.yml up -d --build
```

**Bước 4: Kiểm tra dịch vụ:**

```powershell
docker compose --env-file docker/.env -f docker/docker-compose.yml ps
```

Hệ thống cần có 4 dịch vụ: `minio`, `spark-master`, `spark-worker-1`, `spark-worker-2`. Kiểm tra:

- **MinIO Console:** http://localhost:9001 — đăng nhập bằng tài khoản trong `.env`.
- **Spark Master UI:** http://localhost:8080 — có **2 Workers** ở trạng thái `ALIVE`.

## 4. Chạy thử với dữ liệu synthetic

Chạy pipeline mẫu gồm 12 bản ghi để kiểm tra Spark, MinIO và thao tác ghi/đọc lại Parquet:

```powershell
docker compose --env-file docker/.env -f docker/docker-compose.yml exec -T spark-master python3 -m tests.smoke_pipeline --execute
```

**Kết quả mong đợi:** job thành công, báo cáo có `run_status: VERIFIED` và **12 bản ghi = 4 VALID + 6 QUARANTINED + 2 REJECTED**.

Pipeline tạo 5 dataset Parquet đầu ra và kiểm tra đọc lại. Có thể xem các object mẫu trong MinIO Console tại `bigdata-network/smoke/pipeline/`.

> Lệnh này **có ghi dữ liệu mẫu lên MinIO**, nhưng không ghi đè CSV nguồn thật. Dữ liệu synthetic chỉ dùng để kiểm thử, không phải kết quả của CICIDS2017 thật.

## 5. Chạy với 8 CSV CICIDS2017 thật

**Bước 1: Chuẩn bị dữ liệu.**

Tải các file CSV từ [CICIDS2017 — UNB](https://www.unb.ca/cic/datasets/ids-2017.html), giải nén và đặt **đúng 8 file** vào `data/raw/cicids2017/`. Giữ nguyên tên file, header và nội dung; không commit CSV lớn lên GitHub.

```powershell
New-Item -ItemType Directory -Force data/raw/cicids2017 | Out-Null
(Get-ChildItem data/raw/cicids2017 -File -Filter '*.csv').Count
```

Kết quả đếm mong đợi là `8`. Danh sách tên file có trong [báo cáo kiểm toán nguồn](docs/reports/source-audit-report.md).

**Bước 2: Kiểm tra CSV bằng Source Audit:**

```powershell
docker compose --env-file docker/.env -f docker/docker-compose.yml exec -T spark-master python3 -m processing.audit_source --source-dir /workspace/data/raw/cicids2017 --report /tmp/source-audit.json
```

Với bộ dữ liệu đã kiểm toán trong đồ án, tổng số là **2.830.743 bản ghi**. Chỉ tiếp tục khi audit thành công.

**Bước 3: Upload CSV lên MinIO.**

Xem kế hoạch upload trước (`DRY_RUN`, chưa ghi dữ liệu):

```powershell
docker compose --env-file docker/.env -f docker/docker-compose.yml exec -T spark-master python3 -m storage.upload_minio --source-dir /workspace/data/raw/cicids2017 --audit-report /tmp/source-audit.json
```

Nếu thông tin đúng, thực hiện upload:

```powershell
docker compose --env-file docker/.env -f docker/docker-compose.yml exec -T spark-master python3 -m storage.upload_minio --source-dir /workspace/data/raw/cicids2017 --audit-report /tmp/source-audit.json --execute
```

Lệnh `--execute` **ghi dữ liệu thật** vào `bigdata-network/raw/cicids2017/`. Kiểm tra đủ 8 object trong MinIO Console trước khi chạy Spark.

**Bước 4: Chạy pipeline.**

Kiểm tra dữ liệu trước, **chưa ghi output**:

```powershell
docker compose --env-file docker/.env -f docker/docker-compose.yml exec -T -e SPARK_EXECUTOR_MEMORY=2g spark-master python3 -m processing.main --input 's3a://bigdata-network/raw/cicids2017/*.csv' --validate-only
```

Khi trạng thái `VALIDATED_NO_OUTPUT` và hậu kiểm đạt `PASS`, chạy để **ghi output thật**:

```powershell
docker compose --env-file docker/.env -f docker/docker-compose.yml exec -T -e SPARK_EXECUTOR_MEMORY=2g spark-master python3 -m processing.main --input 's3a://bigdata-network/raw/cicids2017/*.csv' --execute
```

Pipeline sẽ đọc, chuẩn hóa, phân loại, làm sạch, hậu kiểm, tạo feature, tổng hợp và lưu kết quả trên MinIO.

Mỗi lần `--execute` tạo một batch mới; nếu job lỗi có thể còn output dở dang. Chỉ xác nhận hoàn thành khi có marker cuối hợp lệ.

## 6. Kiểm tra kết quả trên MinIO

Truy cập **http://localhost:9001**, vào bucket `bigdata-network`.

Với lần chạy dữ liệu thật, kiểm tra các prefix:

| Prefix | Nội dung |
|---|---|
| `cleaned/flows/` | Flow hợp lệ đã làm sạch |
| `processed/derived_features/` | Flow cùng các feature dẫn xuất |
| `processed/aggregates/` | Dữ liệu tổng hợp |
| `quality/quarantine/` | Bản ghi cần cách ly |
| `quality/rejected/` | Bản ghi bị từ chối |
| `reports/data_quality/` | Báo cáo chất lượng dữ liệu |
| `reports/performance/` | Báo cáo thời gian xử lý |

Mỗi lượt chạy có `batch_id` riêng.

Trong `reports/data_quality/<batch_id>/`, kiểm tra `quality.json`, `summary.csv` và **`_SUCCESS.json` có `run_status: COMPLETE`**. Báo cáo cần cho thấy hậu kiểm `PASS` và các output được đọc lại thành công.

Với dữ liệu mẫu, các kết quả nằm trong nhánh `smoke/pipeline/` thay vì các prefix đầu ra dữ liệu thật ở bảng trên.

## 7. Chạy kiểm thử

```powershell
docker compose --env-file docker/.env -f docker/docker-compose.yml exec -T spark-master python3 -m unittest discover -s tests -v
```

Kết quả mong đợi: `OK` và exit code `0`. Bộ kiểm thử không tự upload 8 CSV thật.

Image Spark của dự án đã chứa chung dependency cho pipeline Big Data và phần đánh giá mô hình PPNCKH, nên toàn bộ test được chạy trong cùng một môi trường.

## 8. Chạy trên PC khác và CI/CD

Khi kiểm thử bản bàn giao trên máy mới, clone đúng nhánh và dùng [quy trình lưu minh chứng](docs/notes/cicd-portability-pending.md) để giữ log/JSON trước khi dọn container. Smoke test chỉ cần fixture synthetic đã có trong Git; bộ 8 CSV thật và dữ liệu MinIO của máy cũ phải chuyển riêng nếu muốn chạy dữ liệu thật.

Sau khi clone repository, dùng một trong hai lệnh sau để kiểm tra cấu hình, build image, chạy toàn bộ unit test và smoke test Spark/MinIO.

**Windows PowerShell:**

```powershell
powershell -ExecutionPolicy Bypass -File scripts/verify.ps1 -Smoke
```

**Linux hoặc macOS:**

```bash
./scripts/verify.sh --smoke
```

Script tự tạo `docker/.env` từ file mẫu nếu chưa có, dùng project Docker và volume kiểm thử riêng, rồi dọn tài nguyên kiểm thử sau khi hoàn tất. Dữ liệu thật không nằm trong image: trên mỗi PC, đặt 8 CSV CICIDS2017 vào `data/raw/cicids2017/` và tuyệt đối không commit chúng.

Để chạy lại phép so sánh hai mô hình PPNCKH trên dữ liệu mới trong Docker:

```powershell
$runId = 'ppnckh-' + (Get-Date -Format 'yyyyMMdd-HHmmss') + '-' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$resultDir = "docs/evidence/local/$runId"
docker compose --env-file docker/.env -f docker/docker-compose.yml exec -T spark-master python3 -m experiments.evaluate_ppnckh_models --input-dir data/raw/cicids2017 --output-dir "/tmp/$runId"
if ($LASTEXITCODE -ne 0) { throw 'Model evaluation failed; inspect its log.' }
New-Item -ItemType Directory -Path $resultDir -ErrorAction Stop | Out-Null
docker compose --env-file docker/.env -f docker/docker-compose.yml cp "spark-master:/tmp/$runId/." "$resultDir/"
if ($LASTEXITCODE -ne 0) { throw 'Artifact copy failed; results are still inside the container.' }
```

Repository được mount chỉ đọc tại `/workspace`; `/tmp/$runId` là thư mục ghi kết quả trong container. Script từ chối thư mục output đã tồn tại trước khi đọc dữ liệu hoặc huấn luyện. Lệnh `compose cp` lấy JSON, CSV và biểu đồ theo tên service, không phụ thuộc tên container. Giữ container cho đến khi sao chép xong. Kết quả mới ở `docs/evidence/local/` được Git bỏ qua; chúng không thay thế các kết quả đã dùng trong báo cáo. Đây là phép đánh giá mô hình **PPNCKH**, tách biệt với benchmark pipeline **Big Data**.

Workflow `.github/workflows/ci.yml` tự chạy khi push lên `master`, push nhánh `feat/**`, mở pull request vào `master`, hoặc chạy thủ công. Job đầu kiểm tra Python/Spark/model; job Docker smoke chạy trên `master` và khi kích hoạt thủ công. Nên bật branch protection cho `master` và yêu cầu cả hai status check thành công trước khi merge.

**Tài liệu chi tiết:** [Hướng dẫn xử lý](docs/processing.md) · [Chạy nguồn Zeek JSON Lines](docs/processing.md#zeek-json) · [Data Contract](data/schemas/feature_dictionary.md) · [Benchmark](docs/benchmark-guide.md) · [Hồ sơ kiểm chứng](docs/reports/pipeline-validation.md).

**Báo cáo 5V:** [Velocity](docs/reports/velocity-report.md) · [Veracity](docs/reports/veracity-report.md) ([bản Word](docs/reports/veracity-report.docx)). Báo cáo Veracity có bảng lỗi, phân loại, hậu kiểm và minh chứng ghi/đọc lại trên 8 CSV thật; tạo lại bằng `python -m experiments.build_veracity_report --docx` (cần `matplotlib` và `python-docx`).
