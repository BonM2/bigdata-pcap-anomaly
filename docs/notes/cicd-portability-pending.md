# Trạng thái bàn giao: CI/CD và kiểm thử trên máy khác

Ngày cập nhật: **07/12/2026**, múi giờ Asia/Bangkok.

Bản sửa mã đã push lên nhánh **`feat/velocity-benchmark-report-20261110`**, commit
[`6ba3144`](https://github.com/BonM2/bigdata-pcap-anomaly/commit/6ba314408f5608d20ec161700d53901f96a64be4).
Đợt cập nhật bàn giao này chỉ bổ sung tài liệu trên nền mã đó. **Chưa merge nhánh này vào
`master`**; khi thử máy khác phải clone đúng nhánh bên dưới.

Trạng thái ngày 02/12 đã được thay bằng kết quả kiểm thử ngày 07/12. Phần chạy
Windows và CI Linux đã đạt; kiểm thử trên PC thứ hai và macOS còn chờ. Các thời
gian trong bảng là thời gian chạy **bộ test**, không phải benchmark pipeline.

| Công việc | Trạng thái và bằng chứng |
|---|---|
| Dependency dùng chung cho pipeline và mô hình | Đã tách và pin dependency; image Spark dùng Python 3.8.10, pandas 2.0.3, NumPy 1.24.4, sklearn 1.3.2; CI host cấu hình Python 3.11/Java 11 |
| Build image Spark và MinIO | Đã build thành công trên Windows và GitHub Actions Linux |
| Lỗi audit pandas/NumPy | Đã chuyển mask sang NumPy bool trong hai script audit; test integer/long, hard fail, soft flag và nhiều chunk đạt |
| Lưu kết quả mô hình | Đã dùng thư mục mới, từ chối ghi đè trước khi đọc dữ liệu/huấn luyện; trong Docker ghi `/tmp/<run-id>` rồi copy về host |
| Lấy kết quả benchmark | Đã chuyển sang `docker compose cp` theo tên service, không phụ thuộc `container_name` cố định |
| Chờ Spark khởi động trên Windows | Đã sửa lỗi PowerShell 5.1 dừng khi `curl` tạm thời chưa kết nối được; script tiếp tục thử lại |
| Toàn bộ test trong image trên Windows | **64/64 đạt**, 138,791 giây |
| Clone sạch từ GitHub trên cùng PC Windows | **64/64 đạt**, 140,031 giây; ban đầu không có `.env`, `79rows` hoặc `84row` |
| Smoke Spark/MinIO trên Windows và clone sạch | `VERIFIED`; fixture **12 dòng = 4 valid + 6 quarantine + 2 rejected**; ghi và đọc lại Parquet đạt |
| Probe xuất và lấy artifact | Đã lấy JSON/CSV/PNG bằng `compose cp`; fixture synthetic riêng 100 dòng xác nhận từ chối ghi đè và mount chỉ đọc. Không dùng kết quả probe làm số liệu nghiên cứu mô hình |
| CI host Python/Spark/model | **SUCCESS**, 64 test, 117,639 giây chạy bộ test |
| CI Docker và Bash script trên Linux | **SUCCESS**, 64 test, 73,219 giây chạy bộ test; smoke Spark/MinIO cũng `VERIFIED` với 12/4/6/2 dòng |
| Kiểm thử trên PC thứ hai | **Chưa thực hiện**; chủ máy sẽ lấy một PC khác chạy theo hướng dẫn bên dưới |
| Kiểm thử macOS, phần cứng ARM | **Chưa thực hiện**; các kết quả Windows hiện có là trên x86_64 |

CI đầy đủ của mã đã kiểm chứng:
[run 47819989483, hai job xanh](https://github.com/BonM2/bigdata-pcap-anomaly/actions/runs/47819989483).
Job Docker chạy khi push `master` hoặc kích hoạt workflow thủ công. Với push nhánh
`feat/**`, job Docker được bỏ qua theo điều kiện của workflow; muốn chạy đủ hai job,
chọn **Actions → CI → Run workflow → đúng nhánh**.

Tài nguyên hiện có và những gì máy mới cần chuẩn bị:

| Tài nguyên | Có trong GitHub/bản clone? | Hiện trạng và việc cần chuẩn bị |
|---|---|---|
| Mã pipeline `processing/`, `storage/`, test và benchmark | Có | Đã có mã chạy; dùng đúng nhánh bàn giao |
| Compose, Dockerfiles, script Windows/Bash, workflow CI | Có | Máy mới build lại image từ Dockerfiles; Git không mang theo image đã build hoặc build cache của máy cũ |
| Schema và Data Contract | Có, `data/schemas/` | Mapping CSV 79 cột, 22 trường lõi gồm label; bộ mô hình dùng 21 đặc trưng |
| Fixture smoke | Có, `data/sample/sample_flow.csv` | Synthetic 12 dòng, 3.420 byte; đủ để chạy smoke mà không cần dataset thật |
| PCAP mẫu/thật | `data/sample/sample.pcap` có tên file nhưng **0 byte** | Đây là placeholder. Không có PCAP thật dùng cho đợt kiểm thử này; chưa kiểm chứng PCAP → trích xuất flow trong lần bàn giao |
| Bộ 8 CSV thật | **Không** | Máy hiện tại có `79rows/`: 8 CSV, tổng 884.645.759 byte. Bộ này từng được audit/benchmark; lần này chỉ kiểm kê file, không audit lại toàn bộ. Máy khác cần chuyển riêng hoặc tải lại rồi audit |
| Thư mục CSV khác `84row/` | **Không** | Máy hiện tại có 5 CSV, tổng 1.148.542.377 byte; chưa kiểm toán lại trong đợt này, không tự thay bộ 79 cột bằng các file này |
| `data/raw/cicids2017/` | Không có dataset thật sẵn | Trên máy hiện tại dữ liệu nằm ở `79rows/`, chưa đặt ở đường dẫn mặc định này. Khi chạy README/model CLI trên máy mới, đặt đúng 8 CSV ở đây hoặc chỉ định input phù hợp rồi audit |
| Dataset trên MinIO/volume và Parquet đã ghi | **Không** | Volume cũ `docker_minio_data` vẫn giữ ở máy hiện tại. Máy mới có volume riêng; smoke tự seed synthetic, dữ liệu thật phải upload riêng |
| `.env`, tài khoản/mật khẩu MinIO | **Không**; chỉ có `.env.example` | Tạo và đặt tài khoản/mật khẩu riêng trên máy mới. Không gửi hoặc commit `.env` |
| Git, Docker/Compose, WSL2/virtualization | Không cài qua clone | Máy mới cần cài và bật Docker Linux containers; Windows dùng WSL2/virtualization hoạt động. `docker info` phải chạy thành công |
| Internet, RAM, dung lượng đĩa | Phụ thuộc máy mới | Cần mạng tải base image, dependency Python/Go và JAR Maven; cần chỗ cho image/build cache/output. Chưa đo ngưỡng RAM/đĩa tối thiểu |
| Báo cáo và artifact thực nghiệm lịch sử | Có, trong `docs/benchmarks/`, `docs/analysis/`, `docs/reports/` | Là số liệu của cấu hình/thời điểm đã ghi; không coi là kết quả vừa chạy trên máy mới |
| Log và JSON smoke chi tiết ngày 07/12 | Không, nằm trong thư mục local bị Git bỏ qua | Máy hiện tại lưu ở `docs/evidence/local/portability-20261207-c769e57f/`; CI công khai có log tương ứng. Hướng dẫn bên dưới tạo minh chứng mới |
| Phần đánh giá mô hình NCKH | Có mã và artifact kết quả cũ | Tách biệt với pipeline/báo cáo môn Big Data; bộ test có kiểm tra mô hình nhỏ, không phải chạy lại nghiên cứu trên toàn bộ dữ liệu thật |

Cấu hình đã chạy thành công: Windows 10 Pro 10.0.19045, Intel Core i5-9400
2,90 GHz/6 logical CPU, khoảng 20 GiB RAM vật lý; Docker Engine 29.9.3 qua WSL2,
Docker có 6 CPU và khoảng 9,69 GiB RAM. Đây là cấu hình đã kiểm chứng, không phải
yêu cầu tối thiểu. Cuối lần kiểm thử, project/volume `bigdata-verify` đã được dọn;
bốn container cũ vẫn dừng, volume cũ giữ nguyên và Docker Desktop đã tắt.

Để thử trên **PC thứ hai**, cài Git và Docker rồi khởi động Docker Linux containers.
Chưa cần cài Python, Java hoặc Spark riêng trên host. Trước khi build, kiểm tra
Docker đang chạy, RAM/đĩa còn đủ và không có lượt kiểm thử khác đang dùng project
`bigdata-verify`. Các cổng mặc định của lượt verify là 19000, 19001, 18080, 17077,
18081, 18082; script cho phép thay bằng biến môi trường.

Clone đúng nhánh trong PowerShell hoặc Bash:

```text
git clone --single-branch --branch feat/velocity-benchmark-report-20261110 https://github.com/BonM2/bigdata-pcap-anomaly.git
cd bigdata-pcap-anomaly
git rev-parse HEAD
docker version
docker compose version
docker info
```

Nếu đã clone trước đó, vào thư mục dự án, kiểm tra `git status` rồi checkout nhánh
`feat/velocity-benchmark-report-20261110` và `git pull --ff-only`. Không tự bỏ các
thay đổi chưa commit. Ghi lại SHA thực tế vì các commit tài liệu có thể mới hơn
commit mã `6ba3144` đã kiểm chứng.

Trên Windows, tạo cấu hình riêng rồi sửa tài khoản/mật khẩu trong editor:

```powershell
if (-not (Test-Path docker/.env)) { Copy-Item docker/.env.example docker/.env }
notepad docker/.env
```

Giữ `MINIO_BUCKET=bigdata-network` nếu dùng nguyên các ví dụ. Đợt chạy dưới đây
build image, chạy toàn bộ test và smoke synthetic, ghi dữ liệu mẫu vào volume
kiểm thử riêng. Dùng `-KeepServices` để lấy JSON trước khi dọn dịch vụ. Lệnh dọn
cuối chỉ xóa **project và volume kiểm thử `bigdata-verify`**, không phải MinIO cũ.
Log nằm ở thư mục mới, không ghi đè kết quả lần trước.

```powershell
$runId = 'second-pc-' + (Get-Date -Format 'yyyyMMdd-HHmmss') + '-' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$evidenceDir = "docs/evidence/local/$runId"
New-Item -ItemType Directory -Path $evidenceDir -ErrorAction Stop | Out-Null
git rev-parse HEAD | Set-Content "$evidenceDir/commit.txt"
$machine = @{
    os = Get-CimInstance Win32_OperatingSystem | Select-Object Caption,Version,FreePhysicalMemory
    cpu = Get-CimInstance Win32_Processor | Select-Object Name
    computer = Get-CimInstance Win32_ComputerSystem | Select-Object TotalPhysicalMemory,NumberOfLogicalProcessors,HypervisorPresent
}
$machine | ConvertTo-Json -Depth 4 | Set-Content "$evidenceDir/machine.json" -Encoding UTF8
docker version *> "$evidenceDir/docker-version.txt"
docker info --format '{{.ServerVersion}}|{{.OSType}}|{{.NCPU}}|{{.MemTotal}}' > "$evidenceDir/docker-resources.txt"
try {
    powershell -NoProfile -ExecutionPolicy Bypass -File scripts/verify.ps1 -Smoke -KeepServices *> "$evidenceDir/verify.log"
    if ($LASTEXITCODE -ne 0) { throw "Verification failed; inspect $evidenceDir/verify.log" }
    docker compose --project-name bigdata-verify --env-file docker/.env -f docker/docker-compose.yml cp spark-master:/tmp/pipeline-smoke.json "$evidenceDir/pipeline-smoke.json"
    if ($LASTEXITCODE -ne 0) { throw 'Could not copy smoke evidence.' }
    Get-Content "$evidenceDir/pipeline-smoke.json" -Raw | ConvertFrom-Json | Select-Object run_status,input_records,valid_records,quarantined_records,rejected_records
} finally {
    docker compose --project-name bigdata-verify --env-file docker/.env -f docker/docker-compose.yml logs --no-color *> "$evidenceDir/services.log"
    docker compose --project-name bigdata-verify --env-file docker/.env -f docker/docker-compose.yml down --volumes --remove-orphans
}
```

Trên Linux/macOS, mở Bash, tạo `.env` từ mẫu nếu chưa có, chỉnh tài khoản/mật khẩu
bằng editor rồi chạy từ root repository. Khối dưới chạy trong subshell để giữ trạng
thái trả về, lấy log/JSON trước khi dọn project kiểm thử; không cần dữ liệu thật:

```bash
[ -f docker/.env ] || cp docker/.env.example docker/.env
# Chỉnh docker/.env bằng editor trước khi tiếp tục.
(
  set -eu
  run_id="second-pc-$(date -u +%Y%m%dT%H%M%SZ)-$$"
  evidence_dir="docs/evidence/local/$run_id"
  mkdir -p docs/evidence/local
  mkdir "$evidence_dir"
  git rev-parse HEAD > "$evidence_dir/commit.txt"
  uname -a > "$evidence_dir/machine.txt"
  docker version > "$evidence_dir/docker-version.txt" 2>&1
  docker info --format '{{.ServerVersion}}|{{.OSType}}|{{.NCPU}}|{{.MemTotal}}' > "$evidence_dir/docker-resources.txt"
  compose=(docker compose --project-name bigdata-verify --env-file docker/.env -f docker/docker-compose.yml)
  cleanup() {
    verify_status=$?
    "${compose[@]}" logs --no-color > "$evidence_dir/services.log" 2>&1 || true
    "${compose[@]}" down --volumes --remove-orphans || true
    exit "$verify_status"
  }
  trap cleanup EXIT
  ./scripts/verify.sh --smoke --keep-services > "$evidence_dir/verify.log" 2>&1
  "${compose[@]}" cp spark-master:/tmp/pipeline-smoke.json "$evidence_dir/pipeline-smoke.json"
  cat "$evidence_dir/pipeline-smoke.json"
)
```

Tiêu chí đạt trên PC thứ hai: đúng nhánh/SHA được ghi lại; build hai image thành
công; bộ test hiện tại báo `Ran 64 tests` và `OK`; smoke báo `VERIFIED` với
**12/4/6/2** dòng; lấy được `pipeline-smoke.json`; dọn được project kiểm thử.
Lưu thêm RAM vật lý/CPU của máy Linux/macOS để đối chiếu với RAM/CPU được cấp cho
Docker. Cảnh báo Spark hoặc traceback của test cố ý inject lỗi không tự đồng
nghĩa thất bại; xem kết luận bộ test và exit code. Nếu thất bại, giữ log thực tế,
không sửa số đếm mong đợi để biến kết quả thành PASS.

Sau khi chạy, gửi SHA, hệ điều hành/cấu hình máy, `verify.log`,
`pipeline-smoke.json` và `services.log` nếu có lỗi. Không gửi `.env` hoặc dataset.
Các file này được Git bỏ qua; nếu chia sẻ ra ngoài, xem lại nội dung log trước.

Các việc còn lại sau bàn giao:

1. Chạy quy trình trên PC thứ hai và lưu kết quả đạt/thất bại cùng cấu hình máy.
2. Nếu cần xác nhận macOS/ARM, chạy trực tiếp trên phần cứng đó; CI Linux không
   thay thế kiểm thử macOS.
3. Nếu cần chạy dữ liệu thật trên máy mới, chuyển riêng đúng bộ 8 CSV, chạy
   [source audit và uploader](../../README.md#5-chạy-với-8-csv-cicids2017-thật)
   trước. Chỉ sau đó mới benchmark theo [hướng dẫn](../benchmark-guide.md), dùng
   experiment ID mới, warmup và ít nhất 3 lần đo mỗi cấu hình. Không bắt buộc
   chuyển dữ liệu thật để xác nhận smoke test ban đầu.
4. Review/merge nhánh bàn giao vào `master` sau khi có kết quả cần thiết. Người
   thực hiện đợt này có quyền push nhưng không có quyền admin repo; chủ repo cần
   cấu hình branch protection/required checks nếu muốn áp dụng. Chưa thay đổi
   branch protection trong lần bàn giao.
5. Nếu mục tiêu mở rộng sang nhận diện trực tiếp từ PCAP hoặc đóng gói mô hình
   để suy luận, cần kế hoạch, dữ liệu và kiểm chứng riêng; đợt này xác nhận tầng
   Storage → Processing và môi trường kiểm thử, không xác nhận các phần đó.

Không chạy lại benchmark/huấn luyện toàn bộ dữ liệu thật ngày 07/12 và không
thay đổi pipeline chính `processing/`, `storage/`, `extraction/` hoặc số liệu cũ.
Môn **Big Data** và phần mô hình **NCKH** giữ phạm vi báo cáo riêng, dù dùng chung
dependency trong image. Log/JSON/CSV/PNG chi tiết của máy hiện tại còn ở
`docs/evidence/local/portability-20261207-c769e57f/`; bản clone chỉ có tài liệu
tóm tắt này, artifact lịch sử đã track và liên kết CI công khai.
