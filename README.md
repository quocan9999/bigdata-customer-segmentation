# Phân khúc khách hàng bằng Hadoop, Spark và RFM

Đồ án Nhập môn Big Data, đề tài 6: dùng lịch sử giao dịch UCI Online Retail để tạo RFM, so sánh K-means/Bisecting K-means và trình bày phân khúc trên Dashboard tiếng Việt. Xử lý giao dịch bằng PySpark DataFrame/MLlib trên HDFS; Dashboard chỉ đọc bundle nhỏ đã xác minh, không huấn luyện khi mở trang.

P1–P7 đã được người dùng nghiệm thu; P7 AC-10 hoàn tất cả kỹ thuật và giao diện. P8 đã được người dùng nghiệm thu kỹ thuật AC-11/AC-A2/AC-A3 sau review độc lập; đã bổ sung môi trường tái lập, điều phối, end-to-end, benchmark và độ nhạy; xem [kế hoạch](docs/P8_EXECUTION_PLAN.md) và [biên bản P8](docs/P8_REPRODUCIBILITY_BENCHMARK_REPORT.md) cho trạng thái đo thực tế. P9 chưa triển khai. AC-01 vẫn mở theo yêu cầu giảng viên, chỉ theo dõi trong [tài liệu quản lý](docs/ACCEPTANCE_CRITERIA.md), không trên Dashboard.

## Kết quả nghiên cứu và nguồn

- Dataset: [UCI Online Retail](https://archive.ics.uci.edu/dataset/352/online+retail), Chen (2015), [DOI 10.24432/C5BW33](https://doi.org/10.24432/C5BW33), CC BY 4.0 theo hồ sơ thu thập P2.
- Đã xác minh 541.909 dòng raw, 397.884 dòng sạch, 144.025 dòng loại; giữ dòng duplicate và giá trị dương hợp lệ lớn, không tự loại ngoại lệ.
- 4.338 khách, 18.532 hóa đơn/tổng Frequency; Monetary chính xác **8911407.904000 GBP**. Đây là giá trị mua hợp lệ trong quá khứ, không phải doanh thu ròng, lợi nhuận hoặc hiệu quả chiến dịch.
- AnalysisDate 10/12/2011 từ ngày giao dịch lớn nhất +1 ngày. R = datediff; F = countDistinct InvoiceNo theo khách; M = sum LineAmount bằng decimal(38,6).
- P5 so sánh 22 ứng viên; chọn K-means log1p + StandardScaler, K=4, seed=42, silhouette 0,4990315885741662 theo đánh đổi chất lượng/cân bằng/diễn giải. Native silhouette chỉ so trực tiếp cùng không gian đặc trưng.
- Bốn nhóm: thường xuyên, VIP, tiềm năng, ít hoạt động. VIP có 724 khách, khoảng16,69% khách/65,09% giá trị mua. KPI chăm sóc là đề xuất chưa đo; dữ liệu không xác nhận churn.

Luồng: UCI XLSX → CSV UTF-8 → HDFS raw → exploration → cleaning Parquet → RFM → preprocessing/models/prediction → profiles/mapping/strategies → verified bundle → Dashboard offline.

## 1. Môi trường và dependency

Cấu hình **đã kiểm chứng**: Windows, Docker Desktop Linux containers + WSL2; máy có khoảng16GiB RAM/16logical CPU, Docker khoảng7,57GiB RAM. Một Spark Worker 2core/3g khai báo, executor2g, driver768m; giới hạn container NN2300m/DN1600m/master2000m/worker4100m. Không phải kiểm chứng đa máy hoặc HA. Theo dõi RAM/disk trước khi tăng quy mô; không tự tăng limits.

| Vai trò | Phiên bản/khóa |
| --- | --- |
| Host preparation + Dashboard/tests | Python3.11.9; [requirements-host.lock.txt](requirements-host.lock.txt) khóa toàn bộ môi trường đã chạy |
| Preparation tối thiểu | [requirements-preparation.txt](requirements-preparation.txt), OpenPyXL3.1.5 |
| Dashboard | [requirements-dashboard.txt](requirements-dashboard.txt): Streamlit1.68.0, Plotly7.2.0, pandas3.1.2, Jinja2 3.1.6 |
| Spark driver/executor | Spark3.5.7, Python3.8.10, NumPy1.24.4, SciPy1.10.1; image riêng từ [Dockerfile](infra/spark/Dockerfile), [wheel hash lock](requirements-ml.lock.txt) |
| HDFS/Java | Hadoop3.4.2; Java nằm trong image đã ghim digest, không cần Java host để demo offline hoặc submit qua Docker |
| PNG báo cáo (tùy chọn) | [requirements-plots.txt](requirements-plots.txt), đã chạy Python3.14.3/Matplotlib3.11.2; tách môi trường khỏi Spark/Dashboard |

Cài host một lần, trong thư mục repository:

```powershell
py -3.11 -m venv .venv
.venv/Scripts/python.exe -m pip install -r requirements-host.lock.txt
.venv/Scripts/python.exe -m pip check
```

Cài lần đầu cần Internet. Dependency NumPy/SciPy cho Spark được cài trong image cho **cả driver và worker**, không cần cài thủ công vào `/tmp`. Môi trường plots tách riêng; không cài NumPy host mới vào image Python3.8.

## 2. Mở Dashboard offline

```powershell
git clone --branch develop https://github.com/quocan9999/bigdata-customer-segmentation.git
cd bigdata-customer-segmentation
# Tạo venv/cài lock theo mục1, sau đó nhận verified bundle theo hướng dẫn bên dưới.
pwsh -File scripts/run_dashboard.ps1 -BundleDir ./artifacts/dashboard_bundle -Port 8501
```

Mở [localhost:8501](http://localhost:8501). Không cần Docker/Hadoop/Spark, không tải dataset hoặc huấn luyện lại; không cần mạng sau khi dependency và bundle đã có. Sáu trang: Tổng quan, Chất lượng, RFM, Mô hình, Phân khúc/chiến lược, Tra cứu/CSV.

**Bundle không nằm đầy đủ trên GitHub.** Để demo, người bàn giao cung cấp nguyên thư mục bundle đã nghiệm thu, gồm manifest và toàn bộ file provenance; không chỉ copy customer_segments.csv. Bundle P6 chính thức dùng schema `dashboard-bundle-v1`, run `p6-20261208T101115-verified`, manifest SHA-256:

`d4ebdedf2d6286544534f446d73cd8245e3eaee8a1f26fdabf53421bfdf8946b`

```powershell
.venv/Scripts/python.exe -X utf8 scripts/verify_dashboard_bundle.py --bundle ./artifacts/dashboard_bundle
```

Bộ ZIP minh chứng P8 được bàn giao riêng: sau giải nén, `handoff/historical_bundle/` là bundle P6 gốc, `evidence/reproduction/dashboard_bundle/` là bundle P8 và `evidence/reproduction/operator_trust.json` là receipt riêng. Copy nguyên thư mục đã chọn vào `artifacts/dashboard_bundle/`; với v2 copy receipt ra `artifacts/operator_trust.json`. Kiểm tra ZIP SHA-256/manifest trước nhận. Nếu chưa nhận artifact, tự chạy Reproduce Pipeline dưới đây; không cần đường dẫn worktree của người phát triển.

Với bundle tái lập P8 **v2**, cần file trust do người vận hành cung cấp riêng, đặt **ngoài** bundle, ghim chính manifest/model/mapping/stage/source đã kiểm:

```powershell
.venv/Scripts/python.exe -X utf8 scripts/verify_reproduction_bundle.py --bundle ./artifacts/dashboard_bundle --trust ./artifacts/operator_trust.json
pwsh -File scripts/run_dashboard.ps1 -BundleDir ./artifacts/dashboard_bundle -TrustFile ./artifacts/operator_trust.json -Port 8502
```

Không tự tạo trust cho file bất kỳ để ép verifier pass. Quy trình tạo trust nằm trong pipeline: checksum nguồn → stage chain → measured model decision → model-bound mapping → semantic validation. Bundle v1 lịch sử không bị thay đổi/nới guard. `SEGMENT_BUNDLE_DIR` và `SEGMENT_BUNDLE_TRUST` là cấu hình vận hành, không thay dữ liệu. Không lấy run mới nhất tự động.

P9 sẽ đóng gói bundle offline, file trust nếu dùng v2, checksum và hướng dẫn vào bộ nộp. P8 chưa tạo ZIP nộp bài cuối cùng. Người nhận dùng đường dẫn tương đối của bộ nhận được; không cần đường dẫn worktree hoặc tài khoản của người phát triển.

## 3. Dựng cluster tái lập riêng

Giữ [docker-compose.yml](docker-compose.yml) là môi trường nghiên cứu P1–P7. P8 dùng [docker-compose.p8.yml](docker-compose.p8.yml) độc lập, project/network/port/storage riêng. NN/DN và scratch P8 có thể đặt trên ổ còn đủ dung lượng:

```powershell
$p8Run='p8-e2e-'+(Get-Date -Format 'yyyyMMddTHHmmss')
$env:P8_STORAGE_DIR=Join-Path 'F:/bigdata-p8-storage' $p8Run
New-Item -ItemType Directory -Force -Path $env:P8_STORAGE_DIR | Out-Null
docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml build
docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml up -d --no-build
docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml ps
docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml exec -T namenode hdfs dfsadmin -report
```

Chọn ổ/thư mục **mới** phù hợp trên máy nhận; F là ví dụ, không phải yêu cầu cố định. Chờ DataNode live và safemode tắt trước pipeline. Init chỉ đổi ownership trên các thư mục P8 đã chọn; không trỏ P8_STORAGE_DIR vào dữ liệu lịch sử. Cần đủ dung lượng vật lý ổ chứa Docker VHD **và** bind storage; số free logic bên trong WSL không thay thế kiểm tra ổ host.

UI riêng: [NameNode19870](http://localhost:19870), [Spark Master18080](http://localhost:18080), [Worker18081](http://localhost:18081). Nội bộ vẫn `hdfs://namenode:8020`, `spark://spark-master:7077`; không dùng các hostname nội bộ này trên trình duyệt host. Subnet mặc định10.204.8.0/24 có thể đổi bằng P8_BIGDATA_SUBNET nếu xung đột, trước khi tạo network mới.

## 4. Tái lập pipeline từ dataset gốc

Dùng XLSX UCI đã tải, checksum khớp [source identity](config/online_retail_source.json), hoặc bỏ `-Dataset` để runner tải bằng downloader P2. CSV vẫn được chuẩn bị mới, không lấy clean/RFM/model lịch sử thay stage mới.

```powershell
pwsh -File scripts/run_pipeline.ps1 -RunId $p8Run -OutputDir "./outputs/$p8Run" -StorageDir $env:P8_STORAGE_DIR -Dataset './data/raw/Online Retail.xlsx' -Through train
```

Runner preflight cluster/dependency, tạo CSV và kiểm checksum, upload/readback HDFS, exploration, clean/readback, RFM/per-customer validation, huấn luyện 22 ứng viên. Job chạy tuần tự. HDFS namespace: `/bigdata/reproduction/<run_id>/`. Output không overwrite; failure giữ log/claim. Khi output đã tồn tại, dùng `-Resume` để rehash stage/artifact/config, không bỏ qua lỗi.

**Gate model/mapping tường minh:** sau train, đọc `exports/model_metrics.csv` và hồ sơ ứng viên. Tạo decision JSON mới gồm run_id, approved=true, approved_by=operator, selected_model_id, contenders, reason có căn cứ số liệu. Không tự chọn silhouette lớn nhất hoặc áp K/nhãn lịch sử.

```powershell
pwsh -File scripts/run_pipeline.ps1 -RunId $p8Run -OutputDir "./outputs/$p8Run" -StorageDir $env:P8_STORAGE_DIR -Stage select -SelectionFile ./model_decision.json -Resume
```

Sau select, xem `exports/segment_profiles.csv`; mapping JSON schema `segment-mapping-v2` phải ghim run/model, SHA-256 của profile CSV, approved=true/approved_by=operator, reason và đủ entries Cluster/SegmentName/Strategy/SuggestedKPI/Limitation. Gán tên bằng hồ sơ mới, không chép C0–C3 từ model khác. Xem [DATA_CONTRACT](docs/DATA_CONTRACT.md) cho interface, hạn chế Dashboard và ví dụ từ lần P8 đã chạy.

```powershell
pwsh -File scripts/run_pipeline.ps1 -RunId $p8Run -OutputDir "./outputs/$p8Run" -StorageDir $env:P8_STORAGE_DIR -Stage profile -MappingFile ./mapping_decision.json -Resume
pwsh -File scripts/run_pipeline.ps1 -RunId $p8Run -OutputDir "./outputs/$p8Run" -StorageDir $env:P8_STORAGE_DIR -Stage export -Resume
```

Export kiểm file/lineage/schema/Decimal/profiles/mapping độc lập trước khi công bố HDFS bundle/_SUCCESS. Host nhận `dashboard_bundle/`, `operator_trust.json`, `bundle_validation.json`; mở bằng lệnh v2 ở mục2. `-Stage <stage>` chạy độc lập khi dependency đã complete; `-RecoverOnly -Stage <Spark-stage> -Resume` chỉ lấy lại export đã hoàn tất, không fit lại. Partial HDFS chưa complete không tự xóa để retry; dùng run mới hoặc xử lý recovery có kiểm chứng.

## 5. Kiểm thử và audit

```powershell
.venv/Scripts/python.exe -X utf8 -m unittest discover -s tests -v
.venv/Scripts/python.exe -m pip check
.venv/Scripts/python.exe -X utf8 scripts/audit_reproduction.py --run-dir "./outputs/$p8Run" --output-dir "./outputs/$p8Run-audit" --storage-dir $env:P8_STORAGE_DIR
```

Host Spark tests được skip khi không có PySpark; không cộng skip thành pass. Các nhóm Spark được chạy riêng trong image P8, tuần tự với các job thực nghiệm; xem lệnh/exit/count thực trong [biên bản P8](docs/P8_REPRODUCIBILITY_BENCHMARK_REPORT.md). Audit đọc source/stage/model hashes đã ghim, prediction/CSV/reload và không fit model.

## 6. Benchmark và sensitivity

```powershell
$p8CsvSha=(Get-Content "./outputs/$p8Run/config.json" -Raw | ConvertFrom-Json).raw_source_sha256
$p8BenchmarkRun="p8-benchmark-"+(Get-Date -Format "yyyyMMddTHHmmss")
.venv/Scripts/python.exe -X utf8 scripts/run_benchmark.py --compose-file docker-compose.p8.yml --project customer-segmentation-p8 --source-uri "hdfs://namenode:8020/bigdata/reproduction/$p8Run/raw/online_retail.csv" --source-sha256 $p8CsvSha --source-run-id $p8Run --run-id $p8BenchmarkRun --output-dir "./outputs/$p8BenchmarkRun" --scales 1 2 5 --trials 3 --input-partitions 8 --shuffle-partitions 8
```

Checksum lấy từ config của run đã prepare/upload và được kiểm chứng lại trên HDFS. Nhân bản xác định bằng Spark, cờ benchmark=true/synthetic=true, namespace `/bigdata/benchmark/<run>/`; không phải khách hàng mới. Timing bao trùm đọc CSV + helper cleaning P3 + write Parquet hoàn tất; sinh input/readback ngoài phạm vi ETL, warm-up loại khỏi median. Thông lượng = raw_count thực / elapsed_seconds. RAM/CPU là quan sát lấy mẫu có timestamp, không phải peak tuyệt đối.

Sensitivity dùng [run_sensitivity.py](scripts/run_sensitivity.py) với năm URI và SHA tường minh: clean, RFM, preprocessing/model P5 đã fit, prediction CSV P5. Khóa tree là SHA-256 của JSON canonical các relative-path/bytes/SHA, xem helper sensitivity.local_tree_sha256; copy artifact lịch sử vào namespace input riêng, không ghi đè nguồn. Các kịch bản maxIter30/60/100 giữ preprocessing P5; exact dedup8cột và tùy chọn MonetaryP99 refit preprocessing theo cùng quy trình. CLI `--help` liệt kê đủ tham số; [biên bản P8](docs/P8_REPRODUCIBILITY_BENCHMARK_REPORT.md) chứa lệnh đã chạy, metrics/ARI/coverage/Decimal và giới hạn.

Native silhouette của các kịch bản đã refit/cap không phải so sánh kiểm soát trên cùng điểm/không gian. Benchmark/sensitivity/fixture không trở thành nguồn Dashboard nghiên cứu tự động. Không thay model P5 hoặc bundle P6.

## 7. Xử lý lỗi và dừng an toàn

| Triệu chứng | Kiểm tra/xử lý an toàn |
| --- | --- |
| Docker chưa chạy/WSL lỗi | Mở Docker Desktop Linux engine; kiểm `docker version`, `wsl --list --verbose`; không prune/reset Docker |
| Subnet/port trùng | Xem network/listener; chọn subnet/port P8 riêng trước start, không xóa network/volume nghiên cứu |
| HDFS safemode/DataNode chưa live | `dfsadmin -report`, `dfsadmin -safemode get`, log NN/DN; chờ healthy, không format/xóa dữ liệu để ép chạy |
| HDFS permission | Runner tạo/chown **parent mới chuyên biệt** và run mới; không chmod777 `/bigdata` hoặc đổi ownership lịch sử |
| Thiếu NumPy/SciPy | Build đúng image P8; kiểm `scripts/check_environment.py`; không cài tạm thủ công vào container |
| RAM/OOM/đĩa host ít | Giảm/tách quy mô theo tài nguyên, giữ log lỗi; đặt bind storage/scratch ở ổ đủ chỗ; không vượt giới hạn phần cứng |
| CSV/PowerShell Unicode | Dùng Python3.11 `-X utf8`, nguồn UTF-8; không sửa CSV/hash để tránh lỗi |
| Bundle/hash/schema/trust lỗi | Dừng trước render, đối chiếu đúng manifest/provenance/source receipt; không tắt verifier hoặc lấy latest |
| Cổng Dashboard bận | Dừng đúng server hoặc chọn `-Port`; launcher không tự kill process khác |

Ctrl+C dừng server Dashboard của cửa sổ đó. Dừng cluster P8 mà giữ dữ liệu:

```powershell
docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml stop
```

Không dùng `down -v`, `docker system prune`, `docker volume prune`, hoặc xóa HDFS/volume nghiên cứu. Giữ P8_STORAGE_DIR cùng vị trí khi khởi động lại cluster P8. Các dịch vụ nghiên cứu từ docker-compose.yml được quản lý riêng.

## 8. Tài liệu và minh chứng

- [Đặc tả](docs/PROJECT_SPEC.md), [kiến trúc](docs/ARCHITECTURE.md), [contract](docs/DATA_CONTRACT.md), [kế hoạch thực nghiệm](docs/EXPERIMENT_PLAN.md).
- [Triển khai](docs/IMPLEMENTATION_PLAN.md), [nghiệm thu](docs/ACCEPTANCE_CRITERIA.md), [rubric](docs/RUBRIC_MAPPING.md), [bàn giao Word/PPT](docs/HANDOFF_WORD_PPT.md).
- Báo cáo [P1](docs/P1_ENVIRONMENT_REPORT.md), [P2](docs/P2_DATA_ACQUISITION_REPORT.md), [P3](docs/P3_DATA_CLEANING_REPORT.md), [P4](docs/P4_RFM_FEATURE_REPORT.md), [P5](docs/P5_MODEL_TRAINING_REPORT.md), [P6](docs/P6_SEGMENT_ANALYSIS_REPORT.md), [P7](docs/P7_DASHBOARD_REPORT.md), [P8](docs/P8_REPRODUCIBILITY_BENCHMARK_REPORT.md).
- [7 ảnh Dashboard mới và caption](report/screenshots/P7/README.md) nguyên byte; [thiết kế P7 đã nghiệm thu](docs/P7_UI_UX_DESIGN.md). P8 chỉ sửa tiền tố KPI lặp, không thiết kế lại.
- outputs/ chứa evidence lớn không commit: raw/log/ZIP/model/HDFS/venv/cache giữ ngoài Git. Báo cáo P8 ghi chính xác run, application, SHA/CRC, biểu đồ và những gì chưa được kiểm.

Đây là nghiên cứu trên dữ liệu lịch sử với một Worker/DataNode trên máy cá nhân; không tuyên bố hiệu năng doanh nghiệp, đa máy, HA, dự đoán churn hoặc hiệu quả marketing đã đo. P9 Word/PPT/bộ nộp hoàn chỉnh và phân công nhóm vẫn là công việc riêng sau review P8.

## Hoàn thiện minh chứng P8 sau review

Đã hoàn tất [8/8 ảnh nguyên bản, SHA-256 và caption](report/screenshots/P8/README.md): năm ảnh Terminal và ba ảnh UI. [Kiểm kê ảnh P8](docs/P8_SCREENSHOT_GUIDE.md) đã đồng bộ ngày 09/12/2026. Ba PNG throughput/HDFS-size/RAM trong report/P8 đã sửa trình bày từ số liệu cũ; các hình ETL/maxIter/policy và results.json giữ nguyên. Chart manifest lưu SHA trước/sau; Git59255a6 và ZIP P8 gốc giữ phiên bản trước. ZIP/metrics/models/bundles không đổi; không chạy Spark/fit trong lượt hoàn thiện này. [Bàn giao Word/PPT thống nhất](docs/HANDOFF_WORD_PPT.md) có22ứng viên, hồ sơ/chiến lược, bảng benchmark/sensitivity, nguồn và caption, chưa phải sản phẩm P9.
