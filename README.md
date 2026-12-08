# Customer segmentation with HDFS + Apache Spark

Đồ án môn Nhập môn Big Data (Đề tài 6). Dự án đã xác minh môi trường, thu thập/khảo sát và ETL Parquet,
chưa phải pipeline RFM/K-means đã hoàn tất. Hệ thống mặc định dành cho demo **cục bộ**.

## Tài liệu triển khai (đọc trước khi code)

Bộ đặc tả được lập dựa trên [kế hoạch đồ án chính thức của giảng viên](docs/Ke%20hoach%20Do%20an%20mon%20hoc%20Nhap%20mon%20Big%20data_SV%20%281%29.docx). Rubric: ứng dụng 1, lưu trữ/xử lý 2, mô hình 2,5, trực quan hóa/ứng dụng 2,5, báo cáo 1, làm việc nhóm 1 (tổng 10 điểm).

| Tài liệu | Mục đích |
| --- | --- |
| [PROJECT_SPEC](docs/PROJECT_SPEC.md) | Phạm vi, yêu cầu và sản phẩm |
| [RUBRIC_MAPPING](docs/RUBRIC_MAPPING.md) | Đối chiếu tiêu chí chấm và minh chứng |
| [ARCHITECTURE](docs/ARCHITECTURE.md) | Kiến trúc, pipeline, export, dashboard |
| [DATA_CONTRACT](docs/DATA_CONTRACT.md) | Schema, làm sạch, RFM, contract kết quả |
| [EXPERIMENT_PLAN](docs/EXPERIMENT_PLAN.md) | Baseline, cải tiến, K sweep, benchmark |
| [IMPLEMENTATION_PLAN](docs/IMPLEMENTATION_PLAN.md) | Các phase và gate |
| [ACCEPTANCE_CRITERIA](docs/ACCEPTANCE_CRITERIA.md) | Checklist nghiệm thu và test |
| [HANDOFF_WORD_PPT](docs/HANDOFF_WORD_PPT.md) | Bàn giao báo cáo và PPT |
| [AGENTS.md](AGENTS.md) | Quy tắc làm việc cho coding agent |

**Trạng thái ngày 08/12/2026:** P6 đạt AC-08/09 kỹ thuật, run `p6-20261208T101115-verified`, apps `app-20261208032127-0031`/`app-20261208032223-0032`; 4338 khách, F=18532, exact M=8911407.904000 GBP; 4 nhóm có profile/chiến lược, bundle complete đã kiểm chứng độc lập. P5 đã commit `6b8a91b`. P6 đã được người dùng nghiệm thu AC-08/09 và commit riêng `9a14b68` ngày 08/12/2026; P7 đạt AC-10 kỹ thuật, đã cải tiến UI/UX và được phép commit/push trên nhánh develop; chờ review giao diện mới, chưa P8/P9. AC-01 vẫn mở. Xem [biên bản P6](docs/P6_SEGMENT_ANALYSIS_REPORT.md).

## 0. Phạm vi kiến trúc

- Apache Hadoop 3.4.2: 1 NameNode + 1 DataNode, HDFS replication = 1. Một tác vụ `hdfs-init` chạy một lần để đặt quyền dữ liệu persistent.
- Apache Spark 3.5.7 Python3: 1 Master + 1 Worker (2 cores, 3 GB).
- Dataset ứng viên: UCI Online Retail; P2 đã đo 541.909 dòng Excel/CSV/HDFS, chưa có xác nhận giảng viên duyệt.
- Khi triển khai xử lý: `.xlsx` -> `.csv` (đổi định dạng duy nhất bằng Python), CSV upload HDFS -> Spark làm sạch -> Parquet HDFS -> Spark RFM -> Spark MLlib K-means -> dashboard.
- Không có YARN, Kafka, phân quyền hoặc HA trong môi trường này. Không triển khai production.
- Mạng vẫn là bridge `bigdata`; subnet mặc định `10.203.6.0/24` được thêm sau lỗi cạn pool Docker. Có thể đặt biến `BIGDATA_SUBNET` thành một CIDR không trùng LAN/VPN/mạng Docker khác trước khi tạo mạng. Không xóa mạng của project khác để giải quyết lỗi này.

## 1. Điều kiện trên Windows 11

1. Đã cài Docker Desktop và bật Linux containers / WSL 2 backend.
2. Dùng **PowerShell** ở thư mục chứa file này.
3. Còn dung lượng trống để tải các Docker image cỡ GB.
4. Nếu máy 16 GB RAM bị thiếu, cân nhắc giới hạn WSL 2 khoảng 8-10 GB và đóng ứng dụng nặng khác.

## 2. Khởi động

```powershell
docker version
wsl --status
docker compose config
docker compose pull
docker compose up -d
docker compose ps
```

Chờ một chút để NameNode/DataNode khởi động và kết nối. Service `hdfs-init` hoàn thành rồi thoát mã 0 là **bình thường**; bốn service chính cần đang chạy.

Giao diện:
- HDFS NameNode: http://localhost:9870
- Spark Master: http://localhost:8080
- Spark Worker: http://localhost:8081

## 3. Smoke test Spark đọc–ghi–đọc lại HDFS (KHÔNG PHẢI dataset)

Dùng PowerShell tại root của **checkout chứa thay đổi P1**. Compose bind-mount `jobs` từ checkout đó. Tạo probe ASCII trên host với ký tự xuống dòng thật để tránh khác biệt escape giữa PowerShell và bash. Mỗi lần dùng run_id mới; không ghi đè probe cũ.

```powershell
$runId = 'p1-' + (Get-Date -Format 'yyyyMMddTHHmmss') + '-' + ([guid]::NewGuid().ToString('N').Substring(0, 8))
$evidenceDir = Join-Path (Get-Location) "outputs\$runId"
New-Item -ItemType Directory -Path "$evidenceDir\logs" -Force | Out-Null
[IO.File]::WriteAllText("$evidenceDir\probe.txt", "hdfs_and_spark_ok`n", [Text.Encoding]::ASCII)

docker compose exec -T namenode hdfs dfs -mkdir -p /bigdata/smoke
if ($LASTEXITCODE -ne 0) { throw 'Cannot create smoke parent' }
docker compose exec -T namenode hdfs dfs -mkdir "/bigdata/smoke/$runId"
if ($LASTEXITCODE -ne 0) { throw 'Run directory must be new; choose another run_id' }
# Only set owner of the new probe directory; preserve existing data permissions.
docker compose exec -T namenode hdfs dfs -chown spark "/bigdata/smoke/$runId"
if ($LASTEXITCODE -ne 0) { throw 'Cannot set probe directory owner' }
docker compose cp "$evidenceDir\probe.txt" "namenode:/tmp/${runId}-probe.txt"
if ($LASTEXITCODE -ne 0) { throw 'Cannot copy probe into container' }
docker compose exec -T namenode hdfs dfs -put "/tmp/${runId}-probe.txt" "/bigdata/smoke/$runId/probe.txt"
if ($LASTEXITCODE -ne 0) { throw 'Cannot upload probe to HDFS' }
docker compose exec -T namenode hdfs dfs -ls "/bigdata/smoke/$runId"
```

HDFS demo dùng xác thực SIMPLE: user `hadoop` tạo thư mục, còn Spark dùng user `spark`. Chỉ thư mục probe mới được giao cho `spark`; không cần `chmod -R 777 /bigdata`. Không dùng cấu hình này cho production.

```powershell
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.memory=768m --conf spark.executor.memory=2g --conf spark.executor.cores=2 --conf spark.cores.max=2 /opt/project/jobs/00_verify_hdfs.py --input-uri "hdfs://namenode:8020/bigdata/smoke/$runId/probe.txt" --run-id $runId > "$evidenceDir\logs\spark-submit.txt" 2>&1
$submitExit = $LASTEXITCODE
Get-Content "$evidenceDir\logs\spark-submit.txt" -Tail 40
if ($submitExit -ne 0) { throw "Spark smoke test failed: exit $submitExit" }
docker compose exec -T namenode hdfs dfsadmin -report
docker compose exec -T namenode hdfs fsck "/bigdata/smoke/$runId" -files -blocks -locations
```

Thành công cần exit code 0, `SMOKE_TEST_STATUS: PASS`, số dòng nguồn và đọc lại đều bằng 1, nội dung đúng `hdfs_and_spark_ok`. Job ghi Parquet vào `/bigdata/smoke/<run_id>/roundtrip` bằng `errorifexists`, rồi đọc lại và so nội dung. Chạy lại cùng run_id bị từ chối ghi đè: chọn run_id mới, không xóa output cũ. Log có application ID và JSON kết quả để đối chiếu Worker/executor.

Probe cũ trên máy có giá trị `hdfs_and_spark_okn`; test cũ chỉ đếm dòng nên vẫn báo thành công. Không dùng probe cũ để nghiệm thu. Đây chỉ là kiểm tra kết nối và I/O, KHÔNG chứng minh pipeline phân cụm đã hoạt động.

Nếu gặp lỗi:

```powershell
docker compose logs --tail=100 namenode datanode spark-master spark-worker
```

## 4. Dữ liệu nghiên cứu (P2 đã khảo sát kỹ thuật)

- Nguồn: https://archive.ics.uci.edu/dataset/352/online+retail
- Trích dẫn: Chen, D. (2015). Online Retail. UCI Machine Learning Repository. https://doi.org/10.24432/C5BW33
- File gốc: `Online Retail.xlsx`, chứa thông tin dòng mặt hàng theo hóa đơn, không phải mỗi dòng là một hóa đơn.
- Không commit file raw lên Git. Không coi dữ liệu probe/synthetic là bằng chứng kết quả ML.
- Xem `docs/DATA_CONTRACT.md` để định nghĩa schema và chính sách xử lý.

## 5. Dừng môi trường an toàn

```powershell
docker compose down
```

**KHÔNG** chạy `docker compose down -v` trừ khi muốn xóa sạch HDFS demo (cả tên và block dữ liệu).

## 6. Kết quả và giới hạn P1

- Đã kiểm chứng thực tế ngày 08/12/2026: Compose, HDFS 3.4.2, Spark 3.5.7 standalone, UI HTTP 200, đọc–ghi HDFS và hai trường hợp lỗi có chủ đích. Xem [biên bản P1](docs/P1_ENVIRONMENT_REPORT.md).
- Log đầy đủ, JSON trạng thái UI và HTML thực nằm trong `outputs/p1-20261208T022333/` (Git ignore theo chủ đích); bộ minh chứng nén tại `outputs/p1-20261208T022333-evidence.zip`.
- Đã bổ sung đủ 4 ảnh UI thực tế do người dùng chụp thủ công tại `report/screenshots/P1/`, kèm manifest nguồn/hash. Bộ ZIP gốc giữ nguyên; ảnh và tài liệu cập nhật được đóng gói riêng tại `outputs/p1-ui-supplement-20261208.zip`. P1 đã nghiệm thu và commit `942ffb4`; P2 được xác minh riêng ở mục 7.
- Một Worker/DataNode và probe 1 dòng chưa chứng minh hiệu năng, HA, ETL hoặc chất lượng mô hình. P2 được xác minh riêng bên dưới; Kết quả P3 được cập nhật ở mục 8; P4 trở đi chưa thực hiện.

## 7. P2 — tải, chuyển định dạng, upload và khảo sát

Chỉ dùng dataset dự kiến cho khảo sát kỹ thuật khi chưa được giảng viên duyệt. Không coi AC-03 là xác nhận AC-01. Biên bản P2 và JSON kết quả ghi rõ phạm vi raw, điều kiện chồng lấn, duplicate và giới hạn.

Chạy tại worktree P1. Host cần Python và `openpyxl==3.1.5` (cài bằng `python -m pip install -r requirements-preparation.txt` nếu thiếu). Trong lần đã kiểm thử, thư viện có sẵn nên không cài thêm. Không cần pandas hoặc cài Python package vào Spark image.

```powershell
python -X utf8 -m unittest discover -s tests -v
python -X utf8 scripts/download_dataset.py
python -X utf8 scripts/prepare_dataset.py
```

Hai script từ chối overwrite file cũ. Nếu raw/CSV đã có, đối chiếu SHA-256 với `data/raw/download_metadata.json` và `conversion_metadata.json`, rồi dùng lại CSV đã xác minh cho một HDFS run mới. Muốn tải lại để kiểm tra, dùng thư mục mới với `download_dataset.py --output-dir data/raw/<new-directory>` và truyền `--input`, `--output`, `--metadata` tương ứng cho converter. Không xóa file để ép chạy lại.

```powershell
$runId = 'p2-' + (Get-Date -Format 'yyyyMMddTHHmmss') + '-' + ([guid]::NewGuid().ToString('N').Substring(0, 8))
$evidenceDir = Join-Path (Get-Location) "outputs\$runId"
& .\scripts\upload_hdfs.ps1 -CsvPath data/raw/online_retail.csv -RunId $runId -EvidenceDir $evidenceDir
$verified = (& .\scripts\verify_p2_inputs.ps1 -ConversionMetadata data/raw/conversion_metadata.json -UploadManifest "$evidenceDir\upload\upload_manifest.json" | ConvertFrom-Json)
if ($null -eq $verified -or $verified.status -ne 'verified') { throw 'Conversion/upload provenance not verified' }

docker compose exec -T namenode hdfs dfs -mkdir -p /bigdata/results/metrics
if ($LASTEXITCODE -ne 0) { throw 'Cannot create metrics parent' }
docker compose exec -T namenode hdfs dfs -mkdir "/bigdata/results/metrics/$runId"
if ($LASTEXITCODE -ne 0) { throw 'Metrics run directory must be new' }
docker compose exec -T namenode hdfs dfs -chown spark "/bigdata/results/metrics/$runId"
if ($LASTEXITCODE -ne 0) { throw 'Cannot set owner of new metrics directory' }
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.memory=768m --conf spark.executor.memory=2g --conf spark.executor.cores=2 --conf spark.cores.max=2 /opt/project/jobs/01_explore_data.py --input-uri $verified.hdfs_uri --run-id $runId --expected-rows $verified.expected_rows --source-sha256 $verified.source_sha256 > "$evidenceDir\spark-explore.txt" 2>&1
$exploreExit = $LASTEXITCODE
Get-Content "$evidenceDir\spark-explore.txt" -Tail 10
if ($exploreExit -ne 0) { throw "Exploration failed: exit $exploreExit" }
docker compose exec -T namenode hdfs dfs -get "/bigdata/results/metrics/$runId/exploration" "/tmp/${runId}-metrics"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read HDFS metrics output' }
docker compose cp "namenode:/tmp/${runId}-metrics" "$evidenceDir\hdfs-exploration"
if ($LASTEXITCODE -ne 0) { throw 'Cannot export metrics to host' }
```

Raw được upload vào `/bigdata/raw/online_retail/<run_id>/online_retail.csv`, không ghi đè namespace đã tồn tại. Upload script kiểm byte size và SHA-256 sau khi đọc toàn file lại từ HDFS bằng user `spark`; giữ stdout, command argv và exit code trong thư mục `upload/`.

Job chỉ chẩn đoán dữ liệu raw, không loại dòng. Missing = null/blank sau trim ở view thống kê. Distinct ID bỏ missing và có tính hóa đơn hủy. Duplicate có cả số nhóm, dòng trong nhóm và dòng dư trên đủ 8 cột. Chỉ aggregate nhỏ và sample tối đa 5 dòng được đưa về driver. Output thống kê ghi HDFS trước, không phải bundle RFM/ML/dashboard.

Fixture tích hợp tách riêng: `python tests/exploration_fixture.py --generate outputs/<new-fixture-dir>` tạo CSV 8 dòng và expected độc lập. Upload fixture vào `/bigdata/smoke/<fixture-run>/`, chạy cùng job qua standalone với `--dataset-kind synthetic_fixture`, `--expected-rows 8` và checksum thực của fixture; không dùng namespace raw nghiên cứu. Kiểm tra JSON xuất bằng `python tests/exploration_fixture.py --verify <actual-json>`.

Minh chứng thực tế: `outputs/p2-20261208T025322/` và `outputs/p2-20261208T025322-evidence.zip`, gồm command/log, metadata, hash, schema, sample và thống kê thật. Dataset raw không nằm trong ZIP minh chứng hoặc Git. Đã bổ sung đủ [5 ảnh P2 chụp thủ công](report/screenshots/P2/) nguyên bản, kèm [manifest nguồn/hash](report/screenshots/P2/manifest.json); xem chú thích Word/PPT tại [biên bản P2, mục 6.1](docs/P2_DATA_ACQUISITION_REPORT.md#61-bổ-sung-5-ảnh-thực-tế-do-người-dùng-chụp-thủ-công). Hai ảnh Terminal hiển thị lại JSON đã lưu, không chạy lại P2. Log và ZIP gốc giữ nguyên, ảnh bổ sung nằm ngoài ZIP gốc. Kết quả P3 được cập nhật ở mục 8.


## 8. P3 — Spark cleaning và đọc lại Parquet

P2 đã nghiệm thu AC-03 và commit `c4c8df0`. P3 đạt kỹ thuật AC-04, run `p3-20261208T032545-verified`, app `app-20261207204015-0014`; **541909 raw = 397884 clean + 144025 rejected**, 4338 khách hàng, 18532 hóa đơn, tổng mua hợp lệ **8911407.904000 GBP**. [Biên bản P3](docs/P3_DATA_CLEANING_REPORT.md) có first reasons, diagnostics chồng lấn, schema, test và hướng dẫn chụp thủ công. Giữ duplicate/outlier dương, không dùng float/double cho ETL tiền. **AC-01 vẫn mở; P3 đã được người dùng nghiệm thu và cho phép P4.** Các giới hạn của phần P1/P2 phía trên mô tả phạm vi kiểm chứng của từng phase.

Chạy tại cùng worktree, dùng raw P2 hiện có và một run mới. Parent `/bigdata/clean/transactions` đã được tạo/xác minh trong P3 và thuộc `spark`; không sửa quyền các thư mục dữ liệu cũ.

```powershell
$source = (& .\scripts\verify_p2_inputs.ps1 -ConversionMetadata data/raw/conversion_metadata.json -UploadManifest outputs/p2-20261208T025322/verified-upload/upload/upload_manifest.json | ConvertFrom-Json)
if ($null -eq $source -or $source.status -ne 'verified') { throw 'P2 provenance failed' }
$runId = 'p3-' + (Get-Date -Format 'yyyyMMddTHHmmss') + '-' + ([guid]::NewGuid().ToString('N').Substring(0, 8))
$evidenceDir = Join-Path (Get-Location) "outputs\$runId"
New-Item -ItemType Directory -Path "$evidenceDir\logs" | Out-Null
docker compose exec -T namenode hdfs dfs -mkdir "/bigdata/results/metrics/$runId"
if ($LASTEXITCODE -ne 0) { throw 'New metrics namespace required' }
docker compose exec -T namenode hdfs dfs -chown spark "/bigdata/results/metrics/$runId"
if ($LASTEXITCODE -ne 0) { throw 'Cannot set owner of new metrics directory' }
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.memory=768m --conf spark.executor.memory=2g --conf spark.executor.cores=2 --conf spark.cores.max=2 --py-files /opt/project/jobs/cleaning.py /opt/project/jobs/02_clean_transactions.py --input-uri $source.hdfs_uri --run-id $runId --source-run-id $source.run_id --expected-rows $source.expected_rows --expected-bytes $source.csv_bytes --source-sha256 $source.source_sha256 > "$evidenceDir\logs\spark-clean.txt" 2>&1
$cleanExit = $LASTEXITCODE
if ($cleanExit -ne 0) { throw "P3 failed, exit $cleanExit; preserve logs and output" }
docker compose exec -T namenode hdfs dfs -get "/bigdata/results/metrics/$runId" "/tmp/$runId-metrics"
if ($LASTEXITCODE -ne 0) { throw 'Cannot export HDFS metrics' }
docker compose cp "namenode:/tmp/$runId-metrics" "$evidenceDir\hdfs-metrics"
if ($LASTEXITCODE -ne 0) { throw 'Cannot copy metrics to host' }
```

Clean ở `/bigdata/clean/transactions/<run_id>/`, quality JSON/CSV ở `/bigdata/results/metrics/<run_id>/`; không overwrite và không xóa output khi lỗi. Live SHA-256/byte/count/structure được kiểm lại trên Spark worker. Chỉ thống kê nhỏ về driver; strict byte preflight hiện materialize một file 47 MB trên worker, không phải cam kết mở rộng vô hạn.

Unit test P2 trên host và P3 trong Spark image hiện có (không cài pyspark host):

```powershell
python -X utf8 -m unittest discover -s tests -v
$unitFile = '/tmp/' + $runId + '-test-cleaning.py'
docker compose cp tests/test_cleaning.py "spark-master:$unitFile"
docker compose exec -T -e 'PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip' -e 'PYSPARK_SUBMIT_ARGS=--driver-memory 768m pyspark-shell' spark-master python3 $unitFile
if ($LASTEXITCODE -ne 0) { throw 'P3 unit tests failed' }
```

Host có 7 Spark test skip vì không cài pyspark; container phải chạy đủ 9/9, không dùng skip để nghiệm thu. `tests/cleaning_fixture.py --generate outputs/<new-fixture>` sinh 25 dòng kiểm thử và expected độc lập. Đưa fixture vào HDFS `/bigdata/smoke/<fixture-run>/fixture.csv`, dùng job cùng `--dataset-kind synthetic_fixture` và count/hash/bytes đo từ fixture. Output fixture ở smoke namespace, không trộn dataset thật; `--verify <exported-quality.json>` đối chiếu expected.

Minh chứng cuối tại [outputs/p3-20261208T032545-verified/](outputs/p3-20261208T032545-verified/), [ZIP P3](outputs/p3-20261208T032545-verified-evidence.zip); có logs, code/docs snapshot, manifest/checksum, JSON/CSV HDFS và evidence lần trước. Raw/clean dataset lớn không đóng trong ZIP. Muốn chụp số liệu, đọc JSON đã lưu; không cần chạy lại P3.

Đã bổ sung đủ [5 ảnh P3 thực tế chụp thủ công](report/screenshots/P3/) nguyên bản, kèm [manifest nguồn/hash/kích thước](report/screenshots/P3/manifest.json). Chú thích Hình P3.1–P3.5 và đường dẫn chèn Word/PPT tại [biên bản P3, mục 7](docs/P3_DATA_CLEANING_REPORT.md#7-ảnh-minh-chứng-thủ-công-và-phần-còn-mở). Hai ảnh Terminal hiển thị lại JSON/log đã lưu. Ảnh bổ sung nằm ngoài ZIP P3 gốc; log/ZIP/manifest thực nghiệm giữ nguyên. Người dùng đã nghiệm thu P3 và cho phép P4; không push/merge.


## 9. P4 — RFM Feature Engineering

P3 đã nghiệm thu AC-04 và commit `d21ddce`. P4 đạt AC-05 kỹ thuật: run `p4-20261208T064604`, app `app-20261208000123-0022`, AnalysisDate **2011-12-10** từ max ngày mua +1, **4338 khách**, tổng F **18532**, M **8911407.904000 GBP**. [Biên bản P4](docs/P4_RFM_FEATURE_REPORT.md) có schema, phân phối, kiểm thử, lệnh và hướng dẫn chụp thủ công. Không chạy lại P3; giữ duplicate/outlier, Monetary decimal. P4 đã được người dùng nghiệm thu AC-05 kỹ thuật và cho phép chốt commit riêng, triển khai P5; AC-01 vẫn mở.

Chạy trên cùng worktree với run ID mới. Parent `/bigdata/features/rfm` đã được tạo và thuộc spark; không đổi quyền dữ liệu cũ. Source run và raw SHA được lấy/ràng buộc từ metadata đã nghiệm thu:

```powershell
$sourceRun = 'p3-20261208T032545-verified'
$sourceDir = "outputs/$sourceRun"
$rawHash = (Get-Content outputs/p2-20261208T025322/verified-upload/upload/upload_manifest.json -Raw | ConvertFrom-Json).hdfs_readback_sha256
$source = (python -X utf8 scripts/verify_p3_inputs.py --source-dir $sourceDir --source-run-id $sourceRun --raw-source-sha256 $rawHash | ConvertFrom-Json)
if ($LASTEXITCODE -ne 0 -or $source.status -ne 'verified') { throw 'P3 provenance failed' }
$runId = 'p4-' + (Get-Date -Format 'yyyyMMddTHHmmss') + '-' + ([guid]::NewGuid().ToString('N').Substring(0,8))
$evidenceDir = Join-Path (Get-Location) "outputs/$runId"
$metadataDir = Join-Path $evidenceDir 'source_p3_metadata'
New-Item -ItemType Directory -Path "$evidenceDir/logs", "$metadataDir/logs" | Out-Null
foreach ($name in @('manifest.json','data_quality.json','validation.json','logs/31-hdfs-fsck.stdout.txt')) { Copy-Item -LiteralPath (Join-Path $sourceDir $name) -Destination (Join-Path $metadataDir $name) }
docker compose cp $metadataDir "spark-master:/tmp/$runId-source-metadata"
if ($LASTEXITCODE -ne 0) { throw 'Cannot stage verified metadata' }
foreach ($kind in @('metrics','exports')) {
    docker compose exec -T namenode hdfs dfs -mkdir "/bigdata/results/$kind/$runId"
    if ($LASTEXITCODE -ne 0) { throw 'New namespace required' }
    docker compose exec -T namenode hdfs dfs -chown spark "/bigdata/results/$kind/$runId"
    if ($LASTEXITCODE -ne 0) { throw 'Cannot own new namespace' }
}
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.memory=768m --conf spark.executor.memory=2g --conf spark.executor.cores=2 --conf spark.cores.max=2 --py-files '/opt/project/jobs/rfm.py,/opt/project/jobs/cleaning.py' /opt/project/jobs/03_build_rfm.py --run-id $runId --source-run-id $sourceRun --input-uri $source.clean_uri --source-metadata-dir "/tmp/$runId-source-metadata" --raw-source-sha256 $rawHash > "$evidenceDir/logs/spark-rfm.txt" 2>&1
if ($LASTEXITCODE -ne 0) { throw 'P4 failed; preserve evidence and use a new run ID' }
docker compose exec -T namenode hdfs dfs -get "/bigdata/results/metrics/$runId" "/tmp/$runId-metrics"
if ($LASTEXITCODE -ne 0) { throw 'Cannot read HDFS metrics' }
docker compose cp "namenode:/tmp/$runId-metrics" "$evidenceDir/hdfs-metrics"
if ($LASTEXITCODE -ne 0) { throw 'Cannot export metrics' }
```

Feature Parquet ở `/bigdata/features/rfm/<run_id>/`; JSON validation/summary/source_snapshot ở metrics. CSV RFM chỉ xuất nếu <=10000 dòng tại `/bigdata/results/exports/<run_id>/rfm`; dùng HDFS CLI + docker cp như metrics để lấy bảng nhỏ, không redirect binary. Atomic claim `_P4_RUN_CLAIM` giữ lại kể cả lỗi; không xóa để ép chạy lại. Invariant/đối chiếu độc lập từng khách và Parquet multiset/source SHA phải pass trước complete.

Host regression: `python -X utf8 -m unittest discover -s tests -v`. P3/P4 Spark tests chạy trong image hiện có bằng cách copy `tests/test_cleaning.py` hoặc `tests/test_rfm.py` vào `/tmp/<unique-name>.py`, chạy `docker compose exec -T -e 'PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip' -e 'PYSPARK_SUBMIT_ARGS=--driver-memory 768m pyspark-shell' spark-master python3 <copied-path>`. P3 phải9/9 và P4 phải12/12, không lấy skip host làm nghiệm thu. Fixture standalone theo `tests/rfm_fixture.py --prepare-uri <new-smoke-clean-uri> --source-run-id <fixture-source>`; dùng provenance synthetic in stdout và job với `--dataset-kind synthetic_fixture`; kiểm JSON/CSV bằng `--verify-report`/`--verify-csv`, tách namespace smoke khỏi nghiên cứu.

[validation](outputs/p4-20261208T064604/validation.json), [summary](outputs/p4-20261208T064604/rfm_summary.csv), [RFM CSV nhỏ](outputs/p4-20261208T064604/rfm.csv), [manifest/bundle](outputs/p4-20261208T064604/), [ZIP P4](outputs/p4-20261208T064604-evidence.zip). Quantile0,001 dùng cho mô tả, không thay Monetary gốc. Chưa thực hiện scaler/log transform/model/dashboard hoặc benchmark.

Đã bổ sung đủ [5 ảnh P4 thực tế chụp thủ công](report/screenshots/P4/) nguyên bản, kèm [manifest nguồn/hash/kích thước](report/screenshots/P4/manifest.json). Chú thích Hình P4.1–P4.5 và đường dẫn chèn Word/PPT tại [biên bản P4, mục 8](docs/P4_RFM_FEATURE_REPORT.md#8-ảnh-thủ-công-và-phần-còn-mở). Hai ảnh Terminal hiển thị lại JSON/CSV/log đã lưu; không chạy lại Spark. Ảnh bổ sung nằm ngoài ZIP P4 gốc, ZIP/log/JSON/manifest thực nghiệm giữ nguyên. Người dùng đã nghiệm thu P4 AC-05 kỹ thuật và cho phép chốt commit riêng, triển khai P5.

## 10. P5 — Spark MLlib clustering

P4 đã commit riêng `cad3839` với message `feat: build and validate customer RFM features with Spark`. P5 dùng đúng RFM P4, kiểm FSCK/block-generation, SHA part files và toàn bộ nội dung từng khách so với CSV được P4 xác minh. Xem [biên bản P5](docs/P5_MODEL_TRAINING_REPORT.md) để biết trạng thái và kết quả đo thật; AC-01 vẫn mở. P5 không có dashboard hay chiến lược marketing P6.

Image Spark hiện có thiếu NumPy/SciPy. Trên container mới tạo lại, cài đúng phụ thuộc vào thư mục tạm của cả Master/Worker; không đổi Compose hoặc volume:

```powershell
foreach ($service in @('spark-master','spark-worker')) {
    docker compose cp requirements-ml.txt "${service}:/tmp/requirements-ml.txt"
    if ($LASTEXITCODE -ne 0) { throw 'Cannot copy ML requirements' }
    docker compose exec -T $service python3 -m pip install --only-binary=:all: --target /tmp/bigdata-ml-py38 -r /tmp/requirements-ml.txt
    if ($LASTEXITCODE -ne 0) { throw 'ML dependencies failed' }
}
```

Thư mục `/tmp/bigdata-ml-py38` không tồn tại sau recreate container; cần khôi phục trước lần chạy mới. `scripts/run_clustering.py` đặt PYTHONPATH tương ứng cho driver/executor. Spark MLlib xử lý dữ liệu, host Python chỉ điều phối, ghi argv/exit/log, lấy kết quả HDFS nhỏ và đo Docker CPU/RAM định kỳ.

```powershell
$runId = 'p5-' + (Get-Date -Format 'yyyyMMddTHHmmss') + '-' + ([guid]::NewGuid().ToString('N').Substring(0,8))
$sourceDir = 'outputs/p4-20261208T064604'
$rawHash = (Get-Content outputs/p2-20261208T025322/verified-upload/upload/upload_manifest.json -Raw | ConvertFrom-Json).hdfs_readback_sha256
python -X utf8 scripts/run_clustering.py --stage core --run-id $runId --source-dir $sourceDir --raw-source-sha256 $rawHash
if ($LASTEXITCODE -ne 0) { throw 'Core failed; preserve evidence and use a new run' }
```

Core export `core_report.json`/`core_metrics.csv`. Review số thật và viết decision JSON có `feature_variant`/`reason` rồi gọi cùng lệnh với `--stage advanced --decision-file <comparison.json>`. Sau khi review cả hai thuật toán, decision cuối phải có `selected_model_id`, `contenders` (ID đã đo), `reason`, trade-off; chạy `--stage final --decision-file <selection.json>`. Mỗi stage có atomic claim và namespace riêng, không xóa claim hoặc overwrite để chạy lại.

Core fit đúng 15 ứng viên: raw K4, standard K2..8, log_standard K2..8; B1/B2 được tái sử dụng. withMean=False/withStd=True cho cả hai scaler, feature order R/F/M, không đưa CustomerID/date vào vector; giữ exact decimal và cả 4338 khách của snapshot nguồn. Advanced reload cùng preprocessing để đối chứng Bisecting; final lưu preprocessing/model/pipeline, kiểm seed 42/123/2026 bằng ARI bất biến nhãn, ghi prediction Parquet và reload đối soát. Native silhouette chỉ so trực tiếp cùng không gian; reference dùng log_standard fit một lần, không phải chân lý tuyệt đối.

`python -X utf8 scripts/verify_clustering_bundle.py --run-dir outputs/<run_id> --source-dir <sourceDir>` kiểm lại CSV từng khách/Decimal, matrix/metrics/cluster sizes và gate. `scripts/plot_clustering.py --run-dir outputs/<run_id>` tạo bốn hình thực nghiệm từ JSON đã export, cần matplotlib trên host (phiên bản đo ghi trong manifest hình); không fit model. Mỗi tiện ích ghi output mới, không ghi đè kết quả đã có.

Unit/regression: `python -X utf8 -m unittest discover -s tests -v` trên host; các test Spark skip phải chạy trong image. Copy `tests/test_clustering.py` và `tests/clustering_fixture.py` vào cùng thư mục `/tmp/`, chạy như P4 nhưng bổ sung `/tmp/bigdata-ml-py38` vào PYTHONPATH. Fixture standalone theo `tests/clustering_fixture.py --integration-uri hdfs://namenode:8020/bigdata/smoke/<new-p5-fixture>`; tách hoàn toàn dữ liệu giả lập khỏi nghiên cứu. Biên bản có lệnh thực tế và số pass/skip.

Kết quả P5: P5 đạt AC-06/07 kỹ thuật, run `p5-20261208T073837`, 15 K-means + 7 Bisecting; chọn `kmeans-log_standard-k4-s42`, silhouette0.499032, 4338 khách; reload/readback/từng khách PASS, 0 vi phạm. AC-A1 và phần seed AC-A3 có minh chứng, P5 đã được người dùng nghiệm thu AC-06/07, AC-A1 và phần seed AC-A3; cho phép chốt commit riêng và triển khai P6, AC-01 vẫn mở; [biên bản](docs/P5_MODEL_TRAINING_REPORT.md), [bundle](outputs/p5-20261208T073837/), [ZIP](outputs/p5-20261208T073837-evidence.zip). Đã có đủ [7 ảnh P5 chụp thủ công nguyên bản](report/screenshots/P5/) và 4 biểu đồ thực nghiệm. P5 đã được người dùng nghiệm thu; đang chốt commit riêng trước P6.

Bản chốt ghim source run/manifest SHA vào đúng ZIP P4 người dùng đã nghiệm thu, không suy identity từ thư mục đang kiểm. Nếu host export gián đoạn, dùng cùng lệnh nguồn/run với `--stage final --export-only` (không cần decision file); chỉ đọc report HDFS đã có `_SUCCESS`, không spark-submit/claim/fit. Có thể thêm `--export-dir outputs/<run_id>/recovery`. File đã có phải giống payload (JSON cho phép khác LF/CRLF); giữ nguyên byte/mtime, chỉ tạo file thiếu. Nếu khác nội dung, dừng và giữ file cũ, không âm thầm ghi đè. `verify_clustering_bundle.py` dùng exception thật kể cả `python -O`, kiểm cả CSV metrics và đủ ma trận A1, không chỉ JSON. Test/audit sau review xác minh các guard này mà không fit lại 22 model nghiên cứu.

Đã bổ sung 7 ảnh P5 nguyên bản tại [report/screenshots/P5/](report/screenshots/P5/), kèm [manifest SHA-256/kích thước/nguồn](report/screenshots/P5/manifest.json). Caption P5.UI.1–P5.UI.7 và liên kết trực tiếp 4 PNG biểu đồ ở [biên bản P5, mục11](docs/P5_MODEL_TRAINING_REPORT.md#11-bổ-sung-7-ảnh-minh-chứng-p5-do-người-dùng-chụp-thủ-công) và [bàn giao Word/PPT](docs/HANDOFF_WORD_PPT.md). Ba ảnh Terminal đọc lại số liệu đã lưu; không chạy lại Spark. Ảnh nằm ngoài ZIP gốc, toàn bộ ZIP/manifest/JSON/log thực nghiệm giữ nguyên; P5 đã được người dùng nghiệm thu, cho phép commit riêng và triển khai P6.

## P6 — Kết quả đã xác minh

P6 đạt AC-08/09 kỹ thuật, run `p6-20261208T101115-verified`, apps `app-20261208032127-0031`/`app-20261208032223-0032`; 4338 khách, F=18532, exact M=8911407.904000 GBP; 4 nhóm có profile/chiến lược, bundle complete đã kiểm chứng độc lập. P5 đã commit `6b8a91b`. P6 đã được người dùng nghiệm thu AC-08/09 và commit riêng `9a14b68` ngày 08/12/2026; P7 đạt AC-10 kỹ thuật, đã cải tiến UI/UX và được phép commit/push trên nhánh develop; chờ review giao diện mới, chưa P8/P9. AC-01 vẫn mở. [Biên bản và hướng dẫn ảnh thủ công](docs/P6_SEGMENT_ANALYSIS_REPORT.md).

Bổ sung ảnh P6 ngày 08/12/2026: đủ [6 ảnh nguyên bản và manifest SHA-256](report/screenshots/P6/). Người dùng đã nghiệm thu AC-08/09; không sửa ZIP/log/bundle lịch sử. Caption và 4 biểu đồ nằm ở biên bản P6, mục 13; AC-01 vẫn mở; mốc bổ sung ảnh này trước triển khai P7, xem trạng thái mới tại mục P7.


## P7 — Phân tích khách hàng

Nhánh phát triển: [develop](https://github.com/quocan9999/bigdata-customer-segmentation/tree/develop). P6 commit9a14b68; P7 đã được kiểm tra chức năng và cải tiến UI/UX theo yêu cầu. Bản mới đạt AC-10 kỹ thuật, chờ review giao diện; commit/push được ủy quyền, chưa P8/P9. [Biên bản P7](docs/P7_DASHBOARD_REPORT.md), [design system](docs/P7_UI_UX_DESIGN.md).

```powershell
py -3.11 -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements-dashboard.txt
pwsh -File scripts/run_dashboard.ps1
```

Mở [localhost:8501](http://localhost:8501). Python cần `-X utf8` qua launcher để verifier lịch sử đọc đúng Unicode; localhost mặc định 8501, port bận báo lỗi, tùy chọn-Port/-BundleDir. Chỉ đọc bundle P6 đã nghiệm thu và xác minh mỗi tương tác; không chạy Hadoop/Spark/ETL hoặc huấn luyện khi demo.

Sáu trang: Tổng quan 4 KPI/donut/giá trị mua; Chất lượng dòng hàng/pipeline; RFM; Mô hình/so sánh; Phân khúc/chiến lược; Tra cứu/CSV. Số Việt Nam, thông tin nguồn thu gọn, lọc nâng cao thu gọn, nhãn nhóm ngắn. Giữ ID string và Decimal 6 số lẻ; số hiển thị được làm tròn riêng. Native chỉ so trực tiếp cùng không gian; KPI marketing chưa đo.

Kiểm thử với requirements-dashboard-dev.txt: `.venv\Scripts\python.exe -X utf8 -m unittest discover -s tests -v`. Kết quả 86 bài, 57 pass/29 Spark host skip; riêng P7 14/14 PASS. Browser thật 18 lượt ở đúng 1920×1080,1440×900,1024×900; đã kiểm filter/reset/empty/CSV, số Việt Nam, nhãn Reference và layout.

[Minh chứng UX](outputs/p7-ux-20261208T141444/), [ZIP UX](outputs/p7-ux-20261208T141444-evidence.zip), [P7 trước cải tiến được bảo toàn](outputs/p7-20261208T132840-evidence.zip). Không lưu được PNG qua tool do giới hạn filePath; hướng dẫn ảnh thủ công trong biên bản, ứng dụng giữ chạy local. Word chính thức mục IV tuần 8–9 có yêu cầu duyệt dataset: AC-01 vẫn mở trong tài liệu quản lý, không xuất hiện trên ứng dụng.

Bàn giao Git: P7 đã commit [`ecb8c70`](https://github.com/quocan9999/bigdata-customer-segmentation/commit/ecb8c70211887bc84aae91bfc4b78d53edb59cdf) và push bình thường lên develop; đã đối chiếu remote HEAD khớp local. [Biên bản bàn giao Git cuối](outputs/p7-ux-20261208T141444/git_delivery.json) ghi HEAD sau cập nhật tài liệu. Checkout main nguyên trạng; chưa P8/P9.
