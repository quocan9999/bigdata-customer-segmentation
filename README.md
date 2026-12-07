# Customer segmentation with HDFS + Apache Spark

Đồ án môn Nhập môn Big Data (Đề tài 6). Đây là **bộ khung môi trường** để bắt đầu,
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

**Trạng thái ngày 08/12/2026:** P1 đã đạt AC-02 và được người dùng xác nhận nghiệm thu; đã bổ sung đủ [4 ảnh UI thực tế chụp thủ công](report/screenshots/P1/). Xem [biên bản P1](docs/P1_ENVIRONMENT_REPORT.md), run_id `p1-20261208T022333`. Chưa có ETL, RFM, mô hình, dashboard hay kết quả phân khúc. P0 còn các xác nhận của nhóm; P2 chờ prompt tiếp theo của người dùng.

## 0. Phạm vi kiến trúc

- Apache Hadoop 3.4.2: 1 NameNode + 1 DataNode, HDFS replication = 1. Một tác vụ `hdfs-init` chạy một lần để đặt quyền dữ liệu persistent.
- Apache Spark 3.5.7 Python3: 1 Master + 1 Worker (2 cores, 3 GB).
- Tập dữ liệu thực nghiệm dự kiến: UCI Online Retail (541.909 dòng, file Excel).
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

## 4. Dữ liệu nghiên cứu (bước tiếp theo)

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
- Đã bổ sung đủ 4 ảnh UI thực tế do người dùng chụp thủ công tại `report/screenshots/P1/`, kèm manifest nguồn/hash. Bộ ZIP gốc giữ nguyên; ảnh và tài liệu cập nhật được đóng gói riêng tại `outputs/p1-ui-supplement-20261208.zip`. Người dùng đã nghiệm thu P1 đạt AC-02; chuẩn bị commit P1, chưa bắt đầu P2.
- Một Worker/DataNode và probe 1 dòng chưa chứng minh hiệu năng, HA, ETL hoặc chất lượng mô hình. Chưa thực hiện P2 trở đi.
