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

**Trạng thái:** đã có bộ khung môi trường và bản đặc tả đề xuất. Chưa xác minh Docker chạy trên máy nhóm; chưa có ETL, RFM, mô hình, dashboard hay kết quả thực nghiệm. Bước tiếp theo là rà soát P0 và chạy P1 trong IMPLEMENTATION_PLAN. Những script/đường dẫn mục tiêu được mô tả trong tài liệu chưa tồn tại cho đến khi được triển khai.

## 0. Phạm vi kiến trúc

- Apache Hadoop 3.4.2: 1 NameNode + 1 DataNode, HDFS replication = 1. Một tác vụ `hdfs-init` chạy một lần để đặt quyền dữ liệu persistent.
- Apache Spark 3.5.7 Python3: 1 Master + 1 Worker (2 cores, 3 GB).
- Tập dữ liệu thực nghiệm dự kiến: UCI Online Retail (541.909 dòng, file Excel).
- Khi triển khai xử lý: `.xlsx` -> `.csv` (đổi định dạng duy nhất bằng Python), CSV upload HDFS -> Spark làm sạch -> Parquet HDFS -> Spark RFM -> Spark MLlib K-means -> dashboard.
- Không có YARN, Kafka, phân quyền hoặc HA trong môi trường này. Không triển khai production.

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

## 3. Kiểm tra kết nối HDFS -> Spark, với dữ liệu probe (KHÔNG PHẢI dataset)

Tạo file probe HDFS bằng lệnh sau trong PowerShell:

```powershell
docker compose exec namenode hdfs dfs -mkdir -p /bigdata/smoke
docker compose exec namenode hdfs dfs -chmod -R 777 /bigdata
docker compose exec namenode bash -lc 'printf "hdfs_and_spark_ok\n" > /tmp/probe.txt && hdfs dfs -put -f /tmp/probe.txt /bigdata/smoke/probe.txt'
docker compose exec namenode hdfs dfs -ls /bigdata/smoke
```

**Chỉ dành cho demo trên máy cá nhân:** `chmod 777` nới quyền để Spark ghi vào thư mục HDFS ở các bước sau; không dùng cho production.

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.memory=768m --conf spark.executor.memory=2g --conf spark.executor.cores=2 --conf spark.cores.max=2 /opt/project/jobs/00_verify_hdfs.py
```

Nếu thành công, log có `SMOKE_TEST_ROW_COUNT: 1` và Spark hiển thị dòng `hdfs_and_spark_ok`.
Đây chỉ là kiểm tra đường kết nối, KHÔNG phải chứng minh pipeline phân cụm đã hoạt động.

Nếu gặp lỗi, xem:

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

## 6. Những điều chưa xác nhận

- Bộ khung Compose được đối chiếu với tài liệu Docker image chính thức và kiểm tra YAML tĩnh.
- Chưa thử khởi động Docker thực tế trong môi trường tạo bộ khung; chỉ khi chạy trên máy bạn mới xác nhận được cổng, RAM và việc Spark đọc HDFS.
