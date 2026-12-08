# Kiến trúc hệ thống đề xuất

Trạng thái: P3 ETL đã được xác minh trên HDFS/Spark, run `p3-20261208T032545-verified`; [biên bản P3](P3_DATA_CLEANING_REPORT.md). P4 RFM đã xác minh, run `p4-20261208T064604`; [biên bản P4](P4_RFM_FEATURE_REPORT.md). ML/dashboard vẫn là thiết kế. Riêng hạ tầng Compose và smoke test đã được xác minh ngày 08/12/2026, run `p1-20261208T022333`, đã có đủ 4 ảnh UI thực tế do người dùng chụp thủ công và được người dùng nghiệm thu AC-02; xem [biên bản P1](P1_ENVIRONMENT_REPORT.md). P2 đã xác minh thu thập/khảo sát kỹ thuật, [biên bản P2](P2_DATA_ACQUISITION_REPORT.md); dataset chưa được giảng viên duyệt. Người dùng đã nghiệm thu AC-03 kỹ thuật và cho phép P3; chưa có kết quả phân khúc.

## 1. Kiến trúc logic

~~~mermaid
flowchart TD
  A[UCI Online Retail XLSX] --> B[Chuyển định dạng và checksum]
  B --> C[HDFS raw CSV]
  C --> D[Spark khảo sát và ETL]
  D --> E[HDFS clean Parquet]
  E --> F[Spark tổng hợp RFM]
  F --> G[HDFS features RFM]
  G --> H[Spark MLlib baseline và thử K]
  H --> I[HDFS models và predictions]
  I --> J[Spark phân tích cụm và đánh giá]
  J --> K[HDFS results và metrics]
  K --> L[Export dữ liệu tổng hợp]
  L --> M[Streamlit và Plotly]
  L --> N[Word PPT và minh chứng]
~~~

HDFS lưu dữ liệu và kết quả có cấu trúc; Spark xử lý batch; MLlib làm phân cụm; Streamlit trình bày. Không dùng database hoặc streaming vì không cần thiết. Python/openpyxl chỉ chuyển định dạng Excel; không làm ETL thay Spark.

## 2. Kiến trúc triển khai

- Máy cá nhân: Windows, PowerShell, Docker Desktop với Linux containers/WSL2; Python môi trường ảo cho công cụ chuẩn bị dữ liệu và dashboard.
- Mạng Docker hiện tại: bigdata; dịch vụ hdfs-init, namenode, datanode, spark-master, spark-worker.
- P1 bổ sung IPAM cho chính mạng bridge này: subnet mặc định `10.203.6.0/24`, có thể đổi bằng `BIGDATA_SUBNET` sau khi kiểm tra không trùng. Lý do thực nghiệm: Docker đã cạn pool tự cấp. Không thêm dịch vụ hoặc xóa network/volume cũ.
- Hadoop 3.4.2, HDFS 1 NameNode + 1 DataNode, replication=1, volume persistent. NameNode RPC nội bộ namenode:8020, UI localhost:9870.
- Spark 3.5.7 Python3, standalone master spark://spark-master:7077; 1 Worker 2 cores, 3 GB theo cấu hình hiện tại; UI localhost:8080 và localhost:8081. Driver chạy client mode trong spark-master như README; kiểm tra executor thực tế trên Worker.
- Dashboard chạy host qua Streamlit; cổng mặc định đề xuất 8501, bind localhost. Đọc bundle xuất ra host, không gọi HDFS trực tiếp từ trình duyệt.
- Các cổng/UI/phiên bản là cấu hình hiện có hoặc đề xuất, không phải chứng minh đã hoạt động. Giữ nguyên Docker Compose trước khi smoke test, chỉ chỉnh sửa khi có lỗi hoặc mục tiêu benchmark cụ thể.

## 3. Giao diện dữ liệu HDFS

Sử dụng hdfs://namenode:8020 làm filesystem mặc định trong container. Đường dẫn dưới đây là thiết kế mục tiêu; run_id được tạo một lần ở script điều phối, truyền cho mọi job.

| Lớp | Đường dẫn | Định dạng / đơn vị |
| --- | --- | --- |
| Raw | /bigdata/raw/online_retail/<run_id>/online_retail.csv | CSV; mỗi dòng một mặt hàng; namespace run mới, không overwrite |
| Clean | /bigdata/clean/transactions/<run_id>/ | P3 đã xác minh Parquet 8 trường chuẩn + LineAmount decimal(38,6), giữ duplicate, errorifexists và đọc lại đối soát |
| Features | /bigdata/features/rfm/<run_id>/ | P4 đã xác minh Parquet CustomerID string, Recency integer, Frequency long, Monetary decimal(38,6) và 2 trường date; một dòng/khách, per-customer/readback/multiset validation |
| Models | /bigdata/models/<run_id>/ | Spark ML persistence; preprocessing và model được chọn |
| Results | /bigdata/results/customer_segments/<run_id>/ | Parquet; CustomerID, RFM, cluster |
| Profiles | /bigdata/results/segment_profiles/<run_id>/ | Parquet; mỗi cụm một dòng |
| Metrics | /bigdata/results/metrics/<run_id>/ | P2 dùng thư mục con exploration cho JSON aggregate; các bước sau dùng JSON/Parquet hoặc CSV thống kê/tham số |
| Export | /bigdata/results/exports/<run_id>/ | Các bảng CSV/JSON nhỏ, chuẩn hóa schema |
| Benchmark | /bigdata/benchmark/<run_id>/ | Dữ liệu mô phỏng và metrics riêng |

Các schema cụ thể xem DATA_CONTRACT.md. Không ghi đè dữ liệu raw; mỗi lần chạy có namespace riêng. Khi làm lại run_id, phải dùng tùy chọn overwrite có chủ đích chỉ cho đúng output của lần chạy, không xóa toàn bộ HDFS.

## 4. Bundle đầu ra trên host

Cấu trúc đề xuất:

    outputs/<run_id>/
      manifest.json
      data_quality.json
      rfm_summary.csv
      model_metrics.csv
      customer_segments.csv
      segment_profiles.csv
      segment_strategies.csv
      logs/
      charts/
      screenshots/

manifest ghi schema_version, run_id, checksum nguồn, thời điểm tham chiếu, thời gian chạy, phiên bản phần mềm, cấu hình tài nguyên, tham số/seed, model/K được chọn, tên tệp và số dòng tương ứng. Chỉ tạo manifest hoàn thành khi output được đối soát. Dashboard nhận một thư mục run hoàn chỉnh, không trộn tệp từ nhiều lần chạy; lỗi thiếu tệp/schema thì hiển thị thông báo, không dùng số giả.

Spark ghi kết quả vào HDFS trước. Job export chỉ coalesce nhỏ khi có giới hạn kích thước/số dòng rõ ràng; không áp dụng cho raw/clean. Script lấy các part file bằng HDFS CLI trong container rồi docker cp sang host; tránh redirect dữ liệu nhị phân qua PowerShell. Kiểm tra header, encoding UTF-8, tên file, số dòng và checksum nếu cần. Nếu cần đổi thiết kế export, cập nhật contract và test tích hợp.

## 5. Dashboard — chức năng và dữ liệu

| Trang hoặc tab | Nội dung chính | Nguồn |
| --- | --- | --- |
| Tổng quan | Khách hàng, hóa đơn, giá trị mua hợp lệ GBP, thời gian phân tích, quy mô cụm | manifest, data_quality, segment_profiles |
| Chất lượng & RFM | Số dòng bị loại, phân phối R/F/M, giải thích công thức | data_quality, rfm_summary, customer_segments |
| Đánh giá mô hình | Biểu đồ silhouette/K, cấu hình biến đổi, mô hình được chọn, giới hạn so sánh | model_metrics, manifest |
| Phân khúc | Kích thước, tỷ lệ khách, tỷ trọng giá trị mua, median/mean RFM, biểu đồ phân bố, chiến lược | segment_profiles, segment_strategies, customer_segments |
| Tra cứu | Tìm CustomerID, lọc cụm, hiển thị RFM, tải CSV đã lọc | customer_segments, segment_strategies |

Biểu đồ có đơn vị, legend, chú giải; đối soát KPI với dữ liệu nguồn. Khi lọc, ghi rõ KPI tổng hay đang lọc. Nếu dùng scatter với log axis/PCA thì chú thích cách biến đổi, không diễn giải như đơn vị RFM gốc. Không dùng nhãn cụm cố định trước thực nghiệm. Không cần đăng nhập hoặc giao dịch CRUD.

## 6. Giới hạn và rủi ro

Một máy/Worker/DataNode chỉ minh họa kiến trúc lưu trữ và xử lý phân tán, không chứng minh khả năng mở rộng theo số máy hay HA. Dataset lịch sử có quy mô vừa. Cần đo tài nguyên và ghi cấu hình thực, tránh tuyên bố Spark nhanh hơn pandas nếu không có so sánh kiểm soát. Benchmark mô phỏng là luồng độc lập, không ghi đè kết quả phân khúc thật.
