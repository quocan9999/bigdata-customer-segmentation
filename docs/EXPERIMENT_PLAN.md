# Kế hoạch thực nghiệm và đánh giá

> Trạng thái hiện hành 09/12/2026: người dùng đã nghiệm thu kỹ thuật P8 — AC-11, AC-A2 và toàn bộ các phần AC-A3 sau review độc lập. P1–P7 đã nghiệm thu. Hồ sơ ảnh P8 đã hoàn tất **8/8**, gồm năm ảnh Terminal và ba ảnh UI nguyên bản đã kiểm tra. AC-01 vẫn mở trong tài liệu quản lý, không hiện trên Dashboard. P9 chưa triển khai. Các ghi nhận P7 bên dưới thuộc mốc lịch sử; xem [biên bản P8](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md) và [bàn giao thống nhất](HANDOFF_WORD_PPT.md).

Trạng thái: ma trận P5 đã chạy thực và được kiểm chứng kỹ thuật; xem [biên bản P5](P5_MODEL_TRAINING_REPORT.md). AC-A2 benchmark chưa chạy, P6/marketing chưa triển khai. Mục tiêu là baseline, cải tiến, phân tích so sánh và giải thích kết quả theo mục II, IV của tài liệu giảng viên.

## 1. Câu hỏi nghiên cứu

1. HDFS và Spark có thực hiện quy trình từ giao dịch thô đến bảng RFM chính xác, tái lập được không?
2. Biến đổi RFM có ảnh hưởng như thế nào đến cấu trúc phân cụm và ý nghĩa kinh doanh?
3. K và thuật toán nào cho phân khúc hữu ích trong phạm vi dataset?
4. (Nâng cao) Thời gian/thông lượng ETL thay đổi thế nào khi tăng quy mô đầu vào?

## 2. Thiết lập thực nghiệm

Ghi phiên bản Spark/Hadoop/Python, máy/OS, Docker/WSL RAM/CPU, số Worker/cores, executor memory, shuffle partitions, checksum dataset, run_id, analysis_date, seed, số khách hợp lệ và thời gian. Dùng cùng snapshot clean/RFM cho toàn bộ ứng viên trong một lần đánh giá. Dữ liệu không có nhãn cluster chuẩn; không dùng accuracy, precision, recall hoặc F1 như bài phân lớp.

## 3. Khảo sát trước mô hình

Thống kê dữ liệu thiếu, sai kiểu, hủy/hoàn trả, duplicate, ngoại lệ, số hóa đơn và khách hàng, giá trị mua hợp lệ. Xem histogram hoặc percentile của R/F/M, nhận diện độ lệch và chênh lệch thang đo. Lưu lý do thử biến đổi, không loại bỏ khách giá trị cao vô căn cứ.

## 4. Ma trận thực nghiệm

| ID | Thuật toán | Đặc trưng | K | Mục đích |
| --- | --- | --- | --- | --- |
| B0 | K-means | raw RFM | 4 nếu đủ khách | Baseline đơn giản; K=4 chỉ là điểm tham chiếu |
| B1 | K-means | StandardScaler | 4 | Tác động của chuẩn hóa |
| B2 | K-means | log1p + StandardScaler | 4 | Tác động của xử lý lệch phải |
| K1 | K-means | StandardScaler | 2..8 | Tìm K trong cùng không gian |
| K2 | K-means | log1p + StandardScaler | 2..8 | Tìm K trong cùng không gian |
| A1 | Bisecting K-means | Cùng biến đổi của ứng viên K-means được đối chiếu | 2..8 | Đối chứng thuật toán, nâng cao |
| A2 | Ứng viên tốt nhất | Cùng biến đổi | K đã chọn | Kiểm tra độ ổn định nhiều seed, nâng cao |

Seed mặc định 42; maxIter đề xuất 30, ghi tham số thực và actual_k. Nếu số khách/distinct feature quá ít, giới hạn K; không tính silhouette khi số cụm thực <2 hoặc bằng số điểm. Trường hợp lỗi hoặc suy biến được ghi status/failure_reason, không điền số giả. Có thể tái sử dụng kết quả B1/B2 trong sweep để tránh chạy trùng. Ưu tiên hoàn thành B0/B1/B2/K1/K2 và phân tích trước A1/A2.

## 5. Độ đo và phương pháp so sánh

- Spark ClusteringEvaluator với squaredEuclidean silhouette trên feature vector tương ứng (silhouette_native); giá trị cao thường biểu thị cụm tách biệt hơn trong không gian đó.
- So sánh trực tiếp native silhouette khi cùng tập khách, cùng không gian đặc trưng và cách tính. Không kết luận B0 thua B1/B2 chỉ từ native silhouette khác không gian.
- Để hỗ trợ so sánh biến đổi, tạo một reference feature space chung: log1p + StandardScaler fit một lần trên snapshot RFM (ghi scaler và cách xử lý cột phương sai 0). Tính silhouette_reference bằng cùng vector tham chiếu và nhãn prediction của mỗi ứng viên, join đúng CustomerID và kiểm tra đủ dòng. Đây là thước đo bổ sung, ưu tiên cấu trúc theo reference đã chọn, không phải chân lý tuyệt đối.
- Ghi requested_k/actual_k, kích thước từng cụm, min_cluster_size, fit_seconds và seed. Training cost (nếu có) chỉ so sánh trong cùng không gian và định nghĩa; không thay thế silhouette hoặc so ngang giữa thuật toán khác định nghĩa.
- Hồ sơ cụm ở thang gốc R/F/M: median, mean, tỷ lệ khách, tổng/tỷ lệ giá trị mua. Cân nhắc cụm rất nhỏ và outlier, khả năng hành động, tính giải thích.
- Nếu đủ thời gian: chạy seed 42, 123, 2026, so sánh silhouette, phân bố cụm và mức ổn định gán cụm (ARI nếu triển khai đúng, không so trực tiếp số label). Không thu gom dữ liệu giao dịch lớn về driver.

## 6. Lựa chọn mô hình cuối

Sàng lọc ứng viên lỗi/suy biến, đối chiếu cùng không gian, tham khảo reference score, kiểm tra hồ sơ cụm và độ ổn định nếu có. Không đặt ngưỡng silhouette tùy tiện hoặc ép phải có 4/5 nhóm. Lưu bảng quyết định gồm model_id, K, biến đổi, điểm số, cluster sizes, ưu/nhược và lý do lựa chọn. Nếu mô hình có silhouette tốt nhưng cụm rất nhỏ hoặc khó giải thích, trình bày trade-off. Lưu preprocessing và model đã fit, reload và kiểm tra dự đoán trùng theo CustomerID.

## 7. Phân tích ứng dụng

Gán nhãn mô tả sau thực nghiệm dựa vào median/mean RFM, tỷ trọng giá trị mua và hành vi tương đối. Ví dụ loại chiến lược (không phải kết quả): ưu đãi giữ chân nhóm chi tiêu cao, voucher lần mua tiếp theo cho nhóm mua gần đây ít lần, kích hoạt nhóm lâu chưa mua từng có giá trị. KPI đề xuất như tỷ lệ mua lại hoặc tỷ lệ phản hồi chỉ là mục tiêu theo dõi, không phải hiệu quả đã đo. Không khẳng định churn hoặc khách mới thực sự nếu không đủ lịch sử.

## 8. Benchmark mở rộng (nâng cao, sau Core)

- Mức 1x, 2x, 5x; 10x nếu RAM/đĩa cho phép. Lấy số dòng thực từ raw, không ghi 541.909 nếu file thực khác. Nhân bản xác định bằng Spark, lưu HDFS riêng và ghi synthetic=true; chính sách duplicate của luồng benchmark phải giữ khối lượng để đo.
- Đo đọc/parse/làm sạch/ghi Parquet; có thể đo tổng hợp RFM riêng nếu thiết kế dữ liệu nhân bản phù hợp. Không diễn giải RFM hoặc phân cụm của dữ liệu nhân bản là khách hàng thật.
- Giữ cấu hình cluster/partitions, schema, định dạng và chính sách xử lý nhất quán trong so sánh. Đo elapsed time đến khi action hoàn tất (Spark lazy), ghi số dòng input/output, throughput rows/s, lỗi/OOM, tài nguyên nếu quan sát được.
- Đề xuất một lượt warm-up và 3 lượt đo mỗi mức, báo median và khoảng dao động; nếu chỉ chạy được 1 lượt, ghi rõ. Tách khởi tạo/sinh dữ liệu khỏi thời gian ETL hoặc báo riêng. Nêu điều kiện cache/warm/cold, không chọn số đẹp.
- So sánh 1 và 2 Worker chỉ khi thực sự cấu hình và kiểm chứng được; đây là scale-out trên một máy, không phải benchmark đa máy. Không tuyên bố Spark nhanh hơn pandas nếu không thực nghiệm công bằng.

## 9. Kết quả cần chuyển cho báo cáo

Bảng chất lượng, mô tả RFM, bảng metrics và biểu đồ K, model selection, hồ sơ/chiến lược từng cụm, benchmark nếu có, log cùng run_id, ảnh UI thật, cấu hình và hạn chế. Lưu số liệu thật từ Spark; biểu đồ giả chỉ dành cho thiết kế giao diện và phải ghi rõ minh họa, loại bỏ trước nộp.

## Kết quả P5

P5 đạt AC-06/07 kỹ thuật, run `p5-20261208T073837`, 15 K-means + 7 Bisecting; chọn `kmeans-log_standard-k4-s42`, silhouette0.499032, 4338 khách; reload/readback/từng khách PASS, 0 vi phạm. AC-A1 và phần seed AC-A3 có minh chứng, P5 chưa commit/nghiệm thu; dừng trước P6, AC-01 vẫn mở. Thực nghiệm seed ID A2 trong bảng ma trận thuộc AC-A3; không nhầm với tiêu chí AC-A2 benchmark. Baseline raw K4 có reference0.701824 nhưng mất cân đối4300/3/30/5; log K4 chọn để tăng chi tiết hành vi/balance, không tuyên bố cải tiến luôn tăng silhouette. Cả22 ứng viên và trade-off nằm trong biên bản.


## P8 — Thực nghiệm tái lập, benchmark và độ nhạy

P1–P7 đã nghiệm thu. P8 chạy mới từ XLSX đã xác minh checksum, không dùng output P3/P4/P5 cũ thay stage tái lập. Đối chiếu raw/clean/rejected, full6RFM từng khách, exact F/M và full7prediction; ARI bất biến hoán vị label. Model/mapping quyết định từ số liệu mới; không thay nguồn nghiên cứu chính.

Benchmark chính: một app đo1x/2x/5x, một warm-up1x rồi3 lượt/mức. Khi tài nguyên cho phép bổ sung10x trong app khác, có warm-up và3lượt1x làm cầu nối cùng3lượt10x; không gộp baseline1x hai app mà không ghi rõ. Input generation ngoài timing, 8file đầu vào yêu cầu và shuffle8; record actual input/output partitions vì Spark có thể nhóm file. Dữ liệu nhân bản xác định, schema/policy cleaning và resources giữ nguyên, unpersist giữa lượt. Không flush OS page cache hoặc tuyên bố cold-cache. Phạm vi ETL: CSV read + unchanged P3 cleaning + completed Parquet write; kiểm scaling/readback ngoài timing. Bảng/PNG dùng median/min/max/thông lượng số đo, RAM/CPU project-scoped samples có jitter, không phải peak tuyệt đối.

Sensitivity theo thứ tự: maxIter30/60/100 dùng P5 fitted preprocessing cố định, K4/seed42/các params còn lại giữ nguyên; exact8-column duplicate removal riêng, rebuild RFM và Decimal per-customer delta; nếu đủ tài nguyên, cap Monetary tại P99 approxQuantile0,001 được quyết định trước khi nhìn score. Duplicate/outlier model refit preprocessing một lần theo cùng quy trình, ghi khác không gian; không xếp hạng native scores như cùng điểm/thang. ARI trên giao CustomerID có coverage cảhai mẫu. Monetary cap chỉ là thay đặc trưng scenario, không nói doanh thu thực giảm. Giữ model/prediction/P6 bundle gốc.

[Biên bản P8](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md) ghi run/app/config/nguồn/metrics/seed/cost/numIter và trạng thái thực; Advanced chỉ đánh dấu phần có evidence. Không suy đa máy/HA/enterprise từ môi trường mộtWorker/DataNode. AC-01 mở, P9 chưa làm.

## Kết luận nghiệm thu P8 và cách dùng hình

Người dùng đã nghiệm thu kỹ thuật AC-11/AC-A2/AC-A3. Đã thực hiện đủ maxIter30/60/100, exact dedup và Monetary P99 cap; các chữ “nếu khả thi” ở kế hoạch trên là điều kiện trước khi chạy. Ba PNG throughput/dung lượng/RAM đã sửa trình bày từ saved metrics; results/CSV/JSON không đổi. Dung lượng CSV/Parquet khác số dòng và định dạng nên không quy toàn mức giảm cho nén. Scope RAM: NameNode+DataNode+Spark Master+Spark Worker P8, không exact peak/host/P1–P7. ARI không phải phần trăm khách được gán đúng. Các caveat còn lại giữ nguyên.
