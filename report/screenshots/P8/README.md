# P8 — Hồ sơ ảnh minh chứng hoàn tất 8/8

Ngày 09/12/2026 đã nhận đủ **8/8 PNG nguyên bản**: năm ảnh Terminal và ba ảnh UI được người dùng xác nhận review đạt yêu cầu. Đã kiểm decode/load, độ phân giải, bytes, SHA-256 và nguồn/đích giống từng byte. Không resize, crop, nén lại hoặc dựng ảnh. [Manifest](manifest.json) ghi đầy đủ nguồn, caption và Run/Application ID tương ứng.

| Hình | Ảnh nguyên bản | Kích thước px | Caption Word/PPT |
| --- | --- | --- | --- |
| P8.UI.1 | [P8_01_Environment_Reproduction.png](P8_01_Environment_Reproduction.png) | 1440×852 | Môi trường P8 được tái lập: Python/Spark/NumPy/SciPy trên driver và executor, import từ image ghim phiên bản; probe standalone và cấu hình tài nguyên. Terminal hiển thị kết quả đã lưu, không chạy Spark mới. |
| P8.UI.2 | [P8_02_End_To_End_Pipeline.png](P8_02_End_To_End_Pipeline.png) | 1440×852 | Chín stage P8 đã hoàn tất: prepare/upload/export trên host, sáu stage Spark có Application ID. Đối soát raw/clean/rejected, RFM từng khách, Frequency, exact Monetary và ARI1.0. Đây là replay kết quả đã lưu. |
| P8.UI.3 | [P8_03_HDFS_Benchmark.png](P8_03_HDFS_Benchmark.png) | 1912×962 | Hình P8.UI.3. HDFS Browse Directory tại /bigdata/benchmark/ hiển thị hai namespace benchmark r1 (1×/2×/5×) và 10x (baseline riêng 1×/10×). Dữ liệu nhân bản phục vụ đo ETL, không phải khách hàng mới; 0 B ở dòng thư mục không phải kích thước dữ liệu bên trong. |
| P8.UI.4 | [P8_04_Spark_Benchmark_Applications.png](P8_04_Spark_Benchmark_Applications.png) | 1912×962 | Hình P8.UI.4. Spark Master của cluster P8 có một Worker ALIVE, 0 ứng dụng đang chạy và 12 ứng dụng đã hoàn tất, gồm probe, sáu stage E2E, benchmark A/B, sensitivity và read-only audit. Lịch sử giữ cả app0007 thất bại permission trước đo; nhãn FINISHED trên UI phải đối chiếu driver exit/gate, không biến lần thử lỗi thành kết quả PASS. |
| P8.UI.5 | [P8_05_Benchmark_Results.png](P8_05_Benchmark_Results.png) | 1440×852 | Bảng benchmark ETL thực nghiệm 1×/2×/5×/10× từ CSV/JSON đã lưu, ba lượt đo mỗi scale, baseline A/B riêng; RAM là maximum quan sát của project P8, không exact peak. Replica không phải khách hàng mới. |
| P8.UI.6 | [P8_06_Regression_Validation.png](P8_06_Regression_Validation.png) | 1440×852 | Bundle/audit0fit, regression host96pass34skip và container62pass4skip, preservation2217file, clone và ZIP/HEAD receipts. 34hostSparkskip đã pass container. Commit clone kiểm code de9d8bb khác HEAD bàn giao59255a6; ảnh giữ đúng trạng thái tại thời điểm chụp trước nghiệm thu này. |
| P8.UI.7 | [P8_07_Sensitivity_Results.png](P8_07_Sensitivity_Results.png) | 1440×852 | Kết quả maxIter30/60/100, exact dedup và Monetary P99 cap đã lưu; silhouette, ARI theo common CustomerID và sizes. MaxIter giữ preprocessing P5; dedup/cap refit riêng, feature-M cap không phải tổn thất tài chính. |
| P8.UI.8 | [P8_08_Dashboard_Reproduced_Bundle.png](P8_08_Dashboard_Reproduced_Bundle.png) | 1912×1491 | Hình P8.UI.8. Tổng quan Dashboard từ bundle tái lập P8: sidebar mở thông tin run p8-e2e-20261208T150917, schema dashboard-bundle-v2, mô hình kmeans-log_standard-k4-s42 và checksum manifest đúng. Hiển thị 4.338 khách, 18.532 hóa đơn, khoảng 8,91 triệu GBP, bốn phân khúc cùng biểu đồ và bảng đã xác minh. Đây là giá trị mua hợp lệ lịch sử, không phải doanh thu ròng hoặc lợi nhuận. |

## Nguồn và giới hạn minh chứng

- Năm ảnh Terminal hiển thị lại CSV/JSON/log đã lưu, không có lần chạy Spark mới. Ảnh validation giữ đúng checksum ZIP/HEAD và trạng thái tại thời điểm chụp trước nghiệm thu; không chỉnh ảnh để thay lịch sử.
- Ảnh Spark Master thuộc cluster P8 (Worker10.204.8.5), không cluster nghiên cứu P1–P7; giữ cả lần thử app0007 lỗi permission, xem exit/gate để kết luận.
- Dashboard là consumer offline, không có Application ID Spark riêng. Run/model/schema và manifest SHA bên dưới khớp saved bundle và external trust.

Manifest SHA-256 bundle tái lập:

`bc09be79f81ef383876698a65d3b6531cde3c391b6873be046b897b72272f74e`

[Hướng dẫn/kiểm kê đủ tám ảnh](../../../docs/P8_SCREENSHOT_GUIDE.md), [bàn giao Word/PPT](../../../docs/HANDOFF_WORD_PPT.md). Giữ tỷ lệ ảnh khi trình bày; Dashboard có ảnh dài nên dùng trang/phụ lục đủ đọc chữ. AC-11/AC-A2/AC-A3 đã nghiệm thu kỹ thuật, AC-01 vẫn mở trong quản lý. P8 hoàn tất hồ sơ minh chứng; P9 chưa triển khai. Toàn bộ PNG cũ, biểu đồ, bundle, ZIP, JSON và log lịch sử giữ nguyên; lượt bổ sung này chỉ lưu ảnh/tài liệu.
