# P8 — Ảnh Terminal nguyên bản

Đã nhận **5/8 ảnh**; thiếu ba ảnh UI bên dưới. Năm PNG được sao chép nguyên byte từ attachment, decode/load thành công, không resize/crop/nén lại. Tất cả1440×852px. Terminal chỉ hiển thị CSV/JSON/log đã lưu, không có lần chạy Spark mới. [Manifest](manifest.json) ghi nguồn/bytes/SHA/caption và Application ID.

| Hình | Tệp gốc đã lưu | Caption Word/PPT |
| --- | --- | --- |
| environment | [P8_01_Environment_Reproduction.png](P8_01_Environment_Reproduction.png) | Môi trường P8 được tái lập: Python/Spark/NumPy/SciPy trên driver và executor, import từ image ghim phiên bản; probe standalone và cấu hình tài nguyên. Terminal hiển thị kết quả đã lưu, không chạy Spark mới. |
| pipeline | [P8_02_End_To_End_Pipeline.png](P8_02_End_To_End_Pipeline.png) | Chín stage P8 đã hoàn tất: prepare/upload/export trên host, sáu stage Spark có Application ID. Đối soát raw/clean/rejected, RFM từng khách, Frequency, exact Monetary và ARI1.0. Đây là replay kết quả đã lưu. |
| benchmark | [P8_05_Benchmark_Results.png](P8_05_Benchmark_Results.png) | Bảng benchmark ETL thực nghiệm 1×/2×/5×/10× từ CSV/JSON đã lưu, ba lượt đo mỗi scale, baseline A/B riêng; RAM là maximum quan sát của project P8, không exact peak. Replica không phải khách hàng mới. |
| sensitivity | [P8_07_Sensitivity_Results.png](P8_07_Sensitivity_Results.png) | Kết quả maxIter30/60/100, exact dedup và Monetary P99 cap đã lưu; silhouette, ARI theo common CustomerID và sizes. MaxIter giữ preprocessing P5; dedup/cap refit riêng, feature-M cap không phải tổn thất tài chính. |
| validation | [P8_06_Regression_Validation.png](P8_06_Regression_Validation.png) | Bundle/audit0fit, regression host96pass34skip và container62pass4skip, preservation2217file, clone và ZIP/HEAD receipts. 34hostSparkskip đã pass container. Commit clone kiểm code de9d8bb khác HEAD bàn giao59255a6; ảnh giữ đúng trạng thái tại thời điểm chụp trước nghiệm thu này. |

## Ảnh UI chưa nhận

- `P8_03_HDFS_Benchmark.png`
- `P8_04_Spark_Benchmark_Applications.png`
- `P8_08_Dashboard_Reproduced_Bundle.png`

Xem [hướng dẫn chụp](../../../docs/P8_SCREENSHOT_GUIDE.md). Chỉ cập nhật manifest sau khi có PNG thực tế; không tạo placeholder. AC-11/AC-A2/AC-A3 được người dùng nghiệm thu kỹ thuật; hồ sơ screenshot hiện5/8, P9 chưa triển khai. Ảnh validation giữ receipts/AC-01/HEAD tại thời điểm trước xác nhận mới; không chỉnh ảnh để đồng bộ trạng thái hiện tại.
