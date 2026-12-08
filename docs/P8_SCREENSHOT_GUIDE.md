# P8 — Kiểm kê hoàn tất 8/8 ảnh minh chứng

Ngày 09/12/2026 đã nhận đủ **8/8 ảnh nguyên bản**, gồm năm ảnh Terminal và ba ảnh UI được người dùng xác nhận review đạt yêu cầu. Đã kiểm PNG decode/load, bytes, độ phân giải, SHA-256 và nội dung/định danh với kết quả đã lưu. Không chỉnh ảnh, không chạy Spark/fit/thực nghiệm mới. [Manifest](../report/screenshots/P8/manifest.json), [caption Word/PPT](../report/screenshots/P8/README.md).

## Tám ảnh đã lưu

| Đã có | PNG nguyên bản | Độ phân giải px | Nội dung |
| --- | --- | --- | --- |
| [x] | [P8_01_Environment_Reproduction.png](../report/screenshots/P8/P8_01_Environment_Reproduction.png) | 1440×852 | Môi trường P8 được tái lập: Python/Spark/NumPy/SciPy trên driver và executor, import từ image ghim phiên bản; probe standalone và cấu hình tài nguyên. Terminal hiển thị kết quả đã lưu, không chạy Spark mới. |
| [x] | [P8_02_End_To_End_Pipeline.png](../report/screenshots/P8/P8_02_End_To_End_Pipeline.png) | 1440×852 | Chín stage P8 đã hoàn tất: prepare/upload/export trên host, sáu stage Spark có Application ID. Đối soát raw/clean/rejected, RFM từng khách, Frequency, exact Monetary và ARI1.0. Đây là replay kết quả đã lưu. |
| [x] | [P8_03_HDFS_Benchmark.png](../report/screenshots/P8/P8_03_HDFS_Benchmark.png) | 1912×962 | Hình P8.UI.3. HDFS Browse Directory tại /bigdata/benchmark/ hiển thị hai namespace benchmark r1 (1×/2×/5×) và 10x (baseline riêng 1×/10×). Dữ liệu nhân bản phục vụ đo ETL, không phải khách hàng mới; 0 B ở dòng thư mục không phải kích thước dữ liệu bên trong. |
| [x] | [P8_04_Spark_Benchmark_Applications.png](../report/screenshots/P8/P8_04_Spark_Benchmark_Applications.png) | 1912×962 | Hình P8.UI.4. Spark Master của cluster P8 có một Worker ALIVE, 0 ứng dụng đang chạy và 12 ứng dụng đã hoàn tất, gồm probe, sáu stage E2E, benchmark A/B, sensitivity và read-only audit. Lịch sử giữ cả app0007 thất bại permission trước đo; nhãn FINISHED trên UI phải đối chiếu driver exit/gate, không biến lần thử lỗi thành kết quả PASS. |
| [x] | [P8_05_Benchmark_Results.png](../report/screenshots/P8/P8_05_Benchmark_Results.png) | 1440×852 | Bảng benchmark ETL thực nghiệm 1×/2×/5×/10× từ CSV/JSON đã lưu, ba lượt đo mỗi scale, baseline A/B riêng; RAM là maximum quan sát của project P8, không exact peak. Replica không phải khách hàng mới. |
| [x] | [P8_06_Regression_Validation.png](../report/screenshots/P8/P8_06_Regression_Validation.png) | 1440×852 | Bundle/audit0fit, regression host96pass34skip và container62pass4skip, preservation2217file, clone và ZIP/HEAD receipts. 34hostSparkskip đã pass container. Commit clone kiểm code de9d8bb khác HEAD bàn giao59255a6; ảnh giữ đúng trạng thái tại thời điểm chụp trước nghiệm thu này. |
| [x] | [P8_07_Sensitivity_Results.png](../report/screenshots/P8/P8_07_Sensitivity_Results.png) | 1440×852 | Kết quả maxIter30/60/100, exact dedup và Monetary P99 cap đã lưu; silhouette, ARI theo common CustomerID và sizes. MaxIter giữ preprocessing P5; dedup/cap refit riêng, feature-M cap không phải tổn thất tài chính. |
| [x] | [P8_08_Dashboard_Reproduced_Bundle.png](../report/screenshots/P8/P8_08_Dashboard_Reproduced_Bundle.png) | 1912×1491 | Hình P8.UI.8. Tổng quan Dashboard từ bundle tái lập P8: sidebar mở thông tin run p8-e2e-20261208T150917, schema dashboard-bundle-v2, mô hình kmeans-log_standard-k4-s42 và checksum manifest đúng. Hiển thị 4.338 khách, 18.532 hóa đơn, khoảng 8,91 triệu GBP, bốn phân khúc cùng biểu đồ và bảng đã xác minh. Đây là giá trị mua hợp lệ lịch sử, không phải doanh thu ròng hoặc lợi nhuận. |

## Ba UI đã được chụp đúng nguồn

- [HDFS Benchmark](http://localhost:19870/explorer.html#/bigdata/benchmark/): hai run `p8-benchmark-20261208T150917-r1` và `p8-benchmark-20261208T150917-10x`. Directory0B không phải tổng dung lượng; replicas không phải khách hàng mới.
- [Spark Master P8](http://localhost:18080/): đúng cluster P8, Worker10.204.8.5 ALIVE; E2E apps0001–0006, benchmark `app-20261208084601-0008`/`app-20261208085357-0009`, sensitivity `app-20261208090140-0010`, audit `app-20261208091020-0011`. Ảnh còn giữ probe0000 và lần thử permission fail0007; dùng exit/gate thay nhãn FINISHED để kết luận.
- [Dashboard tái lập8502](http://localhost:8502/): Tổng quan và sidebar “Thông tin dữ liệu” đã mở, run `p8-e2e-20261208T150917`, schema `dashboard-bundle-v2`, model `kmeans-log_standard-k4-s42`. Bốn KPI và biểu đồ đúng dữ liệu đã xác minh; đây là consumer offline, không Spark app mới. Không nhầm Dashboard lịch sử8501.

Checksum manifest trên ảnh Dashboard khớp file gốc và external trust:

`bc09be79f81ef383876698a65d3b6531cde3c391b6873be046b897b72272f74e`

## Lưu ý sử dụng trong báo cáo

Năm ảnh Terminal hiển thị kết quả CSV/JSON/log đã lưu, không lần chạy mới. Các receipt/HEAD trên ảnh validation thuộc mốc trước nghiệm thu và commit ảnh mới, được giữ nguyên. Ngày/giờ trong tên nguồn do người dùng cung cấp không được suy thêm từ mtime clipboard.

Trước khi nhận đủ ảnh, công cụ điều khiển browser lỗi và lưu/mở URL bị chặn; không vượt policy. Người dùng đã tự chụp và cung cấp ba UI. Đây là ghi nhận lịch sử, không còn công việc chụp ảnh P8 đang chờ. HDFS/Spark không bị restart để tạo lại lịch sử ứng dụng; Dashboard8502 trước đó được khởi động lại riêng để nạp loader hiện hành, không thay bundle.

Giữ tỷ lệ ảnh khi đưa vào Word/PPT; Dashboard là ảnh dài1912×1491 nên dành đủ diện tích để đọc sidebar/checksum. Scientific PNG tại [report/P8](../report/P8/) là biểu đồ thực nghiệm riêng, không đếm vào tám screenshot. Tất cả dữ liệu, model, bundle, charts và ZIP lịch sử giữ nguyên. AC-11/AC-A2/AC-A3 đã nghiệm thu kỹ thuật; AC-01 vẫn mở trong quản lý. **P8 hoàn tất hồ sơ, P9 chưa triển khai.**

## Nếu cần xem lại màn hình đã lưu

Các lệnh sau chỉ hiển thị kết quả hoặc mở consumer offline, không chạy lại pipeline:

```powershell
pwsh -File scripts/open_p8_results.ps1 -EvidenceDir outputs/p8-20261208T150917
# Nếu Dashboard8502 đã dừng:
pwsh -File scripts/run_dashboard.ps1 -Port 8502 -BundleDir outputs/p8-20261208T150917/reproduction/dashboard_bundle -TrustFile outputs/p8-20261208T150917/reproduction/operator_trust.json
```

Không ghi đè ảnh gốc/ZIP hoặc tạo placeholder khi cập nhật tài liệu. Tám PNG đã đủ, không cần chụp lại.
