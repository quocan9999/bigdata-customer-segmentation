# Quy ước dữ liệu và mô hình

Trạng thái: chính sách cleaning đã được áp dụng và kiểm chứng ở P3; xem [biên bản P3](P3_DATA_CLEANING_REPORT.md). RFM đã áp dụng và kiểm chứng ở P4, xem [biên bản P4](P4_RFM_FEATURE_REPORT.md); ML đã kiểm chứng P5; export toàn pipeline/dashboard còn là thiết kế. Công thức RFM giữ nguyên. Mọi thay đổi phải có lý do, kiểm thử và ghi vào manifest. Xem PROJECT_SPEC.md và ACCEPTANCE_CRITERIA.md.

## 1. Nguồn và chuyển định dạng

- UCI Online Retail (Chen, 2015), https://archive.ics.uci.edu/dataset/352/online+retail ; DOI https://doi.org/10.24432/C5BW33.
- UCI công bố 541.909 bản ghi dòng mặt hàng, 8 trường; giai đoạn 01/12/2010 – 09/12/2011. Xác minh số dòng, sheet, schema và thời gian thực tế sau khi tải. Không nhầm dòng mặt hàng với hóa đơn/khách hàng.
- Đơn vị tiền GBP (£). Không quy đổi VND/USD hoặc gọi là doanh thu ròng khi đã loại hoàn trả.
- Lưu file gốc cục bộ (không commit) và checksum SHA-256. Chuyển XLSX → CSV UTF-8 có header, quote/escape chuẩn; giữ dữ liệu thiếu, không làm sạch bằng Python tại bước này. Chuẩn hóa biểu diễn ngày thành yyyy-MM-dd HH:mm:ss khi chuyển định dạng, ghi rõ timezone phân tích (đề xuất UTC cho tính nhất quán, không khẳng định nguồn gốc múi giờ). Không suy diễn dữ liệu mất.
- ID đọc dưới dạng chuỗi; nếu ô CustomerID là số nguyên Excel, xuất dạng không có .0; không làm mất leading zero của ID dạng text. HDFS raw chỉ chứa bản chuyển định dạng trước làm sạch.

## 2. Schema đầu vào và kiểu chuẩn

Spark đọc raw với schema 8 cột string, kiểm tra header đúng; xử lý malformed CSV/parse có thống kê và báo lỗi schema. Sau đó cast rõ ràng:

| Cột | Kiểu chuẩn | Ghi chú |
| --- | --- | --- |
| InvoiceNo | string | trim; hóa đơn bắt đầu C/c là hủy |
| StockCode | string | giữ chữ và số, không cast thành số |
| Description | string nullable | giữ mô tả; thiếu không tự loại nếu vẫn tính được RFM |
| Quantity | long | số nguyên, >0 cho giao dịch mua |
| InvoiceDate | timestamp | parse đúng format đã công bố; thiếu/sai loại |
| UnitPrice | decimal(20,6) | >0, GBP; kiểm tra tràn và sai kiểu |
| CustomerID | string | trim; rỗng/null/sai biểu diễn thì loại |
| Country | string nullable | thiếu theo dõi, không tự suy ra quốc gia |

Tổng tiền dòng LineAmount = Quantity × UnitPrice, dùng decimal đủ precision/scale để bảo toàn số liệu (đề xuất decimal(38,6), kiểm tra overflow). Chỉ chuyển sang double ở đặc trưng ML hoặc hiển thị. Nếu dữ liệu thực có precision vượt quy ước, cập nhật schema và kiểm thử trước khi tiếp tục.

## 3. Chính sách làm sạch

Bắt buộc xuất số lỗi theo từng điều kiện (có thể chồng lấn), đồng thời xuất số loại theo lý do đầu tiên để đối soát tổng. Thứ tự đề xuất:

1. Dòng CSV lỗi cấu trúc/parse không thể phục hồi.
2. CustomerID thiếu/rỗng hoặc không hợp lệ theo quy tắc định danh.
3. InvoiceNo thiếu/rỗng hoặc InvoiceDate thiếu/sai.
4. Hóa đơn hủy (InvoiceNo bắt đầu C/c).
5. Quantity không parse được, không nguyên hoặc <=0.
6. UnitPrice không parse được hoặc <=0.
7. LineAmount null/tràn kiểu.

Đếm duplicate chính xác trên 8 trường chuẩn hóa; **giữ các dòng trùng ở pipeline chính** khi không có khóa dòng mặt hàng đáng tin cậy để phân biệt giao dịch lặp hợp lệ và lỗi dữ liệu. Ghi số nhóm/dòng trùng, giải thích nguy cơ overcount; nếu làm độ nhạy, tạo run riêng loại duplicate và đối chiếu. Không dropDuplicates toàn bộ mặc định, không xóa outlier chi tiêu lớn chỉ vì giá trị lớn; khảo sát min/median/max, percentile, giá trị cực đoan và nêu ảnh hưởng. Báo thiếu StockCode/Description/Country nhưng giữ khi RFM vẫn xác định được. Không xóa theo quốc gia trừ khi thay đổi phạm vi nghiên cứu có lý do.

Đối soát: raw_count = clean_count + tổng rejected_count theo lý do loại trừ độc lập, kể cả malformed. Ghi số hóa đơn/khách hàng distinct, min/max date, tổng LineAmount của clean. Parquet clean trên HDFS chứa 8 trường chuẩn và LineAmount. Nếu clean rỗng hoặc số tiền lỗi, fail rõ ràng.

### Cụ thể hóa kiểm chứng P3 (không đổi chính sách)

Chuẩn hóa whitespace Unicode ở biên các trường, blank thành null; giữ nội dung bên trong Description. CustomerID là chữ số ASCII toàn chuỗi, giữ leading zero. Quantity là chuỗi số nguyên có dấu tùy chọn rồi cast long. UnitPrice kiểm Decimal exact trước khi trả decimal(20,6); precision có nghĩa vượt scale 6 hoặc quá 14 chữ số nguyên thì fail toàn run, không âm thầm làm tròn. Trailing zero hoặc biểu diễn số mũ không đổi giá trị được chấp nhận. LineAmount overflow là lý do 7; tổng tiền overflow hoặc clean rỗng thì fail. Diagnostic LineAmount đếm mọi null/tràn độc lập, còn first reason loại trừ lẫn nhau. CSV cấu trúc không phục hồi thì dừng trước output thay vì bịa rejected count. Xem test và biên bản P3; các công thức RFM bên dưới giữ nguyên.

## 4. RFM và invariant

- analysis_date = ngày của max InvoiceDate hợp lệ + 1 ngày, cố định cho toàn bộ run; không dùng ngày hiện tại.
- Recency (R) = datediff(analysis_date, ngày mua gần nhất); R >=1.
- Frequency (F) = countDistinct(InvoiceNo) của khách hàng, không đếm số dòng; F >=1.
- Monetary (M) = sum(LineAmount) trên toàn bộ dòng mua hợp lệ của khách; M >0, GBP, không phải net revenue.
- Bảng features: CustomerID string, Recency integer, Frequency long, Monetary decimal(38,6), LastPurchaseDate date, AnalysisDate date. Một dòng mỗi khách, không thiếu/NaN ở RFM.
- count(RFM) = distinct CustomerID clean; sum(Monetary) = sum(LineAmount) clean (so sánh decimal, không so khớp float tuyệt đối).
- Tổng F theo khách khớp số cặp CustomerID–InvoiceNo distinct, không nhất thiết khớp InvoiceNo distinct nếu dữ liệu có invoice dùng cho nhiều ID; kiểm tra và ghi nhận trường hợp đó.

## 5. Dữ liệu mô hình

Dùng chính xác R/F/M, không đưa CustomerID hoặc cluster label vào feature vector. Baseline dùng đặc trưng raw double. Cải tiến thử StandardScaler và log1p rồi StandardScaler. Giữ thông tin biến đổi, seed, K, thứ tự đặc trưng và cấu hình trong model/manifest. Chọn kết quả dựa trên thực nghiệm; không tự gán K hay tên cụm. Không thay đổi tập khách hàng giữa các ứng viên nếu không tách thành nghiên cứu độ nhạy.

## 6. Contract kết quả và export

### Cụ thể hóa P5

Feature order cố định `[Recency, Frequency, Monetary]`, cast double ở ba cột `_ml_0..2`, giữ nguyên sáu cột RFM gốc. `raw` chỉ assemble; `standard` chia sample standard deviation; `log_standard` áp dụng log1p từng cột rồi chia sample standard deviation. Cả hai scaler dùng **withMean=False, withStd=True**, zero variance thành 0, NaN/Infinity làm fail. Lý do: fixture đã ghi nhận Bisecting suy biến khi tâm gần zero với centering; cấu hình chung này được áp dụng trước thí nghiệm nghiên cứu cho cả hai thuật toán/reference, không sửa RFM hoặc bỏ khách. Reference chính là preprocessing log_standard đã fit một lần, không fit lại theo ứng viên. Native silhouette chỉ so trực tiếp trong cùng không gian.

Prediction P5 Parquet/CSV gồm sáu trường RFM gốc đúng thứ tự và `Cluster int`, bổ sung LastPurchaseDate/AnalysisDate vào contract CSV để bảo toàn provenance. Hồ sơ cụm P5 chỉ mô tả số liệu sơ bộ phục vụ lựa chọn mô hình; tên/chiến lược chính thức thuộc P6. Median mô tả dùng Spark percentile_approx accuracy=10000; MonetaryTotal đối soát bằng decimal(38,6). JSON tiền biểu diễn chuỗi exact.

P5 có ba stage `core`, `advanced`, `final` cùng run_id, mỗi stage có claim atomic giữ lại và output riêng không overwrite. Core lưu preprocessing một lần và 15 model ứng viên (B1/B2 K=4 được tái sử dụng); advanced reload preprocessing đó; final kiểm tra source snapshot/metadata, chọn từ metrics đo thật, lưu/reload model và prediction. `core_experiments_complete` chỉ là trạng thái trung gian; toàn P5 chỉ `complete` sau gate final/readback. Manifest và ZIP host tạo sau kiểm chứng. Dữ liệu nguồn, bằng chứng lỗi và claim không bị xóa để ép chạy lại.

Các tên trường dưới đây là interface đích giữa Spark và dashboard, mọi thay đổi schema phải đồng bộ producer/consumer/test.

| File | Trường bắt buộc |
| --- | --- |
| manifest.json | schema_version, run_id, status, source_sha256, analysis_date, source_period, currency, versions, resource_config, selected_model_id, requested_k, actual_k, feature_variant, seed, files (tên tệp, số dòng nếu dạng bảng) |
| data_quality.json | raw_count, clean_count, rejected_count_by_reason, diagnostic_counts, duplicate_extra_rows, distinct_customers, distinct_invoices, distinct_customer_invoice_pairs, clean_total_amount, date_min, date_max |
| rfm_summary.csv | feature, count, min, p25, median, p75, max, mean |
| model_metrics.csv | model_id, algorithm, feature_variant, requested_k, actual_k, seed, status, silhouette_native, silhouette_reference, fit_seconds, min_cluster_size, cluster_sizes, failure_reason |
| customer_segments.csv | CustomerID, Recency, Frequency, Monetary, LastPurchaseDate, AnalysisDate, Cluster |
| segment_profiles.csv | Cluster, CustomerCount, CustomerShare, MonetaryTotal, MonetaryShare, RecencyMean, RecencyMedian, FrequencyMean, FrequencyMedian, MonetaryMean, MonetaryMedian |
| segment_strategies.csv | Cluster, SegmentName, Evidence, Strategy, SuggestedKPI, Limitation |

- Cluster là ID integer từ model được chọn, không giả định Cluster 0 là VIP. SegmentName do nhóm gán sau khi xem hồ sơ, có căn cứ; đủ một dòng cho mỗi cluster thực.
- Tỷ trọng lưu dạng 0..1; tổng CustomerShare/MonetaryShare xấp xỉ 1; không cộng tỷ lệ đã làm tròn để kiểm chứng.
- CSV UTF-8, header một lần, decimal dùng dấu chấm; giá trị không có để trống theo schema. JSON UTF-8; số tiền decimal có thể biểu diễn chuỗi để tránh mất precision, dashboard parse có kiểm tra. cluster_sizes biểu diễn JSON object trong một ô CSV. Không ghi số không đo được thành 0.
- Chỉ công bố bundle khi status=complete và các tệp của đúng run đã được đối soát. Xem ARCHITECTURE.md để biết đường dẫn HDFS và quy trình export.

## 7. Benchmark và dữ liệu mẫu

Dữ liệu kiểm thử nhỏ và dữ liệu mô phỏng tăng quy mô lưu riêng, có cờ synthetic/benchmark. Không đưa vào bộ dữ liệu thật, không tính chung RFM hoặc metrics chính. Benchmark dùng để đo ETL, không dùng chứng minh chất lượng phân khúc.

## P6 — Kết quả đã xác minh

P6 đạt AC-08/09 kỹ thuật, run `p6-20261208T101115-verified`, apps `app-20261208032127-0031`/`app-20261208032223-0032`; 4338 khách, F=18532, exact M=8911407.904000 GBP; 4 nhóm có profile/chiến lược, bundle complete đã kiểm chứng độc lập. P5 đã commit `6b8a91b`. P6 đã được người dùng nghiệm thu AC-08/09 ngày 08/12/2026; chưa commit/push, chưa triển khai P7; AC-01 vẫn mở. [Biên bản và hướng dẫn ảnh thủ công](P6_SEGMENT_ANALYSIS_REPORT.md).

P6 cụ thể hóa bundle `dashboard-bundle-v1`: 11 cột profiles theo thứ tự bảng trên; Cluster int/count long/MonetaryTotal decimal(38,6), các mean/median/share double. Strategies UTF-8 đúng 6 cột; mapping ghim source run/model/manifest SHA. Source metadata inherited nguyên byte; manifest có `sources.P2..P6`, per-file provenance/byte/SHA/rows, dataset approval pending. Median percentile_approx accuracy10000 và rank tolerance max(1,ceil(n/10000)); tiền tổng không xấp xỉ. Verifier stdlib tự kiểm chain và full7cột, P7 có thể chạy offline.

Ghi nhận mới: P6 đã được người dùng nghiệm thu AC-08 và AC-09 ngày 08/12/2026; đủ 6 ảnh chụp thủ công nguyên bản. AC-01 vẫn mở vì giảng viên chưa duyệt dataset. P6 chưa commit/push; chưa triển khai P7. Nghiệm thu này không thay schema, kiến trúc hoặc manifest lịch sử; [ảnh/caption P6](P6_SEGMENT_ANALYSIS_REPORT.md#13-bổ-sung-6-ảnh-thủ-công-và-nghiệm-thu-p6).
