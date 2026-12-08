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


## P8 — Contract tái lập có phiên bản và nguồn trust tường minh

P1–P7 đã được người dùng nghiệm thu, P6 commit9a14b68 và P7 AC-10 gồm UI/UX. Các mô tả ghim P2–P6 ở trên là **đường lịch sử v1**, giữ nguyên byte/guard, không bị thay thế bởi run P8. P8 thêm interface bên dưới; AC-01 vẫn mở trong tài liệu quản lý, không hiển thị trên Dashboard. P9 chưa triển khai.

### Phân loại và namespace

| Purpose | Namespace | Được tự trở thành nguồn Dashboard nghiên cứu? |
| --- | --- | --- |
| Historical verified | P2–P6 đã nghiệm thu, dashboard-bundle-v1 | Chỉ đúng manifest P6 đã ghim |
| Reproduction | /bigdata/reproduction/<p8-run>/ | Cần source pins, full stage/semantic gate, model/mapping approval và trust riêng |
| Benchmark | /bigdata/benchmark/<run>/, benchmark=true, synthetic=true | Không |
| Sensitivity | /bigdata/sensitivity/<run>/, sensitivity=true | Không |
| Synthetic fixture | smoke/test namespace, fixture metadata | Không |
| Historical artifact copy | /bigdata/sensitivity_inputs/<p8-run>/ | Chỉ là input read-only của sensitivity |

Producer P8 vẫn dùng source identity UCI từ config/online_retail_source.json: SHA workbook và CSV là **hai định danh khác nhau**, không dùng số dòng/tiền lịch sử làm output. Workbook được convert lại bằng helper P2, row count đo thực; raw HDFS readback/hash/strict CSV checks. Thay đổi dataset/source pin là quyết định contract mới có review, không chỉnh checksum để ép pass.

### Stage ledger và recovery

Run ID phải có tiền tố p8- và ký tự an toàn. Host có pipeline_claim.json, config.json, stages/<stage>.json; schema pipeline-stage-v1. Mỗi record gồm run_id, purpose=reproduction, status=complete, config_sha256, previous{stage,sha256}, files{relative path:{bytes,sha256}}, result. Canonical JSON sort_keys=True/indent2/UTF-8/newline dùng cho hash stage chain. Resume rehash toàn bộ artifact/chain/config; export reverify payload đầy đủ. Folder/output/run HDFS có sẵn không được đổi ownership/overwrite để khởi động lại.

Thứ tự: prepare → upload → explore → clean → rfm → train → select → profile → export. Dependency phải complete; lỗi giữ stdout/stderr/exit và dừng. Spark stage có claim độc quyền, input/output snapshots với SHA và block identity khi phù hợp. Recovery export-only lấy lại file đã hoàn tất có byte/hash đúng, không chạy lại fit; partial chưa complete cần quyết định recovery hoặc run mới, không tự xóa claim.

Mỗi invocation Spark mới nhận expected_reports từ hash **host ledger đã xác minh**, không tin report HDFS tự khai. Upstream report phải khớp pin, run/stage/purpose/source, có các snapshot bắt buộc; live files được rehash. Training ghi cây model/preprocessor đầy đủ; trước select rehash lại, model URI phải ở đúng candidate namespace của run. Selected components có tree hash riêng, reload/prediction/multiset được đối soát. Post-review audit đọc lại cả chain/snapshots/model và không fit model.

### Model decision và mapping mới

Model decision JSON: run_id, approved=true, approved_by=operator, selected_model_id, contenders (ID có thật trong metrics), reason. Chỉ candidate status=ok và K thực tế đúng K yêu cầu được chọn; không tự chọn silhouette lớn nhất hoặc áp K tối ưu cố định. Baseline/standard/log_standard, feature order và đánh giá dùng helper P5; reference fit một lần trên snapshot RFM mới.

Mapping JSON schema segment-mapping-v2: run_id, selected_model_id, profile_sha256 (byte hash của segment_profiles.csv mới), approved=true, approved_by=operator, reason, clusters. Mỗi entry đủ Cluster integer, SegmentName, Strategy, SuggestedKPI, Limitation; đúng một entry/cụm. Tên/chiến lược gắn với hồ sơ mới, không áp C0–C3 lịch sử. KPI vẫn chưa đo và dữ liệu không xác nhận churn. Lần P8 đã kiểm chứng model bốn cụm log_standard; không khẳng định UI P7 đã được kiểm với mọi K/biến thể có thể có.

### dashboard-bundle-v2 và operator trust

Manifest v2 bổ sung purpose=reproduction, workbook_sha256, source_sha256=rawCSV, run_id p8-, status=complete, dataset_kind=research_candidate/instructor_approval=pending; giữ currency/analysis_date/source_period/model/K/seed/feature/versions/resource_config và per-file bytes/SHA/rows. Cần các file:

- data_quality.json, exploration.json, rfm_summary.csv, model_metrics.csv, model_selection.json, stability.json.
- customer_segments.csv (đủ7cột), segment_profiles.csv (đủ11cột), segment_strategies.csv (đủ6cột), mapping.json, validation.json.
- provenance/rfm.csv (đủ6cột), provenance/predictions.csv (đủ7cột), provenance/prepare.json, provenance/stages.json (8 stage trước export).

Các cột/tiền/date giữ như v1. Stability mới có thể chỉ ghi seed mặc định đã đo; không sao chép thí nghiệm seed P5 thành thí nghiệm của run mới. Phần nhiều seed P5 vẫn được dẫn riêng.

File operator_trust.json đặt **ngoài** bundle, người vận hành chỉ định qua -TrustFile/SEGMENT_BUNDLE_TRUST; schema reproduction-trust-v1, purpose/run, manifest_sha256, raw_source_sha256, workbook_sha256, selected_model_id, mapping_sha256, stages_sha256. Producer kiểm candidate bằng trust tạm bên ngoài rồi mới xuất receipt chính thức; receipt không thay semantic verifier. Một bundle tự status=complete, tự sửa checksum hay chứa trust bên trong không được nhận. Khi bàn giao, cung cấp receipt/checksum qua nguồn operator đã kiểm, không tạo lại từ bundle không rõ nguồn.

Verifier stdlib độc lập kiểm tất cả file/row/schema/source/stage pins; full7prediction và full6RFM từng CustomerID; unique ID/date/recency/frequency/Decimal; clean→RFM tổng F/M; measured model metrics/size; profile count/mean/median/share/MonetaryTotal; mapping/strategy evidence/readback flags. File có hash đúng nhưng sai nội dung ngữ nghĩa vẫn fail. Loader snapshot lại byte mọi lần, cache theo immutable bytes gồm trust, kiểm nguồn lần nữa sau parse; không giữ KPI cũ khi nguồn đổi.

RFM summary dùng approxQuantile relativeError0,001: kiểm **hạng** tại p25/median/p75/p95/p99 với tolerance ceil(n×0,001), tối thiểu1. Profile median dùng percentile_approx accuracy10000: tolerance ceil(n/10000), tối thiểu1. Không dùng chung sai số hai phương pháp; không đặt tolerance GBP cho quantile. Exact Monetary vẫn decimal(38,6), không xấp xỉ.

### Hai định nghĩa snapshot cần phân biệt

Reproduction model tree: SHA-256 của JSON descriptor relative-path/bytes/SHA sort path, sort_keys/indent2/newline; Spark binaryFile recursive + sha2 tính trên executors, driver chỉ nhận bounded descriptor. Parquet snapshot RFM/P3 còn ghi HDFS block-generation identity, nên không dùng hash cả record đó làm định danh portable.

Sensitivity portable-tree-sha256: SHA-256 của JSON sorted relative-path/bytes/SHA với separators=(comma,colon), không whitespace/newline, bỏ mọi path segment bắt đầu dấu chấm/underscore; không chứa URI tuyệt đối/block IDs. Nhờ vậy copy artifact sang HDFS riêng vẫn kiểm chứng đúng byte. File CSV sensitivity dùng trực tiếp SHA file. Không nhầm hai cách serialize; scripts/sensitivity helpers ghi rõ identity_type.

### Benchmark và sensitivity không đổi dữ liệu chính

Benchmark nhân bản xác định raw, đo raw/clean/rejected/money scaling thực trên Spark. Generation/count/readback ngoài ETL; ETL gồm đọc CSV, helper cleaning P3 và write Parquet hoàn tất. Lưu requested partitions, actual read/output partitions, file/block/bytes, resource sampling timestamp. Input file grouping có thể khác theo scale dù cấu hình giữ nguyên. Warm-up không tính median; không gọi page cache OS là cold nếu chưa kiểm soát.

MaxIter sensitivity giữ P5 fitted preprocessing, K4/seed42/các tham số khác cố định, ghi numIter/cost/fit time/ARI/size. Duplicate sensitivity dropDuplicates đúng8cột normalized, rebuild RFM cùng công thức, Decimal delta từng khách; optional model refit log_standard một lần trên scenario. Outlier P99 là ngưỡng xác định trước, chỉ trong scenario, không sửa nguồn. Tổng Monetary đã cap là giá trị đặc trưng trong kịch bản, không phải thay đổi giá trị mua thực tế. Native score giữa scenario refit/cap không so như cùng không gian; ARI dùng CustomerID chung và ghi đủ coverage.
