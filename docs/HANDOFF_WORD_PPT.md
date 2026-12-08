# Bàn giao dữ liệu đã xác minh cho Word/PPT — sau nghiệm thu kỹ thuật P8

Ngày 08/12/2026: người dùng đồng ý nghiệm thu kỹ thuật **AC-11, AC-A2 và đầy đủ các phần AC-A3** sau review độc lập. P1–P7 đã nghiệm thu. AC-01 vẫn mở, chỉ trong quản lý; P9 chưa triển khai. Ngày 09/12/2026 đã hoàn tất hồ sơ screenshot P8 **8/8**, gồm năm ảnh Terminal và ba ảnh UI được người dùng xác nhận review đạt yêu cầu. Tài liệu này là nguồn bàn giao thống nhất, không phải Word/PPT chính thức hoặc bộ nộp cuối.

## 1. Đề tài, nguồn và kiến trúc

Đề tài6 — Phân khúc khách hàng từ dữ liệu giao dịch lớn, dùng Spark DataFrame/MLlib, HDFS và Dashboard offline. Tập trung mô tả hành vi mua lịch sử, lựa chọn phân nhóm có cân bằng/khả năng diễn giải và đề xuất chăm sóc có kiểm chứng trong tương lai.

Nguồn đã xác minh tại [P2](P2_DATA_ACQUISITION_REPORT.md): Chen, D. (2015). *Online Retail [Dataset]*. UCI Machine Learning Repository. DOI [10.24432/C5BW33](https://doi.org/10.24432/C5BW33), [trang dữ liệu](https://archive.ics.uci.edu/dataset/352/online+retail), giấy phép CC BY 4.0 theo hồ sơ nguồn. Kỳ dữ liệu 01/12/2010–09/12/2011. [Source pins](../config/online_retail_source.json) và [README tải/tái lập](../README.md). Không tự bổ sung tài liệu tham khảo chưa xác minh; dataset chưa có xác nhận giảng viên duyệt.

HDFS lưu raw/clean/RFM/models/predictions/profiles; Spark thực hiện DataFrame/MLlib; bundle CSV/JSON nhỏ được xác minh độc lập trước Dashboard. pandas chỉ dùng dữ liệu bounded để hiển thị, không thay Spark. [Kiến trúc](ARCHITECTURE.md), [data contract](DATA_CONTRACT.md), [yêu cầu chính thức](Ke%20hoach%20Do%20an%20mon%20hoc%20Nhap%20mon%20Big%20data_SV%20%281%29.docx).

```mermaid
flowchart LR
    A[Prepare: host] --> B[Upload: host] --> C[Explore: Spark]
    C --> D[Clean: Spark] --> E[RFM: Spark] --> F[Train: Spark]
    F --> G[Select: Spark] --> H[Profile: Spark] --> I[Export: host]
    I --> J[Verified bundle] --> K[Dashboard offline]
```

Chín stage, trong đó prepare/upload/export là host, sáu stage còn lại dùng Spark. Download là bước đầu vào tùy chọn trước prepare; Dashboard là consumer sau export, không tính thành stage thứ10. [Orchestrator](../scripts/pipeline.py) và stage ledgers đúng run là nguồn đối chiếu.

## 2. Môi trường đã chạy

Windows11 + Docker Desktop/WSL2, máy khoảng 16 GiB RAM / 16 logical CPU; Docker khoảng 7,57 GiB. Hadoop 3.4.2, Spark 3.5.7 standalone, Java Spark 11.0.27, Python Spark 3.8.10, NumPy 1.24.4, SciPy 1.10.1. Host Python 3.11.9; Streamlit 1.68.0, Plotly 7.2.0, pandas 3.1.2, OpenPyXL 3.1.5. Plots riêng Python 3.14.3 / Matplotlib 3.11.2 / Pillow 12.2.0. Image/base/wheel hashes và host lock đầy đủ tại README; dependency không cài tay vào /tmp.

Project P8 riêng `customer-segmentation-p8`, một Worker/DataNode, executor 2 core/2g, driver 768m, shuffle 8; lưu bind/scratch ổ F. RAM benchmark là sampled maximum của NameNode + DataNode + Spark Master + Spark Worker P8, không phải host peak hoặc container P1–P7. [Cấu hình](../docker-compose.p8.yml), [report môi trường/E2E](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md).

## 3. Bảng kết quả chính thức P2–P8

| Phase | Kết quả đã đo | Hồ sơ nguồn |
| --- | --- | --- |
| P2 | 541.909 dòng raw;8 cột; workbook→CSV→HDFS checksum khớp | [P2](P2_DATA_ACQUISITION_REPORT.md) |
| P3 | 397.884 clean +144.025 rejected =541.909;4.338 khách;18.532 hóa đơn; giữ duplicate/outlier hợp lệ | [P3](P3_DATA_CLEANING_REPORT.md) |
| P4 | 4.338 RFM; tổngF 18.532; exact M 8.911.407,904000 GBP; AnalysisDate 10/12/2011 | [P4](P4_RFM_FEATURE_REPORT.md) |
| P5 | 22 ứng viên (15 K-means, 7 Bisecting); chọn log_standard K=4/seed=42; silhouette 0,4990315885741662 | [P5](P5_MODEL_TRAINING_REPORT.md) |
| P6 | 4 phân khúc; sizes 1.164/724/868/1.582; VIP 16,6897% khách/65,0890% giá trị mua; bundle v1 nguyên bản 37 file | [P6](P6_SEGMENT_ANALYSIS_REPORT.md) |
| P7 | 6 trang Dashboard đã nghiệm thu kỹ thuật/UI;7 ảnh thủ công; lỗi lặp tiền tố KPI sửa presentation-only tại P8 | [P7](P7_DASHBOARD_REPORT.md) |
| P8 | Fresh E2E khớp RFM từng byte/predictions; ARI 1.0; benchmark 10× 5.419.090 rows;5 sensitivity scenarios; clone dependency/offline 6 trang | [P8](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md) |

R=datediff(AnalysisDate,LastPurchaseDate); F=countDistinct(InvoiceNo) theo CustomerID; M=sum(LineAmount) exactdecimal(38,6). AnalysisDate=date(maxInvoiceDate)+1 day. Tiền là giá trị mua hợp lệ lịch sử, không net revenue/lợi nhuận. CustomerID string; không làm mất số 0 đầu. Quantile dùng xấp xỉ theo hạng, tiền đối soát dùng Decimal.

## 4. Đầy đủ22 ứng viên và lựa chọn mô hình

Nguồn [P5 model_metrics.csv](../outputs/p5-20261208T073837/model_metrics.csv); P8 đã tái lập cùng22 scores/sizes từ nguồn mới. Native chỉ so trực tiếp trong cùng feature space; reference đánh giá trong không gian log_standard dùng chung, không chân lý tuyệt đối.

| Algorithm | Features | K yêu cầu/thực tế | Native | Reference | Min cluster |
| --- | --- | --- | ---: | ---: | ---: |
| kmeans | raw | 4/4 | 0.990612 | 0.701824 | 3 |
| kmeans | standard | 2/2 | 0.465341 | 0.292998 | 1107 |
| kmeans | standard | 3/3 | 0.747481 | 0.268554 | 26 |
| kmeans | standard | 4/4 | 0.779784 | 0.255483 | 7 |
| kmeans | standard | 5/5 | 0.768916 | 0.271315 | 5 |
| kmeans | standard | 6/6 | 0.688903 | 0.115268 | 5 |
| kmeans | standard | 7/7 | 0.698692 | 0.114206 | 3 |
| kmeans | standard | 8/8 | 0.509476 | 0.215027 | 2 |
| kmeans | log_standard | 2/2 | 0.623731 | 0.623731 | 1668 |
| kmeans | log_standard | 3/3 | 0.501818 | 0.501818 | 761 |
| kmeans | log_standard | 4/4 | 0.499032 | 0.499032 | 724 |
| kmeans | log_standard | 5/5 | 0.478513 | 0.478513 | 344 |
| kmeans | log_standard | 6/6 | 0.472675 | 0.472675 | 267 |
| kmeans | log_standard | 7/7 | 0.447178 | 0.447178 | 173 |
| kmeans | log_standard | 8/8 | 0.411362 | 0.411362 | 135 |
| bisecting | log_standard | 2/2 | 0.623731 | 0.623731 | 1668 |
| bisecting | log_standard | 3/3 | 0.399071 | 0.399071 | 1229 |
| bisecting | log_standard | 4/4 | 0.423544 | 0.423544 | 429 |
| bisecting | log_standard | 5/5 | 0.379394 | 0.379394 | 429 |
| bisecting | log_standard | 6/6 | 0.405818 | 0.405818 | 429 |
| bisecting | log_standard | 7/7 | 0.393755 | 0.393755 | 429 |
| bisecting | log_standard | 8/8 | 0.395117 | 0.395117 | 94 |

Chọn **K-means log_standard K=4/seed=42** sau khi xem22 ứng viên: K=3/K=4 silhouette gần nhau; K4 tách nhóm mua gần đây nhưng ít mua khỏi nhóm lâu không mua. K=2 score cao hơn nhưng phân chia thô; raw K=4 reference cao nhất nhưng sizes 4300/3/30/5 cực lệch. Cả4 nhóm được chọn đều hàng trăm khách. Bisecting cùngK/space có silhouette thấp hơn. Không khẳng định K4 tối ưu toàn cục hoặc luôn tăng silhouette so baseline.

Tham số đã lưu: `{"distanceMeasure": "euclidean", "featuresCol": "features", "initMode": "k-means||", "initSteps": 2, "k": 4, "maxBlockSizeInMB": 0.0, "maxIter": 30, "predictionCol": "Cluster", "seed": 42, "solver": "auto", "tol": 0.0001}`. Preprocessing log1p R/F/M, StandardScaler withMean=False/withStd=True; feature order Recency/Frequency/Monetary. [Selection reason/contenders](../outputs/p8-20261208T150917/reproduction/exports/model_selection.json), [P5 seed stability](../outputs/p5-20261208T073837/stability.json).

## 5. Bốn phân khúc: hồ sơ và chiến lược

Các label dưới đây thuộc model đã nghiệm thu `kmeans-log_standard-k4-s42`; không áp C0–C3 máy móc sang model khác. Hồ sơ ở thang gốc; median xấp xỉ, MonetaryTotal exact.

| Cluster / Tên | Khách / tỷ trọng | R mean/median ngày | F mean/median | M mean/median GBP | MonetaryTotal GBP / tỷ trọng |
| --- | --- | --- | --- | --- | --- |
| 0 / Khách hàng thường xuyên | 1,164 / 26.8326% | 70.352234/55.00 | 4.118557/4.00 | 1799.400106/1344.78 | 2094501.723000 / 23.5036% |
| 1 / Khách hàng VIP | 724 / 16.6897% | 12.582873/9.00 | 13.616022/10.00 | 8011.525663/3722.42 | 5800344.580000 / 65.0890% |
| 2 / Khách hàng tiềm năng | 868 / 20.0092% | 20.194700/19.00 | 2.057604/2.00 | 533.956901/457.50 | 463474.590000 / 5.2009% |
| 3 / Khách hàng ít hoạt động | 1,582 / 36.4684% | 186.575853/180.00 | 1.323641/1.00 | 349.612523/299.34 | 553087.011000 / 6.2065% |

| Phân khúc | Chiến lược gốc | KPI đề xuất — chưa đo | Giới hạn |
| --- | --- | --- | --- |
| Khách hàng thường xuyên | Thử nghiệm gợi ý mua bổ sung theo lịch sử giỏ hàng và nhắc mua theo chu kỳ từng khách; chia nhóm đối chứng trước khi gửi. | Đề xuất: tỷ lệ mua lại 60 ngày = khách có mua mới / khách đủ cửa sổ theo dõi; so sánh chênh lệch với nhóm đối chứng. | Thường xuyên là tên tương đối theo Frequency trong kỳ; không chứng minh lịch mua đều. Chưa có đo chiến dịch, lợi nhuận hoặc sở thích hiện tại. |
| Khách hàng VIP | Ưu tiên hỗ trợ và kiểm tra nhu cầu đặt hàng lớn; thử quyền lợi dịch vụ hoặc tiếp cận riêng, kiểm soát chi phí và nhóm đối chứng. | Đề xuất: tỷ lệ duy trì mua 60 ngày; giá trị mua hợp lệ tăng thêm so với đối chứng; chi phí chăm sóc/khách. Chỉ đo khi có dữ liệu tương lai. | VIP theo RFM quá khứ, không phải lợi nhuận hay giá trị vòng đời; có thể gồm khách bán buôn. Rủi ro tập trung và duplicate giữ lại có thể ảnh hưởng tỷ trọng. |
| Khách hàng tiềm năng | Thử chuỗi hướng dẫn sau mua và gợi ý sản phẩm bổ sung cho khách gần đây nhưng ít hóa đơn; ưu đãi nhỏ có đối chứng và giới hạn ngân sách. | Đề xuất: tỷ lệ phát sinh hóa đơn tiếp theo trong 30/60 ngày; số hóa đơn tăng thêm/khách so với đối chứng; chi phí cho một lần mua tăng thêm. | Tiềm năng là giả thuyết hành động từ Recency thấp và Frequency/Monetary thấp hơn VIP; không dự đoán chắc khả năng mua lại hoặc khách mới vì thiếu ngày bắt đầu quan hệ. |
| Khách hàng ít hoạt động | Thử khảo sát nhu cầu và chiến dịch tái tương tác giới hạn tần suất; dùng nhóm đối chứng, tôn trọng lựa chọn liên hệ và kiểm tra khả năng tiếp cận. | Đề xuất: tỷ lệ tái mua 60 ngày = người có mua mới / người đủ cửa sổ theo dõi; mức tăng so đối chứng; tỷ lệ từ chối liên hệ và chi phí/khách tái mua. | Recency cao chỉ phản ánh kỳ quan sát, không xác nhận churn hay nguyên nhân ngừng mua; có thể do mùa vụ. Chưa có dữ liệu liên hệ hoặc hiệu quả thực tế. |

Nguồn [profiles](../outputs/p6-20261208T101115-verified/dashboard_bundle/segment_profiles.csv), [strategies](../outputs/p6-20261208T101115-verified/dashboard_bundle/segment_strategies.csv). UI đã bỏ tiền tố KPI lặp; văn bản gốc giữ nguyên. Dữ liệu không xác nhận churn hoặc hiệu quả chiến dịch.

## 6. Benchmark ETL thực tế

A=`app-20261208084601-0008` (1/2/5×), B=`app-20261208085357-0009` (1/10×). Mỗi app một warm-up 1× loại khỏi thống kê,3 lượt đo/scale; tổng 15 lượt đo + 2 warm-up. Không gộp hai baseline 1×. ETL = CSV read + P3 cleaning + completed Parquet write, không thời gian toàn pipeline; generation và readback tách ngoài ETL.

| App/scale | Raw / clean / rejected | Input MiB | Median ETL s | Median rows/s | RAM GiB quan sát | n |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| A/1× | 541,909/397,884/144,025 | 45.030 | 17.370 | 31198.010 | 4.279 | 3 |
| A/2× | 1,083,818/795,768/288,050 | 90.060 | 24.614 | 44032.354 | 4.413 | 3 |
| A/5× | 2,709,545/1,989,420/720,125 | 225.149 | 38.573 | 70244.317 | 4.729 | 3 |
| B/1× | 541,909/397,884/144,025 | 45.030 | 15.107 | 35871.878 | 3.893 | 3 |
| B/10× | 5,419,090/3,978,840/1,440,250 | 450.297 | 74.688 | 72556.348 | 4.901 | 3 |

Dữ liệu replica xác định, không khách mới. Một Worker không chứng minh scale-out đa máy; cache OS không flush, n=3 nhỏ. Input CSV và output Parquet khác số dòng lẫn định dạng, mức giảm bytes không hoàn toàn do nén. RAM là maximum từ samples bốn container P8, không phải exact peak hoặc toàn RAM máy. [CSV A](../outputs/p8-20261208T150917/benchmark-r1/benchmark_metrics.csv), [CSV B](../outputs/p8-20261208T150917/benchmark-10x/benchmark_metrics.csv).

## 7. Sensitivity và tái lập

| Scenario | maxIter/actual | Silhouette | ARI vs P5 | Sizes ID0/1/2/3 | Scenario Monetary GBP |
| --- | --- | ---: | ---: | --- | ---: |
| maxiter-30 | 30/30 | 0.499031589 | 1.000000000 | 1164/724/868/1582 | 8911407.904000 |
| maxiter-60 | 60/37 | 0.498312372 | 0.984294027 | 1159/723/877/1579 | 8911407.904000 |
| maxiter-100 | 100/37 | 0.498312372 | 0.984294027 | 1159/723/877/1579 | 8911407.904000 |
| exact-dedup | 30/30 | 0.495127222 | 0.908777503 | 892/716/1556/1174 | 8887208.894000 |
| monetary-p99-cap | 30/30 | 0.502231918 | 0.961014146 | 1183/744/866/1545 | 6832261.744000 |

MaxIter giữ preprocessing P5 đã fit; 60/100 dừng ở vòng 37 không chứng minh nghiệm tối ưu toàn cục. Dedup8 cột bỏ5192dòng,951kháchMđổi, delta −24199.010000 GBP; không chứng minh duplicate là lỗi. P99 cap 17654.540000, 47 khách affected, feature-M delta −2079146.160000; không tổn thất tài chính. Dedup/cap refit preprocessing riêng nên native scores không xếp hạng cùng space. ARI label-invariant trên common ID 4.338 / coverage 1 cả hai phía, không phải phần trăm gán đúng.

P5 seed 42/123/2026 đã nghiệm thu; ARI so seed42 = 1/0.884841/0.914904. P8 reproduction ARI 1.0 và RFM đủ sáu cột giống từng byte P4, prediction đủ bảy cột khớp P5. [Comparison](../outputs/p8-20261208T150917/e2e_data_comparison.json), [sensitivity](../outputs/p8-20261208T150917/sensitivity/sensitivity_report.json). Host 96 pass / 34 skip / 0 fail; container 62 pass / 4 skip / 0 fail;34 bài Spark skip trên host đã pass trong container. Không cộng tổng host/container thành unique tests. Audit app0011 có 0 model fits.

Clone code được kiểm tại `de9d8bb854d58167d627cd25c53dfc779541236b`; receipt cuối P8 gốc `59255a6c42861ff45bb607321e5210ba72f05467`, lượt hoàn thiện ảnh/biểu đồ có commit mới riêng. Clone chứng minh dependency/verifier/offline 6 trang; không gọi là lầnfulltrainingE2Ethứhai. [Clone receipt](../outputs/p8-20261208T150917/clone_validation.json), [Git receipt P8 gốc](../outputs/p8-20261208T150917/git_delivery.json).

## 8. Ảnh, biểu đồ và caption để đưa vào Word/PPT

| Phase | Ảnh nguyên bản/manifest/caption | Biểu đồ/caption |
| --- | --- | --- |
| P1 | [Ảnh/manifest](../report/screenshots/P1/), caption theo [biên bản](P1_ENVIRONMENT_REPORT.md) | [Biểu đồ và giới hạn đã ghi](P1_ENVIRONMENT_REPORT.md) |
| P2 | [Ảnh/manifest](../report/screenshots/P2/), caption theo [biên bản](P2_DATA_ACQUISITION_REPORT.md) | [Biểu đồ và giới hạn đã ghi](P2_DATA_ACQUISITION_REPORT.md) |
| P3 | [Ảnh/manifest](../report/screenshots/P3/), caption theo [biên bản](P3_DATA_CLEANING_REPORT.md) | [Biểu đồ và giới hạn đã ghi](P3_DATA_CLEANING_REPORT.md) |
| P4 | [Ảnh/manifest](../report/screenshots/P4/), caption theo [biên bản](P4_RFM_FEATURE_REPORT.md) | [Biểu đồ và giới hạn đã ghi](P4_RFM_FEATURE_REPORT.md) |
| P5 | [Ảnh/manifest](../report/screenshots/P5/), caption theo [biên bản](P5_MODEL_TRAINING_REPORT.md) | [Biểu đồ và giới hạn đã ghi](P5_MODEL_TRAINING_REPORT.md) |
| P6 | [Ảnh/manifest](../report/screenshots/P6/), caption theo [biên bản](P6_SEGMENT_ANALYSIS_REPORT.md) | [Biểu đồ và giới hạn đã ghi](P6_SEGMENT_ANALYSIS_REPORT.md) |
| P7 | [Ảnh/manifest](../report/screenshots/P7/), caption theo [biên bản](P7_DASHBOARD_REPORT.md) | [Biểu đồ và giới hạn đã ghi](P7_DASHBOARD_REPORT.md) |
| P8 | [8 ảnh nguyên bản/caption](../report/screenshots/P8/README.md), [manifest](../report/screenshots/P8/manifest.json); đủ 5 Terminal + 3 UI | [6 PNG/results/manifest](../report/P8/), caption dưới đây |

| PNG gốc độ phân giải cao | Caption |
| --- | --- |
| [P8_01_ETL_Time.png](../report/P8/P8_01_ETL_Time.png) | P8.1. Median ETL và min–max3 lượt; baseline A/B riêng, không generation/readback. |
| [P8_02_Throughput.png](../report/P8/P8_02_Throughput.png) | P8.2. Throughput raw rows / completed ETL second, mộtWorker/2executorcores/2g,3 lượt, warm-up excluded, replica xác định; A/B không gộp. Không có thanh sai số thời gian trên hình này. |
| [P8_03_HDFS_Size.png](../report/P8/P8_03_HDFS_Size.png) | P8.3. Hai cột cạnh nhau Actual generated CSV và Median clean Parquet tại1/2/5/10×, MiB/trục 0. Khác số dòng và định dạng, không diễn giải toàn mức giảm do nén. |
| [P8_04_Observed_RAM.png](../report/P8/P8_04_Observed_RAM.png) | P8.4. Sampled maximum RAM NameNode+DataNode+Spark Master+Spark Worker P8 trong ETL; không phải exact peak/whole-host, loại P1–P7; baseline A/B riêng. |
| [P8_05_MaxIter_Sensitivity.png](../report/P8/P8_05_MaxIter_Sensitivity.png) | P8.5. maxIter30/60/100 cùngpreprocessing P5; actual 30/37/37, silhouette và ARI. Không chứng minh global optimum. |
| [P8_06_Policy_Sensitivity.png](../report/P8/P8_06_Policy_Sensitivity.png) | P8.6. ARI common ID và sizes xếp theo quy mô trong từng model, không đồng nhất label; dedup/cap là policy riêng, không là bằng chứng lỗi/financial loss. |

Giữ nguyên tỷ lệ ảnh, không dùng ảnh sensitivity từ chat đã giảm độ phân giải. Ba PNG 02/03/04 đã sửa presentation-only; PNG 01/05/06 giữ byte. Bản trước vẫn có trong Git 59255a6 và ZIP gốc. [Screenshot guide](P8_SCREENSHOT_GUIDE.md) kiểm kê đủ 8/8 ảnh và ba URL UI đã được chụp. Ảnh Terminal là replay saved results, không minh chứng một lần chạy mới; status trước nghiệm thu trên ảnh giữ nguyên.

## 9. Demo offline, tái lập và bộ evidence

Theo [README](../README.md): clone develop, tạo Python 3.11 venv và cài requirements-host.lock.txt, nhận nguyên bundle/provenance từ người bàn giao hoặc tự tái lập. P6 v1 pin SHA `d4ebdedf2d6286544534f446d73cd8245e3eaee8a1f26fdabf53421bfdf8946b`; P8 v2 cần operator trust riêng ngoài bundle. Cài dependency lần đầu cần Internet, demo offline sau đó không cần Docker/Spark/Internet.

```powershell
pwsh -File scripts/run_dashboard.ps1 -BundleDir ./artifacts/dashboard_bundle -Port 8501
# Với bundle v2:
pwsh -File scripts/run_dashboard.ps1 -BundleDir ./artifacts/dashboard_bundle -TrustFile ./artifacts/operator_trust.json -Port 8502
```

Reproduce: dựng Compose P8 project/storage mới theo README, preflight, run_id mới, prepare/upload/explore/clean/rfm/train, operator selection, select, operator mapping, profile/export; mở Dashboard khi verifier PASS. Không latest/ghi đè; không down-v/prune. Các entrypoint/hướng dẫn/troubleshooting/source pins đã có trong README, không cần đường dẫn Windows của người phát triển.

GitHub [develop](https://github.com/quocan9999/bigdata-customer-segmentation/tree/develop) cung cấp source/requirements/docs/PNG/ảnh. [ZIP P8 lịch sử](../outputs/p8-20261208T150917-evidence.zip), [SHA](../outputs/p8-20261208T150917-evidence.zip.sha256), [ZIP gate](../outputs/p8-20261208T150917/zip_validation.json):927 entries / 926 payload SHA và CRC pass, giữ nguyên. ZIP có source_snapshot, handoff/historical_bundle và evidence/reproduction/dashboard_bundle+operator_trust; không sửa ZIP để thêm ảnh mới. Lượt finalization có manifest ảnh/chart và receipt riêng, không phải bộ nộp P9.

## 10. Giới hạn và điểm bàn giao còn mở

Một Worker/DataNode trên một máy; warm OS/HDFS cache, sampled resources, n=3/scale; chưa multi-machine/HA/cold-cache/pandas benchmark. Dữ liệu 2010–2011, tên nhóm tương đối, không dự đoán churn/lợi nhuận/campaign lift. AC-01 chờ giảng viên. Ba ảnh UI P8 đã được người dùng cung cấp và xác nhận review đạt yêu cầu; hồ sơ đủ 8/8. Các lỗi/chặn công cụ trước đó không bị vượt qua, không tạo ảnh thay thế.

Nguồn, số liệu 22 models, profiles/strategies, benchmark/sensitivity, ảnh/caption và README đã sẵn cho P9. Chưa xác nhận tên thành viên/mức đóng góp, chưa tạo Word/PPT/ZIP nộp bài hoặc merge main. Khi P9 được yêu cầu riêng, chỉ dùng kết quả/nguồn có căn cứ, không suy đoán từ log hoặc tự tạo đóng góp/tham khảo.
