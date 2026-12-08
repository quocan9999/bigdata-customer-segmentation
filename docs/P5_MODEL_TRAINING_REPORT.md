# Biên bản P5 — Machine Learning / Customer Clustering

Ngày 08/12/2026, **AC-06/AC-07 đạt kỹ thuật**, có đối chứng **AC-A1** và kiểm tra nhiều seed thuộc **AC-A3**. Run `p5-20261208T073837`; chọn **kmeans-log_standard-k4-s42**, requested/actual K=4/4, native/reference silhouette **0.499031589**. Người dùng đã nghiệm thu P5 AC-06/07, AC-A1 và phần nhiều seed AC-A3, cho phép chốt commit riêng và triển khai P6; kết quả P6 được ghi tại biên bản riêng. AC-01 vẫn mở, dataset `research_candidate`, giảng viên duyệt `pending`.

## 1. Chốt P4 và giới hạn phạm vi

Người dùng nghiệm thu P4 AC-05 kỹ thuật sau review source/log/JSON/ZIP và CSV đầy đủ. Đã kiểm git diff/status, CRC/SHA 207 file manifest P4 và decode/hash 5 ảnh; regression host36 (22 pass/14 Spark skip), P4 container12/12. Commit P4 **`cad38390dd1d591aaca77fc8072c7c217b981d08`**, message `feat: build and validate customer RFM features with Spark`, 20 file source/test/tài liệu/ảnh; không có raw/log/ZIP/secrets. P1–P4 và main `a675fcf` được giữ nguyên. Không chạy lại P3/P4 research jobs, không xóa HDFS/volume, không đổi Compose/kiến trúc. Regression/fixture tách riêng khỏi số liệu nghiên cứu.

## 2. Nguồn và provenance

P4 `p4-20261208T064604`, app `app-20261208000123-0022`; URI `hdfs://namenode:8020/bigdata/features/rfm/p4-20261208T064604`. AnalysisDate **2011-12-10**, **4338 khách**, tổng F **18532**, M **8911407.904000 GBP** (giá trị mua hợp lệ, không phải net revenue).

Bản chốt sau review ghim source run và manifest SHA độc lập từ ZIP P4 đã nghiệm thu, rồi kiểm argv và candidate metadata. Main run dùng đúng manifest này (review đã kiểm ZIP); guard ban đầu còn suy identity từ candidate và đã được sửa, không thay bằng chứng lịch sử. SHA được lưu trong argv (`83b87fe4163bb80e0190355c6d64381981e51d222c9bc5b15e9b437796cfef62`), byte/SHA validation/CSV/FSCK, phase/status/run/raw identity, schema và boolean true nghiêm ngặt. Raw SHA từ P2 `7615e19743f2c3e8e641375743c276dbb0ed64a70cf210464ce72c335db3d221`. CSV P4 SHA `6cb7d229585a05786b6afe11fa09fb47312104e6bb7e76128e2cf19e221018ce`. `source_snapshot.json` P4 mô tả clean P3, **không dùng làm snapshot RFM**.

FSCK mới HEALTHY (`logs/18-source-fsck.stdout.txt`); live _SUCCESS rỗng, 8 RFM part files, 93051 byte. Path/size/block-generation khớp FSCK P4 lịch sử. SHA đo trước/sau từng stage; cả ba stage có snapshot giống nhau và nguồn không đổi. So sánh đủ sáu cột bằng exceptAll hai chiều với CSV P4 đã xác minh, giữ CustomerID string và Monetary decimal(38,6), bắt cả hoán đổi RFM giữa khách dù tổng không đổi. Snapshot đầy đủ nằm trong core/advanced/validation JSON, không bịa hash lịch sử chưa từng đo.

## 3. Tiền xử lý, mô hình và đánh giá

Feature order `[Recency, Frequency, Monetary]`; ID/date/label không vào vector. Cast double chỉ ở nhánh ML; giữ nguyên sáu cột RFM gốc, không bỏ khách/duplicate/outlier. `raw` assemble trực tiếp; `standard` chia sample std; `log_standard` log1p từng cột rồi chia sample std. **withMean=False, withStd=True**; zero std ->0; NaN/Infinity/dimension sai làm fail. Ba PipelineModel fit một lần trong Core, lưu HDFS; A1/seed reload/reuse cùng preprocessing, không fit lại reference.

Fixture đầu phát hiện Bisecting centered standard actual K=1 khi requested2; log và output thất bại giữ nguyên ở smoke namespace. [Spark3.5.7 splitCenter](https://github.com/apache/spark/blob/v3.5.7/mllib/src/main/scala/org/apache/spark/mllib/clustering/BisectingKMeans.scala#L336-L344) nhân độ nhiễu theo norm tâm; tâm gần0 gây suy biến ở fixture. Đã test RED→GREEN cấu hình không centering trước mọi fit nghiên cứu; chuyển dịch chung không đổi khoảng cách cặp điểm về mặt toán học, nhưng ảnh hưởng khởi tạo được ghi rõ. Không thêm nhiễu hay sửa RFM. Fixture mới cả6 tổ hợp thuật toán/variant đã pass qua standalone/HDFS.

Seed42, maxIter30; K-means k-means|| initSteps2, tol0.0001, Euclidean; Bisecting minDivisibleClusterSize1.0, Euclidean. Tham số đầy đủ trong metrics. Có 4338 điểm và 4338 vector phân biệt đo thật cho mỗi variant; kiểm K trước fit, actual K từ nhãn có khách. K suy biến/score không xác định ghi null+reason; không điền0. Native squared-Euclidean silhouette chỉ so trực tiếp cùng không gian. Reference chung là log_standard đã fit một lần, join nhãn theo CustomerID và kiểm đủ tập khách; score phụ thuộc lựa chọn reference, không phải thước đo tuyệt đối. Không dùng accuracy/precision/recall/F1.

Std standard R/F/M: `[100.01226424171824, 7.697997826095044, 8989.230441338681]`; std log1p: `[1.3070600754918649, 0.6831036753747525, 1.257577627597571]`. Mean/std và pipeline stages thực trong `core_report.json`. `num_iter` là thuộc tính summary API, không tuyên bố mọi model hội tụ; maxIter Bisecting là giới hạn trong bước tách, không so trực tiếp số iteration giữa thuật toán.

## 4. Bảng thực nghiệm đầy đủ

15 fit Core duy nhất: B0 raw K4, standard K2..8, log_standard K2..8. B1/B2 dùng lại fit K4 của K1/K2. Sau Core chọn log_standard để A1 so cùng nguồn/preprocessing/K; 7 fit Bisecting. Tất cả22 status ok, requested=actual K. Thời gian `.fit()` trên bảng customer feature đã materialize/cache, tách evaluation/save/export; **không phải benchmark Big Data hoặc scale-out**.

| Model ID | Experiment | K yêu cầu/thực | Native | Reference | Fit giây | Cluster sizes (ID:count) | Status |
| --- | --- | --- | ---: | ---: | ---: | --- | --- |
| kmeans-raw-k4-s42 | B0 | 4/4 | 0.990612 | 0.701824 | 3.235 | {'0': 4300, '1': 3, '2': 30, '3': 5} | ok |
| kmeans-standard-k2-s42 | K1 | 2/2 | 0.465341 | 0.292998 | 2.152 | {'0': 1107, '1': 3231} | ok |
| kmeans-standard-k3-s42 | K1 | 3/3 | 0.747481 | 0.268554 | 3.063 | {'0': 1087, '1': 26, '2': 3225} | ok |
| kmeans-standard-k4-s42 | K1,B1 | 4/4 | 0.779784 | 0.255483 | 1.824 | {'0': 3159, '1': 7, '2': 95, '3': 1077} | ok |
| kmeans-standard-k5-s42 | K1 | 5/5 | 0.768916 | 0.271315 | 1.749 | {'0': 322, '1': 1060, '2': 2932, '3': 5, '4': 19} | ok |
| kmeans-standard-k6-s42 | K1 | 6/6 | 0.688903 | 0.115268 | 1.736 | {'0': 2617, '1': 774, '2': 313, '3': 608, '4': 21, '5': 5} | ok |
| kmeans-standard-k7-s42 | K1 | 7/7 | 0.698692 | 0.114206 | 2.315 | {'0': 2609, '1': 607, '2': 4, '3': 774, '4': 318, '5': 23, '6': 3} | ok |
| kmeans-standard-k8-s42 | K1 | 8/8 | 0.509476 | 0.215027 | 2.158 | {'0': 1428, '1': 673, '2': 4, '3': 1453, '4': 220, '5': 2, '6': 537, '7': 21} | ok |
| kmeans-log_standard-k2-s42 | K2 | 2/2 | 0.623731 | 0.623731 | 1.359 | {'0': 2670, '1': 1668} | ok |
| kmeans-log_standard-k3-s42 | K2 | 3/3 | 0.501818 | 0.501818 | 2.151 | {'0': 1877, '1': 761, '2': 1700} | ok |
| kmeans-log_standard-k4-s42 | K2,B2 | 4/4 | 0.499032 | 0.499032 | 2.016 | {'0': 1164, '1': 724, '2': 868, '3': 1582} | ok |
| kmeans-log_standard-k5-s42 | K2 | 5/5 | 0.478513 | 0.478513 | 2.410 | {'0': 965, '1': 1163, '2': 861, '3': 1005, '4': 344} | ok |
| kmeans-log_standard-k6-s42 | K2 | 6/6 | 0.472675 | 0.472675 | 2.213 | {'0': 975, '1': 984, '2': 623, '3': 267, '4': 790, '5': 699} | ok |
| kmeans-log_standard-k7-s42 | K2 | 7/7 | 0.447178 | 0.447178 | 2.107 | {'0': 698, '1': 804, '2': 538, '3': 173, '4': 763, '5': 512, '6': 850} | ok |
| kmeans-log_standard-k8-s42 | K2 | 8/8 | 0.411362 | 0.411362 | 2.165 | {'0': 601, '1': 566, '2': 135, '3': 482, '4': 537, '5': 584, '6': 712, '7': 721} | ok |
| bisecting-log_standard-k2-s42 | A1 | 2/2 | 0.623731 | 0.623731 | 4.569 | {'0': 2670, '1': 1668} | ok |
| bisecting-log_standard-k3-s42 | A1 | 3/3 | 0.399071 | 0.399071 | 4.819 | {'0': 1229, '1': 1441, '2': 1668} | ok |
| bisecting-log_standard-k4-s42 | A1 | 4/4 | 0.423544 | 0.423544 | 4.153 | {'0': 1229, '1': 1441, '2': 1239, '3': 429} | ok |
| bisecting-log_standard-k5-s42 | A1 | 5/5 | 0.379394 | 0.379394 | 5.749 | {'0': 1229, '1': 743, '2': 698, '3': 1239, '4': 429} | ok |
| bisecting-log_standard-k6-s42 | A1 | 6/6 | 0.405818 | 0.405818 | 5.720 | {'0': 1229, '1': 743, '2': 698, '3': 578, '4': 661, '5': 429} | ok |
| bisecting-log_standard-k7-s42 | A1 | 7/7 | 0.393755 | 0.393755 | 4.825 | {'0': 561, '1': 668, '2': 743, '3': 698, '4': 578, '5': 661, '6': 429} | ok |
| bisecting-log_standard-k8-s42 | A1 | 8/8 | 0.395117 | 0.395117 | 4.638 | {'0': 561, '1': 668, '2': 743, '3': 698, '4': 578, '5': 661, '6': 335, '7': 94} | ok |

Các file [model_metrics.csv](../outputs/p5-20261208T073837/model_metrics.csv), [JSON](../outputs/p5-20261208T073837/model_metrics.json), candidate profiles và logs có số đầy đủ, không dùng số làm tròn trong bảng để đối soát. Training cost chỉ mô tả cùng định nghĩa/space; không dùng so ngang chi phí thuật toán khác nhau.

## 5. Quyết định mô hình

[model_selection.json](../outputs/p5-20261208T073837/model_selection.json) lưu contender/trade-off và số thật. Raw K4 có reference0.701824 cao hơn model chọn nhưng gộp4300 khách vào một cụm, ba cụm3/30/5; không chọn chỉ vì score cao. Standard K4 có native0.779784 nhưng cụm7 khách và reference0.255483. Log K2 score0.623731 cao nhất trong log sweep nhưng chỉ chia hai nhóm rộng. Log K3 score0.501818, K4 score0.499032 gần nhau: chấp nhận thêm một cụm để tách khác biệt Recency ở khách ít lần mua và nhóm mua mức vừa. K4 nhỏ nhất724 khách, không phải một cụm outlier cực nhỏ. K5..8 chi tiết hơn nhưng silhouette giảm; chưa có bằng chứng cần thêm độ phức tạp. Bisecting cùng K4/space score0.423544 thấp hơn K-means; không kết luận thuật toán nào luôn tốt hơn trên dataset khác.

K4 được chọn sau khi xem toàn bộ matrix, không hardcode K tối ưu trong producer. Đây là lựa chọn mô tả lịch sử, chưa chứng minh hiệu quả chiến dịch. Cluster ID là nhãn tùy ý; **chưa đặt tên phân khúc chính thức hoặc chiến lược marketing P6**.

| Cluster | Khách | Tỷ lệ khách | R mean / median (ngày) | F mean / median (invoice/khách) | M mean / median (GBP/khách) | M total exact GBP |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1164 | 26.833% | 70.352 / 55.000 | 4.119 / 4.000 | 1799.400 / 1344.780 | 2094501.723000 |
| 1 | 724 | 16.690% | 12.583 / 9.000 | 13.616 / 10.000 | 8011.526 / 3722.420 | 5800344.580000 |
| 2 | 868 | 20.009% | 20.195 / 19.000 | 2.058 / 2.000 | 533.957 / 457.500 | 463474.590000 |
| 3 | 1582 | 36.468% | 186.576 / 180.000 | 1.324 / 1.000 | 349.613 / 299.340 | 553087.011000 |

Mean/median mô tả ở thang gốc, median percentile_approx accuracy10000 (sai số hạng1/10000); MonetaryTotal decimal exact. Hồ sơ này phục vụ lựa chọn sơ bộ, chưa phải AC-08/09 hoặc P6.

## 6. Seed stability và lưu/reload

| Seed | Native/reference (log space) | ARI so seed42 | Cluster sizes | Fit |
| --- | ---: | ---: | --- | --- |
| 42 | 0.499032 | 1.000000 | {'0': 1164, '1': 724, '2': 868, '3': 1582} | reuse fit Core |
| 123 | 0.493122 | 0.884841 | {'0': 1170, '1': 918, '2': 712, '3': 1538} | fit mới |
| 2026 | 0.494729 | 0.914904 | {'0': 1551, '1': 1174, '2': 889, '3': 724} | fit mới |

ARI dùng contingency theo CustomerID, pair arithmetic Fraction và kiểm thử đổi nhãn/crossed partition; không so trực tiếp số label. Hai seed khác có ARI0.88484/0.91490: khá nhất quán trên ba lần thử, vẫn có khách đổi nhóm; không chứng minh ổn định tuyệt đối, không đo độ nhạy duplicate/outlier. A2 trong ma trận EXPERIMENT_PLAN là seed experiment tương ứng **AC-A3**, không phải AC-A2 benchmark.

Model/preprocessing/pipeline ở `/bigdata/models/p5-20261208T073837/selected/`; candidate/stability model cũng được lưu HDFS, không giữ tất cả model trong RAM. Prediction Parquet ở `hdfs://namenode:8020/bigdata/results/customer_segments/p5-20261208T073837`; schema sáu cột RFM gốc + `Cluster int` (hai date giữ provenance, contract đồng bộ). Đủ4338 unique ID, đủ tập khách, RFM giữ nguyên, tổng F18532 và M8911407.904000 exact, cluster sizes cộng4338, **0 violation**. Reload riêng preprocessing+model và complete PipelineModel đều cho prediction multiset giống theo ID. Parquet readback/multiset PASS; source snapshot trước/sau giống. FSCK prediction/selected model HEALTHY.

JSON metrics/selection/report và CSV nhỏ ghi HDFS trước rồi export host; customer table <=10000 dòng. [bundle_validation.json](../outputs/p5-20261208T073837/bundle_validation.json) tính lại độc lập từng khách/Decimal từ CSV, matrix22 và cluster counts đã pass. [selected_model/](../outputs/p5-20261208T073837/selected_model/) là bản export artifact thật để bàn giao; bản chính nằm HDFS.

## 7. Kiểm thử, lỗi và tài nguyên

| Bộ kiểm tra | Discovered | Pass | Skip |
| --- | ---: | ---: | ---: |
| 31-regression-p3 | 9 | 9 | 0 |
| 32-regression-p4 | 12 | 12 | 0 |
| 48-reviewed-spark | 16 | 15 | 1 |
| 49-reviewed-optional-guards | 3 | 3 | 0 |
| 47-review-full-host | 60 | 35 | 25 |

Host skip Spark vì không cài pyspark; container chạy thực các case đó. Một pure test lịch sử P4 chỉ chạy host (metadata không mount vào thư mục test container), không phải bỏ qua gate research: cả ba research stage kiểm P4 thật. Test feature order/formula, constant, NaN/Inf/schema, K, per-customer swap, reference IDs, prediction uniqueness/schema, save/load/readback, run claim/no overwrite, provenance/hash, ARI và Advanced unavailable đều có. Fixture6 khách synthetic, F39, M3360GBP ở smoke; không trộn nghiên cứu.

Negative wrong raw SHA exit1 đúng kỳ vọng (`22-negative-provenance`); retry Core cùng run bị `_P5_CORE_CLAIM` từ chối exit1 trước fit/ghi output (`26-negative-existing-claim`). Không xóa claim/output cũ. Một probe REST dùng nhầm giây trong App ID nhận404 (`23-final-executors`); driver UI sau đó đóng, không chạy lại Spark để lấy số mẫu. Core có REST executor snapshot thật `19-core-executors`; CPU/RAM định kỳ Docker vẫn ghi đủ ba stage. NumPy1.24.4/SciPy1.10.1 cài wheels vào `/tmp/bigdata-ml-py38` trên Master/Worker, cần khôi phục khi recreate; Compose unchanged. Tránh import vector_to_array kéo pandas/Arrow bằng scalar Spark worker UDF. Native Hadoop/JNIBLAS fallback và ResourceWarning được giữ nguyên, không giả là lỗi nghiệm thu. Có một giai đoạn unit local/fixture đồng thời; số thời gian fixture không dùng benchmark hay so hiệu năng research.

| Container | Samples (ba stage nghiên cứu) | CPU lớn nhất quan sát | Memory % lớn nhất | Memory usage ở mẫu đó |
| --- | ---: | ---: | ---: | --- |
| customer-segmentation-bigdata-spark-worker-1 | 43 | 305.63% | 43.31% | 1.734GiB / 4.004GiB |
| customer-segmentation-bigdata-datanode-1 | 43 | 3.4% | 23.04% | 368.6MiB / 1.562GiB |
| customer-segmentation-bigdata-namenode-1 | 43 | 14.48% | 24.55% | 564.6MiB / 2.246GiB |
| customer-segmentation-bigdata-spark-master-1 | 43 | 419.16% | 97.66% | 1.907GiB / 1.953GiB |

Driver768m, executor2g/2cores, Worker2cores/3GB, shuffle8, UTC, standalone client, cùng môi trường P1. CPU Docker có thể >100% do nhiều core/GC/driver; RAM container Master gồm driver+master, Worker gồm executor+worker, **không gọi là peak RSS riêng process**. Master đạt97,66% giới hạn container trong mẫu quan sát, headroom thấp dù không OOM/lỗi nghiệm thu; các phase sau cần chạy tuần tự và theo dõi bộ nhớ. Peak chỉ là mẫu quan sát, không bảo đảm cực đại giữa mẫu. REST Core tách JVM/storage metrics tại một thời điểm, không suy thành tài nguyên cả run. Cache ba bảng customer feature nhỏ ở Core, reuse A1/seed, unpersist cuối stage; raw/clean không collect/toPandas.

## 8. Biểu đồ và minh chứng Word/PPT

Đã mở/kiểm tra4 PNG200dpi từ JSON thật, không phải screenshot UI hay số minh họa:

| Hình | Chú thích / đường dẫn |
| --- | --- |
| P5.1 | [Silhouette theo K](../outputs/p5-20261208T073837/charts/P5_01_Silhouette_vs_K.png): hai panel native/reference, thuật toán và variant; native chỉ so trong space |
| P5.2 | [Baseline K4 reference](../outputs/p5-20261208T073837/charts/P5_02_Baseline_Reference.png): raw có score cao nhưng mất cân đối, không diễn giải log luôn tăng score |
| P5.3 | [Kích thước cụm](../outputs/p5-20261208T073837/charts/P5_03_Selected_Cluster_Sizes.png): cả4338 khách, ID tùy ý |
| P5.4 | [RFM sơ bộ thang gốc](../outputs/p5-20261208T073837/charts/P5_04_Selected_RFM_Profiles.png): mean/approx median, ngày/invoice/GBP rõ đơn vị |

Matplotlib3.11.2 host; manifest hình và [chart_validation.json](../outputs/p5-20261208T073837/chart_validation.json) ghi byte/hash/kích thước/decode. Đã bổ sung đủ [7 ảnh P5 thực tế do người dùng chụp thủ công](../report/screenshots/P5/), kèm [manifest ảnh](../report/screenshots/P5/manifest.json); xem mục11. Địa chỉ UI tương ứng: NameNode explorer `http://localhost:9870/explorer.html#/bigdata/results/customer_segments/p5-20261208T073837/` (Parquet/_SUCCESS) và `/bigdata/models/p5-20261208T073837/selected/`; Master `http://localhost:8080` và Worker `http://localhost:8081`. Hiển thị đúng production app IDs trong mục9, đối chiếu exit0/validation; UI FINISHED hoặc executor KILLED riêng lẻ không thay thế driver exit. Terminal có thể chỉ đọc validation/model_metrics/model_selection/stability đã lưu, không cần chạy lại. Ảnh/manifest ảnh bổ sung nằm ngoài ZIP gốc; giữ nguyên ZIP/log/JSON/manifest thực nghiệm.

## 9. Lệnh, Application IDs và bàn giao

| Lượt | Application ID | Kết quả |
| --- | --- | --- |
| Fixture centered ban đầu | app-20261208004644-0023 | driver exit1, actual K1 khi yêu cầu2; giữ lỗi |
| Fixture scale-only6 tổ hợp | app-20261208004937-0024 | exit0, validation PASS |
| Core | app-20261208005154-0025 | exit0,15 fits PASS |
| A1 | app-20261208005439-0026 | exit0,7 fits PASS |
| Final + seed + reload | app-20261208005648-0027 | exit0, complete |
| Negative retry Core | app-20261208005842-0028 | exit1 kỳ vọng, claim ngăn ghi đè |

Run ID tạo07:38:37+07; app ID/log Spark dùng UTC, fit research từ07:51:47 đến07:57:52+07, không suy thời gian huấn luyện từ run ID. [commands.jsonl](../outputs/p5-20261208T073837/commands.jsonl)` ghi đầy đủ argv/start/end/stdout/stderr/exit; driver logs mang JSON candidate/report. Các lệnh chính (đã chạy, không phải đề nghị chạy lại):

```powershell
git commit -m "feat: build and validate customer RFM features with Spark"
python -X utf8 scripts/run_clustering.py --stage core --run-id p5-20261208T073837 --source-dir outputs/p4-20261208T064604 --raw-source-sha256 7615e19743f2c3e8e641375743c276dbb0ed64a70cf210464ce72c335db3d221
# Cùng tham số nguồn/run, stage advanced --decision-file outputs/<run>/comparison_decision.json
# Cùng tham số nguồn/run, stage final --decision-file outputs/<run>/selection_decision.json
python -X utf8 scripts/verify_clustering_bundle.py --run-dir outputs/p5-20261208T073837 --source-dir outputs/p4-20261208T064604
python -X utf8 scripts/plot_clustering.py --run-dir outputs/p5-20261208T073837
python -X utf8 -m unittest discover -s tests -v
```

README ghi setup phụ thuộc/test container/fixture và các stage; `run_clustering.py` lưu spark-submit thực đầy đủ driver host/memory/executor/py-files trong commands. P5 source: jobs04/05/clustering; scripts run/plot/verify; tests clustering+fixture; requirements-ml; tài liệu contract/architecture/experiment/plan/AC/rubric/handoff. Không sửa job P1–P4/infra, không index/checkout main.

Bundle [outputs/p5-20261208T073837/](../outputs/p5-20261208T073837/), [ZIP minh chứng](../outputs/p5-20261208T073837-evidence.zip), sidecar `.zip.sha256` và zip-validation JSON được tạo sau kiểm chứng và review cuối; source_snapshot/manifest gồm source/tests/docs/config/charts/log/JSON/bảng customer nhỏ/artifact chọn. Không đóng raw/clean lớn hoặc Docker volume. Kết quả review và preservation/CRC/hash nằm trong bundle/sidecar tương ứng, không sửa bằng chứng P1–P4.

**Dừng P5, chưa commit/push P5; chờ người dùng nghiệm thu trước P6.** AC-01 chưa đạt; AC-08/09/10, benchmark AC-A2 và độ nhạy cleaning chưa triển khai. Một Worker/DataNode/replication1 và ba seed trên dữ liệu lịch sử không chứng minh HA, tối ưu toàn cục, marketing hiệu quả hoặc khả năng mở rộng đa máy.


## 10. Rà soát và kiểm chứng sau sửa guard/export

Review độc lập đã đối soát đủ4338 khách và tính lại silhouette0.4990315885741689 từ CSV; phát hiện5 lỗi Important về pin nguồn, observation khi Advanced thiếu, cô lập lỗi optional, verifier CSV/python -O và khôi phục export. Đã sửa trong một lượt kèm test RED→GREEN, không nhờ review lại; [review_result.md](../outputs/p5-20261208T073837/review_result.md) ghi nguyên nhân, fix, test và giới hạn verdict. Hai tham chiếu trạng thái tài liệu cũ cũng được chỉnh theo commit/figures thực.

Bảng test mục7 là kết quả cuối sau sửa: host60 discovered/35 pass/25 Spark skip; P3 container9/9, P4 12/12, P5 15 pass/1 metadata-history skip và3 optional guards pass. Verifier giữ kiểm tra khi python -O, đọc cả CSV metrics, so final HDFS report và kiểm A1 đủK/config. [post_review_test_results.json](../outputs/p5-20261208T073837/post_review_test_results.json) và logs37–49 giữ cả RED/GREEN, không sửa log cũ.

Nguồn hiện ghim độc lập run P4 và manifest SHA từ ZIP người dùng nghiệm thu. Trường hợp A1 không quan sát ghi snapshot/source_unchanged=null, kèm reason; core/final snapshot thật vẫn được đối soát. Seed read/ARI failure được ghi optional failure, không bịa0. Selected model/Parquet được kiểm chứng trước seed optional.

Audit app app-20261208010948-0029 qua standalone/HDFS có0 model fit, reload pipeline/predict và đối chiếu CSV/tập ID/RFM/source hashes, recompute silhouette0.4990315885741662 đã pass. Có fixture report gián đoạn thiếu _SUCCESS và lỗi seed giả lập tách riêng, ghi rõ synthetic error injection. [post_review_audit.json](../outputs/p5-20261208T073837/post_review_audit.json) lưu kết quả; không chạy lại22 fits. Feature/estimator/candidate/profile/ARI function AST giữ nguyên, xem model_math_unchanged.json. review_source_before giữ bản trước fix; source_snapshot là bản chốt bàn giao, không giả là guard cuối đã chạy trong thí nghiệm gốc.

Export recovery đã đọc HDFS hoàn chỉnh, phục hồi file thiếu, giữ nguyên hash/mtime các file có sẵn; export_resume_validation.json xác nhận9 payload khớp và không spark-submit. JSON khác LF/CRLF được so chuẩn hóa nhưng byte gốc giữ nguyên; nội dung khác làm fail, không overwrite. Lần thử recovery đầu bị chặn do CRLF cũng giữ log41; test42 RED→43 GREEN và recovery44 pass. Dùng --export-only --stage final, có thể --export-dir thư mục recovery mới; không cần xóa claim hay chạy lại Spark.

733 tệp minh chứng P1–P4 đã có trước P5 không đổi SHA. Đã bổ sung 7 ảnh P5 nguyên bản do người dùng chụp; ZIP gốc đã kiểm CRC/hash và giữ nguyên, AC-01/P6/benchmark vẫn ngoài phạm vi.


## 11. Bổ sung 7 ảnh minh chứng P5 do người dùng chụp thủ công

Đã nhận diện nội dung từng attachment và lưu nguyên bản tại [report/screenshots/P5/](../report/screenshots/P5/), cùng [manifest nguồn/SHA-256/byte size/kích thước](../report/screenshots/P5/manifest.json). Run liên quan `p5-20261208T073837`; Core `app-20261208005154-0025`, A1 `app-20261208005439-0026`, Final `app-20261208005648-0027`, audit `app-20261208010948-0029`. Cả 7 PNG được giải mã đầy đủ và hash bản lưu khớp attachment; không crop, resize, nén lại hoặc sửa pixel. Thời điểm chụp không được suy đoán; manifest ghi thời điểm lưu bổ sung và để capture_timestamp=null.

Các chú thích **P5.UI.1–P5.UI.7** dưới đây dùng cho ảnh chụp, phân biệt với **P5.1–P5.4** đã dành cho biểu đồ. Khi chèn Word/PPT giữ tỷ lệ; ảnh Worker dài nên đặt bản đầy đủ trong phụ lục hoặc trang riêng để xem rõ. Không sửa ảnh gốc để dàn trang.

| Hình chụp | Tệp nguyên bản | Chú thích dùng cho Word/PPT |
| --- | --- | --- |
| P5.UI.1 | [P5_01_HDFS_Predictions.png](../report/screenshots/P5/P5_01_HDFS_Predictions.png) | Prediction Parquet và _SUCCESS trên HDFS, namespace /bigdata/results/customer_segments/p5-20261208T073837/; đối soát số khách/ID/RFM và đọc lại xem validation gốc. |
| P5.UI.2 | [P5_02_HDFS_Selected_Model.png](../report/screenshots/P5/P5_02_HDFS_Selected_Model.png) | Ba thư mục model, pipeline, preprocessing đã lưu tại /bigdata/models/p5-20261208T073837/selected/. 0 B hiển thị ở dòng thư mục không phải kích thước toàn bộ artifact bên trong. |
| P5.UI.3 | [P5_03_Spark_Master.png](../report/screenshots/P5/P5_03_Spark_Master.png) | Spark Master có Worker ALIVE và lịch sử P5 Core, A1, Final, audit. Danh sách còn gồm phase cũ, fixture lỗi và negative test; FINISHED trên UI không thay thế driver exit code/validation. |
| P5.UI.4 | [P5_04_Spark_Worker.png](../report/screenshots/P5/P5_04_Spark_Worker.png) | Spark Worker và lịch sử executor, gồm các app P5 ở cuối ảnh dài. Trạng thái KILLED trong lịch sử phải đối chiếu driver exit và validation; không suy ra toàn bộ job thất bại từ nhãn executor. |
| P5.UI.5 | [P5_05_Model_Experiments.png](../report/screenshots/P5/P5_05_Model_Experiments.png) | Terminal hiển thị lại bảng ứng viên từ model_metrics.csv/JSON/log đã lưu, K yêu cầu/thực tế, silhouette native/reference và min cluster size. Native chỉ so trực tiếp cùng không gian đặc trưng; không phải chạy Spark mới. |
| P5.UI.6 | [P5_06_Model_Selection.png](../report/screenshots/P5/P5_06_Model_Selection.png) | Terminal hiển thị lại baseline, kmeans-log_standard-k4-s42, lý do/trade-off, kích thước cụm và mean/median RFM ở thang gốc. MonetaryTotal exact, giá trị mua hợp lệ GBP; không đặt tên/chiến lược P6. |
| P5.UI.7 | [P5_07_Stability_Validation.png](../report/screenshots/P5/P5_07_Stability_Validation.png) | Terminal hiển thị lại seed/ARI, reload/readback, RFM/ID/decimal, regression/guards và audit 0 lần fit; trạng thái AC kỹ thuật còn chờ người dùng nghiệm thu. |

Ba ảnh Terminal chỉ hiển thị lại JSON/CSV/log đã lưu; lần bổ sung ảnh không chạy lại Spark, huấn luyện, kiểm thử hoặc audit. Lịch sử Master/Worker gồm cả các phase trước, fixture centered lỗi và negative retry bị chặn đúng kỳ vọng. Không dùng FINISHED/KILLED riêng lẻ để thay driver exit/validation đã lưu.

Bốn biểu đồ PNG thực nghiệm giữ nguyên tại namespace run gốc, liên kết trực tiếp để chèn báo cáo:

| Biểu đồ | Đường dẫn PNG gốc |
| --- | --- |
| P5.1 | [Silhouette theo K](../outputs/p5-20261208T073837/charts/P5_01_Silhouette_vs_K.png) |
| P5.2 | [So sánh baseline bằng reference silhouette](../outputs/p5-20261208T073837/charts/P5_02_Baseline_Reference.png) |
| P5.3 | [Kích thước cụm được chọn](../outputs/p5-20261208T073837/charts/P5_03_Selected_Cluster_Sizes.png) |
| P5.4 | [RFM mean/median sơ bộ theo cụm](../outputs/p5-20261208T073837/charts/P5_04_Selected_RFM_Profiles.png) |

Toàn bộ ZIP, sidecar SHA, manifest/JSON/CSV/log, artifact, source snapshot và ảnh minh chứng đã có trước lần bổ sung được giữ nguyên. Ảnh mới, manifest ảnh và các cập nhật tài liệu nằm ngoài ZIP/manifest thực nghiệm gốc; bản tài liệu trong source snapshot/ZIP phản ánh thời điểm đóng gói trước khi nhận ảnh và không bị sửa. Hash baseline và kết quả đối soát bổ sung được lưu riêng tại [outputs/p5-ui-supplement-20261208/](../outputs/p5-ui-supplement-20261208/).

Việc nhận ảnh không suy thành người dùng nghiệm thu P5 hoặc giảng viên duyệt dataset. P5 vẫn chưa commit/push, AC-01 còn mở và chưa triển khai P6.

Kiểm chứng lượt bổ sung ảnh: **1103 tệp có sẵn trong outputs/ và report/screenshots/ không đổi SHA-256**, cả7 ảnh mới giải mã được và khớp attachment. ZIP P5 gốc vẫn CRC PASS, 360 entries, SHA-256 e1570e084ffc7523be3b800ccfc90e1f59370f17586c9b2ac020c040ef2f7810; xem [verification.json](../outputs/p5-ui-supplement-20261208/verification.json). Không chạy lại Spark/test/training trong lượt bổ sung.

## 12. Nghiệm thu P5 và chuyển giai đoạn

Ngày 08/12/2026 người dùng xác nhận đã review biên bản/ZIP, kiểm CRC và SHA/byte359 tệp, đối soát4338 khách và silhouette độc lập; nghiệm thu AC-06/07, AC-A1 và phần nhiều seed AC-A3. Cho phép commit riêng P5 với message `feat: train evaluate and compare customer clustering models`, tiếp tục P6 trên cùng worktree. Manifest/ZIP/log/JSON và source snapshot lịch sử giữ nguyên, kể cả trạng thái trước commit/nghiệm thu đã ghi lúc chạy. AC-01 vẫn mở.
