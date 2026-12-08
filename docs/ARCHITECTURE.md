# Kiến trúc hệ thống đề xuất

> Trạng thái hiện hành 09/12/2026: người dùng đã nghiệm thu kỹ thuật P8 — AC-11, AC-A2 và toàn bộ các phần AC-A3 sau review độc lập. P1–P7 đã nghiệm thu. Hồ sơ ảnh P8 đã hoàn tất **8/8**, gồm năm ảnh Terminal và ba ảnh UI nguyên bản đã kiểm tra. AC-01 vẫn mở trong tài liệu quản lý, không hiện trên Dashboard. P9 chưa triển khai. Các ghi nhận P7 bên dưới thuộc mốc lịch sử; xem [biên bản P8](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md) và [bàn giao thống nhất](HANDOFF_WORD_PPT.md).

Trạng thái: P3 ETL đã được xác minh trên HDFS/Spark, run `p3-20261208T032545-verified`; [biên bản P3](P3_DATA_CLEANING_REPORT.md). P4 RFM đã xác minh, run `p4-20261208T064604`; [biên bản P4](P4_RFM_FEATURE_REPORT.md). ML đã kiểm chứng ở [biên bản P5](P5_MODEL_TRAINING_REPORT.md); dashboard P7 đã hiện thực và được nghiệm thu AC-10 cả kỹ thuật lẫn giao diện. Riêng hạ tầng Compose và smoke test đã được xác minh ngày 08/12/2026, run `p1-20261208T022333`, đã có đủ 4 ảnh UI thực tế do người dùng chụp thủ công và được người dùng nghiệm thu AC-02; xem [biên bản P1](P1_ENVIRONMENT_REPORT.md). P2 đã xác minh thu thập/khảo sát kỹ thuật, [biên bản P2](P2_DATA_ACQUISITION_REPORT.md); dataset chưa được giảng viên duyệt. Người dùng đã nghiệm thu AC-03 kỹ thuật và cho phép P3; P6 đã có hồ sơ/chiến lược/bundle thật; dashboard P7 đã nghiệm thu; pipeline tái lập P8 chưa triển khai.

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

### Triển khai P5

`04_train_kmeans.py --stage core` xác minh đầu vào P4 bằng manifest/validation/CSV/FSCK, claim `_P5_CORE_CLAIM`, fit ba preprocessing một lần và lưu `/bigdata/models/<run_id>/preprocessing/<variant>`. Candidate model nằm dưới `candidates/<model_id>`. Stage advanced claim `_P5_ADVANCED_CLAIM`, reload đúng preprocessing và kiểm snapshot bằng Core trước khi đối chứng. Stage final claim `_P5_FINAL_CLAIM`, đọc metrics HDFS/decision đo thật và lưu `selected/{preprocessing,model,pipeline}`, `stability/<model_id>`, prediction `/bigdata/results/customer_segments/<run_id>`.

Metrics/report/candidate JSON được ghi trước tại `/bigdata/results/metrics/<run_id>/{core,advanced,final}/`; exports nhỏ tại `/bigdata/results/exports/<run_id>/customer_segments`. Source snapshot RFM gồm part path/size/block-generation/SHA trước/sau mỗi stage, và đối chiếu đủ sáu cột từng khách với CSV lịch sử P4. `source_snapshot.json` của P4 là clean P3, không được dùng thay bằng chứng RFM. Core/advanced là trạng thái trung gian; chỉ final validation thành công mới được công bố complete. `run_clustering.py` export JSON/CSV về host sau khi Spark ghi HDFS, giữ log/exit/resource samples. Không xóa namespace cũ khi stage thất bại.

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

P5 đã chạy thực: P5 đạt AC-06/07 kỹ thuật, run `p5-20261208T073837`, 15 K-means + 7 Bisecting; chọn `kmeans-log_standard-k4-s42`, silhouette0.499032, 4338 khách; reload/readback/từng khách PASS, 0 vi phạm. AC-A1 và phần seed AC-A3 có minh chứng, P5 đã nghiệm thu và commit `6b8a91b`; P6 được cho phép, AC-01 vẫn mở. HDFS có pipeline/model/predictions và metrics, host có bounded customer CSV/artifact/biểu đồ. Nếu A1 bị chặn trước khi có report, final chỉ được bỏ qua khi decision JSON ghi rõ `advanced_unavailable_reason`; không bịa metrics Advanced hoặc xóa bằng chứng lỗi.

## P6 — Kết quả đã xác minh

P6 đạt AC-08/09 kỹ thuật, run `p6-20261208T101115-verified`, apps `app-20261208032127-0031`/`app-20261208032223-0032`; 4338 khách, F=18532, exact M=8911407.904000 GBP; 4 nhóm có profile/chiến lược, bundle complete đã kiểm chứng độc lập. P5 đã commit `6b8a91b`. P6 đã được người dùng nghiệm thu AC-08/09 và commit riêng `9a14b68` ngày 08/12/2026; P7 đã được người dùng nghiệm thu hoàn tất AC-10 cả kỹ thuật và giao diện ngày 08/12/2026 trên nhánh develop; đã bổ sung 7 ảnh thủ công nguyên bản. Ở mốc P7 trước đây, P8/P9 chưa triển khai; đây không phải trạng thái hiện hành. AC-01 vẫn mở. [Biên bản và hướng dẫn ảnh thủ công](P6_SEGMENT_ANALYSIS_REPORT.md).

P6 bổ sung strategies Parquet `/bigdata/results/segment_strategies/<run_id>/`; profiles ở namespace đã thiết kế. Metrics có `_ANALYZE_CLAIM`, `_EXPORT_CLAIM`; bundle exact filenames tại `/bigdata/results/exports/<run_id>/bundle/`. Candidate validating nằm ở metrics; chỉ sau offline gate mới ghi manifest complete/_SUCCESS. HDFS-first, host recovery read-only, không đổi Compose hoặc kiến trúc P1.

Ghi nhận mới: P6 đã được người dùng nghiệm thu AC-08 và AC-09 ngày 08/12/2026; đủ 6 ảnh chụp thủ công nguyên bản. AC-01 vẫn mở vì giảng viên chưa duyệt dataset. P6 đã commit riêng `9a14b68`; P7 đọc bundle offline trên nhánh develop; được phép commit/push sau kiểm thử, chưa P8. Nghiệm thu này không thay schema, kiến trúc hoặc manifest lịch sử; [ảnh/caption P6](P6_SEGMENT_ANALYSIS_REPORT.md#13-bổ-sung-6-ảnh-thủ-công-và-nghiệm-thu-p6).


## P7 — Lớp dashboard đã hiện thực

Streamlit/Plotly chạy host localhost 127.0.0.1:8501, chỉ đọc bundle 37 file P6 đã ghim SHA `d4ebdedf2d6286544534f446d73cd8245e3eaee8a1f26fdabf53421bfdf8946b`. Không đổi Docker/HDFS/bind mount P1. `dashboard/data_loader.py` hash từng file mỗi rerun, dùng verifier độc lập P6 trên snapshot byte bất biến; cache chỉ proof của đúng bytes, kiểm nguồn lại sau parse, lỗi dừng trước render. Dữ liệu bounded 4.338 khách hàng và các tổng hợp/metadata nhỏ; pandas phục vụ giao diện, không thay Spark pipeline. ID string, Monetary Decimal, CSV UTF-8 BOM 6 số lẻ; float chỉ cho biểu đồ. `analytics` tách filter/export khỏi `presentation` và `views`; cấu hình theme ở root `.streamlit/`.

`SEGMENT_BUNDLE_DIR` chỉ đổi vị trí cùng bundle đã nghiệm thu, không cho run/model/schema khác. Verifier/guard lịch sử giữ nguyên; hỗ trợ bundle mới cần trust/version cụ thể ở phase sau. Launcher dùng venv Python3.11 và `-X utf8` do verifier lịch sử đọc Unicode theo locale. [Biên bản P7](P7_DASHBOARD_REPORT.md) có test/cache/browser và giới hạn; tại mốc P7 chưa triển khai pipeline tái lập P8. Interface tái lập đã được bổ sung ở phần P8 bên dưới; public deployment và P9 chưa triển khai.

## Lớp trình bày P7 sau cải tiến

Theme sáng/navy, CSS nhỏ theo key và shell đã pin; sidebar dùng st.navigation(hidden)+st.page_link để tên ứng dụng ở đầu. Metadata ở expander, không đổi gate backend. formatting.py tạo bản sao numeric cho thống kê, Styler formatViệtNam nhưng giữ kiểu sort; CSV và tiền nguồn Decimal không đổi. Parser tiền ưu tiên nghìnViệtNam ở1.000, nhận comma decimal và legacydecimal rõ ràng. Ngày lịch sử/ThamchiếuRFM có nhãn; Reference luôn hiện đúnglog_standard. Dưới 1200px KPI4thẻ thành2×2,cặpchartxếpdọc. Ghi nhận ở mốc P7 trước P8; xem trạng thái hiện hành ở đầu tài liệu.

P7 đã được người dùng nghiệm thu AC-10 cả kỹ thuật và UI ngày 08/12/2026; [7 ảnh/caption/hash](../report/screenshots/P7/manifest.json) bổ sung ngoài evidence cũ. Lần bổ sung này không đổi mã Dashboard, schema, loader, bundle hoặc cấu hình. AC-01 chỉ theo dõi trong tài liệu quản lý. P8-UI-01 (tiền tố KPI lặp) hoãn sửa lớp hiển thị tới P8, không thiết kế lại.


## P8 — Lớp tái lập và môi trường tách biệt

P8 dùng docker-compose.p8.yml độc lập: project customer-segmentation-p8, subnet/host ports19870/18080/18081 riêng, image Spark ghim digest và NumPy/SciPy wheel hashes. Python3.8 driver/executor cùng image, dependency không nằm trong /tmp. NN/DN/scratch bind vào P8_STORAGE_DIR mới, không sửa Docker volume P1–P7. Lần kiểm chứng dùng ổ F vì dung lượng C chứa Docker VHD ban đầu thấp; ghi điều kiện lưu trữ trong benchmark, không coi logical free WSL là dung lượng vật lý host.

scripts/run_pipeline.ps1 gọi scripts/pipeline.py, dùng StageStore/exclusive claims, per-stage config/manifest/command logs và recovery chỉ đọc file đã complete. Computational adapters jobs/09_reproduce.py tái sử dụng helper P2 explore/P3 cleaning/P4 RFM/P5 preprocessing/candidate/ARI/P6 profiles; entry points/guard lịch sử giữ nguyên. Dữ liệu mới dưới /bigdata/reproduction/<p8-run>/, benchmark/sensitivity riêng; không chọn latest.

Dashboard giữ đường v1 đã nghiệm thu. Đường dashboard-bundle-v2 cần operator trust ngoài bundle, ghim source/model/mapping/stage/manifest rồi semantic verification độc lập; immutable byte snapshot gồm trust là cache key. Model/mapping approval là gate tường minh sau đọc metrics/profile mới; không áp nhãn C0–C3 của model lịch sử. P6 official bundle và model P5 không thay thế. Source checksum, model tree và phần output payload phải được kiểm lại khi resume; xem [contract P8](DATA_CONTRACT.md) và [biên bản thực nghiệm](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md).

Hai chế độ: demo offline không Docker/Spark/Internet sau setup; reproduce chạy cluster và tạo bundle mới có trust đã kiểm. New bundle có thể mở trên port riêng, không tự đổi nguồn Dashboard nghiên cứu chính. P8 chỉ sửa phần tiền tố KPI lặp ở UI, không thay thiết kế. P9 chưa triển khai; AC-01 vẫn chỉ trong tài liệu quản lý.

## Ghi nhận cuối P8

Pipeline có chín stage: prepare/upload/export trên host; explore/clean/rfm/train/select/profile dùng Spark. Dashboard là consumer sau export. P8 giữ UI P7, sửa tiền tố KPI và hiển thị checksum của bundle đang xác minh. RAM benchmark là sampled maximum của bốn container project P8 (NameNode, DataNode, Spark Master, Spark Worker), không whole-host/exact peak; không gồm P1–P7. Các mô tả pin-v1-only ở phần P7 là lịch sử, interface v2 ở phần P8 có hiệu lực cho bundle tái lập. Chỉ bổ sung ảnh và sửa ba PNG từ số liệu cũ trong lượt finalization, không chạy Spark/fit hoặc thay bundle.
