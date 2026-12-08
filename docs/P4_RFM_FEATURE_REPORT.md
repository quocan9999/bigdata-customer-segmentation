# Biên bản P4 — RFM Feature Engineering

**AC-05 đạt kỹ thuật**, ngày 08/12/2026. Run `p4-20261208T064604`, application `app-20261208000123-0022`, Spark 3.5.7 standalone master `spark://spark-master:7077`. AnalysisDate **2011-12-10** được tính từ dữ liệu; bảng RFM có **4338 khách hàng**, tổng Frequency **18532**, tổng Monetary **8911407.904000 GBP**. AC-01 vẫn mở vì giảng viên chưa duyệt dataset. Người dùng đã nghiệm thu AC-05 kỹ thuật ngày 08/12/2026 và cho phép chốt commit riêng, triển khai P5.

## 1. Chốt P3 và kiểm tra snapshot đầu vào

Người dùng đã review và nghiệm thu P3 AC-04 kỹ thuật. Đã rà git status/diff, 5 ảnh thủ công, manifest ảnh và hash minh chứng P3, chạy regression trước commit. Commit P3 **`d21ddce`**, message `feat: clean retail transactions using Spark and HDFS`, gồm 19 file source/test/tài liệu/ảnh, không gồm raw/log/ZIP/secrets. Commit P1 `942ffb4`, P2 `c4c8df0` giữ nguyên; không push, merge, force push hoặc đổi checkout main. Môi trường Docker/bind mount P1 giữ nguyên; chỉ tạo namespace HDFS mới cho P4/fixture và chown các thư mục mới khi cần.

Nguồn P3: `p3-20261208T032545-verified`; URI `hdfs://namenode:8020/bigdata/clean/transactions/p3-20261208T032545-verified/`. Raw source SHA-256 `7615e19743f2c3e8e641375743c276dbb0ed64a70cf210464ce72c335db3d221` được ràng buộc từ metadata P2 độc lập và tham số source run đã nghiệm thu. Không chạy lại cleaning.

`scripts/verify_p3_inputs.py` và cùng guard trong Spark driver kiểm manifest/status/phase, hash+byte size của data_quality/validation/FSCK, research_candidate, raw hash/URI/count trong source_preflight, application ID và schema; boolean phải là JSON `true`, không nhận chuỗi `"false"`. Đối chiếu manifest ↔ quality ↔ readback/validation; không sửa manifest P3 lịch sử chỉ vì trường `p3_committed=false` được ghi trước commit.

Live HDFS có `_SUCCESS` rỗng, FSCK HEALTHY, đúng schema clean 9 cột và các số liệu từ P3: **397884 dòng**, **4338 khách**, **18532 hóa đơn**, **18532 cặp ID**, **8911407.904000 GBP**. Kiểm dữ liệu clean hợp lệ trước RFM, không lọc hay sửa thêm giao dịch.

| Part file nguồn | Byte size | SHA-256 đọc bằng Spark worker | HDFS block + generation |
| --- | ---: | --- | --- |
| `part-00000-e7abc0a6-edea-4eb4-b789-94bd7a8f3f09-c000.snappy.parquet` | 4113325 | `c6de2b55d5c6df714e58ad457efa2d79bbc50ce07f17e7a6c7e7f8f21c7328fe` | `BP-1011838637-192.168.208.2-1792406180352:blk_1073741843_1019` |

Tên/size/block-generation được đối chiếu với FSCK trong manifest P3 đã nghiệm thu; SHA-256 được đo ở P4 trước và sau và khớp nhau. P3 chưa ghi SHA-256 part file, nên không khẳng định có hash mật mã lịch sử P3 chưa từng được đo. Chỉ metadata nhỏ của từng part về driver, không collect raw/clean. Snapshot đầy đủ tại [source_snapshot.json](../outputs/p4-20261208T064604/source_snapshot.json).

## 2. Công thức, schema và chính sách

- `analysis_date = date(max(InvoiceDate)) + 1 ngày`, không dùng current_date/ngày hệ thống. Max InvoiceDate nguồn `2011-12-09 12:50:00`; ngày chung `2011-12-10`, timezone UTC theo P3.
- Recency = datediff(AnalysisDate, LastPurchaseDate), đơn vị ngày.
- Frequency = countDistinct(InvoiceNo) **trong từng CustomerID**, không đếm dòng mặt hàng.
- Monetary = sum(LineAmount) trong từng CustomerID, decimal(38,6), GBP giá trị mua hợp lệ, không gọi là net revenue.
- LastPurchaseDate = ngày mua gần nhất. CustomerID giữ nguyên string/leading zero. Giữ duplicate và outlier theo P3; không loại khách giá trị cao, không chuẩn hóa/log transform/huấn luyện model.

| Trường | Kiểu |
| --- | --- |
| CustomerID | string |
| Recency | integer |
| Frequency | long |
| Monetary | decimal(38,6) |
| LastPurchaseDate | date |
| AnalysisDate | date |

Ruling: ví dụ khách A/B trong AC được ánh xạ thành ID số `001`/`002` trong fixture clean để tuân P3; R/F/M kỳ vọng vẫn là A=(1,2,35), B=(2,1,7). Không đổi công thức hoặc chính sách dữ liệu. Nếu đổi quy tắc định danh ở phase khác phải cập nhật contract/test có chủ đích.

## 3. Kết quả và đối soát

| Kiểm tra | Kết quả |
| --- | --- |
| RFM rows = distinct CustomerID clean | 4338 = 4338 |
| Mỗi khách đúng một dòng, tập ID khớp | PASS |
| Recency>=1, Frequency>=1, Monetary>0; không thiếu | PASS; violation_count=0 |
| Chung AnalysisDate, ngày mua gần nhất hợp lệ | 1 ngày chung, PASS |
| Tổng Frequency = distinct cặp CustomerID–InvoiceNo | 18532 = 18532 |
| Tổng Monetary = tổng LineAmount, exact decimal | 8911407.904000 = 8911407.904000 GBP |
| Đối chiếu độc lập từng khách | PASS; mismatch=0 |
| Parquet readback schema/count/tập ID/tổng F/M/invariant | PASS |
| Nội dung đa tập hai chiều trước/sau ghi | True |
| Snapshot clean trước/sau | Không đổi; historical part/block identity PASS |

Kiểm từng khách theo lối độc lập: nhóm `(CustomerID,InvoiceNo)` để cộng tiền/ngày rồi nhóm theo khách để đếm hóa đơn và cộng tiền; full join với RFM, so F/M/LastPurchaseDate/Recency. Test hoán đổi Monetary giữa khách giữ nguyên tổng toàn bộ vẫn bị bắt. Input rỗng/sai kiểu/null/không hợp lệ hoặc tiền overflow thì fail, không tự lọc hoặc công bố complete.

Tổng F bằng số hóa đơn distinct trong dataset này do không có invoice dùng cho nhiều ID (pairs − invoices = 0). Đây không phải định nghĩa tổng F; fixture có 4 InvoiceNo nhưng 5 cặp để kiểm đúng trường hợp dùng chung invoice.

## 4. Thống kê phân phối RFM

| Feature | Count | Min | P25 | Median | P75 | Max | Mean |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Recency | 4338 | 1 | 18.000000 | 51.000000 | 142.000000 | 374 | 93.059474 |
| Frequency | 4338 | 1 | 1.000000 | 2.000000 | 5.000000 | 209 | 4.272015 |
| Monetary | 4338 | 3.750000 | 306.840000 | 671.770000 | 1660.900000 | 280206.020000 | 2054.266460 |

| Feature | P95 | P99 | Stddev sample | Skewness | Khách ngoài 1,5 IQR |
| --- | ---: | ---: | ---: | ---: | ---: |
| Recency | 312.000000 | 369.000000 | 100.01226424171827 | 1.2453948317057293 | 155 |
| Frequency | 13.000000 | 28.000000 | 7.697997826095039 | 12.062857869870959 | 285 |
| Monetary | 5739.460000 | 17654.540000 | 8989.230441338681 | 19.318270384225375 | 428 |

Quantile dùng Spark `approxQuantile`, sai số hạng tương đối <=0,001; bảng hiển thị làm tròn 6 chữ số, CSV/JSON lưu số đo đầy đủ. Mean/stddev/skewness/quantile và ngưỡng IQR là thống kê mô tả có thể dùng double; Monetary Parquet và đối soát tổng tiền vẫn decimal(38,6), không dùng float để kiểm tiền. R là ngày, F là số hóa đơn/khách, M là GBP/khách, không so độ lớn trực tiếp giữa các đơn vị. IQR chỉ đánh dấu để khảo sát, không xóa khách.

Chênh lệch thang đo, mean so với median, P95/P99 và max ở F/M cho thấy cần xem xét StandardScaler và log1p theo EXPERIMENT_PLAN ở P5. Đây là lập luận chuẩn bị thí nghiệm, chưa fit scaler, chưa tạo đặc trưng log hoặc đánh giá mô hình. [rfm_summary.csv](../outputs/p4-20261208T064604/rfm_summary.csv), validation JSON có stddev/skewness/IQR, [rfm.csv](../outputs/p4-20261208T064604/rfm.csv) là bảng nhỏ được xuất có kiểm soát, cùng sample tối đa 5 khách trong JSON. Chưa tạo biểu đồ hoặc ảnh giả; số liệu đủ để thành viên báo cáo dựng biểu đồ có nguồn.

## 5. HDFS, export và chống ghi đè

Features: `hdfs://namenode:8020/bigdata/features/rfm/p4-20261208T064604/`; metrics: `hdfs://namenode:8020/bigdata/results/metrics/p4-20261208T064604/`; CSV nhỏ: `hdfs://namenode:8020/bigdata/results/exports/p4-20261208T064604/rfm`. Spark ghi Parquet và CSV/JSON lên HDFS trước, đọc lại feature Parquet và kiểm multiset/khách/tổng/invariant, rehash source rồi mới ghi validation `status=complete` cuối cùng. Lấy part bằng HDFS CLI trong container rồi docker cp, không redirect binary qua PowerShell.

Atomic HDFS claim `hdfs://namenode:8020/bigdata/results/metrics/p4-20261208T064604/_P4_RUN_CLAIM` dùng create(overwrite=false) trước mọi output data. Mỗi run chỉ một claimant; không xóa claim kể cả lỗi, chọn run mới. Preflight tồn tại + errorifexists vẫn bảo vệ từng output. Hai claimant đồng thời trong smoke test chỉ một thành công, một bị từ chối. Chỉ export CSV RFM khi số dòng <=10000; lần này 4338 dòng. Không collect/toPandas raw/clean và không coalesce chúng; chỉ coalesce bảng tổng hợp nhỏ/RFM đã qua giới hạn.

## 6. Kiểm thử và rà soát

- P2 regression: 15 test host; P3: 9/9 container; P4: **12/12 container**. Suite host cuối phát hiện **36 test, 22 pass, 14 skip** vì không cài pyspark host; cả 14 Spark case đó đã chạy trong container, không coi skip là pass.
- Case công thức A/B, nhiều dòng cùng invoice, duplicate giữ M không tăng F, nhiều khách/chung invoice, leading zero, giao dịch cùng ngày khác giờ, date từ max nguồn, decimal exact, input rỗng/sai schema/null/invalid, overflow, sai metadata, sai AnalysisDate, sai tập ID, sai từng khách dù tổng khớp, no-overwrite và readback đã kiểm.
- Fixture standalone/HDFS tách `/bigdata/smoke/p4-20261208T064604-reviewed-fixture/`: 7 dòng -> 3 khách; F=5, M=47.300000 GBP, AnalysisDate=2020-01-04; kiểm từng khách bằng expected literal trong `tests/rfm_fixture.py`. Dữ liệu synthetic không trộn nghiên cứu.
- Review phát hiện 4 khoảng trống ở provenance, historical snapshot, boolean và cạnh tranh ghi. Đã tái hiện RED, sửa một lượt và chạy GREEN toàn suite, fixture standalone và dữ liệu thật sau sửa. Negative case metadata synthetic/sai preflight/sai hash nguồn được chốt/text `"false"` bị từ chối; thay snapshot mô phỏng giữ tổng ở **namespace fixture riêng** vẫn bị chặn; không sửa P3 thật để thử lỗi. Pure test kiểm cùng filename/size nhưng block-generation khác cũng bị chặn.
- Cùng run bị từ chối, source-run sai bị từ chối trước xử lý, hai claim HDFS đồng thời có đúng 1 winner. Log exit code thật trong commands; không sửa bằng chứng lượt đầu. Không còn finding Critical/Important chưa xử lý; chưa đánh giá P5 hoặc môi trường cloud/object store.
- ResourceWarning socket từ PySpark/Python3.8 và cảnh báo native Hadoop/plan rút gọn vẫn giữ trong log; exit code test/job thành công, JSON đầy đủ. Context7 Hadoop chỉ có tài liệu hiện tại, không index 3.4.2; các API HDFS dùng được kiểm thực tế qua Spark client/container hiện có, không cài JDK để dùng javap.

## 7. Tệp, lệnh và minh chứng

Mã mới: `jobs/03_build_rfm.py`, `jobs/rfm.py`, `scripts/verify_p3_inputs.py`, `tests/test_rfm.py`, `tests/rfm_fixture.py`. Tài liệu cập nhật: README, IMPLEMENTATION_PLAN, ACCEPTANCE_CRITERIA, ARCHITECTURE, DATA_CONTRACT (trạng thái RFM, công thức giữ nguyên), RUBRIC_MAPPING, HANDOFF_WORD_PPT và biên bản này; ghi commit P3 trong biên bản P3.

Lệnh tái lập tại README mục P4. Lệnh thực tế có argv/config/stdout/stderr/exit code trong [commands.jsonl](../outputs/p4-20261208T064604/commands.jsonl). `spark-submit` dùng master `spark://spark-master:7077`, client mode, driver768m, executor2g/2cores, py-files `rfm.py,cleaning.py`, input từ guard metadata; không hardcode kết quả RFM.

[Thư mục minh chứng](../outputs/p4-20261208T064604/), [validation.json](../outputs/p4-20261208T064604/validation.json), [source snapshot](../outputs/p4-20261208T064604/source_snapshot.json), [manifest](../outputs/p4-20261208T064604/manifest.json), [ZIP P4](../outputs/p4-20261208T064604-evidence.zip) và checksum `.zip.sha256`. ZIP có source/docs/config snapshot và log cả RED/GREEN/fixture/thực nghiệm; không có raw UCI, clean Parquet, volume hoặc secrets. CRC/hash và đối chiếu export có biên bản riêng. Log/ZIP/snapshot/ảnh P1/P2/P3 được kiểm SHA với baseline512 tệp và giữ nguyên.

## 8. Ảnh thủ công và phần còn mở

Đã bổ sung đủ **5 ảnh P4 thực tế do người dùng chụp thủ công**, nhận diện đúng theo thứ tự attachment #1–#5 và lưu tại [report/screenshots/P4/](../report/screenshots/P4/). Ảnh được sao chép nguyên byte, không crop, chỉnh sửa, nén lại hoặc giảm độ phân giải; giữ nguyên cả ảnh Worker dài toàn trang. [Manifest ảnh](../report/screenshots/P4/manifest.json) ghi attachment nguồn, SHA-256, byte size, chiều rộng/cao và kết quả giải mã. Thời điểm chụp chính xác chưa được cung cấp nên để `null`; thời điểm ghi nhận được lưu riêng.

| Ảnh / đường dẫn | Chú thích đề xuất cho Word/PPT |
| --- | --- |
| [P4_01_HDFS_RFM_Parquet.png](../report/screenshots/P4/P4_01_HDFS_RFM_Parquet.png) | Hình P4.1. HDFS Browse Directory tại `/bigdata/features/rfm/p4-20261208T064604/` hiển thị các part Snappy Parquet và `_SUCCESS`, owner `spark`. Số khách hàng và tính đúng của RFM được xác nhận bằng validation/readback, không suy ra chỉ từ số part file. |
| [P4_02_Spark_Master.png](../report/screenshots/P4/P4_02_Spark_Master.png) | Hình P4.2. Spark Master có một Worker ALIVE; ứng dụng dữ liệu nghiên cứu `app-20261208000123-0022`, tên `P4BuildRFM`, ở trạng thái FINISHED. Danh sách còn các run fixture/audit/negative và phase trước; đối chiếu đúng app ID với log exit 0 của P4. |
| [P4_03_Spark_Worker.png](../report/screenshots/P4/P4_03_Spark_Worker.png) | Hình P4.3. Spark Worker hiển thị Finished Executors, gồm executor của ứng dụng `app-20261208000123-0022` ở cuối ảnh. Trạng thái executor KILLED được đối chiếu với Master FINISHED, log driver exit 0 và readback PASS; không kết luận ứng dụng thất bại chỉ từ cột này. |
| [P4_04_RFM_Overview.png](../report/screenshots/P4/P4_04_RFM_Overview.png) | Hình P4.4. Terminal Overview hiển thị lại kết quả P4 đã lưu: nguồn HDFS, schema RFM, công thức R/F/M, AnalysisDate từ dữ liệu, 5 dòng mẫu thực tế, số khách hàng, tổng Frequency/Monetary, invariant, per-customer validation, Parquet/multiset readback và kiểm thử. |
| [P4_05_RFM_Statistics.png](../report/screenshots/P4/P4_05_RFM_Statistics.png) | Hình P4.5. Terminal Statistics hiển thị lại Min/P25/Median/P75/Max/Mean, P95/P99, stddev sample, skewness, số khách ngoài IQR và ngưỡng IQR; nêu phương pháp quantile xấp xỉ và nhận xét về thang đo/lệch phải. Số hiển thị làm tròn, CSV/JSON gốc giữ đầy đủ giá trị đo; đây chưa phải scaler/log features hoặc kết quả mô hình. |

Hai ảnh Terminal **chỉ hiển thị lại kết quả đã lưu** từ `validation.json`, `rfm.csv`, `rfm_summary.csv`, `evidence_validation.json` và log của run `p4-20261208T064604`; không phải lần chạy Spark hay kiểm thử mới. Dùng ảnh cho phần RFM/đối soát/phân phối của Word/PPT. Giữ tỷ lệ ảnh khi dàn trang; ảnh Worker toàn trang có thể đặt trong phụ lục để đọc đủ app ID.

Tên người dùng nhập `P4_04_RFM_Overview\.png` được hiểu là escape trước phần mở rộng; file được lưu thành `P4_04_RFM_Overview.png`, không tạo thư mục con và không thay đổi nội dung ảnh.

Kiểm tra: cả 5 PNG được giải mã đầy đủ và SHA-256 bản lưu khớp attachment nguồn. Đối chiếu **724 tệp minh chứng có sẵn** trong `outputs/` và ảnh P1/P2/P3: không thay đổi. Snapshot hash và kết quả kiểm tra được lưu riêng tại [outputs/p4-ui-supplement-20261208/](../outputs/p4-ui-supplement-20261208/), gồm `preservation-before.json` và [verification.json](../outputs/p4-ui-supplement-20261208/verification.json).

ZIP, log, JSON/CSV, manifest thực nghiệm và source snapshot gốc P1/P2/P3/P4 **giữ nguyên**. Ảnh, manifest ảnh và cập nhật tài liệu được bổ sung ngoài ZIP P4 gốc; không đóng gói lại ZIP hay sửa bằng chứng của lần chạy trước. Lượt bổ sung ảnh không chạy lại Spark, không đổi số liệu và không suy ra người dùng đã nghiệm thu P4.

AC-01 vẫn mở; người dùng đã nghiệm thu P4 AC-05 kỹ thuật và cho phép commit riêng, triển khai P5. Kết quả ML được ghi ở biên bản P5 riêng. Một DataNode/Worker, replication1 chưa chứng minh HA hay benchmark đa máy; không suy diễn hiệu năng.
