# Biên bản P3 — Data Cleaning & Preprocessing

**AC-04 đạt về kỹ thuật**, ngày 08/12/2026, run `p3-20261208T032545-verified`, application `app-20261207204015-0014`. Nguồn là dataset ứng viên UCI Online Retail đã xác minh ở P2; **AC-01 vẫn mở vì giảng viên chưa duyệt dataset**. Người dùng đã review và nghiệm thu P3 đạt AC-04 kỹ thuật, cho phép chốt commit P3 riêng và triển khai P4. Chưa triển khai mô hình/dashboard hoặc benchmark.

## 1. Chốt P2 và bảo toàn minh chứng

- Người dùng đã review biên bản, source snapshot, log, JSON và ZIP, xác nhận nghiệm thu P2 đạt AC-03 kỹ thuật.
- Commit P2: `c4c8df0`, message `feat: acquire and explore Online Retail dataset with Spark and HDFS`; 24 file gồm source/test/tài liệu và đủ 5 ảnh P2 thủ công cùng manifest. Không commit raw, log, ZIP hoặc secrets.
- Commit P1 `942ffb4` giữ nguyên. Không push/merge/force push, không chuyển branch hoặc sửa checkout main. Tiếp tục worktree P1 đã xác minh Docker/bind mount.
- Giữ nguyên toàn bộ ảnh, log, JSON và ZIP P1/P2. Hash baseline trong `preservation-before.json`; kết quả đối chiếu cuối trong `validation.json` của bundle P3. Không xóa raw, clean lần trước, volume hoặc HDFS output.

## 2. Quy tắc ETL và các quyết định triển khai

`jobs/02_clean_transactions.py` dùng `jobs/cleaning.py`, đọc CSV trực tiếp từ HDFS với schema 8 string, header đúng vị trí/tên, FAILFAST, multiLine, quote/escape dấu nháy kép và UTF-8. Không dùng pandas, không collect/toPandas raw/clean.

- Tái dùng guard `scripts/verify_p2_inputs.ps1`, so metadata conversion/upload/readback của P2. Ngay trước ETL, Spark worker đọc byte HDFS, tính SHA-256, byte size và kiểm từng record bằng CSV parser strict; chỉ một metadata nhỏ về driver. Spark DataFrame count phải bằng count parser và metadata. Sai header/số trường/encoding/quote hoặc checksum thì dừng, không âm thầm bỏ record. `csv_structure_invalid=0` chỉ có nghĩa nguồn lần thành công đã qua guard, không phải bịa số reject cho input không đọc được.
- CustomerID là chuỗi chữ số ASCII, giữ leading zero. Chuẩn hóa khoảng trắng Unicode ở đầu/cuối các trường; blank thành null, giữ nội dung bên trong Description (kể cả dấu nháy/xuống dòng). StockCode giữ chữ/số dạng string. Description/StockCode/Country thiếu được theo dõi, không tự loại.
- Date parse đúng `yyyy-MM-dd HH:mm:ss` và kiểm roundtrip; UTC là quy ước phân tích, không khẳng định timezone gốc. Thứ tự loại trừ đúng DATA_CONTRACT; từng dòng chỉ có một lý do đầu tiên.
- UnitPrice dùng Python Decimal trong Spark UDF để kiểm biểu diễn nguồn trước khi trả `decimal(20,6)`, tuyệt đối không float/double cho ETL tiền. Chấp nhận trailing zero không làm đổi giá trị và số mũ biểu diễn chính xác. Nguồn có chữ số thập phân có nghĩa vượt scale 6 hoặc phần nguyên vượt 14 chữ số làm **fail toàn run**, kể cả dòng có lỗi khác. Không tự đổi contract hay âm thầm lượng tử hóa dữ liệu.
- Quantity long; LineAmount nhân `decimal(19,0)` với `decimal(20,6)`, lưu `decimal(38,6)`. `spark.sql.decimalOperations.allowPrecisionLoss=false`, kiểm null/overflow. Dòng bị tràn LineAmount vào lý do cuối theo contract; tổng tiền clean null/overflow hoặc clean rỗng làm fail. `diagnostic_counts.line_amount_invalid` đếm mọi null/tràn độc lập, gồm hậu quả lỗi input; first reason vẫn thuộc điều kiện sớm nhất.
- Duplicate trên đủ 8 trường chuẩn hóa được giữ; không dropDuplicates, không xóa outlier dương hợp lệ, không loại theo quốc gia. `exceptAll` hai chiều khi đọc lại Parquet kiểm cả số lần xuất hiện của từng giao dịch.
- Giới hạn đã quyết định: structural preflight materialize một file nguồn 47217062 byte trong **worker**, không đưa raw về driver; phù hợp nguồn hiện tại, chưa phải thiết kế kiểm chứng cho file rất lớn. Chỉ một quy trình ghi mỗi run; `errorifexists` và preflight bảo vệ output, chưa đánh giá tác nhân ghi đồng thời không tuân thủ. P4+ không thuộc phạm vi lần này. Nếu dùng ngoài các giả định này phải kiểm thử riêng.

## 3. Provenance và kết quả thực tế

- Source run: `p2-20261208T025322`.
- Raw URI: `hdfs://namenode:8020/bigdata/raw/online_retail/p2-20261208T025322/online_retail.csv`.
- Source bytes: **47217062**; source CSV SHA-256: `7615e19743f2c3e8e641375743c276dbb0ed64a70cf210464ce72c335db3d221`.
- Clean URI: `hdfs://namenode:8020/bigdata/clean/transactions/p3-20261208T032545-verified/`.
- Quality HDFS: `hdfs://namenode:8020/bigdata/results/metrics/p3-20261208T032545-verified/data_quality`; bảng CSV lý do: `hdfs://namenode:8020/bigdata/results/metrics/p3-20261208T032545-verified/rejected_by_reason`.
- Spark 3.5.7, master `spark://spark-master:7077`, Worker P1, driver 768 MiB, executor 2 GiB/2 cores, shuffle partitions=8. Executor thực được log xác nhận và UI JSON lưu riêng. Không thay Docker Compose hoặc bind mount.

| Chỉ số | Trước cleaning (P2/raw) | Sau cleaning (P3) |
| --- | ---: | ---: |
| Dòng mặt hàng | 541909 | 397884 |
| CustomerID distinct | 4372 | 4338 |
| InvoiceNo distinct | 25900 | 18532 |
| Cặp CustomerID–InvoiceNo distinct | Chưa đo ở P2 | 18532 |
| Duplicate dư trên 8 cột chuẩn hóa | 5268 | 5192 |
| Tổng LineAmount hợp lệ GBP | Chưa áp dụng ở raw | 8911407.904000 |

Distinct sau cleaning tính trên mọi giao dịch mua hợp lệ, kể cả dòng trùng được giữ; một dòng không phải một hóa đơn. Distinct P2 bỏ ID thiếu, vẫn gồm hóa đơn hủy và dòng không hợp lệ. Duplicate raw P3 dùng quy tắc chuẩn hóa P3; JSON P2 vẫn giữ kết quả lịch sử nguyên bản.

**Đối soát: 541909 = 397884 + 144025.** Tỷ lệ giữ **73.422660%**, loại **26.577340%** (bảng hiển thị làm tròn; JSON lưu tỷ lệ đầy đủ). Thời gian giao dịch clean: `2010-12-01 08:26:00` → `2011-12-09 12:50:00`. Tổng tiền là giá trị mua hợp lệ **GBP**, không gọi là doanh thu ròng vì hóa đơn hủy/hoàn trả đã bị loại.

### Lý do loại trừ đầu tiên — loại trừ lẫn nhau

| Thứ tự | Lý do | Dòng bị loại |
| --- | --- | ---: |
| 1 | CSV lỗi cấu trúc (fail toàn run nếu không đối soát được) | 0 |
| 2 | CustomerID thiếu/rỗng hoặc sai biểu diễn | 135080 |
| 3 | InvoiceNo thiếu hoặc InvoiceDate thiếu/sai | 0 |
| 4 | Hóa đơn hủy C/c | 8905 |
| 5 | Quantity không hợp lệ/không nguyên/không dương | 0 |
| 6 | UnitPrice không hợp lệ/không dương | 40 |
| 7 | LineAmount null/tràn | 0 |

Tổng các lý do bằng rejected_count. Quantity/UnitPrice có số loại đầu tiên bằng 0 không có nghĩa raw không có lỗi; các dòng đó có thể đã được loại bởi CustomerID hoặc hủy hóa đơn.

### Điều kiện chẩn đoán độc lập — có thể chồng lấn

| Điều kiện | Số dòng raw |
| --- | ---: |
| csv_structure_invalid | 0 |
| customer_id_invalid | 135080 |
| invoice_or_date_invalid | 0 |
| cancelled_invoice | 9288 |
| quantity_invalid | 10624 |
| unit_price_invalid | 2517 |
| line_amount_invalid | 0 |

Không cộng cột này để suy ra rejected_count. Thiếu từng thuộc tính, schema trước/sau, duplicate groups/rows_in_groups/extra_rows nằm trong `data_quality.json`.

### Schema clean

| Thuộc tính | Kiểu |
| --- | --- |
| InvoiceNo | string |
| StockCode | string |
| Description | string |
| Quantity | long |
| InvoiceDate | timestamp |
| UnitPrice | decimal(20,6) |
| CustomerID | string |
| Country | string |
| LineAmount | decimal(38,6) |

## 4. Đọc lại Parquet và lưu thống kê

Parquet ghi HDFS bằng `errorifexists`, không coalesce clean về driver/một partition có chủ đích. Spark đọc lại và so tên/thứ tự/kiểu 9 cột (nullable metadata có thể được Parquet nới rộng), count, distinct khách/hóa đơn/cặp ID, khoảng thời gian và tổng tiền exact decimal. Kiểm số vi phạm clean bằng **0**, so nội dung đa tập `exceptAll` hai chiều: **PASS**. Count đọc lại **397884**, tổng **8911407.904000 GBP**. FSCK và listing thực lưu log, không dùng ảnh giả.

Quality JSON và bảng 7 lý do CSV được ghi **HDFS trước**, sau đó `hdfs dfs -get` trong NameNode và `docker compose cp` về host, không redirect dữ liệu nhị phân qua PowerShell. JSON HDFS được đối chiếu payload stdout. Raw được đọc lại sau ETL bằng HDFS user `spark`; SHA-256 vẫn khớp nguồn P2.

## 5. Kiểm thử và lỗi đã xử lý

- Regression host: 24 test được phát hiện, **17 pass**, 7 Spark case skip vì host không cài pyspark. Toàn bộ 7 case đó đã chạy trong container; bộ P3 container **9/9 pass**, không skip. Không gọi suite host là 24 case thực thi.
- P3 kiểm thử valid buy, CustomerID thiếu/sai/leading zero, invoice thiếu/C/c có tab, date thiếu/sai, Quantity âm/0/lẻ/sai/long overflow, giá âm/0/sai, scale/precision/overflow, Description thiếu, duplicate giữ, outlier dương giữ, nhiều điều kiện cùng lỗi, clean/raw rỗng, tổng tiền overflow, no-overwrite và readback Parquet.
- Fixture cuối **25 raw = 5 clean + 20 reject**, tổng **7.700000 GBP**, số null/tràn LineAmount độc lập **5** nhưng first reason này **1**. Expected đếm độc lập trong `tests/cleaning_fixture.py`; namespace `/bigdata/smoke/p3-20261208T032545-verified-fixture/`, gắn `synthetic_fixture`, không trộn UCI.
- Standalone/HDFS fixture PASS; chạy lại cùng output bị từ chối exit 1; source SHA sai bị từ chối exit 1 trước output. CSV sai header/thừa/thiếu trường/quote không đóng được kiểm bằng unit test strict parser và fail-safe; không bịa rejected count khi parser không phục hồi.
- Khi mở rộng fixture, expected duplicate raw ban đầu đếm thiếu nhóm InvoiceNo rỗng và tab-only sau chuẩn hóa: đúng là 3 dòng dư (2 dòng dư của nhóm giao dịch valid lặp 3 lần, cộng 1 của nhóm invoice thiếu). Giữ `fixture/expected.json` ban đầu và log verifier thất bại; expected sửa độc lập tại `fixture/expected-corrected.json`, verifier sau PASS. Không đổi output Spark để khớp expected sai.
- Lỗi test thật: Python image cần PYTHONPATH của Spark/py4j để chạy unittest trực tiếp; sau khi đặt biến cho đúng process, Spark tests được chạy đầy đủ. Bare `/tmp` ở unit test bị fs.defaultFS hiểu là HDFS và báo quyền; đổi **test** sang URI `file://`, không sửa quyền HDFS hoặc kiến trúc.
- Fresh review phát hiện bộ đếm LineAmount đã giới hạn vào operand dương nên bỏ sót null từ lỗi parse; thêm regression RED→GREEN. Phát hiện trim ASCII không xử lý tab/newline quanh ID/invoice; thêm regression RED→GREEN, chuẩn hóa whitespace Unicode và dùng regex full-string. Một lượt sửa, rồi chạy toàn suite, fixture standalone và UCI bằng run mới này. Không sửa log cũ để che lỗi.
- Run trước `p3-20261208T032545` và app `app-20261207203312-0010` được giữ nguyên, gồm log, quality, HDFS Parquet và source snapshot. Hai bản UCI cho cùng số dòng/tiền; bản cuối là căn cứ nghiệm thu. Review chỉ ra các giới hạn file lớn/concurrent writers/P4+, được ghi rõ ở mục 2.
- Có ResourceWarning socket từ PySpark/Python 3.8 trong unittest và cảnh báo native Hadoop/plan string bị rút gọn; log gốc giữ đủ. Suite exit 0 và full JSON không bị rút gọn, không thay thư viện/môi trường P1 chỉ để xóa warning.

## 6. Lệnh, tệp thay đổi và bundle

Lệnh tái lập chi tiết tại README mục P3. Các lệnh thực tế (argv, thời điểm, stdout/stderr, exit code) nằm trong [commands.jsonl](../outputs/p3-20261208T032545-verified/commands.jsonl); run đầu và RED ở `outputs/p3-20261208T032545/commands.jsonl` được giữ và đóng kèm bundle cuối.

```powershell
python -X utf8 -m unittest discover -s tests -v
powershell.exe -NoProfile -File scripts/verify_p2_inputs.ps1 -ConversionMetadata data/raw/conversion_metadata.json -UploadManifest outputs/p2-20261208T025322/verified-upload/upload/upload_manifest.json
```

Spark thực thi `jobs/02_clean_transactions.py` qua standalone, `--py-files /opt/project/jobs/cleaning.py`; input/count/hash/bytes nhận từ guard metadata P2, không hardcode số liệu cleaning. Run đầu tạo mới các parent clean và metrics; chỉ chown các thư mục mới cho `spark`, không đổi quyền dữ liệu cũ. Run cuối dùng lại parent đó, namespace output mới.

- Mã mới: `jobs/02_clean_transactions.py`, `jobs/cleaning.py`, `tests/test_cleaning.py`, `tests/cleaning_fixture.py`.
- Tài liệu: biên bản này, README, DATA_CONTRACT (cụ thể hóa chuẩn hóa/precision, không đổi chính sách), ARCHITECTURE, IMPLEMENTATION_PLAN, ACCEPTANCE_CRITERIA, RUBRIC_MAPPING, HANDOFF_WORD_PPT; ghi hash commit P2 vào biên bản P2.
- [Kết quả cuối](../outputs/p3-20261208T032545-verified/), [data_quality.json](../outputs/p3-20261208T032545-verified/data_quality.json), [CSV lý do](../outputs/p3-20261208T032545-verified/rejected_by_reason.csv), [manifest](../outputs/p3-20261208T032545-verified/manifest.json), [validation](../outputs/p3-20261208T032545-verified/validation.json), [ZIP P3](../outputs/p3-20261208T032545-verified-evidence.zip). Bundle chứa log/metadata/schema/metrics/source snapshot và bằng chứng lần đầu; không chứa raw UCI, volume hoặc clean Parquet lớn. SHA-256 ZIP lưu cạnh ZIP trong tệp `.sha256`.

## 7. Ảnh minh chứng thủ công và phần còn mở

Đã bổ sung đủ **5 ảnh P3 thực tế do người dùng chụp thủ công** ngày 08/12/2026 tại [report/screenshots/P3/](../report/screenshots/P3/). Đã nhận diện nội dung từng attachment trước khi đặt tên. Ảnh được sao chép nguyên byte, không crop, chỉnh sửa hoặc nén lại; giữ độ phân giải gốc của từng ảnh, kể cả ảnh Worker dài toàn trang. [Manifest ảnh](../report/screenshots/P3/manifest.json) ghi attachment nguồn, SHA-256, byte size, chiều rộng/cao và kiểm tra giải mã. Thời điểm chụp chính xác chưa được cung cấp nên để `null`, phân biệt với thời điểm ghi nhận.

| Ảnh / đường dẫn | Chú thích đề xuất cho Word/PPT |
| --- | --- |
| [P3_01_HDFS_Clean_Parquet.png](../report/screenshots/P3/P3_01_HDFS_Clean_Parquet.png) | Hình P3.1. HDFS Browse Directory tại `/bigdata/clean/transactions/p3-20261208T032545-verified/` hiển thị `_SUCCESS` và tệp Snappy Parquet do `spark` sở hữu. Số dòng, schema và tổng tiền được đối soát bằng JSON/log đọc lại, không suy ra chỉ từ sự tồn tại của tệp. |
| [P3_02_Spark_Master.png](../report/screenshots/P3/P3_02_Spark_Master.png) | Hình P3.2. Spark Master có một Worker ALIVE; ứng dụng UCI cuối `app-20261207204015-0014`, tên `P3CleanOnlineRetail`, ở trạng thái FINISHED. Danh sách còn các lần fixture/negative/lần đầu; dùng đúng app ID và log driver exit 0 để minh chứng lần nghiệm thu kỹ thuật. |
| [P3_03_Spark_Worker.png](../report/screenshots/P3/P3_03_Spark_Worker.png) | Hình P3.3. Spark Worker hiển thị Finished Executors, gồm executor của `app-20261207204015-0014` ở cuối ảnh. Trạng thái executor KILLED cần đối chiếu Master FINISHED, log driver exit 0 và readback PASS; không kết luận ứng dụng thất bại chỉ từ cột này. |
| [P3_04_Cleaning_Overview.png](../report/screenshots/P3/P3_04_Cleaning_Overview.png) | Hình P3.4. Terminal Overview hiển thị lại kết quả đã lưu của run P3 cuối: raw/clean/rejected, khách hàng, hóa đơn, cặp ID, tổng giá trị mua GBP, tỷ lệ giữ lại, schema clean, URI HDFS và checksum nguồn P2. |
| [P3_05_Rejection_Reconciliation.png](../report/screenshots/P3/P3_05_Rejection_Reconciliation.png) | Hình P3.5. Terminal Reconciliation hiển thị first reasons loại trừ lẫn nhau cạnh diagnostic counts chồng lấn, duplicate được giữ, phương trình số dòng, Parquet readback, schema, multiset equality, violation_count và kết quả kiểm thử từ JSON/log đã lưu. |

Hai ảnh Terminal **chỉ hiển thị lại dữ liệu đã lưu** từ `data_quality.json`, `validation.json`, `commands.jsonl` và log của run `p3-20261208T032545-verified`; không phải lần chạy Spark mới. Dùng ảnh cho phần ETL/cleaning và đối soát dữ liệu của Word/PPT; chưa phải kết quả RFM, phân khúc hoặc benchmark. Khi dàn trang giữ tỷ lệ ảnh; ảnh Worker toàn trang có thể đặt trong phụ lục để đọc đủ app ID, vẫn giữ file nguồn nguyên bản.

Tên người dùng nhập `P3_04_Cleaning_Overview\.png` được hiểu là dấu escape trước phần mở rộng; file lưu đúng tên PNG `P3_04_Cleaning_Overview.png`, không tạo thư mục con. Ảnh #1–#5 lần lượt tương ứng đúng thứ tự trong bảng.

Kiểm tra ảnh: cả 5 PNG được giải mã đầy đủ và SHA-256 bản lưu khớp attachment nguồn. Đối chiếu **503 tệp minh chứng có sẵn** trong `outputs/` và các ảnh P1/P2: không thay đổi. Snapshot hash và kết quả kiểm tra được lưu riêng ở [outputs/p3-ui-supplement-20261208/](../outputs/p3-ui-supplement-20261208/), gồm `preservation-before.json` và [verification.json](../outputs/p3-ui-supplement-20261208/verification.json).

Log, JSON, manifest thực nghiệm, source snapshot và ZIP P1/P2/P3 gốc **giữ nguyên**. Ảnh, manifest ảnh và tài liệu bổ sung nằm ngoài ZIP P3 gốc, không đóng gói lại hoặc sửa bằng chứng của lần chạy trước. Lượt bổ sung ảnh không chạy lại Spark và không thay đổi số liệu/kết luận kỹ thuật.

AC-04 xác nhận kỹ thuật bằng log/JSON/Parquet đọc lại thực. AC-01 vẫn mở; P4 chưa được thực hiện. Người dùng đã nghiệm thu P3 và cho phép commit riêng với message `feat: clean retail transactions using Spark and HDFS`; P3 đã commit riêng `d21ddce`, tiếp tục P4 trên cùng worktree, không push/merge hoặc sửa main.
