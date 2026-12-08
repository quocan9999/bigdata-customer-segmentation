# Biên bản P2 — thu thập và khảo sát UCI Online Retail

**Kết luận kỹ thuật: AC-03 đạt**, run `p2-20261208T025322`, ngày 08/12/2026. Dataset là **ứng viên đã được nhóm lựa chọn nhưng chưa có xác nhận giảng viên duyệt**; AC-01 vẫn chưa hoàn thành. Người dùng đã nghiệm thu P2 đạt AC-03 kỹ thuật và cho phép triển khai P3 ngày 08/12/2026; AC-01 vẫn mở. Chưa làm ETL, RFM, mô hình hay dashboard.

## 1. Chốt P1 và giới hạn phạm vi

- Commit P1: `942ffb4b3c5f8ffd04b9e57a39beeab34c2ff9c9`, message chính xác `feat: verify HDFS and Spark standalone environment`.
- Commit gồm 14 tệp: phần triển khai/tài liệu P1 cùng ảnh, manifest và cập nhật bàn giao được bổ sung sau đó; không chỉ 8 tệp của lượt đầu.
- Đã rà diff, kiểm tra index và bỏ các đường dẫn máy cá nhân không cần thiết khỏi biên bản trước commit. Không commit raw, log, ZIP, secrets; không push, merge, force push hoặc sửa checkout `main`.
- Tiếp tục trên worktree `codex/p1-environment-verification`, giữ nguyên Docker Compose, bind mount, image và Hadoop config đã xác minh. Không xóa volume/HDFS, không thay Spark bằng pandas.
- Toàn bộ 91 tệp của bộ minh chứng P1 và phần UI bổ sung được đối chiếu SHA-256 với bản chụp đầu P2, không đổi; xem `p1-preservation-before.json` và log validation. Bằng chứng gốc có thể vẫn chứa đường dẫn local của lần chạy, nhưng nằm ngoài Git và không bị sửa lại.

## 2. Nguồn, thu thập và chuyển định dạng

Nguồn chính thức: [UCI Online Retail](https://archive.ics.uci.edu/dataset/352/online+retail). Trích dẫn: Chen, D. (2015). *Online Retail [Dataset]*. UCI Machine Learning Repository. DOI [10.24432/C5BW33](https://doi.org/10.24432/C5BW33). Giấy phép UCI ghi CC BY 4.0. ZIP tải từ endpoint `https://archive.ics.uci.edu/static/public/352/online+retail.zip`; chỉ lấy member `Online Retail.xlsx`, không dùng nguồn mirror.

| Kiểm tra thực tế | Kết quả |
| --- | --- |
| File gốc / định dạng | `data/raw/Online Retail.xlsx`, Excel OOXML |
| Kích thước XLSX | 23715344 byte |
| Sheet | `Online Retail`; đúng 1 sheet |
| Số dòng Excel | 541910 gồm header, **541909 dòng dữ liệu** |
| Số thuộc tính | 8, đúng thứ tự DATA_CONTRACT |
| XLSX SHA-256 | `43465a06f2ccf7c8b5bd2892bc7defb52f97487934fe93b16ae4c3936424676d` |
| File CSV / encoding | `data/raw/online_retail.csv`, UTF-8, header, quote/escape chuẩn |
| Kích thước CSV | 47217062 byte |
| Số record CSV được parser đếm | **541909**, khớp Excel; không đếm dòng vật lý thay cho record CSV |
| CSV SHA-256 | `7615e19743f2c3e8e641375743c276dbb0ed64a70cf210464ce72c335db3d221` |
| Thư viện chuyển định dạng | openpyxl 3.1.5, read_only, không dùng pandas |

Chỉ chuyển biểu diễn: None thành trường trống; ID text giữ leading zero, ID numeric nguyên không có `.0`; số dùng `Decimal(str(cell.value))` để xuất fixed notation, không lượng tử hóa giá; datetime xuất `yyyy-MM-dd HH:mm:ss`. Không trim văn bản nguồn, lọc, impute, deduplicate hoặc bỏ outlier. Chuỗi ngày sai nếu có vẫn được giữ để Spark chẩn đoán. Công thức chưa được hỗ trợ sẽ báo lỗi thay vì thay bằng giá trị cache trống; datetime có subsecond bị từ chối để không cắt mất độ chính xác. Source chưa có thông tin timezone: UTC chỉ là quy ước phân tích, không khẳng định timezone ban đầu.

Metadata tái lập: `download_metadata.json`, `conversion_metadata.json`. Các số dòng trên được đo từ file tải thực tế, không dùng số UCI công bố để tạo kết quả. Các file raw/metadata nằm trong `data/raw/`, bị Git ignore.

## 3. HDFS và Spark chạy thật

- Raw URI: `hdfs://namenode:8020/bigdata/raw/online_retail/p2-20261208T025322/online_retail.csv`.
- Namespace mỗi run riêng dưới `/bigdata/raw/online_retail/`; `mkdir` không `-p` cho thư mục run và `put` không `-f`. Lần thử upload lại cùng namespace bị từ chối với `File exists`, exit 1.
- Kích thước HDFS: **47217062 byte**, khớp CSV nguồn.
- Đọc toàn file lại bằng HDFS user `spark` vào file tạm trong container; SHA-256: `7615e19743f2c3e8e641375743c276dbb0ed64a70cf210464ce72c335db3d221`. Sau negative collision, đọc lại lần nữa vẫn khớp. Không redirect dữ liệu nhị phân qua PowerShell.
- Spark **3.5.7**, standalone master `spark://spark-master:7077`, client mode, executor thật `app-20261207200105-0006/0` trên Worker P1. Driver log ghi RUNNING; Worker JSON có executor tương ứng. Driver 768 MiB, executor 2 GiB/2 cores; shuffle partitions=8; timezone UTC; ANSI off để đếm lỗi cast.
- Spark đọc CSV trực tiếp từ URI HDFS, schema 8 cột string, kiểm header theo vị trí/tên, FAILFAST, multiLine, quote/escape dấu nháy kép. Không inferSchema, không đọc CSV host thay thế.
- Raw count Spark: **541909**, bằng record CSV và Excel. JSON schema và sample tối đa 5 dòng nằm trong `exploration.json`. Typed view dùng Quantity long, UnitPrice decimal(20,6), InvoiceDate timestamp; chỉ phục vụ thống kê, không xuất clean data.
- Thống kê được ghi lên HDFS trước tại `hdfs://namenode:8020/bigdata/results/metrics/p2-20261208T025322/exploration`, rồi lấy về `hdfs-exploration/` bằng HDFS CLI + docker cp. JSON đọc lại từ HDFS khớp payload log; không overwrite output.
- FSCK raw namespace HEALTHY, không thiếu/corrupt block. Docker/HDFS/Spark vẫn giữ nguyên kiến trúc P1.

## 4. Thống kê raw thực tế, chưa áp dụng ETL

**Phạm vi:** toàn bộ raw, kể cả hóa đơn hủy, giá/số lượng không dương và dòng thiếu CustomerID. Các điều kiện bên dưới **có thể chồng lấn**, không được cộng để suy ra rejected_count. Số dòng bị loại: **0**.

### Thiếu dữ liệu

Missing = null hoặc chuỗi rỗng/toàn khoảng trắng trong view chẩn đoán; không sửa dữ liệu raw.

| Thuộc tính | Số dòng thiếu |
| --- | ---: |
| Country | 0 |
| CustomerID | 135.080 |
| Description | 1.454 |
| InvoiceDate | 0 |
| InvoiceNo | 0 |
| Quantity | 0 |
| StockCode | 0 |
| UnitPrice | 0 |

### Kiểu dữ liệu và điều kiện bất thường

| Điều kiện độc lập | Số dòng |
| --- | ---: |
| cancellation_rows | 9.288 |
| customer_id_invalid_nonmissing | 0 |
| invoice_date_parse_errors_nonmissing | 0 |
| quantity_invalid_or_nonpositive | 10.624 |
| quantity_nonpositive | 10.624 |
| quantity_parse_errors_nonmissing | 0 |
| unit_price_invalid_or_nonpositive | 2.517 |
| unit_price_nonpositive | 2.517 |
| unit_price_parse_errors_nonmissing | 0 |
| unit_price_precision_changed_at_scale_6 | 0 |

Quantity không nguyên hoặc vượt long được tính parse lỗi; số không dương được đếm riêng. UnitPrice cast decimal lỗi được đếm riêng với trường thiếu; phép đo scale_6 kiểm tra liệu cast có thay đổi giá trị so với decimal(38,18), không sửa CSV. Trong dataset thực không phát hiện lỗi parse/giảm precision theo các kiểm tra này. CSV xuất đã được kiểm 8 trường cho từng record trước upload; Spark FAILFAST không phải một bộ đếm toàn diện mọi dạng CSV hỏng bên ngoài nguồn đã xác minh.

### ID, duplicate và thời gian

- CustomerID phân biệt: **4372**; InvoiceNo phân biệt: **25900**. Cả hai đếm ID sau trim, loại null/blank khỏi phép đếm distinct; không lọc hủy hay điều kiện ETL.
- Duplicate trên 8 cột raw: **4879 nhóm**, **10147 dòng thuộc nhóm**, **5268 dòng dư** (`sum(group_count-1)`). View chuẩn hóa 8 cột cho cùng kết quả trong lần chạy này: trim text, canonical long/decimal/timestamp; chuỗi parse sai được giữ để tránh gom các lỗi khác nhau thành null. Không xóa dòng trùng.
- Thời gian raw parse được: **2010-12-01 08:26:00 → 2011-12-09 12:50:00**.

### Phân phối và outlier

Các thống kê sau dùng mọi giá trị parse được, kể cả âm/0. Quantile là xấp xỉ, relative error 0,001; IQR là dấu hiệu khảo sát, không phải chính sách loại bỏ.

| Biến | Min | Q1 / Median / Q3 | Max | Mean | Số dòng ngoài 1,5 IQR |
| --- | ---: | --- | ---: | ---: | ---: |
| Quantity | -80995 | 1 / 3 / 10 | 80995 | 9.552250 | 58619 |
| UnitPrice (GBP) | -11062.060000 | 1.25 / 2.08 / 4.13 | 38970.000000 | 4.6111136261 | 39627 |

Khoảng Quantity ±80995 và UnitPrice âm/cao là các điểm cần xem xét theo contract ở P3; không tự kết luận là sai hoặc loại khách hàng chi tiêu cao. P95/P99, stddev, ngưỡng IQR và mẫu tối đa 5 dòng có giá trị lớn nhất nằm trong JSON. Thời gian phân tích trước bước ghi output: 28.532 giây; chỉ là thời gian lần khảo sát này, không phải benchmark hay speedup.

## 5. Kiểm thử, lỗi và cách xử lý

- 15 unit tests: 11 kiểm thử thu thập/chuyển đổi (file/ZIP sai định dạng, member thiếu, header sai/thừa cột, formula/subsecond, không overwrite, giữ blank/duplicate/ID/tiền/quote/newline) và 4 kiểm thử provenance trước submit. Các log RED và GREEN được lưu riêng; toàn suite cuối PASS 15/15.
- Fixture tích hợp 8 dòng được gắn `synthetic_fixture`, tách ở `/bigdata/smoke/p2-20261208T025322-fixture/`, không trộn raw nghiên cứu. Expected được đếm độc lập: 5 CustomerID, 6 InvoiceNo, 1 hủy, 5 Quantity invalid/nonpositive, 5 UnitPrice invalid/nonpositive, 1 lỗi ngày, 1 dòng trùng dư. Kết quả Spark khớp; helper tái lập `tests/exploration_fixture.py` tạo đúng byte của CSV đã thử.
- Upload trùng run: expected exit 1, dữ liệu cũ được giữ. Không xóa HDFS để ép pass.
- Lỗi thật lần đầu: Windows PowerShell 5.1 chọn Utility module không phù hợp do PSModulePath kế thừa từ PowerShell 7, nên thiếu Get-FileHash. Đã chẩn đoán rồi import module Utility từ chính PSHOME trong process Windows PowerShell; không đổi cấu hình máy. Lần upload sau thành công.
- Lỗi thật trên fixture Spark: list xác suất approxQuantile trộn Python int/float gây ClassCastException Integer→Double. Đã đổi đầu mút thành 0.0/1.0, chạy lại fixture PASS trước dữ liệu thật. Giữ log lần lỗi và lần thành công, không sửa log cũ.
- Rà soát độc lập phát hiện hướng dẫn replay ban đầu có thể truyền checksum conversion cũ khi CSV bị thay cùng số dòng. Đã bổ sung `scripts/verify_p2_inputs.ps1`: so sánh cả hash/byte size của conversion, upload và HDFS readback trước submit, dùng URI/hash đã xác minh. 4 regression cases đi RED→GREEN, gồm CSV thay đổi cùng số dòng và HDFS readback khác; guard cũng PASS trên metadata thật. Lần chạy chính vốn đã đối soát đúng trong validator, không sửa số liệu hay chạy lại để che lỗi.
- Warning Spark về plan string bị rút gọn không làm mất bảng kết quả; full JSON/schema/metrics đã được lưu và đối soát.

## 6. Lệnh, tệp và minh chứng

[Thư mục kết quả](../outputs/p2-20261208T025322/) chứa `commands.jsonl`, `logs/`, `verified-upload/upload/commands.jsonl`, metadata/hash, schema/sample/thống kê trong `exploration.json`, output JSON lấy lại từ HDFS, fixture và validation. Các command record có argv, thời gian và exit code thực. [ZIP minh chứng P2](../outputs/p2-20261208T025322-evidence.zip) đóng gói riêng, không thay ZIP P1 và không chứa dataset raw lớn.

Các lệnh chính đã chạy:

```powershell
python -X utf8 -m unittest discover -s tests -v
python -X utf8 scripts/download_dataset.py
python -X utf8 scripts/prepare_dataset.py
powershell.exe -NoProfile -File scripts/upload_hdfs.ps1 -CsvPath data/raw/online_retail.csv -RunId p2-20261208T025322 -EvidenceDir outputs/p2-20261208T025322/verified-upload
```

Lệnh Spark thực tế (expected-rows và sha lấy từ metadata đã đo, không dùng số công bố để tạo dữ liệu):

```powershell
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.memory=768m --conf spark.executor.memory=2g --conf spark.executor.cores=2 --conf spark.cores.max=2 /opt/project/jobs/01_explore_data.py --input-uri hdfs://namenode:8020/bigdata/raw/online_retail/p2-20261208T025322/online_retail.csv --run-id p2-20261208T025322 --expected-rows 541909 --source-sha256 7615e19743f2c3e8e641375743c276dbb0ed64a70cf210464ce72c335db3d221
```

Không chạy lại cùng namespace/output để mong pass. Muốn chạy lại: giữ raw đã xác minh hoặc tải lại vào thư mục mới, dùng run_id mới và theo README. Script không tự overwrite raw/CSV/HDFS.

Tệp triển khai: `scripts/download_dataset.py`, `scripts/prepare_dataset.py`, `scripts/upload_hdfs.ps1`, helper `scripts/dataset_common.py`, guard `scripts/verify_p2_inputs.ps1`, `requirements-preparation.txt`, `jobs/01_explore_data.py`, ba file unit test và `tests/exploration_fixture.py`. Tài liệu cập nhật: README, IMPLEMENTATION_PLAN, ACCEPTANCE_CRITERIA, RUBRIC_MAPPING, ARCHITECTURE, HANDOFF và biên bản này. P2 đã được người dùng nghiệm thu và commit riêng `c4c8df0` theo yêu cầu; P1 `942ffb4` giữ nguyên.

Rà soát độc lập đã đối chiếu JSON HDFS với log, schema, executor và checksum; finding replay đã được sửa và kiểm chứng bằng regression suite, câu trạng thái README cũ cũng đã được đồng bộ. Reviewer không chạy lại Spark hoặc đánh giá P3; trạng thái live và ZIP được coding agent kiểm tra riêng trước bàn giao.

### 6.1. Bổ sung 5 ảnh thực tế do người dùng chụp thủ công

Ngày 08/12/2026 đã bổ sung đủ 5 ảnh tại [report/screenshots/P2](../report/screenshots/P2/). Ảnh được sao chép nguyên byte, không chỉnh sửa, crop, nén lại hoặc giảm chất lượng. [Manifest ảnh](../report/screenshots/P2/manifest.json) ghi attachment nguồn, SHA-256, kích thước byte và độ phân giải; thời điểm chụp chính xác không được cung cấp nên để `null`, phân biệt với thời điểm ghi nhận.

| Ảnh / đường dẫn | Chú thích dùng cho Word/PPT |
| --- | --- |
| [P2_01_HDFS_Raw_Dataset.png](../report/screenshots/P2/P2_01_HDFS_Raw_Dataset.png) | Hình P2.1. HDFS Browse Directory hiển thị `online_retail.csv` trong `/bigdata/raw/online_retail/p2-20261208T025322/`, cùng quyền, owner, kích thước và replication. Đối soát byte/SHA-256 chính xác nằm trong metadata/log gốc. |
| [P2_02_Spark_Master.png](../report/screenshots/P2/P2_02_Spark_Master.png) | Hình P2.2. Spark Master có 1 Worker ALIVE; ứng dụng khảo sát `app-20261207200105-0006` (`P2ExploreOnlineRetail`) ở trạng thái FINISHED trong danh sách Completed Applications. |
| [P2_03_Spark_Worker.png](../report/screenshots/P2/P2_03_Spark_Worker.png) | Hình P2.3. Spark Worker hiển thị Finished Executors, gồm executor của ứng dụng P2 `app-20261207200105-0006`. Cột executor ghi KILLED; đối chiếu Master FINISHED và log driver exit 0 gốc khi trình bày kết quả, không suy ra ứng dụng thất bại chỉ từ trạng thái executor. |
| [P2_04_Data_Exploration.png](../report/screenshots/P2/P2_04_Data_Exploration.png) | Hình P2.4. Terminal hiển thị lại `exploration.json` của run P2 gốc: tổng số dòng, khách hàng/hóa đơn phân biệt, phạm vi đếm, schema raw/typed, dữ liệu thiếu, thời gian, URI HDFS và checksum CSV. |
| [P2_05_Data_Diagnostics.png](../report/screenshots/P2/P2_05_Data_Diagnostics.png) | Hình P2.5. Terminal hiển thị lại chẩn đoán từ JSON đã lưu: hủy hóa đơn, Quantity/UnitPrice không hợp lệ hoặc không dương, lỗi parse, duplicate trên 8 cột, phân phối và outlier IQR; các điều kiện có thể chồng lấn, chưa loại dòng. |

Ảnh attachment #4 được nhận diện là Diagnostics nên lưu thành `P2_05_Data_Diagnostics.png`; attachment #5 là tổng quan nên lưu thành `P2_04_Data_Exploration.png`. Hai ảnh Terminal là minh chứng hiển thị lại kết quả đã lưu, **không phải lần thực thi Spark mới**. Dùng các ảnh cho phần dataset/HDFS/Spark/khảo sát raw của Word/PPT, không trình bày thành kết quả cleaning, RFM hoặc phân cụm.

Kiểm tra: cả 5 PNG được giải mã đầy đủ, kích thước 1920×1032; hash bản lưu khớp attachment gốc. Đối chiếu 197 tệp đã có trong `outputs/` và ảnh P1: không thay đổi. Bản kiểm tra riêng tại [outputs/p2-ui-supplement-20261208/verification.json](../outputs/p2-ui-supplement-20261208/verification.json), cùng snapshot hash `preservation-before.json`. Log, ZIP và snapshot thực nghiệm P1/P2 gốc giữ nguyên; các ảnh này bổ sung ngoài ZIP P2 gốc, không sửa hoặc đóng gói lại ZIP đó. Lượt bổ sung ảnh không chạy lại P2, không commit/push và không triển khai P3; không thay đổi trạng thái AC-01 hay ghi nhận nghiệm thu P2 thay người dùng.

## 7. Điều kiện còn mở và bước tiếp theo

- **Giảng viên chưa duyệt dataset**. AC-03 chỉ xác nhận nguồn/đối soát kỹ thuật; không suy ra AC-01 đạt. Còn cần xác nhận lịch và phân công nhóm.
- Chưa làm P3/ETL, chưa tính RFM, chưa chọn K hoặc huấn luyện mô hình, chưa có dashboard. Các số ở đây là raw, không được ghi thành số khách sau cleaning hoặc kết quả phân khúc.
- Đã có đủ 5 ảnh minh chứng P2 riêng do người dùng chụp thủ công; xem bảng chú thích ở mục 6.1. Log/JSON gốc vẫn là nguồn đối soát số liệu; ảnh Terminal chỉ hiển thị lại kết quả đã lưu.
- Một DataNode/Worker, replication=1 không có HA; đọc multiLine CSV một file có giới hạn phân chia ở bước parse. Không suy diễn benchmark đa máy.
- Giá trị numeric CSV phản ánh giá trị openpyxl đọc được từ ô Excel, không khôi phục chữ số đã bị Excel làm tròn trước đó. Không có thêm phép lượng tử hóa khi chuyển định dạng.

**Chốt P2 ngày 08/12/2026:** người dùng đã review biên bản, mã nguồn snapshot, log, JSON và ZIP, xác nhận nghiệm thu AC-03 kỹ thuật, cho phép P3. AC-01 vẫn mở. Commit P2 riêng theo yêu cầu; giữ nguyên mọi minh chứng P1/P2, không push/merge hoặc sửa checkout main.
