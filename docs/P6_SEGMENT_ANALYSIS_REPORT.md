# Biên bản P6 — Segment Analysis, Marketing Strategy & Export

Ngày ghi nhận 08/12/2026 (Asia/Saigon). **AC-08/AC-09 đã được người dùng nghiệm thu ngày 08/12/2026. P6 chưa commit/push; dừng trước P7. AC-01 vẫn mở.**

## 1. Chốt P5 và phạm vi

Người dùng đã nghiệm thu AC-06/07, AC-A1 và phần nhiều seed AC-A3. Commit P5 riêng `6b8a91b2a6f28ec27708ace780d82dc460824cfd`, message `feat: train evaluate and compare customer clustering models`, 28 file hợp lệ gồm 7 ảnh nguyên bản. Kiểm tra trước commit: host60 test/35 pass/25 skip; P5 container16/15 pass/1 skip lịch sử. Không stage outputs/raw/log/ZIP/cache/secrets. Index hiện rỗng; main không đổi.

Run P6 chính thức: `p6-20261208T101115-verified`. Phân tích app `app-20261208032127-0031`; export app `app-20261208032223-0032`. Fixture tách riêng `app-20261208032758-0033`. Không huấn luyện lại, đổi nhãn hay đổi RFM. Các job nghiên cứu P6 có 0 lời gọi fit; fixture không nằm trong bundle nghiên cứu.

## 2. Ghim nguồn và chuỗi provenance

| Phase | Source run | SHA-256 manifest lịch sử |
| --- | --- | --- |
| P2 | p2-20261208T025322 | `a0d9ec260670a8dc7fa896ee50c3779d849caff573517ba358f27568f6f79fad` |
| P3 | p3-20261208T032545-verified | `21b80ee4804cff1cb386011c7a2fd8f40bc923b794e45ea0c7c4d560c0bf3aee` |
| P4 | p4-20261208T064604 | `83b87fe4163bb80e0190355c6d64381981e51d222c9bc5b15e9b437796cfef62` |
| P5 | p5-20261208T073837 | `8611a047d7a36330d2b2222fef03fb64057c74968193067695ac07bd38c92ef0` |

P5 prediction CSV được ghim SHA-256 `c7161294f63c57b107215fbe5dac27e573a9db4863436fae5a68b463bbcf90b2`. Đọc Parquet từ `hdfs://namenode:8020/bigdata/results/customer_segments/p5-20261208T073837`, kiểm `_SUCCESS`, FSCK HEALTHY, path/byte/block generation so với FSCK P5, SHA-256 từng part trước/sau, đối chiếu đủ 7 cột tất cả khách với CSV đã xác thực. Đối chiếu tiếp 6 cột RFM với P4 bằng verifier stdlib. Manifest P4/P3 được xác thực bằng hash nằm trong manifest phase trước; manifest bundle P2 được ghim độc lập theo bộ minh chứng P2 đã nghiệm thu. Không chọn file mới nhất hoặc tin run_id tự khai.

Raw CSV SHA `7615e19743f2c3e8e641375743c276dbb0ed64a70cf210464ce72c335db3d221` xuyên suốt P2–P6; P2 XLSX SHA là định danh khác, không dùng thay CSV SHA. Dataset `research_candidate`, giảng viên `pending`. Manifest và metadata lịch sử được giữ nguyên byte, kể cả trạng thái chưa commit trong thời điểm lịch sử.

## 3. Hồ sơ thực tế và tên phân khúc

| Cụm | Tên | Khách | Tỷ trọng khách | MonetaryTotal GBP | Tỷ trọng giá trị | Median R/F/M |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| 0 | Khách hàng thường xuyên | 1164 | 26.8326% | 2094501.723000 | 23.5036% | 55 / 4 / 1344.78 |
| 1 | Khách hàng VIP | 724 | 16.6897% | 5800344.580000 | 65.0890% | 9 / 10 / 3722.42 |
| 2 | Khách hàng tiềm năng | 868 | 20.0092% | 463474.590000 | 5.2009% | 19 / 2 / 457.50 |
| 3 | Khách hàng ít hoạt động | 1582 | 36.4684% | 553087.011000 | 6.2065% | 180 / 1 / 299.34 |

| Cụm | R mean / median (ngày) | F mean / median (hóa đơn/khách) | M mean / median (GBP/khách) |
| --- | ---: | ---: | ---: |
| 0 | 70.352234 / 55 | 4.118557 / 4 | 1799.400106 / 1344.78 |
| 1 | 12.582873 / 9 | 13.616022 / 10 | 8011.525663 / 3722.42 |
| 2 | 20.194700 / 19 | 2.057604 / 2 | 533.956901 / 457.50 |
| 3 | 186.575853 / 180 | 1.323641 / 1 | 349.612523 / 299.34 |

Tổng khách `4338`, Frequency `18532`, Monetary `8911407.904000` GBP. CustomerShare sum=`1.0`, MonetaryShare sum=`1.0`. Kích thước và 12 median tính lại khớp P5, mean nằm trong tolerance double; mỗi khách một nhãn, 0 vi phạm. R=ngày kể từ mua gần nhất; F=distinct hóa đơn/khách; M=tổng giá trị mua hợp lệ. AnalysisDate `2011-12-10`, kỳ giao dịch `2010-12-01 08:26:00` đến `2011-12-09 12:50:00` (UTC là quy ước phân tích).

Tên chỉ được gắn sau khi kiểm tra thứ tự median thực: C1 có R thấp nhất và F/M cao nhất; C3 R cao nhất/F thấp nhất; C0 mua nhiều hơn C2 nhưng kém gần đây; C2 gần đây hơn C0 nhưng F/M thấp hơn. Mapping được ràng buộc đúng P5 manifest/model, không áp dụng tự động cho model khác vì Cluster ID tùy ý.

VIP chiếm `16.6897%` khách nhưng `65.0890%` giá trị mua; Monetary mean gấp `3.8999` mức chung. Đây là dấu hiệu tập trung giá trị lịch sử để ưu tiên kiểm tra nhu cầu/chăm sóc, chưa chứng minh lợi nhuận hay hiệu quả chiến dịch. C3 lớn nhất về khách nhưng giá trị nhỏ; không đồng nghĩa xác nhận churn. C2 là giả thuyết phát triển quan hệ, không khẳng định là khách mới hoặc chắc mua lại. Mean Monetary lớn hơn median ở mọi nhóm: không để một số khách lớn che khuất khách điển hình.

## 4. Chiến lược và KPI có căn cứ

| Nhóm | Căn cứ và khác biệt | Hành động đề xuất | KPI đề xuất, chưa đo | Hạn chế |
| --- | --- | --- | --- | --- |
| Khách hàng thường xuyên | 1164 customers (26.8326%); median R=55.0 days, F=4.0 distinct invoices, M=1344.78 GBP; valid purchase value=2094501.723000 GBP (23.5036%); source=p5-20261208T073837, model=kmeans-log_standard-k4-s42 | Thử nghiệm gợi ý mua bổ sung theo lịch sử giỏ hàng và nhắc mua theo chu kỳ từng khách; chia nhóm đối chứng trước khi gửi. | Đề xuất: tỷ lệ mua lại 60 ngày = khách có mua mới / khách đủ cửa sổ theo dõi; so sánh chênh lệch với nhóm đối chứng. | Thường xuyên là tên tương đối theo Frequency trong kỳ; không chứng minh lịch mua đều. Chưa có đo chiến dịch, lợi nhuận hoặc sở thích hiện tại. |
| Khách hàng VIP | 724 customers (16.6897%); median R=9.0 days, F=10.0 distinct invoices, M=3722.42 GBP; valid purchase value=5800344.580000 GBP (65.0890%); source=p5-20261208T073837, model=kmeans-log_standard-k4-s42 | Ưu tiên hỗ trợ và kiểm tra nhu cầu đặt hàng lớn; thử quyền lợi dịch vụ hoặc tiếp cận riêng, kiểm soát chi phí và nhóm đối chứng. | Đề xuất: tỷ lệ duy trì mua 60 ngày; giá trị mua hợp lệ tăng thêm so với đối chứng; chi phí chăm sóc/khách. Chỉ đo khi có dữ liệu tương lai. | VIP theo RFM quá khứ, không phải lợi nhuận hay giá trị vòng đời; có thể gồm khách bán buôn. Rủi ro tập trung và duplicate giữ lại có thể ảnh hưởng tỷ trọng. |
| Khách hàng tiềm năng | 868 customers (20.0092%); median R=19.0 days, F=2.0 distinct invoices, M=457.5 GBP; valid purchase value=463474.590000 GBP (5.2009%); source=p5-20261208T073837, model=kmeans-log_standard-k4-s42 | Thử chuỗi hướng dẫn sau mua và gợi ý sản phẩm bổ sung cho khách gần đây nhưng ít hóa đơn; ưu đãi nhỏ có đối chứng và giới hạn ngân sách. | Đề xuất: tỷ lệ phát sinh hóa đơn tiếp theo trong 30/60 ngày; số hóa đơn tăng thêm/khách so với đối chứng; chi phí cho một lần mua tăng thêm. | Tiềm năng là giả thuyết hành động từ Recency thấp và Frequency/Monetary thấp hơn VIP; không dự đoán chắc khả năng mua lại hoặc khách mới vì thiếu ngày bắt đầu quan hệ. |
| Khách hàng ít hoạt động | 1582 customers (36.4684%); median R=180.0 days, F=1.0 distinct invoices, M=299.34 GBP; valid purchase value=553087.011000 GBP (6.2065%); source=p5-20261208T073837, model=kmeans-log_standard-k4-s42 | Thử khảo sát nhu cầu và chiến dịch tái tương tác giới hạn tần suất; dùng nhóm đối chứng, tôn trọng lựa chọn liên hệ và kiểm tra khả năng tiếp cận. | Đề xuất: tỷ lệ tái mua 60 ngày = người có mua mới / người đủ cửa sổ theo dõi; mức tăng so đối chứng; tỷ lệ từ chối liên hệ và chi phí/khách tái mua. | Recency cao chỉ phản ánh kỳ quan sát, không xác nhận churn hay nguyên nhân ngừng mua; có thể do mùa vụ. Chưa có dữ liệu liên hệ hoặc hiệu quả thực tế. |

Tất cả hành động là đề xuất thử nghiệm học thuật. Chưa gửi thông điệp, chưa triển khai chiến dịch, chưa đo KPI/nhân quả. Khi thực nghiệm tương lai cần xác định cửa sổ theo dõi đủ dài, mẫu đủ điều kiện và nhóm đối chứng. Dữ liệu 2010–2011 không tự suy thành hành vi hiện tại; thiếu lịch sử đầy đủ, lợi nhuận, vòng đời và sự đồng ý liên hệ. Duplicate giữ nguyên theo P3 nên có nguy cơ overcount; chưa có phân tích độ nhạy duplicate/outlier.

## 5. Spark, HDFS và phương pháp thống kê

`06_analyze_segments.py` đọc prediction Parquet HDFS qua master `spark://spark-master:7077`, schema rõ ràng. GroupBy tạo đúng 11 trường contract; MonetaryTotal decimal(38,6), CustomerShare/MonetaryShare double. Mean descriptive double; median `percentile_approx(..., 0.5, 10000)` có sai số hạng xấp xỉ 1/10000, verifier kiểm rank thực với tolerance max(1,ceil(n/10000)). Không dùng tolerance tiền để chấp nhận median tùy tiện. Chỉ collect 4 profile/strategy; full customer CSV giới hạn 10.000 và dataset thực tế nhỏ đã được kiểm chứng. Không collect raw/clean, không pandas thay Spark.

HDFS mới:
- Profiles Parquet: `hdfs://namenode:8020/bigdata/results/segment_profiles/p6-20261208T101115-verified`.
- Strategies Parquet: `hdfs://namenode:8020/bigdata/results/segment_strategies/p6-20261208T101115-verified`.
- Metrics: `hdfs://namenode:8020/bigdata/results/metrics/p6-20261208T101115-verified/`.
- Dashboard bundle: `hdfs://namenode:8020/bigdata/results/exports/p6-20261208T101115-verified/bundle`.

Analyze/export có claim atomic riêng, exclusive create, mode errorifexists; không xóa claim hoặc dữ liệu cũ. Parquet đọc lại schema và multiset profile/strategy PASS. Prediction trước/sau không đổi SHA/path/block, models P5 FSCK identity không đổi; FSCK profiles/strategies/bundle/predictions/models HEALTHY. Lệnh listing/FSCK trong logs36/37.

## 6. Bundle P6 hoàn chỉnh cho P7

[Manifest bundle](../outputs/p6-20261208T101115-verified/dashboard_bundle/manifest.json), SHA-256 `d4ebdedf2d6286544534f446d73cd8245e3eaee8a1f26fdabf53421bfdf8946b`, `36` tệp được liệt kê + manifest. Có đủ manifest, data_quality, rfm_summary, model_metrics, customer_segments, segment_profiles, segment_strategies; bổ sung selection/stability/exploration/validation/mapping và provenance nhỏ xác thực P2–P5. Mỗi file có bytes/hash/rows khi CSV/provenance. Source run khác nhau có chủ đích theo một chuỗi đã xác minh. P6 source trỏ SHA analysis, không tự hash manifest gây vòng lặp.

Spark ghi bảng lên HDFS trước. `07_export_results.py` tạo candidate `validating`, đọc lại HDFS sang thư mục tạm bounded và chạy verifier stdlib. Chỉ sau gate PASS mới exclusive-create final manifest `complete` và `_SUCCESS`. Host export từng file và kiểm SHA; manifest host được ghi sau cùng, verifier chạy lại không Spark. Verifier dùng ValueError, vẫn hoạt động với `python -O`; kiểm hash/schema/model/source/fixture/full7cột/RFM/per-profile tiền/mean/median/share/mapping/validation. File nguồn inherited được đối chiếu byte với lịch sử, không sửa run_id cũ cho giống P6.

Bundle host ở [dashboard_bundle/](../outputs/p6-20261208T101115-verified/dashboard_bundle/); [kết quả gate host](../outputs/p6-20261208T101115-verified/export-validation.json). P7 có thể đọc bundle cùng các helper stdlib từ source snapshot, không cần chạy Spark hoặc fit model. HDFS `_SUCCESS` không cần khi đọc bản host đã đóng gói, vì manifest complete và toàn bộ checksums là gate offline.

## 7. Kiểm thử và tài nguyên

| Suite | Discovered | Passed | Skipped | Exit |
| --- | ---: | ---: | ---: | ---: |
| 28-post-review-host | 72 | 43 | 29 | 0 |
| 32-test-p3 | 9 | 9 | 0 | 0 |
| 32-test-p4 | 12 | 12 | 0 | 0 |
| 32-test-p5 | 16 | 15 | 1 | 0 |
| 39-test-p6-final | 12 | 9 | 3 | 0 |

Host skip29 là các ca Spark đã được chạy trong container (7 cleaning,7 RFM,11 clustering,4 segments). Container P5 có 1 ca cần bundle lịch sử host; P6 có 3 ca cần nguồn/bundle lịch sử host, đã chạy PASS ở host. Không coi skip là pass. Host gồm 21 trường hợp phá bundle (missing/hash/schema/model/source/fixture/share/money/Cluster/strategy/evidence/validation/count/passed/mapping/saved-tables/commit/descriptors/rows) trên bản sao tạm; cả positive bundle gate và negative guard đều chạy thật. Kiểm transfer sai hash/semantic không công bố file hoặc manifest; partial recovery giữ byte/mtime, hai invocation có log khác nhau. Fixture standalone xác minh exact decimal `1.300006` chỉ trên 3 khách synthetic, readback và repeated claim bị chặn. Không trộn các số này vào kết quả nghiên cứu.

Existing claim của run nghiên cứu bị từ chối exit1 như kỳ vọng; không ghi đè output. Chi tiết [evidence_validation.json](../outputs/p6-20261208T101115-verified/evidence_validation.json), lệnh thực tế [commands.jsonl](../outputs/p6-20261208T101115-verified/commands.jsonl). Bộ hồi quy chỉ fit các model fixture nhỏ của unit P5; không fit lại model nghiên cứu.

Đã chạy export-only thực tế hai lần vào cùng đích, lần sau dùng runner đã sửa log/staging. Cả `37` file bundle giữ nguyên SHA và mtime qua hai lần; [recovery_verification.json](../outputs/p6-20261208T101115-verified/recovery_verification.json). Không spark-submit trong nhánh recovery; publication/error/resume cũng được kiểm bằng fault injection trên staging.

Đo Docker stats định kỳ, job Spark tuần tự, driver768m/executor2g/2cores/shuffle8. Master peak đo được `78.36%` (`1.53GiB / 1.953GiB`), Worker `31.71%`. CPU/RAM là mẫu định kỳ, có thể bỏ lỡ đỉnh tức thời; không gọi đây là benchmark. Dữ liệu cache được unpersist ở finally. NumPy1.24.4/SciPy1.10.1 vẫn ở `/tmp/bigdata-ml-py38`, mất khi recreate; P8 cần xử lý khả năng tái lập và độ nhạy maxIter=30, không sửa kết quả P5 ở P6.

## 8. Lỗi thực tế và cách xử lý

Lần unit đầu lỗi đường dẫn config ở `/config` khi test copy vào /tmp; chuyển fixture config sang /tmp có quyền ghi, chạy lại PASS. Lần tích hợp `p6-20261208T101115`, app `app-20261208032010-0030`, lỗi quyền tạo metrics trước khi snapshot dữ liệu. Runner tạo/chown duy nhất thư mục metrics/export của run mới; không đổi parent hoặc namespace cũ. Lần thành công dùng `p6-20261208T101115-verified`; log lỗi/claim/đầu ra trước vẫn được bảo toàn ở prior_attempt trong ZIP. Không có thao tác xóa HDFS/volume.

Kiểm thử phá nội dung sau tích hợp phát hiện verifier ban đầu chưa đối chiếu con số trong Evidence và total_frequency tự khai trong validation. Đã ghi RED cho cả hai, bổ sung đối chiếu từ CSV/profile thực, chạy GREEN và toàn suite host; verifier còn chạy PASS dưới `python -O`. Bản verifier đã dùng khi export được lưu riêng ở execution_source_before_guard; source_snapshot là bản chốt nghiêm ngặt hơn. Chỉ tăng guard kiểm chứng, không tính lại Spark, đổi model, sửa CSV/JSON/manifest HDFS hoặc thay bằng chứng lần chạy.

Một reviewer độc lập rà soát duy nhất đã tìm 4 vấn đề Important: công bố host trước gate, tên log cố định cản trở recovery lặp lại, thiếu liên kết mapping/bảng saved/passed, và nhầm HEAD hiện tại thành P5 commit ở lần chạy tương lai. Đã thực hiện một lượt sửa RED→GREEN: tải vào staging/verify trước khi atomic no-overwrite publish, log/stats theo invocation UUID, đối chiếu analysis với CSV/mapping, ghim P5 commit độc lập và tách execution_checkout cho lần chạy sau. Kiểm descriptor provenance và rows CSV cũng được tăng vì ảnh hưởng khả năng export mới. Không sửa manifest bundle lịch sử P6 đã thành công (đã có đúng P5 commit), không fit hoặc chạy lại hai job nghiên cứu. Snapshot final là bản đã tăng guard, khác producer ban đầu ở phần kiểm chứng/metadata tương lai; kết quả bảng không đổi.

## 9. File thay đổi và lệnh tái lập

Source mới: `jobs/06_analyze_segments.py`, `jobs/07_export_results.py`, `jobs/segments.py`, `scripts/run_segments.py`, `scripts/verify_dashboard_bundle.py`, `scripts/plot_segments.py`, `config/segment_strategies_p5.json`, `tests/test_segments.py`, `tests/segments_fixture.py`. Tài liệu: biên bản này, README, IMPLEMENTATION_PLAN, ACCEPTANCE_CRITERIA, RUBRIC_MAPPING, ARCHITECTURE, DATA_CONTRACT và HANDOFF_WORD_PPT. Không sửa mã P1–P5/Compose.

```powershell
python -X utf8 scripts/run_segments.py --run-id p6-20261208T101115-verified
python -X utf8 scripts/verify_dashboard_bundle.py --bundle outputs/p6-20261208T101115-verified/dashboard_bundle
python -X utf8 scripts/plot_segments.py --bundle outputs/p6-20261208T101115-verified/dashboard_bundle --out outputs/p6-20261208T101115-verified/charts
python -X utf8 -m unittest discover -s tests -v
```

Các lệnh trên là lệnh đã chạy. Không chạy lại cùng run/chart folder: output có guard và phải giữ lại; lần tính mới cần run_id mới. Muốn khôi phục export host, dùng `scripts/run_segments.py --run-id p6-20261208T101115-verified --export-only --export-dir outputs/<new-recovery-dir>`; không spark-submit/fit/claim, giữ bytes+mtime của file hợp lệ, fail khi nội dung khác. Toàn bộ argv/exit chi tiết nằm trong commands.jsonl; các cặp lệnh spark-submit app31/app32 trong record15/16. ZIP chứa source_snapshot, metadata, log, schema, bảng, biểu đồ và cả log lỗi, không chứa raw/model cache.

## 10. Biểu đồ và ảnh chụp thủ công cho Word/PPT

- [P6_01_Customer_Count_Share.png](../outputs/p6-20261208T101115-verified/charts/P6_01_Customer_Count_Share.png): Hình P6.1. Số lượng và tỷ trọng khách theo Cluster ID; tổng từ bundle đã đối soát.
- [P6_02_Valid_Purchase_Value_Share.png](../outputs/p6-20261208T101115-verified/charts/P6_02_Valid_Purchase_Value_Share.png): Hình P6.2. Tỷ trọng và tổng giá trị mua hợp lệ, không phải doanh thu ròng; nhãn làm tròn hai số lẻ.
- [P6_03_RFM_Mean_Median.png](../outputs/p6-20261208T101115-verified/charts/P6_03_RFM_Mean_Median.png): Hình P6.3. Mean double và median Spark percentile_approx accuracy=10000; ba trục độc lập, không so trực tiếp đơn vị R/F/M.
- [P6_04_Customer_RFM_Pairs.png](../outputs/p6-20261208T101115-verified/charts/P6_04_Customer_RFM_Pairs.png): Hình P6.4. Tất cả khách trong CSV, không lấy mẫu/bỏ outlier; trục log10 chỉ để hiển thị, không fit lại hoặc đổi RFM.

Bốn PNG thực nghiệm giữ nguyên. Đã bổ sung đủ sáu ảnh thủ công tại [report/screenshots/P6/](../report/screenshots/P6/); bảng caption/ID/kích thước ở mục 13. Không sửa/cắt ảnh, không tái tạo UI.

## 11. Trạng thái bàn giao

AC-08/09 đạt kỹ thuật dựa trên số liệu và gate thật; P6 đã được người dùng nghiệm thu AC-08/09 ngày 08/12/2026; chưa commit/push, chưa triển khai P7. Đã kiểm `1122` tệp minh chứng/ảnh trước P6, không đổi byte; main giữ HEAD `a675fcf1c219c17bea65ac3f42b8cde095d517bf` và clean. Các nguồn P1–P5/ZIP lịch sử được bảo toàn. Hạn chế còn mở: AC-01/dataset approval, phụ thuộc /tmp, độ nhạy maxIter/duplicate/outlier và kiểm tra khả năng tái lập P8. P6 đã nghiệm thu; chỉ triển khai P7 khi có yêu cầu tiếp theo cho phép.

[ZIP minh chứng P6](../outputs/p6-20261208T101115-verified-evidence.zip), [SHA-256 ZIP](../outputs/p6-20261208T101115-verified-evidence.zip.sha256), [kiểm CRC/hash mọi tệp ZIP](../outputs/p6-20261208T101115-verified-zip-validation.json). Manifest minh chứng ở thư mục run là danh mục log/source/charts, khác với manifest Dashboard Data Bundle trong dashboard_bundle/. Sáu ảnh UI thủ công được bổ sung riêng sau lần chạy; không thay ZIP P6 gốc.

## 12. Lần tự động chụp UI P6 — giới hạn công cụ thực tế

**Lịch sử trước lần bổ sung ảnh thủ công:** Các trạng thái thiếu ảnh/chờ nghiệm thu bên dưới phản ánh lần thử cũ. Hiện đã đủ sáu ảnh và được người dùng nghiệm thu; xem mục 13. Manifest ảnh cũ được lưu nguyên byte ở thư mục bổ sung.


Ngày 08/12/2026, người dùng cho phép tự chụp UI. Đã mở trực tiếp HDFS profiles/bundle và Spark Master/Worker trong context trình duyệt riêng, điều chỉnh viewport 1920px, chụp output PNG nguyên bản và xem trực quan. HDFS hiển thị đúng run; Master/Worker hiển thị đúng hai app Analyze/Export. Không có cửa sổ cá nhân, bookmark hoặc tài khoản ngoài đồ án trong ảnh. Bản Worker toàn trang có thêm một viewport chi tiết cuối bảng.

**Chưa lưu được PNG vào repository: 0/6 file.** Chrome DevTools từ chối lưu file vì đường dẫn nằm ngoài configured workspace roots. Gắn lại worktree qua công cụ Codex không mở được quyền ghi; cả cwd và relative path cũng bị từ chối. Không dùng công cụ khác để chuyển payload ảnh vượt giới hạn này. Các ảnh chỉ xuất hiện trong output công cụ; không đánh dấu là đã lưu/mở được file local.

Computer Use SKILL.md yêu cầu đọc guidance.md, có quy tắc bắt buộc: “Do not automate terminal applications such as Windows Terminal, Command Prompt, or Windows PowerShell.” Vì vậy hai ảnh Terminal chưa chụp, không thay bằng ảnh HTML/ảnh giả. Đã chuẩn bị [Overview text](../outputs/p6-ui-supplement-20261208/P6_05_Segment_Overview.txt) và [Strategy/Validation text](../outputs/p6-ui-supplement-20261208/P6_06_Strategy_Validation.txt) trực tiếp từ kết quả đã lưu, chưa mở/điều khiển Terminal.

[Manifest trạng thái/caption/hash payload của lần thử trước](../outputs/p6-manual-ui-20261208/previous/manifest.json) và [ghi nhận giới hạn](../report/screenshots/P6/README.md). Hash capture là hash PNG trả về trong bộ nhớ, không phải hash file local. Các file còn thiếu: P6_01_HDFS_Segment_Profiles.png, P6_02_HDFS_Dashboard_Bundle.png, P6_03_Spark_Master.png, P6_04_Spark_Worker.png, P6_05_Segment_Overview.png, P6_06_Strategy_Validation.png. Bản Worker chi tiết chỉ là capture bổ sung trong output, cũng chưa lưu.

| Caption | Ảnh dự kiến | Nội dung đã kiểm tra | Trạng thái repo |
| --- | --- | --- | --- |
| P6.UI.1 | P6_01_HDFS_Segment_Profiles.png | HDFS Browse Directory hiển thị đúng namespace run P6, _SUCCESS và part Parquet 3,48 KB; không suy số dòng từ kích thước tệp. | Chưa lưu, chỉ output công cụ |
| P6.UI.2 | P6_02_HDFS_Dashboard_Bundle.png | HDFS Browse Directory hiển thị đủ 17 entry của bundle, _SUCCESS, manifest và CSV/JSON/provenance. Các thư mục .parts là dữ liệu trung gian trên HDFS, không phải file bổ sung trong manifest host. | Chưa lưu, chỉ output công cụ |
| P6.UI.3 | P6_03_Spark_Master.png | Spark Master ALIVE, 1 worker; app app-20261208032127-0031 (P6AnalyzeSegments) và app-20261208032223-0032 (P6ExportDashboardBundle) hiện FINISHED. Lịch sử gồm cả fixture và negative tests; dùng exit code/gate đã lưu để nghiệm thu. | Chưa lưu, chỉ output công cụ |
| P6.UI.4 | P6_04_Spark_Worker.png | Toàn trang Worker: header, tài nguyên và lịch sử executor; có cả hai app P6. KILLED là trạng thái executor sau cleanup, không thay kết quả exit/gate của ứng dụng. | Chưa lưu, chỉ output công cụ |
| P6.UI.4a | P6_04a_Spark_Worker_P6_Executors.png | Viewport cuộn xuống cuối trang Worker để đọc rõ executor của app-20261208032127-0031 và app-20261208032223-0032; bổ sung cho ảnh toàn trang, không sửa DOM hoặc dữ liệu. | Chưa lưu, chỉ output công cụ |
| P6.UI.5 | P6_05_Segment_Overview.png | Run/app, hồ sơ và thống kê RFM/tỷ trọng; đã chuẩn bị text từ CSV/JSON | Chưa chụp |
| P6.UI.6 | P6_06_Strategy_Validation.png | Chiến lược/KPI/đối soát/kiểm thử; đã chuẩn bị text từ CSV/JSON/log | Chưa chụp |

Bốn biểu đồ thực nghiệm giữ nguyên, dùng cho Word/PPT:

- [P6_01_Customer_Count_Share.png](../outputs/p6-20261208T101115-verified/charts/P6_01_Customer_Count_Share.png): Hình P6.1. Số lượng và tỷ trọng khách theo Cluster ID; tổng từ bundle đã đối soát.
- [P6_02_Valid_Purchase_Value_Share.png](../outputs/p6-20261208T101115-verified/charts/P6_02_Valid_Purchase_Value_Share.png): Hình P6.2. Tỷ trọng và tổng giá trị mua hợp lệ, không phải doanh thu ròng; nhãn làm tròn hai số lẻ.
- [P6_03_RFM_Mean_Median.png](../outputs/p6-20261208T101115-verified/charts/P6_03_RFM_Mean_Median.png): Hình P6.3. Mean double và median Spark percentile_approx accuracy=10000; ba trục độc lập, không so trực tiếp đơn vị R/F/M.
- [P6_04_Customer_RFM_Pairs.png](../outputs/p6-20261208T101115-verified/charts/P6_04_Customer_RFM_Pairs.png): Hình P6.4. Tất cả khách trong CSV, không lấy mẫu/bỏ outlier; trục log10 chỉ để hiển thị, không fit lại hoặc đổi RFM.

ZIP/manifest/JSON/log/bundle thực nghiệm gốc không thay đổi. Không chạy lại Spark hoặc kiểm thử, không fit model, chưa commit/push/merge/P7. Trạng thái AC-08/09 kỹ thuật và chờ nghiệm thu P6 giữ nguyên; không suy nghiệm thu từ quyền chụp ảnh.

## 13. Bổ sung 6 ảnh thủ công và nghiệm thu P6

P6 đã được người dùng nghiệm thu AC-08 và AC-09 ngày 08/12/2026; đủ 6 ảnh chụp thủ công nguyên bản. AC-01 vẫn mở vì giảng viên chưa duyệt dataset. P6 chưa commit/push; chưa triển khai P7.

Run `p6-20261208T101115-verified`; Analyze `app-20261208032127-0031`; Export `app-20261208032223-0032`. Đã nhận diện nội dung, giải mã PNG, đối chiếu ID hiện trên ảnh và so sánh SHA-256 nguồn/đích của cả sáu file. Ảnh HDFS không hiện Application ID; ảnh Master/Worker không hiện run_id, nên liên kết tới run bằng hai app đã xác minh. Không khẳng định các trường này hiện trên mọi ảnh.

| Chú thích | Ảnh nguyên bản | Kích thước (px) | Nội dung/giới hạn |
| --- | --- | --- | --- |
| P6.UI.1 | [P6_01_HDFS_Segment_Profiles.png](../report/screenshots/P6/P6_01_HDFS_Segment_Profiles.png) | 1432 × 782 | HDFS Browse Directory hiển thị namespace segment_profiles của đúng run P6, _SUCCESS và part Parquet; tên part khớp log listing đã lưu. Không suy số dòng từ kích thước file. |
| P6.UI.2 | [P6_02_HDFS_Dashboard_Bundle.png](../report/screenshots/P6/P6_02_HDFS_Dashboard_Bundle.png) | 1432 × 1109 | HDFS Browse Directory hiển thị đúng run P6/bundle, _SUCCESS và 17 entry cấp đầu gồm CSV/JSON/provenance. Thư mục .parts là dữ liệu trung gian; không nhầm 17 entry với 37 file của bundle host. |
| P6.UI.3 | [P6_03_Spark_Master.png](../report/screenshots/P6/P6_03_Spark_Master.png) | 1432 × 1612 | Spark Master ALIVE, một worker ALIVE; hai ứng dụng P6 Analyze và Export hiện FINISHED và có Application ID khớp JSON/log. Bảng còn gồm lần chạy lỗi, fixture và negative test; dùng exit code/gate để kết luận. |
| P6.UI.4 | [P6_04_Spark_Worker.png](../report/screenshots/P6/P6_04_Spark_Worker.png) | 1433 × 785 | Phần cuối bảng executor của Spark Worker, hiển thị rõ hai app P6 Analyze/Export. Ảnh người dùng cung cấp không gồm header Worker/tài nguyên. KILLED là trạng thái executor sau cleanup, không thay thế exit code/gate ứng dụng. |
| P6.UI.5 | [P6_05_Segment_Overview.png](../report/screenshots/P6/P6_05_Segment_Overview.png) | 1440 × 852 | Terminal hiển thị lại CSV/JSON đã lưu: run/app, nguồn HDFS, model/K/seed/AnalysisDate, bốn phân khúc, mean/median RFM, tổng Frequency/Monetary và mức tập trung giá trị mua VIP. Không chạy lại Spark. |
| P6.UI.6 | [P6_06_Strategy_Validation.png](../report/screenshots/P6/P6_06_Strategy_Validation.png) | 1440 × 852 | Terminal hiển thị lại chiến lược/KPI đề xuất, readback, prediction/RFM unchanged, 0 vi phạm, manifest/hash/provenance, regression, recovery và FSCK. KPI chưa đo, dữ liệu không xác nhận churn. Trạng thái pending trên ảnh là thời điểm trước xác nhận nghiệm thu mới. |

[Manifest ảnh: nguồn, kích thước, bytes và SHA-256](../report/screenshots/P6/manifest.json). Hai ảnh Terminal chứa số liệu đã lưu và trạng thái chờ nghiệm thu tại thời điểm chụp. Xác nhận nghiệm thu mới của người dùng được ghi tại tài liệu hiện tại và manifest ảnh; không chỉnh sửa chữ trong ảnh hoặc JSON/manifest thực nghiệm lịch sử.

Bốn biểu đồ phân tích gốc để chèn Word/PPT:

- [P6_01_Customer_Count_Share.png](../outputs/p6-20261208T101115-verified/charts/P6_01_Customer_Count_Share.png): Hình P6.1. Số lượng và tỷ trọng khách theo Cluster ID; tổng từ bundle đã đối soát.
- [P6_02_Valid_Purchase_Value_Share.png](../outputs/p6-20261208T101115-verified/charts/P6_02_Valid_Purchase_Value_Share.png): Hình P6.2. Tỷ trọng và tổng giá trị mua hợp lệ, không phải doanh thu ròng; nhãn làm tròn hai số lẻ.
- [P6_03_RFM_Mean_Median.png](../outputs/p6-20261208T101115-verified/charts/P6_03_RFM_Mean_Median.png): Hình P6.3. Mean double và median Spark percentile_approx accuracy=10000; ba trục độc lập, không so trực tiếp đơn vị R/F/M.
- [P6_04_Customer_RFM_Pairs.png](../outputs/p6-20261208T101115-verified/charts/P6_04_Customer_RFM_Pairs.png): Hình P6.4. Tất cả khách trong CSV, không lấy mẫu/bỏ outlier; trục log10 chỉ để hiển thị, không fit lại hoặc đổi RFM.

Giữ tỷ lệ ảnh khi chèn; Master dài nên dùng trang/phụ lục riêng, Worker là ảnh chi tiết executor. Các ảnh thủ công nằm ngoài ZIP P6 gốc; ZIP/JSON/log/bundle/manifest lịch sử và bốn biểu đồ được bảo toàn. [Biên bản bổ sung/kiểm tra bảo toàn](../outputs/p6-manual-ui-20261208/). Không chạy Spark, không fit lại, không commit/push hoặc làm P7 trong lần cập nhật này.
