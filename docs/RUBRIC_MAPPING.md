# Đối chiếu rubric chính thức và minh chứng

> Trạng thái hiện hành 09/12/2026: người dùng đã nghiệm thu kỹ thuật P8 — AC-11, AC-A2 và toàn bộ các phần AC-A3 sau review độc lập. P1–P7 đã nghiệm thu. Hồ sơ ảnh P8 đã hoàn tất **8/8**, gồm năm ảnh Terminal và ba ảnh UI nguyên bản đã kiểm tra. AC-01 vẫn mở trong tài liệu quản lý, không hiện trên Dashboard. P9 chưa triển khai. Các ghi nhận P7 bên dưới thuộc mốc lịch sử; xem [biên bản P8](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md) và [bàn giao thống nhất](HANDOFF_WORD_PPT.md).

Nguồn: [Kế hoạch đồ án môn Nhập môn Big Data](Ke%20hoach%20Do%20an%20mon%20hoc%20Nhap%20mon%20Big%20data_SV%20%281%29.docx), mục III (trang 4), mục II và đề tài 6. Cả hai giai đoạn dùng cùng rubric 10 điểm, 6 tiêu chí. Không tự chia nhỏ điểm hoặc cam kết điểm số.

| Tiêu chí chính thức | CLO | Điểm | Cách đáp ứng đề xuất | Minh chứng bắt buộc chuẩn bị |
| --- | --- | ---: | --- | --- |
| Tính ứng dụng của kĩ thuật | CLO1 | 1,0 | Bài toán bán lẻ có bối cảnh, RFM, hồ sơ cụm và chiến lược tiếp thị theo số liệu | Mô tả bài toán, bảng đặc trưng và đề xuất theo cụm; hạn chế |
| Lưu trữ và xử lý dữ liệu/phân tích dữ liệu | CLO2 | 2,0 | HDFS lưu raw/clean/features/results; Spark DataFrame khảo sát, làm sạch, tổng hợp, đối soát; benchmark nếu đủ tài nguyên | HDFS UI/ls, Spark UI, log đọc/ghi thực, schema, số dòng trước/sau, Parquet, RFM |
| Mô hình/công nghệ xử lý bài toán | CLO3 | 2,5 | Spark MLlib K-means baseline và cải tiến; thử K, so sánh, lựa chọn có căn cứ; Bisecting K-means là đối chứng nâng cao | Code pipeline, tham số, bảng metrics, biểu đồ silhouette theo K, hồ sơ cụm, model lưu và kiểm thử |
| Trực quan hóa/Xây dựng ứng dụng | CLO3 | 2,5 | Streamlit với dữ liệu thật: chất lượng, RFM, so sánh mô hình, phân khúc, tra cứu, hành động marketing | Dashboard chạy thực tế, bộ lọc/tra cứu, ảnh chụp, demo, hướng dẫn; bảng/biểu đồ đối soát |
| Trình bày báo cáo | CLO4 | 1,0 | Word đúng 10 mục theo yêu cầu, PPT, trích dẫn, kết quả thật và hạn chế | Word, PPT, mã nguồn, hướng dẫn chạy, danh mục tài liệu |
| Phân công và phối hợp làm việc nhóm | CLO5 | 1,0 | Hai thành viên có nhiệm vụ và đóng góp thực tế; cùng nắm pipeline và phản biện | Bảng lịch làm việc hằng tuần, phân công, ghi nhận review/commit/tài liệu, mức đóng góp trung thực |
| **Tổng** | | **10,0** | | |

## Mức chất lượng theo tài liệu giảng viên

- 8,5–10: đáp ứng 85–100% yêu cầu.
- 7,0–8,4: đáp ứng 70–84% yêu cầu.
- 5,5–6,9: đáp ứng 55–69% yêu cầu.
- 4,0–5,4: đáp ứng 40–54% yêu cầu.
- 0–3,9: đáp ứng dưới 40% yêu cầu.

Đây là các mức được ghi trong rubric, không phải công thức tính điểm tự động từ số chức năng. Chỉ giảng viên quyết định điểm thực tế. Mục tiêu nội bộ là không bỏ sót tiêu chí nào, đặc biệt CLO2/CLO3 (7/10 điểm).

## Theo dõi minh chứng

| Mã | Nội dung | Trạng thái ban đầu | Vị trí dự kiến |
| --- | --- | --- | --- |
| E01 | Nguồn dữ liệu, schema, checksum, duyệt dataset | Người dùng đã nghiệm thu P2 đạt AC-03 kỹ thuật ngày 08/12/2026; đã có nguồn/checksum/schema/count; bổ sung đủ 5 ảnh thủ công nguyên bản, giảng viên duyệt còn chờ, AC-01 chưa đạt | [Biên bản P2](P2_DATA_ACQUISITION_REPORT.md), `outputs/p2-20261208T025322/` metadata và exploration; [ảnh P2 và manifest](../report/screenshots/P2/), chú thích Word/PPT trong biên bản; ZIP/log gốc giữ nguyên |
| E02 | NameNode/DataNode, Master/Worker, Spark đọc/ghi HDFS | Người dùng đã nghiệm thu AC-02 ngày 08/12/2026, `p1-20261208T022333`; đủ 4 ảnh UI thực tế chụp thủ công | [Biên bản P1](P1_ENVIRONMENT_REPORT.md), [ảnh và manifest](../report/screenshots/P1/); log/JSON/HTML và ZIP gốc giữ nguyên, có ZIP bổ sung UI riêng |
| E03 | Chất lượng dữ liệu, ETL, kiểm thử RFM | P3 ETL đạt kỹ thuật `p3-20261208T032545-verified`; clean/readback và first-reason diagnostics đã đối soát; P4 RFM đạt AC-05 kỹ thuật, xem biên bản P4 bên dưới | [Biên bản P2](P2_DATA_ACQUISITION_REPORT.md), exploration JSON/log/fixture riêng; [Data Exploration](../report/screenshots/P2/P2_04_Data_Exploration.png), [Data Diagnostics](../report/screenshots/P2/P2_05_Data_Diagnostics.png); không chạy lại P2 |
| E04 | Baseline, K sweep, cải tiến, kết quả model | P5 đạt AC-06/07 kỹ thuật, run `p5-20261208T073837`, 15 K-means + 7 Bisecting; chọn `kmeans-log_standard-k4-s42`, silhouette0.499032, 4338 khách; reload/readback/từng khách PASS, 0 vi phạm. AC-A1 và phần seed AC-A3 có minh chứng, P5 đã được người dùng nghiệm thu AC-06/07, AC-A1 và phần seed AC-A3; cho phép chốt commit riêng và triển khai P6, AC-01 vẫn mở | [biên bản P5](P5_MODEL_TRAINING_REPORT.md), model_metrics, model_selection, stability, HDFS models/predictions, 4 biểu đồ thật |
| E05 | Hồ sơ cụm và chiến lược | P6 AC-08 đạt kỹ thuật `p6-20261208T101115-verified`, 4 nhóm và KPI đề xuất có giới hạn; đã được người dùng nghiệm thu ngày 08/12/2026 | [Biên bản P6](P6_SEGMENT_ANALYSIS_REPORT.md), segment_profiles/strategies, 4 PNG thật |
| E06 | Dashboard, bộ lọc, tra cứu, export | Export P6 AC-09 đã nghiệm thu; P7 AC-10 đã được người dùng nghiệm thu cả kỹ thuật và giao diện ngày 08/12/2026: 6 trang tương tác, 14 P7 tests đã lưu, browser/filter/exact CSV và 7 ảnh nguyên bản | [Manifest bundle P6](../outputs/p6-20261208T101115-verified/dashboard_bundle/manifest.json), verifier độc lập; [biên bản P7](P7_DASHBOARD_REPORT.md), [minh chứng P7](../outputs/p7-20261208T132840/), [UX](../outputs/p7-ux-20261208T141444/), [7 ảnh/caption/hash](../report/screenshots/P7/manifest.json); AC-08/09 đã nghiệm thu |
| E07 | Benchmark (nâng cao) | P8 1/2/5/10× thực trên Spark/HDFS;3trial/scale, A/Bbaseline riêng, count/money/readback và resource quan sát | [P8report](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md), [6PNG/results/manifest](../report/P8/), outputs/p8-20261208T150917/benchmark-r1 và benchmark-10x |
| E08 | Word/PPT, hướng dẫn, phân công và đóng gói | Có dàn ý, chưa hoàn thiện | report, README |

Khi hoàn thành một mục, cập nhật trạng thái bằng đường dẫn tệp thực, run_id, ngày thực hiện và người thực hiện. Không đánh dấu hoàn thành chỉ vì đã viết code.

## Mốc học phần và lưu ý

Mục IV ghi giai đoạn 1 ở tuần 5–6 trong phần giới thiệu nhưng bảng ghi 6–7; giai đoạn 2 tuần 9; thuyết trình tuần cuối/tuần 10, lịch thực tế tùy giảng viên. Xác nhận ngày nộp cụ thể, không tự gán deadline. Kế hoạch yêu cầu baseline và báo cáo tiến độ ở giai đoạn 1; giai đoạn 2 hoàn thiện sản phẩm, báo cáo và slide. Dù bài đăng Classroom ghi PPT nếu có, nhóm nên chuẩn bị PPT do tài liệu học phần yêu cầu PPT và demo.

Tài liệu yêu cầu không sao chép bài của nhóm khác hoặc lấy trên mạng. Trích dẫn đầy đủ nguồn dữ liệu, tài liệu, phần mã tham khảo; mọi thành viên cần hiểu và kiểm chứng công việc của nhóm.

P3: [biên bản cleaning](P3_DATA_CLEANING_REPORT.md), [metrics/manifest/log](../outputs/p3-20261208T032545-verified/), [ZIP riêng](../outputs/p3-20261208T032545-verified-evidence.zip). Đã bổ sung đủ [5 ảnh P3 thủ công nguyên bản và manifest ảnh](../report/screenshots/P3/): HDFS clean, Spark Master/Worker, Cleaning Overview và Rejection Reconciliation. Chú thích Hình P3.1–P3.5 phục vụ E03/E08 nằm trong mục 7 biên bản; hai ảnh Terminal hiển thị lại JSON/log đã lưu. ZIP/log/snapshot gốc giữ nguyên, không chạy lại Spark. P2 đã nghiệm thu/commit `c4c8df0`; AC-01 vẫn mở; P3 đã được người dùng nghiệm thu AC-04 kỹ thuật và cho phép chốt commit riêng/triển khai P4.

## Bàn giao P4 ngày 08/12/2026

[Biên bản P4](P4_RFM_FEATURE_REPORT.md), run `p4-20261208T064604`, app `app-20261208000123-0022`: 4338 khách, AnalysisDate=2011-12-10, tổng Frequency=18532, Monetary=8911407.904000 GBP; đúng từng khách/tập ID/readback/multiset, 0 vi phạm. [rfm_summary.csv](../outputs/p4-20261208T064604/rfm_summary.csv), [RFM CSV nhỏ](../outputs/p4-20261208T064604/rfm.csv), [validation/manifest/log](../outputs/p4-20261208T064604/), [ZIP riêng](../outputs/p4-20261208T064604-evidence.zip). Quantile xấp xỉ sai số hạng0,001; tiền đối soát decimal, không phải net revenue. Dùng cho mục RFM/chuẩn bị thí nghiệm P5, chưa có model/scaler/log features. Đã có đủ [5 ảnh P4 chụp thủ công nguyên bản](../report/screenshots/P4/) và [manifest ảnh](../report/screenshots/P4/manifest.json), phục vụ E03/E08, chú thích Hình P4.1–P4.5 tại mục 8 biên bản; minh chứng phase trước giữ nguyên. AC-01 vẫn mở, Người dùng đã nghiệm thu P4 AC-05 kỹ thuật và cho phép chốt commit riêng, triển khai P5.

## Bàn giao P5 ngày 08/12/2026

P5 đạt AC-06/07 kỹ thuật, run `p5-20261208T073837`, 15 K-means + 7 Bisecting; chọn `kmeans-log_standard-k4-s42`, silhouette0.499032, 4338 khách; reload/readback/từng khách PASS, 0 vi phạm. AC-A1 và phần seed AC-A3 có minh chứng, P5 đã được người dùng nghiệm thu AC-06/07, AC-A1 và phần seed AC-A3; cho phép chốt commit riêng và triển khai P6, AC-01 vẫn mở. Xem [biên bản P5](P5_MODEL_TRAINING_REPORT.md) cho matrix22, lựa chọn có trade-off, 4 hình, logs/test/manifest/ZIP và hướng dẫn chụp UI thủ công. Đã bổ sung đủ [7 ảnh thực tế nguyên bản và manifest ảnh P5](../report/screenshots/P5/); Word/PPT phân biệt caption ảnh P5.UI.1–7 với 4 biểu đồ P5.1–4. AC-A2 benchmark chưa chạy.

Minh chứng bổ sung cho E04/E08: [7 ảnh P5 thủ công](../report/screenshots/P5/), [manifest ảnh](../report/screenshots/P5/manifest.json), caption và link 4 PNG thực nghiệm tại [mục11 biên bản P5](P5_MODEL_TRAINING_REPORT.md#11-bổ-sung-7-ảnh-minh-chứng-p5-do-người-dùng-chụp-thủ-công) / [HANDOFF](HANDOFF_WORD_PPT.md). Log/ZIP/manifest thực nghiệm gốc bảo toàn; ảnh Terminal không phải chạy lại. AC-01 và trạng thái chờ người dùng nghiệm thu P5 không đổi, P5 đã được người dùng nghiệm thu, cho phép commit riêng và triển khai P6.

## P6 — Kết quả đã xác minh

P6 đạt AC-08/09 kỹ thuật, run `p6-20261208T101115-verified`, apps `app-20261208032127-0031`/`app-20261208032223-0032`; 4338 khách, F=18532, exact M=8911407.904000 GBP; 4 nhóm có profile/chiến lược, bundle complete đã kiểm chứng độc lập. P5 đã commit `6b8a91b`. P6 đã được người dùng nghiệm thu AC-08/09 và commit riêng `9a14b68` ngày 08/12/2026; P7 đã được người dùng nghiệm thu hoàn tất AC-10 cả kỹ thuật và giao diện ngày 08/12/2026 trên nhánh develop; đã bổ sung 7 ảnh thủ công nguyên bản. Ở mốc P7 trước đây, P8/P9 chưa triển khai; đây không phải trạng thái hiện hành. AC-01 vẫn mở. [Biên bản và hướng dẫn ảnh thủ công](P6_SEGMENT_ANALYSIS_REPORT.md).


## P7 — Cải tiến UI/UX ngày 08/12/2026

Run p7-ux-20261208T141444, nhánh develop: 14 kiểm thử P7 PASS; regression 86 bài: 57 pass, 29 skip; browser 18/18 lượt đúng 1920×1080/1440×900/1024×900. [Biên bản](P7_DASHBOARD_REPORT.md), [thiết kế](P7_UI_UX_DESIGN.md), [minh chứng UX](../outputs/p7-ux-20261208T141444/). Verifier và dữ liệu P6 giữ nguyên; lỗi numeric-sort/sys.path/tiền Việt Nam/Reference đã sửa. Người dùng đã kiểm tra trực tiếp cả sáu trang sau cải tiến và nghiệm thu hoàn tất P7 — AC-10 cả kỹ thuật lẫn giao diện ngày 08/12/2026; Ở mốc P7 trước đây, P8/P9 chưa triển khai; đây không phải trạng thái hiện hành. AC-01 có căn cứ ở Word mục IV tuần 8–9 và vẫn mở trong tài liệu quản lý, không hiển thị trong UI. Minh chứng cũ bảo toàn; đã bổ sung [7 ảnh thủ công nguyên bản, kích thước/SHA-256 và caption](../report/screenshots/P7/manifest.json) ngoài các ZIP lịch sử. Các số kiểm thử trên thuộc run UX đã lưu, không chạy lại trong lượt bổ sung ảnh.

Bổ sung E06/E08: [7 ảnh Dashboard mới và caption P7.UI.1–7](../report/screenshots/P7/README.md), [manifest tên/kích thước/SHA-256](../report/screenshots/P7/manifest.json), dùng cho Word/PPT; không tuyên bố Word/PPT P9 đã hoàn thành. P7 đã nghiệm thu đầy đủ; lỗi thẩm mỹ P8-UI-01 được ghi trong kế hoạch, không đổi kết quả thực nghiệm hoặc yêu cầu thiết kế lại.

## Bổ sung P8 — tái lập và độ nhạy

E02–E06 được kiểm lại bằng fresh cluster/namespace, không lấy output lịch sử làm E2E. E07 có measured CSV/JSON/4biểu đồ benchmark, thêm2sensitivity; AC-A3 maxIter30/60/100, dedup5192dòng, P99cap47khách. E08 nhận README/lock/scripts/caption và verified offline bundle, chưa coi Word/PPT/bộ nộp P9 hoàn thành. [Báo cáo P8](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md), [data summary public](../report/P8/results.json). AC-01 vẫn chờ giảng viên.

Người dùng xác nhận nghiệm thu kỹ thuật P8 sau kiểm tra độc lập mã nguồn, ZIP CRC/926 hash và số liệu. E07 dùng ba PNG benchmark đã sửa presentation-only cùng PNG thời gian/sensitivity giữ nguyên; E08 nhận [tám ảnh Terminal/UI và caption](../report/screenshots/P8/README.md) đã hoàn tất ngày 09/12/2026. P9 chưa làm.
