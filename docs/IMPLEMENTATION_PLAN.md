# Kế hoạch triển khai theo giai đoạn

> Trạng thái hiện hành 09/12/2026: người dùng đã nghiệm thu kỹ thuật P8 — AC-11, AC-A2 và toàn bộ các phần AC-A3 sau review độc lập. P1–P7 đã nghiệm thu. Hồ sơ ảnh P8 đã hoàn tất **8/8**, gồm năm ảnh Terminal và ba ảnh UI nguyên bản đã kiểm tra. AC-01 vẫn mở trong tài liệu quản lý, không hiện trên Dashboard. P9 chưa triển khai. Các ghi nhận P7 bên dưới thuộc mốc lịch sử; xem [biên bản P8](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md) và [bàn giao thống nhất](HANDOFF_WORD_PPT.md).

Mục tiêu: hoàn thành Core end-to-end trước, sau đó nâng chất lượng mô hình/dashboard và bổ sung thực nghiệm. P1/P2/P3 đã nghiệm thu và commit riêng; P3 commit `d21ddce`. P4 đã nghiệm thu và commit `cad3839`. P5 đạt AC-06/07 kỹ thuật, run `p5-20261208T073837`, 15 K-means + 7 Bisecting; chọn `kmeans-log_standard-k4-s42`, silhouette0.499032, 4338 khách; reload/readback/từng khách PASS, 0 vi phạm. AC-A1 và phần seed AC-A3 có minh chứng, P5 đã được người dùng nghiệm thu AC-06/07, AC-A1 và phần seed AC-A3; cho phép chốt commit riêng và triển khai P6, AC-01 vẫn mở.

## 1. Trạng thái khởi đầu

- Có: README, Docker Compose, cấu hình Hadoop, job 00_verify_hdfs.py, DATA_CONTRACT, tài liệu yêu cầu, dàn ý báo cáo.
- Đã xác nhận P1: Docker/WSL2, HDFS/Spark, tài nguyên máy, Spark đọc–ghi–đọc lại HDFS; xem [biên bản P1](P1_ENVIRONMENT_REPORT.md).
- Đã tải/khảo sát kỹ thuật dataset UCI dự kiến ở P2; chưa có xác nhận giảng viên duyệt. Vai trò và lịch nộp còn chờ nhóm xác nhận.
- P2 đã nghiệm thu/commit `c4c8df0`; P3 ETL đã kiểm chứng với HDFS Parquet, run `p3-20261208T032545-verified`. P4 đã xác minh RFM, run `p4-20261208T064604`. P5 ML đã được kiểm chứng riêng; P7 đã có dashboard, chưa có script toàn pipeline P8.

## 2. Thứ tự thực hiện (mỗi phase có cổng nghiệm thu)

| Phase | Công việc và tệp mục tiêu | Đầu ra / Gate | Trạng thái |
| --- | --- | --- | --- |
| P0 | Rà soát tài liệu đặc tả, xác nhận dataset, vai trò và lịch | PROJECT_SPEC + rubric + quyết định nhóm | Có bản đặc tả, chờ rà soát |
| P1 | Chạy compose, kiểm tra UI/worker/live nodes; mở rộng jobs/00_verify_hdfs.py hoặc bổ sung test ghi-đọc | AC-02, log/ảnh thật; lỗi môi trường được giải quyết | Người dùng đã nghiệm thu AC-02 ngày 08/12/2026, run `p1-20261208T022333`; đủ log và 4 ảnh UI chụp thủ công; [biên bản](P1_ENVIRONMENT_REPORT.md). Đã commit riêng `942ffb4`; tiếp tục P2 theo yêu cầu người dùng |
| P2 | scripts/download_dataset.py, prepare_dataset.py, upload_hdfs.ps1; jobs/01_explore_data.py | AC-03, raw HDFS và data diagnostics | Đạt AC-03 kỹ thuật ngày 08/12/2026, `p2-20261208T025322`; [biên bản P2](P2_DATA_ACQUISITION_REPORT.md). Đủ [5 ảnh chụp thủ công nguyên bản và manifest](../report/screenshots/P2/), bổ sung ngoài ZIP/log gốc; không chạy lại P2. Người dùng đã nghiệm thu AC-03 kỹ thuật và cho phép P3; dataset chưa được giảng viên duyệt |
| P3 | jobs/02_clean_transactions.py, jobs/cleaning.py, tests/test_cleaning.py, tests/cleaning_fixture.py | AC-04, clean Parquet, reject audit | Đạt kỹ thuật ngày 08/12/2026, `p3-20261208T032545-verified`, app `app-20261207204015-0014`; 541909=397884+144025, Parquet readback PASS; [biên bản P3](P3_DATA_CLEANING_REPORT.md). Đủ [5 ảnh thủ công nguyên bản và manifest ảnh](../report/screenshots/P3/), bổ sung ngoài ZIP/log gốc, không chạy lại Spark. Người dùng đã nghiệm thu AC-04 kỹ thuật, P3 đã commit `d21ddce`; P4 được xác minh riêng |
| P4 | jobs/03_build_rfm.py, jobs/rfm.py, scripts/verify_p3_inputs.py, tests/test_rfm.py, tests/rfm_fixture.py | AC-05, bảng RFM, phân phối và unit/integration tests | Đạt kỹ thuật ngày 08/12/2026, `p4-20261208T064604`, app `app-20261208000123-0022`; 4338 khách, AnalysisDate=2011-12-10, tổng F=18532, M=8911407.904000 GBP; per-customer/readback PASS; [biên bản P4](P4_RFM_FEATURE_REPORT.md). Đủ [5 ảnh thủ công nguyên bản và manifest ảnh](../report/screenshots/P4/), bổ sung ngoài ZIP/log/JSON gốc, không chạy lại Spark. Người dùng đã nghiệm thu P4 AC-05 kỹ thuật và cho phép chốt commit riêng, triển khai P5 |
| P5 | jobs/04_train_kmeans.py, 05_compare_models.py, clustering.py; scripts run/plot/verify; tests clustering/fixture | AC-06/07, A1 và phần seed A3 | P5 đạt AC-06/07 kỹ thuật, run `p5-20261208T073837`, 15 K-means + 7 Bisecting; chọn `kmeans-log_standard-k4-s42`, silhouette0.499032, 4338 khách; reload/readback/từng khách PASS, 0 vi phạm. AC-A1 và phần seed AC-A3 có minh chứng, P5 đã được người dùng nghiệm thu AC-06/07, AC-A1 và phần seed AC-A3; cho phép chốt commit riêng và triển khai P6, AC-01 vẫn mở; [biên bản P5](P5_MODEL_TRAINING_REPORT.md)  Đã bổ sung đủ [7 ảnh thủ công nguyên bản và manifest ảnh](../report/screenshots/P5/), caption/4 biểu đồ tại mục11 biên bản; ZIP/log/JSON gốc giữ nguyên, không chạy lại Spark. |
| P6 | jobs/06_analyze_segments.py, 07_export_results.py; tệp cấu hình chiến lược sau phân tích | AC-08/09, hồ sơ cụm, chiến lược, bundle thật | Đạt AC-08/09 kỹ thuật `p6-20261208T101115-verified`; profile/strategy và bundle HDFS-first validated. P6 đã được người dùng nghiệm thu AC-08/09 ngày 08/12/2026, commit `9a14b68`; P7 đã nghiệm thu AC-10; [biên bản](P6_SEGMENT_ANALYSIS_REPORT.md). |
| P7 | dashboard/, config/theme, requirements-dashboard, launcher, tests và UX | AC-10, dashboard từ bundle thật | Đã nghiệm thu AC-10 cả kỹ thuật và UI ngày 08/12/2026; 7 ảnh nguyên bản có manifest/caption. Minh chứng UX đã lưu: 14 P7 tests PASS, 57 regression pass/29 skip, 18 browser checks; [biên bản](P7_DASHBOARD_REPORT.md) |
| P8 | Orchestrator/trust v2, image/locks, benchmark/sensitivity, tests/clone/README | AC-11, AC-A2, AC-A3 | PASS kỹ thuật: fresh standalone E2E, 1/2/5/10×, maxIter/dedup/P99, host130/container66, clone offline6pages; [biên bản P8](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md). Người dùng đã nghiệm thu kỹ thuật; ảnh P8 đã đủ 8/8, P9 chưa triển khai |
| P9 | report/, Word, PPT, screenshots, phân công, ZIP | AC-12/13/14, demo và bộ nộp | Có dàn ý, chưa hoàn thành |

Tên file là đề xuất interface; được phép gom/tách hợp lý nếu cập nhật tài liệu và không bỏ gate. Không tạo code giả chỉ để đủ cấu trúc. Một phase chưa qua gate không được đánh dấu hoàn thành; khi môi trường chặn, ghi lỗi cụ thể và bước tái hiện.

## 3. Lệnh vận hành mục tiêu

Dùng PowerShell tại root, giữ quy trình compose/spark-submit hiện có. scripts/run_pipeline.ps1 sẽ nhận đường dẫn raw, run_id/cấu hình, gọi job theo thứ tự, dừng nếu exit code khác 0, lưu log và export manifest. Yêu cầu chạy từng job độc lập để debug. Không dùng docker compose down -v hoặc xóa HDFS data khi chưa có xác nhận của người dùng.

Sau khi hiện thực: README cung cấp setup, tải/chuẩn bị/upload, smoke test, chạy pipeline, mở dashboard theo thư mục output, chạy tests, xử lý lỗi, dừng môi trường. Đừng ghi lệnh mục tiêu như lệnh hiện đã tồn tại.

## 4. Kế hoạch học phần (tuần theo tài liệu, không tự gán ngày)

| Tuần | Nhóm áp dụng | Minh chứng |
| --- | --- | --- |
| 1–3 | Đăng ký đề tài, lập kế hoạch, vai trò | Bản kế hoạch, phân công |
| 4–5 | Nghiên cứu HDFS/Spark/RFM/MLlib, thiết kế, smoke test | Sơ đồ, lý thuyết, ví dụ minh họa |
| 6–7 | Chuẩn bị dataset, pipeline đủ chạy baseline và đánh giá sơ bộ, báo cáo tiến độ | Log, RFM, baseline, điểm cần cải tiến |
| 8–9 | Hoàn thiện dữ liệu, ML, ứng dụng, báo cáo, PPT và mã nguồn; nâng cao nếu khả thi | Sản phẩm hoàn chỉnh, bộ nộp |
| 10 | Thuyết trình và phản biện | Demo, chuẩn bị câu hỏi và câu trả lời |

Văn bản kế hoạch nêu mốc giai đoạn 1 tuần 5–6 ở phần mô tả, bảng ghi 6–7; xác nhận lịch thực tế với giảng viên. Giai đoạn 2 tuần 9; thuyết trình tuần cuối. Nếu đã qua một số mốc, ghi thực tế, không bịa nhật ký quá khứ.

## 5. Phối hợp nhóm

Phân công gợi ý, cần hai thành viên xác nhận:
- Thành viên kỹ thuật: hạ tầng, ETL, RFM, ML, export, dashboard, test và log.
- Thành viên báo cáo/kiểm chứng: tài liệu nguồn, Word/PPT, đối soát số liệu/biểu đồ, test dashboard, chuẩn bị phản biện.
- Cả hai cùng review đặc tả, dữ liệu, kết quả, chạy demo và nắm công thức. Phân công có thể điều chỉnh; ghi đúng công việc thực tế và đóng góp.

Mẫu nhật ký (để điền khi làm, không phải kết quả):

| Tuần/ngày | Thành viên | Công việc thực hiện | Kết quả / đường dẫn minh chứng | Reviewer / việc tiếp theo |
| --- | --- | --- | --- | --- |
| | | | | |

Sau mỗi phase: lưu code, test/log, output run_id, ảnh nếu hữu ích, cập nhật acceptance/rubric mapping và README. Bàn giao cho người làm báo cáo ngay, không đợi cuối kỳ.

## 6. Quy tắc ưu tiên khi thiếu thời gian/tài nguyên

Giữ HDFS + Spark thật, ETL/RFM đúng, baseline và K-means có đánh giá, phân tích cụm, dashboard và báo cáo. Giảm benchmark 10x, đa Worker hoặc nhiều seed trước; không bỏ dashboard (2,5 điểm) để làm quá nhiều thuật toán. Bisecting K-means là nâng cao, không phải điều kiện cứng. Không tuyên bố đã hoàn thành khi chưa test.

P1 đã commit `942ffb4`; P2 đã chạy và đạt AC-03 về nguồn/đối soát kỹ thuật trên dataset dự kiến, chưa phải giảng viên duyệt dataset. P3 đã nghiệm thu/commit `d21ddce`; P4 đã được người dùng nghiệm thu AC-05 kỹ thuật ngày 08/12/2026 và commit riêng cad3839; P5 đã được cho phép. AC-01 vẫn mở. P5 đạt AC-06/07 kỹ thuật, run `p5-20261208T073837`, 15 K-means + 7 Bisecting; chọn `kmeans-log_standard-k4-s42`, silhouette0.499032, 4338 khách; reload/readback/từng khách PASS, 0 vi phạm. AC-A1 và phần seed AC-A3 có minh chứng, P5 đã được người dùng nghiệm thu AC-06/07, AC-A1 và phần seed AC-A3; cho phép chốt commit riêng và triển khai P6, AC-01 vẫn mở.

## P6 — Kết quả đã xác minh

P6 đạt AC-08/09 kỹ thuật, run `p6-20261208T101115-verified`, apps `app-20261208032127-0031`/`app-20261208032223-0032`; 4338 khách, F=18532, exact M=8911407.904000 GBP; 4 nhóm có profile/chiến lược, bundle complete đã kiểm chứng độc lập. P5 đã commit `6b8a91b`. P6 đã được người dùng nghiệm thu AC-08/09 và commit riêng `9a14b68` ngày 08/12/2026; P7 đã được người dùng nghiệm thu hoàn tất AC-10 cả kỹ thuật và giao diện ngày 08/12/2026 trên nhánh develop; đã bổ sung 7 ảnh thủ công nguyên bản. Ở mốc P7 trước đây, P8/P9 chưa triển khai; đây không phải trạng thái hiện hành. AC-01 vẫn mở. [Biên bản và hướng dẫn ảnh thủ công](P6_SEGMENT_ANALYSIS_REPORT.md).

Gate P6: đã nghiệm thu và commit `9a14b68`. Gate P7: người dùng đã nghiệm thu AC-10 cả kỹ thuật và giao diện ngày 08/12/2026. Ghi nhận tại mốc bổ sung ảnh P7: P8/P9 chưa làm ở thời điểm đó. P8 hiện đã nghiệm thu kỹ thuật; P9 chưa triển khai.


## P7 — Cải tiến UI/UX ngày 08/12/2026

Run p7-ux-20261208T141444, nhánh develop: 14 kiểm thử P7 PASS; regression 86 bài: 57 pass, 29 skip; browser 18/18 lượt đúng 1920×1080/1440×900/1024×900. [Biên bản](P7_DASHBOARD_REPORT.md), [thiết kế](P7_UI_UX_DESIGN.md), [minh chứng UX](../outputs/p7-ux-20261208T141444/). Verifier và dữ liệu P6 giữ nguyên; lỗi numeric-sort/sys.path/tiền Việt Nam/Reference đã sửa. Người dùng đã kiểm tra trực tiếp cả sáu trang sau cải tiến và nghiệm thu hoàn tất P7 — AC-10 cả kỹ thuật lẫn giao diện ngày 08/12/2026; Ở mốc P7 trước đây, P8/P9 chưa triển khai; đây không phải trạng thái hiện hành. AC-01 có căn cứ ở Word mục IV tuần 8–9 và vẫn mở trong tài liệu quản lý, không hiển thị trong UI. Minh chứng cũ bảo toàn; đã bổ sung [7 ảnh thủ công nguyên bản, kích thước/SHA-256 và caption](../report/screenshots/P7/manifest.json) ngoài các ZIP lịch sử. Các số kiểm thử trên thuộc run UX đã lưu, không chạy lại trong lượt bổ sung ảnh.

Bàn giao Git P7: commit mã nguồn/UI `ecb8c70211887bc84aae91bfc4b78d53edb59cdf` đã push develop và remote/local HEAD đã được đối chiếu. Cập nhật tài liệu bàn giao commit riêng; [receipt HEAD cuối](../outputs/p7-ux-20261208T141444/git_delivery.json). Ở mốc P7 trước đây, P8/P9 chưa triển khai; đây không phải trạng thái hiện hành.

## Bổ sung nghiệm thu P7 và việc nhỏ cho P8

[7 ảnh nguyên bản và manifest](../report/screenshots/P7/manifest.json), caption P7.UI.1–7 trong [biên bản](P7_DASHBOARD_REPORT.md) / [bàn giao Word/PPT](HANDOFF_WORD_PPT.md). P7 đã nghiệm thu hoàn tất; AC-01 vẫn mở trong tài liệu quản lý và không đưa lên Dashboard.

**P8-UI-01 — lỗi thẩm mỹ nhỏ, hoãn tới P8:** nhãn “KPI đề xuất: Đề xuất:” lặp tiền tố trong phần Chiến lược chăm sóc (ảnh P7.UI.6). Khi triển khai P8, chỉ sửa lớp hiển thị để còn một tiền tố, kiểm tra bốn nhóm; giữ nguyên KPI/CSV/bundle P6 và ảnh gốc. Không cần thiết kế lại Dashboard. Ghi nhận lỗi tại mốc P7. P8 đã sửa lớp trình bày, giữ KPI/CSV/bundle và ảnh gốc; P9 chưa triển khai.

## P8 — kết quả triển khai thực tế

Run `p8-e2e-20261208T150917`; baseline lịch sử2217file/4container bảo toàn. P8-UI-01 đã sửa presentation-only, giữ KPI gốc; thêm sửa checksum sidebar theo bundle đang xác minh. [Kế hoạch thực thi](P8_EXECUTION_PLAN.md), [báo cáo16mục](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md), [hướng dẫn ảnh](P8_SCREENSHOT_GUIDE.md). Không lấy trạng thái P7 “P8 chưa triển khai” làm trạng thái hiện tại. Người dùng đã xác nhận nghiệm thu kỹ thuật P8; đã đủ tám ảnh minh chứng, không làm P9.
