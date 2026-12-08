# P8 — Kế hoạch thực hiện và quyết định kỹ thuật

> Trạng thái hiện hành 09/12/2026: người dùng đã nghiệm thu kỹ thuật P8 — AC-11, AC-A2 và toàn bộ các phần AC-A3 sau review độc lập. P1–P7 đã nghiệm thu. Hồ sơ ảnh P8 đã hoàn tất **8/8**, gồm năm ảnh Terminal và ba ảnh UI nguyên bản đã kiểm tra. AC-01 vẫn mở trong tài liệu quản lý, không hiện trên Dashboard. P9 chưa triển khai. Các ghi nhận P7 bên dưới thuộc mốc lịch sử; xem [biên bản P8](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md) và [bàn giao thống nhất](HANDOFF_WORD_PPT.md).

> Thực hiện theo writing-plans và subagent-driven-development; đặc tả là yêu cầu P8 trực tiếp của người dùng ngày 08/12/2026, lưu nguyên văn trong thư mục evidence P8. Người dùng đã giao quyền xử lý quyết định kỹ thuật, kiểm thử, commit/push develop; không chờ phê duyệt lại thiết kế.

**Goal:** tái lập pipeline thật từ UCI tới bundle và Dashboard, benchmark nhiều quy mô, nghiên cứu độ nhạy có cách ly; chỉ kết luận theo kết quả thực nghiệm.

**Architecture:** bảo toàn verifier dashboard-bundle-v1 và dữ liệu P1–P7. Bổ sung contract reproduction có nguồn trust tường minh, hash snapshot/stage chain, model/mapping gắn đúng run. Tái sử dụng helper P3 cleaning, P4 RFM, P5 preprocessing/candidate/ARI, P6 profiles/validation; không sao chép số liệu lịch sử làm đầu ra mới. Pipeline có stage manifest, recovery đọc lại artifact/hash thay vì overwrite.

**Tech Stack:** Windows PowerShell, Python stdlib, Hadoop 3.4.2, Spark 3.5.7 standalone, Docker Compose, các dependency hiện có được pin. Dashboard giữ UI/UX P7, chỉ bỏ tiền tố KPI lặp.

## Ràng buộc chung

- develop HEAD ban đầu a9736db; không reset/rename/force/main checkout. Bổ sung ảnh P7 đang chưa commit, giữ riêng khỏi logic P8 và chỉ đưa vào bàn giao khi được kiểm tra.
- Output P8: outputs/p8-20261208T150917; HDFS reproduction/benchmark/sensitivity có run và namespace riêng, không ghi đè P2–P6.
- AC-01 vẫn mở trong tài liệu quản lý, không trên UI. P9 chưa triển khai.
- Không collect raw/clean, không dùng pandas/sklearn thay Spark, không fit song song; lỗi dừng và lưu log/exit thực.
- Fixture/benchmark/sensitivity không được dùng làm nguồn Dashboard nghiên cứu. Trust là file do người vận hành ghim hash và lineage đã kiểm, không dựa status tự khai.

## Review focus

1. Resume không tin stage complete nếu artifact bị thay đổi hoặc source/config khác.
2. Chặn path traversal, run không an toàn, namespace lịch sử và input thiếu checksum.
3. Trust/model/mapping gắn đúng snapshot và labels; không lấy C0–C3 lịch sử áp sang model mới.
4. Timing bao trùm action/write hoàn tất; cache nội bộ P3 nằm trong ETL; sinh dữ liệu ngoài ETL, mẫu RAM không gọi peak tuyệt đối.
5. Clone sạch không phụ thuộc đường dẫn cá nhân hoặc gói /tmp; bundle lịch sử vẫn hoạt động offline.

## Các task và giao diện

### 1. Baseline, bảo toàn, môi trường
- [x] Đọc yêu cầu/AGENTS, đối chiếu HEAD local/remote và checkout main.
- [x] Lưu hash 2217 tệp evidence/data/ảnh trước P8; không sửa chúng.
- [x] Đọc tài liệu/source và ghi nhận inventory Docker/HDFS/dependency/tài nguyên.
- [x] Dockerfile Spark + requirements pin, compose P8 riêng network/volume/port. Không thay/recreate môi trường nghiên cứu cũ. Root điều phối mọi Spark job.
- [x] Kiểm driver và executor import từ image mới, lưu version/image digest.

### 2. Sửa KPI presentation
Files: dashboard/presentation.py hoặc helper formatting hiện có; dashboard/views/segments.py, customers.py nếu có dùng cùng KPI; tests/test_dashboard_ui.py.
- [x] Tái hiện prefix lặp bằng test trước sửa; chỉ loại tiền tố ở lớp hiển thị, không thay CSV.
- [x] Chạy test P7 và cả sáu trang; không đổi layout.

### 3. Contract và pipeline tái lập
Files dự kiến: jobs/reproduction.py, jobs/09_reproduce.py; scripts/pipeline.py, run_pipeline.ps1; scripts/verify_reproduction_bundle.py; dashboard/data_loader.py; tests/test_pipeline.py, test_reproduction_bundle.py.
Interfaces: stage(name, explicit input/artifact/config identity) -> immutable stage report, output hashes and URI; verify_reproduction_bundle(folder, trust_file) -> same verified summary as historical verifier. Trust version/purpose/reproduction only; explicit manifest hash + upstream artifacts hashes and model/mapping identity.
- [x] Viết/run test RED cho ID, overwrite, source/config/manifest hash, incomplete, purpose mismatch, mapping/model mismatch, resume conflict/fail-fast.
- [x] Tái sử dụng helper cleaning/RFM/candidate/profile hiện có, stage download/prepare/upload/explore/clean/rfm/train/select/profile/export; mỗi stage log/provenance/claim.
- [x] Lựa chọn model bằng decision có căn cứ đo; mapping mới từ hồ sơ, cần operator gate tường minh trước publish.
- [x] E2E thật dataset checksum xác minh, model/reload/readback/CSV/bundle; đối chiếu RFM từng khách và ARI bất biến label với lịch sử.
- [x] Dashboard loader chọn verifier theo version và explicit trust; giữ đường v1 lịch sử fail-closed, offline launcher hỗ trợ bundle mới.

### 4. Benchmark
Files: jobs/08_benchmark.py, scripts/run_benchmark.py, tests/test_benchmark.py.
- [x] Test scale/throughput/reconciliation RED; Spark deterministic replication giữ schema và chính sách cleaning, HDFS /bigdata/benchmark/<run>/.
- [x] Warm-up riêng; 3 lượt đo 1x/2x/5x, 10x nếu RAM/disk an toàn; input generation ngoài elapsed ETL; ghi partition/block/bytes, application/resource sampling.
- [x] CSV metrics + median/min/max + PNG từ số liệu thật, giữ cả lỗi; không suy scale-out/HA/multi-machine.

### 5. Sensitivity
Files: jobs/10_sensitivity.py, scripts/run_sensitivity.py, tests/test_sensitivity.py.
- [x] maxIter 30/60/100 nếu khả thi, preprocessing P5 đã fit giữ nguyên; silhouette/cost/numIter/ARI/size/time.
- [x] Exact dedup 8 cột normalized, build RFM lại, Decimal delta và khách thay đổi; optional fit dùng cùng quy trình và ghi rõ fit lại/fixed.
- [x] Outlier tùy tài nguyên với ngưỡng xác định trước; không thay nguồn/model chính.

### 6. Gate và bàn giao
- [x] Host toàn suite, Spark container suite thật; test mới RED/GREEN, không cộng skip thành pass.
- [x] E2E trust/tamper/fixture/benchmark/sensitivity rejection, historical v1 regression và Dashboard sáu trang.
- [x] Clone/workspace sạch nếu đủ tài nguyên, launcher offline và hướng dẫn artifact/checksum tái lập.
- [x] P8 report, README, architecture/contract/experiment/acceptance/rubric/handoff cập nhật theo thực tế; không tự nghiệm thu thay người dùng.
- [x] Evidence source/config/version/commands/logs/metrics/charts/HDFS integrity; ZIP CRC/hash/manifest kiểm đủ file, bảo toàn baseline.
- [x] Review diff/staged/secrets/filesize/ignore, commit theo nhóm, push develop, đối chiếu HEAD remote; giữ main nguyên trạng; dừng P8.

## Nhật ký quyết định

- 08/12/2026: không sửa/nới verifier P6 v1 để nhận run mới. Thêm contract riêng có trust tường minh, dùng cùng semantic checks qua helper; đánh đổi thêm một interface cần test.
- 08/12/2026: ảnh P7 là bổ sung đang có trong worktree, không giả định đã có commit ảnh; lưu và kiểm riêng, không commit lại P7 source.
- 08/12/2026: lượng RAM host còn ít; chạy tuần tự, đo thực tế trước 10x; môi trường sạch dùng project riêng. Không tự tăng resource limits.

## Kết quả thực nghiệm 08/12/2026 và bổ sung ảnh 09/12/2026

Các bước kỹ thuật đã thực hiện và lưu bằng chứng tại [biên bản P8](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md): freshcluster E2E, benchmark10× khả thi, sensitivity đủ5case, host130/container66, clonevenv/offline6pages, preservation2217file, HDFSHEALTHY. Chụp ảnh tự động bị tool từ chối workspace scope: không vượt policy; đã nhận đủ tám ảnh nguyên bản (năm Terminal và ba UI). Người dùng đã nghiệm thu kỹ thuật P8; AC-01 vẫn mở, P9 chưa làm. ZIP/Git receipts cuối nằm ngoài freeze manifest để tránh vòng hash.

## Hoàn thiện sau review

Chỉ sửa plot script và ba PNG02/03/04; bảo toàn PNG01/05/06, results và toàn bộ experimental outputs/ZIP. Lưu năm ảnh Terminal vào report/screenshots/P8 với manifest/caption. Kiểm syntax, PNG/hash/source equality, tài liệu/đường dẫn và Git; không chạy lại Spark/test container hoặc model fits. HDFS/Spark/Dashboard HTTP hoạt động; ở lượt trước browser automation lỗi và lệnh mở URL bị chặn nên người dùng tự chụp. Ngày 09/12/2026 đã nhận đủ ba UI, kiểm tra và cập nhật hồ sơ 8/8; không còn ảnh P8 chờ chụp.
