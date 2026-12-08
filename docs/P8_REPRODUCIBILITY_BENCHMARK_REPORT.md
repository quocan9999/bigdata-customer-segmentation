# P8 — Tái lập, kiểm thử end-to-end, benchmark và sensitivity

Ngày thực nghiệm: 08/12/2026 (Asia/Ho_Chi_Minh). Evidence root: `outputs/p8-20261208T150917/`. Người dùng đã xác nhận nghiệm thu kỹ thuật AC-11, AC-A2 và toàn bộ các phần AC-A3 sau review độc lập mã nguồn/ZIP/số liệu/ảnh. Lượt hoàn thiện này chỉ sửa trình bày và bổ sung minh chứng, không chạy lại thực nghiệm. P1–P7 đã nghiệm thu; AC-01 vẫn mở trong quản lý. **Dừng tại P8, P9 chưa triển khai.**

## 1. Mục tiêu

Kiểm chứng AC-11 bằng một E2E thực trên cluster mới từ XLSX UCI; AC-A2 bằng Spark/HDFS nhiều quy mô; AC-A3 bằng maxIter, exact dedup và P99 cap ngoài kết quả seed P5. Bảo toàn nghiên cứu và sản phẩm đã nghiệm thu. Loại tiền tố KPI lặp chỉ ở lớp hiển thị.

## 2. Phạm vi

Run tái lập `p8-e2e-20261208T150917`; benchmark A `p8-benchmark-20261208T150917-r1`, B `p8-benchmark-20261208T150917-10x`; sensitivity `p8-sensitivity-20261208T150917`. Các namespace tách `/bigdata/reproduction/`, `/bigdata/benchmark/`, `/bigdata/sensitivity/`. Fixture/benchmark/sensitivity không được dùng làm nguồn Dashboard nghiên cứu. Không đổi model, RFM, mapping hoặc bundle P6 lịch sử. Không triển khai Word/PPT hay bộ nộp P9.

## 3. Môi trường

Windows11/WSL2, khoảng16GiB RAM/16logical CPU; Docker Linux engine khoảng7,57GiB. Một Worker/DataNode, standalone `spark://spark-master:7077`, executor2core/2g, driver768m, shuffle8; Worker khai báo2core/3g. Container limits NN2300m, DN1600m, master2000m, worker4100m; không tự tăng RAM. HDFS/scratch của cluster P8 trên ổ F do ổ C ít chỗ. Compose project `customer-segmentation-p8`, subnet10.204.8.0/24, host ports19870/18080/18081, độc lập project nghiên cứu cũ. Không dùng override P1 hoặc prune/xóa volume.

Hadoop3.4.2, Spark3.5.7, Python3.8.10; Java Spark OpenJDK11.0.27 Temurin11.0.27+6. Image P8 `customer-segmentation-spark-p8:3.5.7-py38-np1.24.4-sp1.10.1`, image ID `sha256:f62f77743988b8ffd1b09de56782294814ed78104d6282d7fda9feb9d91d2f0d`. Base images ghim digest, wheel ghim SHA-256. [Cấu hình](../docker-compose.p8.yml), [Dockerfile](../infra/spark/Dockerfile), [environment evidence](../outputs/p8-20261208T150917/environment/).

## 4. Dependency

Host Python3.11.9, OpenPyXL3.1.5, Streamlit1.68.0, Plotly7.2.0, pandas3.1.2, Jinja2 3.1.6 và dependencies chuyển tiếp khóa tại [requirements-host.lock.txt](../requirements-host.lock.txt). Spark image NumPy1.24.4/SciPy1.10.1, [wheel lock](../requirements-ml.lock.txt); driver và hai executor partitions import/binary operation PASS, không lấy thư viện từ `/tmp`. Probe application `app-20261208081806-0000`.

Clone riêng từ GitHub trên ổ F, venv mới, pip install lock mới hoàn toàn và pip check PASS; imports nằm trong venv clone. Verifier v1/v2 và sáu trang mới hoạt động khi chặn mạng ngoài/child processes; Windows asyncio socketpair loopback được phép. Không cần Docker/Java host cho demo offline. Clone kiểm source/CLI/offline, **không thực hiện lần huấn luyện E2E thứ hai trong clone**. [Clone receipt](../outputs/p8-20261208T150917/clone_validation.json).

PNG dùng môi trường riêng Python3.14.3/Matplotlib3.11.2/NumPy2.4.6/Pillow12.2.0; [plot requirements](../requirements-plots.txt). Không cài các phiên bản host vào Spark Python3.8.

## 5. Kiến trúc tái lập

Giữ nguyên verifier P6 v1 và manifest pin lịch sử. Bundle tái lập `dashboard-bundle-v2` có external `reproduction-trust-v1` do operator chỉ định, pin manifest/source/workbook/model/mapping/stage ledger. Không chấp nhận self-claimed complete hoặc trust nằm trong bundle. Producer xác minh semantic trước khi phát receipt cuối; loader hash mỗi lần, cache theo bytes đã xác minh và kiểm lại sau parse.

Host ghi chuỗi stage/config/source/artifact SHA; Spark đối chiếu upstream report với SHA độc lập do host truyền, snapshot dữ liệu và cây model trước khi dùng. Model selection phải nhận decision đúng run/model đã đo; mapping decision gắn profile SHA và được phân tích mới. Lần này mapping sinh từ thứ hạng hồ sơ mới (VIP cao M/F, thấp R; ít hoạt động R cao; hai nhóm còn lại theo R/F), không dùng nhãn C0–C3 lịch sử làm quy tắc. Chỉ dùng lại văn bản chiến lược theo vai trò. Cluster ID vẫn tùy ý.

Hai tree-hash có định nghĩa riêng: reproduction dùng JSON indent/newline của danh sách path/bytes/SHA; sensitivity dùng compact canonical JSON sorted relative files, bỏ file ẩn/_SUCCESS. Không so trực tiếp hai loại hash. Xem [contract](DATA_CONTRACT.md), [architecture](ARCHITECTURE.md).

## 6. Pipeline orchestration

[run_pipeline.ps1](../scripts/run_pipeline.ps1) gọi [pipeline.py](../scripts/pipeline.py), tái sử dụng helper P2–P6 qua [09_reproduce.py](../jobs/09_reproduce.py). Preflight Compose/HDFS/imports, run/output claim độc quyền trước ghi, namespace mới, fail-fast, command stdout/stderr/exit/timing, ledger SHA nối stage, chạy từng stage/through/resume/recover-only; không latest lookup. `--resume` rehash stage artifacts và local bundle; upstream Spark consumers/audit xác minh HDFS. Không coi local resume đơn thuần là kiểm toàn HDFS.

Đã chạy `--stage export --resume` thực: chỉ preflight và verified resume, không submit Spark/fit lại. Recovery HDFS put chỉ nhận file đã tồn tại nếu readback độc lập byte-identical, không ghi đè. Model/mapping gates và cách tạo decision có căn cứ tại [README](../README.md). Operator xác minh receipt ngoài bundle; checksum không thay thế quyền truy cập vào nguồn receipt tin cậy.

## 7. Kết quả end-to-end

Nguồn XLSX UCI có sẵn được checksum xác minh và **chuyển CSV mới**; không tải lại Internet trong lần này, không dùng clean/RFM/model lịch sử thay E2E. Workbook SHA `43465a06f2ccf7c8b5bd2892bc7defb52f97487934fe93b16ae4c3936424676d`; CSV SHA `7615e19743f2c3e8e641375743c276dbb0ed64a70cf210464ce72c335db3d221`.

| Stage | Trạng thái | Application ID | Giây Spark job (không cộng thành wall time pipeline) |
| --- | --- | --- | --- |
| prepare | complete | Host, không Spark | — |
| upload | complete | Host, không Spark | — |
| explore | complete | app-20261208082159-0001 | 41.72111993699946 |
| clean | complete | app-20261208082257-0002 | 69.95307551199949 |
| rfm | complete | app-20261208082422-0003 | 91.37192104000133 |
| train | complete | app-20261208082611-0004 | 628.2924915359981 |
| select | complete | app-20261208083915-0005 | 99.3498393819973 |
| profile | complete | app-20261208084147-0006 | 34.21664067500387 |
| export | complete | Host, không Spark | — |

Run có `541909 = 397884 + 144025`, 4338 khách, F18532, exact Monetary8911407.904000 GBP, AnalysisDate2011-12-10. 22 ứng viên thật đã fit/evaluate, chọn `kmeans-log_standard-k4-s42`, K4/seed42, silhouette0.4990315885741662; sizes0:1164/1:724/2:868/3:1582. Chọn K4 theo chất lượng/cân bằng/diễn giải; K2 silhouette cao hơn nhưng thô, raw K4 có ba nhóm cực nhỏ. Native silhouette chỉ so trực tiếp cùng không gian.

Bundle mới có 15 payload + manifest, external trust riêng; HDFS `/bigdata/reproduction/p8-e2e-20261208T150917/bundle/` có `_SUCCESS` và toàn bộ payload readback. [Bundle gate](../outputs/p8-20261208T150917/reproduction/bundle_validation.json), [decision](../outputs/p8-20261208T150917/reproduction/model_decision.json), [mapping](../outputs/p8-20261208T150917/reproduction/mapping_decision.json).

Read-only post-review audit `app-20261208091020-0011`: sáu stage reports authenticated, năm snapshots, hai model trees, pipeline reload/predictionCSV/source unchanged, 0 vi phạm, **0 model fits trong audit**. Unit fixtures sau đó có fit riêng; không tuyên bố mọi hoạt động sau audit đều 0 fit. [Audit](../outputs/p8-20261208T150917/post-review-audit/validation.json).

## 8. So sánh với lịch sử

[Đối chiếu](../outputs/p8-20261208T150917/e2e_data_comparison.json) lấy dữ liệu lịch sử làm reference, không ghi reference thành output. Raw/clean/rejected/customer/invoice/pairs và Decimal M đều khớp; full6-column RFM CSV byte-identical P4, full7-column prediction rows identical P5, ARI1.0 bất biến label. Silhouette và sizes của cả22 ứng viên khớp. P6 profiles/strategy semantics được kiểm độc lập; trust/model/mapping mới có run identity riêng, không đòi model binary SHA bằng model cũ do metadata khác run.

Baseline bảo toàn **2217 file**, 0 đổi/0 thiếu; bốn container nghiên cứu giữ ID/image/Created/StartedAt/Running. Main checkout giữ HEAD `a675fcf1c219c17bea65ac3f42b8cde095d517bf`, clean. HDFS historical/reproduction/benchmark/sensitivity đều HEALTHY. [Hash preservation](../outputs/p8-20261208T150917/preservation_final.json), [container check](../outputs/p8-20261208T150917/original_container_validation.json), [HDFS](../outputs/p8-20261208T150917/hdfs_integrity.json).

## 9. Benchmark

A application `app-20261208084601-0008`: 1/2/5×; B `app-20261208085357-0009`:1/10×. Mỗi application có một warm-up1× bỏ khỏi thống kê, ba lượt đo mỗi scale. Tổng15 lượt đo +2 warm-up; **không gộp hai baseline1×**. Nguồn CSV thật nhân bản xác định bằng crossJoin distributed, giữ nguyên8cột, duplicates và missingness; synthetic benchmark không phải khách mới. Không collect raw/clean toàn bộ về driver.

Elapsed ETL bắt đầu trước CSV read và kết thúc sau Parquet write hoàn tất, gồm P3 clean_frames và các action quality/duplicate/internal MEMORY_AND_DISK cache. Generation/input-write, validation/readback tách riêng; `output_write_seconds` nằm trong ETL, không cộng lại. Blocking unpersist/clearCache giữa lượt; OS/HDFS caches không flush. Resource sampling project5s cộng command jitter: maximum quan sát của tổngNN/DN/master/worker, **không phải exact peak**, CPU Docker có thể >100% do nhiều core. Observer E2E chỉ phủ08:21:58–09:21:58UTC, không phủ toàn bộ chuẩn bị.

| App/scale | Raw | Clean | Rejected | Input MiB | Median ETL s | Min–max s | Median rows/s | RAM GiB quan sát | n / gate |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- |
| A / 1× | 541,909 | 397,884 | 144,025 | 45.030 | 17.369986 | 17.038–21.703 | 31198.01 | 4.279 | 3 / PASS |
| A / 2× | 1,083,818 | 795,768 | 288,050 | 90.060 | 24.614128 | 20.891–30.256 | 44032.35 | 4.413 | 3 / PASS |
| A / 5× | 2,709,545 | 1,989,420 | 720,125 | 225.149 | 38.573156 | 38.359–38.708 | 70244.32 | 4.729 | 3 / PASS |
| B / 1× | 541,909 | 397,884 | 144,025 | 45.030 | 15.106792 | 14.406–15.973 | 35871.88 | 3.893 | 3 / PASS |
| B / 10× | 5,419,090 | 3,978,840 | 1,440,250 | 450.297 | 74.688021 | 74.141–75.396 | 72556.35 | 4.901 | 3 / PASS |

Sinh8file CSV/8blocks mỗi scale, HDFS block128MiB replication1; cùng shuffle8 nhưng Spark gộp file tự nhiên: read partitions2 ở1/2/5×,4 ở10×. Không cố đổi partitions theo scale ngoài cơ chế file reader mặc định. `output_partitions` là số partition của **Parquet readback**, khác số file đã ghi (10× có4file nhưng readback2). Input bytes gồm headers8file; không đòi đúng8byte overhead của CSV nguồn. Mọi trial raw=clean+rejected, money×scale, schema/count/distinct/readback PASS.

10× so baseline1× riêng B tăng thời gian khoảng4.944× cho10×rows; throughput tăng rồi gần bão hòa. Đây là chi phí cố định/cache/partitioning trên một Worker và workload cụ thể; không chứng minh linear scale-out, HA hay nhanh hơn pandas. Mẫu n3 nhỏ, không suy khoảng tin cậy mạnh hoặc áp dụng tài nguyên peak chính xác.

[Metrics A](../outputs/p8-20261208T150917/benchmark-r1/benchmark_metrics.csv), [B](../outputs/p8-20261208T150917/benchmark-10x/benchmark_metrics.csv), JSON lưu per-file/block/partition/write/validation/generation timings. First attempt app0007 thất bại permission trước đo, giữ log và không tính là trial.

Biểu đồ/caption Word/PPT: [P8.1 elapsed median + min/max](../report/P8/P8_01_ETL_Time.png), [P8.2 throughput](../report/P8/P8_02_Throughput.png), [P8.3 input/output bytes](../report/P8/P8_03_HDFS_Size.png), [P8.4 RAM quan sát](../report/P8/P8_04_Observed_RAM.png). A/B có baseline riêng trong hình.

## 10. Sensitivity

Application `app-20261208090140-0010`, K4/seed42/feature order R/F/M và cùng tham số đã lưu. MaxIter giữ preprocessing P5 **đã fit**; dedup/P99 mỗi kịch bản fit preprocessing mới một lần. ARI join theo common CustomerID, tất cả5case có4338 common/coverage1.0 ở cả reference và scenario; không mặc định coverage1 khi ID mất. Native silhouette giữa không gian refit khác nhau không dùng làm ranking cùng space.

| Scenario | maxIter/numIter | Native silhouette | ARI vs P5 | Sizes IDs0/1/2/3 | Training cost | Fit s | Exact scenario M GBP |
| --- | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| maxiter-30 | 30/30 | 0.499031589 | 1.000000000 | 1164/724/868/1582 | 3924.054297 | 12.429 | 8911407.904000 |
| maxiter-60 | 60/37 | 0.498312372 | 0.984294027 | 1159/723/877/1579 | 3923.489939 | 12.038 | 8911407.904000 |
| maxiter-100 | 100/37 | 0.498312372 | 0.984294027 | 1159/723/877/1579 | 3923.489939 | 11.673 | 8911407.904000 |
| exact-dedup | 30/30 | 0.495127222 | 0.908777503 | 892/716/1556/1174 | 3924.509367 | 26.649 | 8887208.894000 |
| monetary-p99-cap | 30/30 | 0.502231918 | 0.961014146 | 1183/744/866/1545 | 3865.030676 | 9.893 | 6832261.744000 |

30 chạm iteration limit;60/100 dừng ở37, cùng nghiệm đo/cost/sizes; ARI so30 khoảng0.984294. Không suy global optimum hoặc lấy fit time đơn lẻ làm benchmark tốc độ hội tụ.

Exact dedup8normalizedcolumns:397884→392692, bỏ5192rows,951khách M đổi; F18532 và tập4338khách giữ nguyên, Mdelta−24199.010000 GBP. Chính sách giả định khác, **không chứng minh duplicate là lỗi giao dịch**. P99 Monetary cap xác định trước, approxQuantile relativeError0.001, ngưỡng17654.540000 GBP,47khách affected, feature-Mdelta−2079146.160000; M capped không phải tiền thực mất đi. Nguồn/mô hình/bundle chính không thay đổi.

[Metrics/report](../outputs/p8-20261208T150917/sensitivity/sensitivity_report.json), [P8.5 maxIter](../report/P8/P8_05_MaxIter_Sensitivity.png), [P8.6 policy sensitivity](../report/P8/P8_06_Policy_Sensitivity.png). P5 seed42/123/2026 giữ nguyên bằng chứng đã nghiệm thu, không gọi đó là seed run P8 mới.

## 11. Kiểm thử hồi quy

Host130discovered:96pass,34Spark skip,0fail. Container local[2]66discovered:62pass,4host-evidence skip,0fail. **Cả34hostSparkskip đã đối chiếu test identity và pass container**; bốn container skips là guards dữ liệu lịch sử đã pass host. Không cộng hai tổng thành unique passed. Standalone/HDFS integration được chứng minh riêng bằng E2E/benchmark/sensitivity/audit, không gọi localunit là standalone.

Guard tests: unsafe run/path, output/HDFS overwrite, changed source/config/artifacts, fail-fast, incomplete/fixture/benchmark/sensitivity trust, altered model/mapping, semantic corruption dù resealhash, post-cache byte/mtime tampering, wrong counts/ID/date/Decimal/quantile rank. RED/GREEN logs giữ đủ. Historical v1 verifier không sửa.

Dashboard:17P7 tests trong host suite; sáu trang bundle mới AppTest pass ở worktree và clone. Browser thật mới kiểm overview/quality1440×1000 đúng KPI/charts/noerrors; không gọi là sáu browser checks mới. P7 cũ18browser checks giữ lịch sử. Fix tiền tố KPI giữ văn bản gốc ở disclosure, active manifest checksum đã đúng bundle mới.

[Host log](../outputs/p8-20261208T150917/logs/host-regression-final.txt), [container summary](../outputs/p8-20261208T150917/spark-tests/summary.json), [coverage receipt](../outputs/p8-20261208T150917/test_results.json), [clone offline receipt](../outputs/p8-20261208T150917/clone_validation.json), [resume log](../outputs/p8-20261208T150917/logs/resume-final.txt). Python AST/PowerShell AST/CLI help/pip check và10PNG decode/SHA PASS;6hình curated và4hình benchmark gốc.

## 12. Các lỗi đã xử lý

| Phát hiện thực tế | Sửa và kiểm chứng |
| --- | --- |
| NumPy/SciPy P5 cài tạm | Image hash-locked driver/worker; standalone import/binary probe |
| Model tree/report tự khai thiếu trust | Hash model trước chọn, expected upstream report SHA độc lập và read-only audit |
| Export resume tự đưa manifest vào danh sách | Loại manifest cũ, hash đủ payload và gate trước receipt; idempotent probe |
| HDFS publication retry gặp file đã tồn tại | Chỉ nhận readback identical, khác byte fail; log exit1 giữ nguyên |
| RFM median rank verifier dùng sai tolerance profile | RFM approxQuantile err0.001 có rank tolerance đúng, profiles accuracy10000 giữ riêng; RED/GREEN; không sửa giá trị đo |
| Benchmark parent permission | Tạo/chown parent mới chuyên biệt; không đổi quyền `/bigdata`/data cũ; giữ app0007 thất bại |
| KPI tiền tố trùng | Presentation-only; không sửa SuggestedKPI gốc |
| Sidebar dùng SHA P6 khi bundle v2 | SHA của manifest đang verify, regression và clone6pages |
| Clone validation harness | Bỏ comment khi so pipfreeze; Windows asyncio cần loopback socketpair. Giữ failed-harness logs; không thay dependency/data để ép pass |

## 13. Hạn chế

Một máy, một Worker/DataNode; trials tuần tự, warm cache OS, n3/scale, sampled resource maxima. Chưa đo cloud/multi-machine/failover/pandas tốc độ hay cold-cache. Chưa kiểm lần thứ hai fulltraining từ clone hoặc hệ điều hành khác; clone dependency/offline kiểm độc lập, cluster mới E2E thật đã có. Source downloaded XLSX được dùng lại sau SHA, nhánh download có sẵn nhưng không thử tải mới. RFM/profile quantile xấp xỉ theo rank; Decimal tiền đối soát exact.

AC-01 chưa có xác nhận giảng viên. KPI chỉ là đề xuất, không phải campaign lift/churn đã đo. Ngày 09/12/2026 đã nhận đủ tám ảnh P8 nguyên bản, gồm năm Terminal và ba UI. Trước đó công cụ browser lỗi/từ chối lưu ảnh và lệnh mở URL bị policy chặn; không vượt chặn hoặc tạo ảnh thay thế. Người dùng đã tự chụp và xác nhận review ba ảnh UI đạt yêu cầu. Scientific PNG được tạo từ số liệu thật, không phải ảnh dựng UI.

## 14. Danh sách thay đổi và bàn giao

Môi trường: Compose P8, Dockerfile/lock, source identity, environment/resource probes. Pipeline: orchestrator/helpers/adapters/audit, externaltrust v2 verifier, launcher và version dispatch loader; regressiontests. Thực nghiệm: benchmark/sensitivity jobs+runners, reusable unit runner, plot/display scripts. Tài liệu: README, architecture/contract/experiment/implementation/acceptance/rubric/handoff, P8 plan/report. `report/P8/` có6PNG/results/manifest; ảnh P7 bổ sung7file gốc/caption/manifest, không commit lại source P7.

Các commit P8 gốc trên `develop` tách theo lỗi/môi trường/tái lập/thực nghiệm/tài liệu; không force/rebase/main checkout. Receipt cuối [git_delivery.json](../outputs/p8-20261208T150917/git_delivery.json) ghi HEADlocal/remote/clone và main. Giữ source/raw/model/log/ZIP/venv/cache ngoài Git; source snapshot nằm trong ZIP. Handoff bundle nhỏ có manifest+provenance và externaltrust; nhận bundle từ người bàn giao hoặc tự tái lập theo README, không tự chọn latest.

[Evidence ZIP](../outputs/p8-20261208T150917-evidence.zip), [SHA-256](../outputs/p8-20261208T150917-evidence.zip.sha256), [ZIP gate](../outputs/p8-20261208T150917/zip_validation.json). Manifest evidence kê bytes/SHA toàn bộ member; gate CRC/entryset/hash/status complete và PNG decode. ZIP chứa source/config/log/results/bundle nhỏ và bản sao bundle P6 gốc tại `handoff/historical_bundle/`; không copy raw47MB, workbook23MB, Dockerimages, HDFS replicas hay binarymodels. Source identities/URI/tree hashes và lệnh dựng lại được cung cấp. Git delivery/ZIP validation là receipt hậu đóng băng nằm ngoài ZIP; không tự sửa manifest để tạo vòng hash.

## 15. Acceptance criteria

| ID | Kết quả kỹ thuật P8 | Bằng chứng / giới hạn |
| --- | --- | --- |
| AC-11 | PASS kỹ thuật; người dùng đã nghiệm thu | Fresh image+standalone E2E, clone install/offline6pages, trust guards, full regression, preservation, README |
| AC-A2 | PASS kỹ thuật; đã nghiệm thu | 1/2/5/10× thật,15trial+2warmup, reconciliation, sampled resource, PNG, giới hạn n3/mộtWorker |
| AC-A3 seeds | PASS đã nghiệm thu P5 | seed42/123/2026 lịch sử; không tái gán thành runP8 |
| AC-A3 maxIter | PASS kỹ thuật; đã nghiệm thu | 30/60/100, actual30/37/37, silhouette/cost/ARI/coverage |
| AC-A3 duplicate | PASS kỹ thuật; đã nghiệm thu | exact8columns, per-customer delta, refit alternative scenario |
| AC-A3 outlier | PASS kỹ thuật; đã nghiệm thu | A-priori P99cap,47affected, ARI/coverage; feature scenario |
| AC-01 | MỞ | Chờ giảng viên duyệt, quản lý-only; không hiển thị Dashboard |
| AC-10 | Đã nghiệm thu P7 | Chỉ sửa cosmetic và checksum identity trongP8, sixpage regression |
| P9 / AC-12–14 | CHƯA TRIỂN KHAI | Word/PPT/bộ nộp chỉ có dữ liệu/ảnh/caption bàn giao |

## 16. Chụp ảnh minh chứng và chốt sau review

Đã hoàn tất **8/8 PNG screenshot** nguyên byte: năm ảnh Terminal1440×852px, hai ảnh HDFS/Spark1912×962px và ảnh Dashboard1912×1491px. Tất cả decode/load thành công; nguồn, bytes và SHA tại [manifest ảnh](../report/screenshots/P8/manifest.json), caption tại [README ảnh](../report/screenshots/P8/README.md). Năm ảnh Terminal là replay JSON/CSV/log đã lưu, không lần chạy Spark mới. Ảnh validation giữ đúng receipts trước nghiệm thu: code kiểm clone de9d8bb và HEAD bàn giao cũ59255a6; không sửa ảnh để thay trạng thái lịch sử.

| Ảnh | Trạng thái |
| --- | --- |
| P8_01_Environment_Reproduction.png | Đã lưu, probe app0000 và driver/executor khớp |
| P8_02_End_To_End_Pipeline.png | Đã lưu,9stage và apps0001–0006 khớp; host prepare/upload/export |
| P8_03_HDFS_Benchmark.png | Đã lưu; hai run r1/10x đúng namespace HDFS /bigdata/benchmark/ |
| P8_04_Spark_Benchmark_Applications.png | Đã lưu; đúng cluster P8, đủ 12 ứng dụng lịch sử và Worker ALIVE |
| P8_05_Benchmark_Results.png | Đã lưu, baseline A/B và metrics khớp |
| P8_06_Regression_Validation.png | Đã lưu, audit0011/host96/container62 và receipts đúng mốc |
| P8_07_Sensitivity_Results.png | Đã lưu, app0010 và5scenario khớp |
| P8_08_Dashboard_Reproduced_Bundle.png | Đã lưu; Tổng quan và sidebar run/model/schema/checksum đúng bundle tái lập |

[Kiểm kê ảnh](P8_SCREENSHOT_GUIDE.md) đã đủ tám ảnh, không còn ảnh UI chờ bổ sung. HDFS hiển thị đúng hai run benchmark. Spark Master thuộc subnet P8 10.204.8.0/24, có E2E apps0001–0006, benchmark0008/0009, sensitivity0010 và audit0011; vẫn giữ app0007 lỗi permission trước đo. FINISHED trên UI không thay driver exit/gate.

Ảnh Dashboard hiển thị run `p8-e2e-20261208T150917`, schema `dashboard-bundle-v2`, model `kmeans-log_standard-k4-s42`, 4.338 khách, 18.532 hóa đơn, khoảng8,91triệu GBP và bốn phân khúc. SHA-256 trên ảnh được ghép các dòng hiển thị và khớp bytes manifest/external trust: `bc09be79f81ef383876698a65d3b6531cde3c391b6873be046b897b72272f74e`. Dashboard offline không có Spark Application ID riêng. 0 B trên dòng thư mục HDFS không phản ánh kích thước dữ liệu bên trong.

### Sửa ba biểu đồ trình bày

Chỉ regenerate `P8_02_Throughput.png`, `P8_03_HDFS_Size.png`, `P8_04_Observed_RAM.png` từ saved sources. HDFS-size dùng grouped bars CSV/Parquet cạnh nhau, MiB/trục0, không cộng hai loại và không quy toàn mức giảm cho nén. RAM title “Observed project RAM during ETL”, caption NameNode + DataNode + Spark Master + Spark Worker, sampled maximum, không exact peak/wholehost hoặc P1–P7. Throughput bỏ câu về time bars; giữ mộtWorker/2cores/2g,3trial/warm-up excluded, deterministic replicas và baseline A/B riêng.

PNG ETL01/maxIter05/policy06 giữ nguyên byte, dùng bản độ phân giải cao từ repository, không dùng ảnh chat giảm độ phân giải. `results.json`, benchmark CSV/JSON, sensitivity JSON, RFM/prediction/model/bundles và toàn bộ ZIP/log lịch sử không đổi. [Chart manifest](../report/P8/manifest.json) có bytes/resolution/SHA mới, source hashes, SHA trước và lý do. Bản trước truy xuất ở Git59255a6/ZIP gốc; không sửa ZIP để chèn ảnh mới. Sáu PNG được decode/hash; đã mở kiểm trực quan cả ba ảnh mới, không cắt tiêu đề/nhãn/legend/caption.

### Biên bản kiểm tra nhẹ sau sửa

Syntax Python, partial-render guards, PNG decode/size/SHA, screenshot/chart manifests, số liệu từ nguồn, link tài liệu, git diff/check và preservation baseline được kiểm; không chạy toàn Spark pipeline, model training, benchmark hoặc sensitivity. [Receipt finalization](../outputs/p8-finalization-20261208T215943/finalization_validation.json) tách riêng với gate ZIP P8 gốc, [receipt Git của lượt finalization trước](../outputs/p8-finalization-20261208T215943/git_delivery.json) ghi commit ở mốc đó. Đây là receipt của lượt hoàn thiện trước. Ngày 09/12/2026 đã hoàn tất bổ sung ba UI, hồ sơ đủ 8/8; nghiệm thu kỹ thuật giữ nguyên, P9 chưa triển khai.

### Hoàn tất tám ảnh ngày 09/12/2026

Ba ảnh UI đã được người dùng xác nhận review đạt yêu cầu, sao chép nguyên byte từ attachment đã nhận; không resize/crop/nén lại. Kiểm tra tám PNG, manifest, định danh, hash bundle, caption/link tài liệu và bảo toàn dữ liệu/biểu đồ/ZIP; không chạy lại thực nghiệm. [Manifest ảnh](../report/screenshots/P8/manifest.json) là kiểm kê hiện hành, các receipt 5/8 và ZIP trước đó giữ đúng trạng thái lịch sử. Commit bổ sung chỉ gồm ba PNG, manifest/README ảnh và tài liệu; dừng tại P8, chưa tạo Word/PPT/ZIP nộp bài P9.
