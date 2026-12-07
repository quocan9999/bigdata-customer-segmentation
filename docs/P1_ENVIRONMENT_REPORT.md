# Biên bản P1 — xác minh môi trường Big Data

**Kết luận:** AC-02 đạt trên máy kiểm thử ngày **08/12/2026** và **đã được người dùng xác nhận nghiệm thu**. Đã bổ sung đủ 4 ảnh UI thực tế do người dùng chụp thủ công. Spark standalone thực sự đọc HDFS, ghi Parquet và đọc lại khớp nội dung. Đây là probe tổng hợp 1 dòng, **không phải dữ liệu nghiên cứu, ETL, RFM hoặc kết quả phân cụm**. P1 đang được chuẩn bị commit; P2 chờ prompt tiếp theo của người dùng.

- Run ID: `p1-20261208T022333` (giờ Asia/Saigon, UTC+07).
- Spark application thành công: `app-20261207192819-0002` (application ID dùng giờ UTC của container).
- Repository: `bigdata-customer-segmentation`, commit nền `a675fcf`, nhánh `main` sạch trước khi thực hiện.
- Checkout triển khai: worktree P1, nhánh `codex/p1-environment-verification`; đường dẫn tuyệt đối chỉ nằm trong bằng chứng local. Không push hoặc merge vào `main`.
- Người thực hiện thao tác: coding agent theo yêu cầu người dùng; chưa gán tên hay tỷ lệ đóng góp cho sinh viên.
- Log và dữ liệu chứng minh: [outputs của lần chạy](../outputs/p1-20261208T022333/), nằm ngoài Git theo `.gitignore` hiện có. [ZIP minh chứng](../outputs/p1-20261208T022333-evidence.zip) dùng để bàn giao riêng.
- Bổ sung sau lần chạy: [4 ảnh UI nguyên bản và manifest SHA-256](../report/screenshots/P1/), do người dùng cung cấp và xác nhận nghiệm thu ngày 08/12/2026. [ZIP bổ sung UI](../outputs/p1-ui-supplement-20261208.zip) được tạo riêng; log, manifest và ZIP của lần chạy gốc giữ nguyên từng byte.

## 1. Rà soát yêu cầu và tính nhất quán

Đã đọc `AGENTS.md`, `README.md`, toàn bộ 9 tài liệu Markdown trong `docs/` và nội dung Word `Ke hoach Do an mon hoc Nhap mon Big data_SV (1).docx` (kể cả bảng). Không sửa file Word nguồn.

| Đối chiếu | Kết quả |
| --- | --- |
| Đề tài 6 trong Word ↔ PROJECT_SPEC | Thống nhất HDFS/Spark, RFM, K-means hoặc Bisecting K-means, phân tích nhóm và chiến lược chăm sóc/tiếp thị |
| Rubric Word ↔ RUBRIC_MAPPING | 6 mục, tổng 10 điểm: 1 + 2 + 2,5 + 2,5 + 1 + 1; không tự chia điểm hoặc cam kết điểm số |
| FR-01 ↔ P1 ↔ AC-02 | Thống nhất: DataNode live, Worker ALIVE, Spark cluster đọc và ghi HDFS |
| Kiến trúc ↔ Compose hiện có | 1 NameNode + 1 DataNode, 1 Spark Master + 1 Worker; replication=1; không thêm YARN/Kafka/database/cloud |
| Smoke test cũ ↔ gate | Chưa đủ: chỉ đọc và đếm dòng; không kiểm tra đúng nội dung hoặc ghi–đọc lại. Đã mở rộng trong P1 |
| Contract ETL/RFM/ML/export | Giữ nguyên; chưa triển khai hoặc đánh dấu nghiệm thu |
| P0 và lịch giảng viên | Chưa có bằng chứng dataset được duyệt, phân công tên thành viên hoặc lịch nộp đã xác nhận. Word ghi tuần 5–6 ở mô tả và 6–7 ở bảng; tài liệu nhóm đã ghi nhận đúng sự lệch này |

P1 được người dùng yêu cầu thực hiện riêng; việc đạt P1 không có nghĩa P0, AC-01 hoặc các tiêu chí pipeline đã hoàn tất.

## 2. Môi trường đã đo

| Thành phần | Kết quả quan sát |
| --- | --- |
| Host | Windows 11 Home, build báo bởi WSL `10.0.26300.9974`; CPU i7-13620H, 10 cores/16 logical processors; RAM hệ điều hành báo `16390132 KiB` |
| Docker Desktop | `4.83.0.234302`; ban đầu chưa chạy, đã khởi động bản cài sẵn |
| Docker Engine / Compose | Engine/CLI `29.6.2`; Compose `v5.3.1`; context `desktop-linux`; engine Linux x86_64 |
| WSL | `2.6.3.0`; kernel `6.6.87.2`; distro `docker-desktop` Running, VERSION 2 |
| Tài nguyên engine | Docker info báo 16 CPU, RAM `8128745472` byte; không tự đổi `.wslconfig` hoặc cài lại Docker |
| HDFS server | Hadoop `3.4.2`, Java `1.8.0_212`; 1 DataNode live, safemode OFF |
| Spark | `3.5.7`, Scala `2.12.18`, Java `11.0.27`, Python `3.8.10` |
| Hadoop client trong Spark | JAR `hadoop-client-api-3.3.4.jar`; khác phiên bản server nhưng I/O thật đã chạy thành công; không tự thay thư viện |
| Worker / executor | Worker ALIVE, 2 cores/3072 MiB; executor của test được cấp 2 cores/2048 MiB trên Worker, driver 768 MiB |
| Persistent storage | Dùng lại `customer-segmentation-bigdata_namenode-data` và `..._datanode-data`, đã tồn tại từ 19/10/2026; không xóa/format |

Các image cần thiết đã có trong cache, vì vậy không chạy `docker compose pull` hoặc cài package mới. Image digest thực nằm trong `logs/26-image-digests.txt`. `wsl --status` cảnh báo WSL1 chưa bật; không chặn backend WSL2 nên không bật thêm Windows feature.

Log container dùng UTC ngày 07/12/2026 khoảng 19:25–19:32; tương ứng giờ Việt Nam ngày 08/12/2026 khoảng 02:25–02:32. Không sửa timestamp để làm đẹp báo cáo.

## 3. Lỗi phát hiện và xử lý tối thiểu

### Docker engine chưa chạy

Lệnh đầu `docker version` có client nhưng không kết nối được pipe `dockerDesktopLinuxEngine`. Đã mở Docker Desktop cài sẵn, chờ engine và kiểm tra lại Linux engine thành công. Không cài lại hoặc xóa dữ liệu Docker.

### Cạn subnet mặc định

`docker compose up -d` đầu tiên trả exit 1: `all predefined address pools have been fully subnetted`. Đã kiểm tra `docker network ls/inspect` cùng `Get-NetRoute`; các pool mặc định có nhiều mạng của project khác chiếm dụng.

Dòng lỗi trên được quan sát trong đầu ra công cụ ở lần khởi động thất bại; transcript `logs/03-services-start.txt` chỉ lưu mã thoát 1, không capture đầy đủ native stderr. Không tái tạo lỗi bằng cách xóa mạng đang hoạt động và không bổ sung stderr giả vào transcript.

Chỉ thêm `networks.bigdata.ipam.config.subnet` vào Compose, mặc định `10.203.6.0/24`, cho phép đổi bằng `BIGDATA_SUBNET`. Subnet này không trùng các mạng Docker và tuyến IPv4 quan sát được trên máy tại thời điểm kiểm tra. Sau sửa, Compose khởi động thành công. Không prune mạng, không đổi cấu hình daemon toàn máy, không đổi kiến trúc.

### Probe cũ sai nội dung nhưng test cũ vẫn pass

HDFS đã có `/bigdata/smoke/probe.txt` với nội dung thực `hdfs_and_spark_okn` (18 byte, không phải ký tự xuống dòng đúng). Test cũ chỉ `count()==1`, nên exit 0 dù nội dung sai. Lệnh mẫu cũ phải đi qua hai lớp PowerShell/bash, dễ sai escape; không dùng lại cách tạo probe này.

Giữ nguyên file cũ. Probe đúng được tạo bằng `WriteAllText` trên host (ASCII, newline thật), `docker compose cp` rồi `hdfs dfs -put` không dùng `-f`, vào namespace mới của run. Job mới kiểm tra cả nội dung và số dòng; trường hợp file cũ giờ bị từ chối đúng với exit 1.

### Owner thư mục ghi HDFS

`namenode` chạy user `hadoop` còn Spark chạy user `spark`. Thư mục probe mới tạo ban đầu có owner hadoop, mode 755. Chỉ đổi owner **thư mục vừa tạo** `/bigdata/smoke/p1-20261208T022333` sang `spark`. Không dùng `chmod -R 777 /bigdata` hoặc sửa quyền dữ liệu cũ. File input đọc được; output do Spark sở hữu.

## 4. Kết quả kiểm thử thực tế

| Kiểm thử | Kết quả / bằng chứng |
| --- | --- |
| Compose config | Exit 0; `logs/17-compose-config.txt` |
| Services | 4 dịch vụ chính Up, `hdfs-init` Exited (0), trạng thái bình thường; `logs/18-compose-ps.txt` |
| NameNode/DataNode | `Live datanodes (1)`, không missing/corrupt blocks; `logs/19-hdfs-report.txt` |
| Safemode | OFF; `logs/20-hdfs-safemode.txt` |
| Spark Master/Worker | Master ALIVE, 1 Worker ALIVE; `spark-master-final.json`, `spark-worker-final.json` |
| HDFS/Spark UI | NameNode 9870, Master 8080, Worker 8081 đều HTTP 200; `ui-http-results.jsonl`, 3 file `*-ui.html` và NameNode JMX JSON |
| Ảnh UI bổ sung và nghiệm thu | Đủ 4 ảnh NameNode, DataNode, Spark Master, Spark Worker do người dùng chụp thủ công; `report/screenshots/P1/manifest.json` ghi nguồn và hash; người dùng xác nhận P1 đạt AC-02 |
| Test cũ | Exit 0, đọc 1 dòng nhưng nội dung sai; chỉ là baseline cho thấy thiếu kiểm tra; `logs/07-original-read-smoke.txt` |
| Negative: probe sai | Exit 1, `Probe must contain exactly one line: hdfs_and_spark_ok`; `logs/09-negative-invalid-probe.txt` |
| Positive: Spark đọc–ghi–đọc lại | Exit 0; nguồn 1 dòng đúng, ghi Parquet HDFS, đọc lại 1 dòng khớp; `logs/11-roundtrip-smoke.txt`, `smoke-result.json` |
| Executor thực trên Worker | App `app-20261207192819-0002/0`, Worker `worker-20261207192507-10.203.6.5-41063`; driver log ghi executor RUNNING, Worker JSON có executor tương ứng |
| Negative: chạy lại cùng output | Exit 1 với `[PATH_ALREADY_EXISTS]`; checksum output trước/sau giống nhau; `logs/12-negative-no-overwrite.txt`, `checksum-before-collision.txt`, `checksum-after-collision.txt` |
| CLI trên Python 3.8 container | `--help` exit 0; run_id có `../` và URI `file://` đều exit 2 trước khi mở Spark; `cli-checks.json` |
| HDFS integrity của namespace test | FSCK `HEALTHY`, 3 files/2 blocks/580 byte, replication=1, 0 missing/corrupt; `logs/21-hdfs-fsck.txt` |

Exit 1 của hai negative test là **kết quả mong đợi**, không phải lỗi môi trường còn tồn tại. Spark Master có thể ghi app FINISHED khi driver đóng SparkContext dù Python báo kiểm thử FAIL; nghiệm thu dựa cả exit code và marker kết quả, không dựa riêng nhãn FINISHED.

Nguồn: `hdfs://namenode:8020/bigdata/smoke/p1-20261208T022333/probe.txt`.

Output: `hdfs://namenode:8020/bigdata/smoke/p1-20261208T022333/roundtrip` gồm `_SUCCESS` và một part Parquet 562 byte. Đây là kích thước quan sát của probe, không được dùng làm số liệu dataset hay benchmark.

Marker trích từ log thành công:

```text
SMOKE_TEST_RUN_ID: p1-20261208T022333
SMOKE_TEST_MASTER: spark://spark-master:7077
SMOKE_TEST_APPLICATION_ID: app-20261207192819-0002
SMOKE_TEST_ROW_COUNT: 1
SMOKE_TEST_READBACK_ROW_COUNT: 1
SMOKE_TEST_STATUS: PASS
SPARK_SUBMIT_EXIT_CODE=0
```

## 5. Các lệnh đã chạy và cách tái lập

Lệnh thực, argv, thời điểm, stdout/stderr và exit code của các kiểm tra cuối được lưu trong `verification-commands.json` cùng `logs/15-*.txt` đến `logs/29-*.txt`. Các transcript đầu chỉ hỗ trợ diễn biến, không thay thế các file stdout/stderr được capture trực tiếp này.

Các nhóm lệnh đã chạy:

```powershell
git status --short --branch
git log -3 --oneline
docker version
docker compose version
docker context show
wsl --version
wsl --status
wsl --list --verbose
docker info --format '{{json .}}'
docker image ls
docker volume inspect customer-segmentation-bigdata_namenode-data customer-segmentation-bigdata_datanode-data
docker network ls
Get-NetRoute -AddressFamily IPv4
docker compose config
docker compose up -d
docker compose ps -a
docker compose exec -T namenode hdfs dfsadmin -report
docker compose exec -T namenode hdfs dfsadmin -safemode get
docker compose exec -T namenode hdfs fsck /bigdata/smoke/p1-20261208T022333 -files -blocks -locations
docker compose logs --no-color
docker stats --no-stream
```

Ngoài ra đã đọc metadata hai volume qua container busybox mount read-only, lấy checksum part Parquet bằng `hdfs dfs -checksum`, xác minh phiên bản bằng `hdfs version`, `spark-submit --version` và `python3 --version`, kiểm tra UI bằng HTTP GET/JSON. Không chạy `down -v`, `volume rm`, `network prune`, `hdfs dfs -rm` hoặc `namenode -format`.

Lệnh Spark thành công thực tế:

```powershell
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.memory=768m --conf spark.executor.memory=2g --conf spark.executor.cores=2 --conf spark.cores.max=2 /opt/project/jobs/00_verify_hdfs.py --input-uri hdfs://namenode:8020/bigdata/smoke/p1-20261208T022333/probe.txt --run-id p1-20261208T022333
```

Không chạy lại nguyên run_id trên để mong pass: output đã tồn tại. Dùng quy trình tạo run mới trong README, rồi chạy lệnh với input/run_id mới. Không xóa output cũ để ép test pass. Log negative ghi nhận việc cố ý chạy lại chính lệnh trên và kiểm chứng không ghi đè.

## 6. Tệp thay đổi và quyết định kỹ thuật

| Tệp | Thay đổi |
| --- | --- |
| `docker-compose.yml` | Chỉ thêm subnet IPAM có thể override cho bridge hiện có |
| `jobs/00_verify_hdfs.py` | Thêm tham số input/run_id, kiểm tra cluster và nội dung, ghi Parquet không overwrite, đọc lại so khớp, marker/JSON/exit code, luôn dừng Spark |
| `README.md` | Hướng dẫn probe an toàn với PowerShell, lệnh ghi–đọc, lỗi đã gặp, trạng thái và giới hạn P1 |
| `docs/IMPLEMENTATION_PLAN.md` | P1 đạt AC-02, đã được người dùng nghiệm thu; không đánh dấu phase sau |
| `docs/ACCEPTANCE_CRITERIA.md` | Chỉ đánh dấu AC-02 với run/application ID và nguồn bằng chứng |
| `docs/RUBRIC_MAPPING.md` | Cập nhật E02, không đổi rubric hoặc điểm |
| `docs/ARCHITECTURE.md` | Đồng bộ trạng thái hạ tầng và giải thích subnet; giữ nguyên kiến trúc |
| `docs/P1_ENVIRONMENT_REPORT.md` | Biên bản này, phục vụ phần môi trường/kiểm thử của Word/PPT |
| `report/screenshots/P1/` | 4 ảnh UI nguyên bản do người dùng cung cấp và manifest nguồn/hash; không chỉnh sửa ảnh |

Các quyết định: dùng subnet riêng thay vì dọn mạng project khác; namespace probe mới và `errorifexists` thay vì ghi đè; sửa owner đúng thư mục test thay vì nới quyền toàn HDFS; giữ phiên bản/mô hình triển khai; không đưa số liệu probe vào pipeline nghiên cứu. Rủi ro còn lại: subnet có thể trùng LAN/VPN trên máy khác, cần override; probe nhỏ chưa chứng minh tài nguyên đủ cho full pipeline.

## 7. Minh chứng UI bổ sung và nghiệm thu của người dùng

**Trạng thái hiện tại:** đã có đủ 4 ảnh UI thực tế do người dùng chụp thủ công và cung cấp trong chat. Ảnh được sao chép nguyên byte, không cắt, chỉnh sửa hoặc tạo lại. Thời điểm chụp chính xác chưa được cung cấp nên manifest để `capture_timestamp=null`; thời điểm tiếp nhận/lưu được ghi riêng, không thay cho thời điểm chụp.

| Ảnh | Nội dung quan sát và chú thích dùng cho Word |
| --- | --- |
| [P1_01_HDFS_NameNode.png](../report/screenshots/P1/P1_01_HDFS_NameNode.png) | NameNode `namenode:8020` active, Hadoop 3.4.2, safemode off, 1 live node; cluster ID khớp log P1 |
| [P1_02_HDFS_DataNode.png](../report/screenshots/P1/P1_02_HDFS_DataNode.png) | DataNode `10.203.6.4:9866` in service, phiên bản 3.4.2; giao diện Datanode Information hiển thị 1 node |
| [P1_03_Spark_Master.png](../report/screenshots/P1/P1_03_Spark_Master.png) | Master ALIVE, 1 Worker ALIVE, 2 cores/3 GiB; lịch sử có app thành công `app-20261207192819-0002` và các lượt kiểm thử khác |
| [P1_04_Spark_Worker.png](../report/screenshots/P1/P1_04_Spark_Worker.png) | Worker `worker-20261207192507-10.203.6.5-41063`, lịch sử executor của app `...0002`; tại thời điểm chụp không có executor đang chạy |

Ảnh Worker hiển thị executor đã kết thúc với nhãn `KILLED`; không dùng riêng nhãn này hoặc nhãn `FINISHED` của Master để suy ra kiểm thử pass/fail. Kết quả nghiệm thu vẫn đối chiếu exit code 0, marker đọc–ghi–đọc lại và log của app `...0002`. Các giá trị dung lượng/số block trên ảnh là trạng thái UI lúc người dùng chụp; không thay thế số liệu trong snapshot log trước đó.

**Giữ lịch sử bằng chứng:** bộ ZIP gốc không có screenshot vì lần chạy đầu công cụ chụp bị giới hạn đường dẫn và lệnh Chrome headless bị từ chối (`blocked by policy`). Đây là giới hạn của lần thu thập trước, nay được bổ sung bằng ảnh do người dùng cung cấp; không sửa lại log/manifest/ZIP gốc để làm như ảnh đã tồn tại khi đó. Bộ bổ sung có manifest nguồn/hash và biên nhận kiểm tra hash của toàn bộ bằng chứng gốc.

Đoạn diễn giải có thể đưa vào Word: “Nhóm đã kiểm tra môi trường cục bộ gồm HDFS 3.4.2 và Spark 3.5.7 standalone trên Docker Desktop/WSL2. DataNode và Worker đăng ký thành công. Với probe kiểm thử tách riêng dữ liệu nghiên cứu, Spark đọc một dòng từ HDFS, ghi Parquet và đọc lại khớp nội dung. Kết quả này xác nhận đường kết nối lưu trữ–xử lý, chưa đánh giá pipeline RFM hoặc chất lượng phân cụm. Bốn ảnh UI thực tế chụp thủ công được bổ sung cùng log của lần chạy.” Nhóm cần tự xác nhận trách nhiệm và đóng góp trước khi nộp.

Không có lỗi kỹ thuật chặn P1 còn mở tại thời điểm kiểm tra cuối; thiếu ảnh UI đã được giải quyết bằng 4 ảnh thủ công. Các giới hạn còn lại: một DataNode/Worker không có HA; Docker engine khoảng 7,57 GiB RAM còn cần đo lại khi chạy dataset; chưa có dữ liệu/mô hình/dashboard thực; P0 còn việc xác nhận của nhóm.

**Nghiệm thu và bước tiếp theo:** người dùng đã xác nhận “P1 đạt AC-02” và yêu cầu chuẩn bị commit P1. P2 chưa bắt đầu; chỉ tiếp tục theo prompt tiếp theo của người dùng, đồng thời làm rõ việc duyệt dataset. Không chạy lại smoke test, thay đổi dịch vụ hoặc dữ liệu HDFS chỉ để bổ sung ảnh trong lượt cập nhật này.

## 8. Rà soát độc lập và ghi chú nhỏ

Reviewer chỉ đọc diff và bằng chứng đã lưu, xác nhận các kiểm thử chính, không phát hiện vấn đề Critical/Important. Reviewer không chạy lại Docker và không thực hiện kiểm định pháp chứng toàn bộ volume/dữ liệu HDFS có từ trước.

Một ghi chú nhỏ chưa sửa: thông báo lỗi `input-uri` mô tả `host:port/path`, trong khi validator chỉ bắt buộc scheme HDFS, authority không rỗng và không có query/fragment. URI thiếu port/path có thể đi tiếp tới Spark và được Spark xử lý/báo lỗi. Lệnh nghiệm thu và README đều truyền host, port và đường dẫn đầy đủ; điểm này không làm thay đổi kết quả AC-02. Không mở rộng thêm xử lý URI trong P1.
