# P8 — Chụp minh chứng từ kết quả đã lưu

Run evidence `p8-20261208T150917`, reproduction `p8-e2e-20261208T150917`. Scientific PNG tại [report/P8](../report/P8/) đã tạo từ số đo thật, không cần chụp lại.

Công cụ browser đã từ chối lưu ảnh ngoài workspace được cấu hình. Không chuyển đường dẫn hoặc dùng cơ chế khác để vượt từ chối. Đã nhận [năm ảnh Terminal nguyên bản/caption](../report/screenshots/P8/README.md), có [manifest/hash](../report/screenshots/P8/manifest.json). Hồ sơ hiện5/8; chỉ còn ba ảnh UI bên dưới. Ảnh P1–P7 giữ nguyên.

## Terminal — năm tab chỉ đọc

Chạy tại repository, PowerShell; thay thư mục evidence nếu đã giải nén sang nơi khác:

```powershell
pwsh -File scripts/open_p8_results.ps1 -EvidenceDir outputs/p8-20261208T150917
```

Mở năm tab Environment, Pipeline, Benchmark, Sensitivity, Validation. Script chỉ đọc JSON/CSV/log đã lưu, không submit Spark, fit hoặc chạy tests. Nếu không có Windows Terminal, chạy từng view trong PowerShell:

```powershell
pwsh -File scripts/show_p8_results.ps1 -EvidenceDir outputs/p8-20261208T150917 -View pipeline
```

Các view hợp lệ: `environment`, `pipeline`, `benchmark`, `sensitivity`, `validation`. Maximize cửa sổ, font khoảng14–16 ở màn hình1440px, cần ít nhất125cột và32dòng. Giảm font một nấc nếu wrap; chụp cả tiêu đề lẫn dòng READ ONLY cuối. Giá trị và trạng thái lấy từ file; chưa có receipt sẽ báo “not recorded yet”, không suy PASS.

| Tên ảnh đề xuất | Nội dung / caption Word–PPT |
| --- | --- |
| P8_01_Environment_Reproduction.png | Image/dependency đã ghim và probe driver/executor standalone `app-20261208081806-0000`; môi trường P8 tách nghiên cứu cũ |
| P8_02_End_To_End_Pipeline.png | Chín stage mới, application IDs, đối soát541909=397884+144025,4338khách/F18532/exact8911407.904000GBP, fullRFM/ARI1.0 |
| P8_05_Benchmark_Results.png | Ba lượt/scale, baseline A/B riêng; RAM là maximum quan sát, không exact peak |
| P8_06_Regression_Validation.png | Host/container/clone/preservation/audit0fit/ZIP/HEAD receipts, không gọi skip là pass |
| P8_07_Sensitivity_Results.png | maxIter30/60/100, exactdedup, P99cap; ARI có coverage; nguồn lịch sử giữ nguyên |

## HDFS và Spark — đúng cluster mới

1. [HDFS benchmark](http://localhost:19870/explorer.html#/bigdata/benchmark/): chụp `P8_03_HDFS_Benchmark.png`, thấy hai run `p8-benchmark-20261208T150917-r1` và `p8-benchmark-20261208T150917-10x`; có thể mở `input/scale-10` của run B. Đây là replica synthetic, không dữ liệu khách mới.
2. [Spark Master P8](http://localhost:18080/): chụp `P8_04_Spark_Benchmark_Applications.png`, thấy benchmark `app-20261208084601-0008`/`app-20261208085357-0009`, sensitivity `app-20261208090140-0010`, audit `app-20261208091020-0011`. E2E apps0001–0006 trên cùng master; unit local[2] tách khỏi danh sách standalone.
3. Nếu muốn bổ sung [bundle HDFS mới](http://localhost:19870/explorer.html#/bigdata/reproduction/p8-e2e-20261208T150917/bundle/), chụp `_SUCCESS`, manifest và payload. Không sửa/upload/xóa qua UI.

## Dashboard bundle mới

[Dashboard tái lập8502](http://localhost:8502/), mở sidebar “Thông tin dữ liệu”: run `p8-e2e-20261208T150917`, schema `dashboard-bundle-v2`, SHA đúng manifest mới. Chụp `P8_08_Dashboard_Reproduced_Bundle.png`, có KPI và biểu đồ. [Dashboard lịch sử8501](http://localhost:8501/) giữ riêng.

Nếu8502 đã dừng, khởi động bằng launcher (không huấn luyện):

```powershell
pwsh -File scripts/run_dashboard.ps1 -Port 8502 -BundleDir outputs/p8-20261208T150917/reproduction/dashboard_bundle -TrustFile outputs/p8-20261208T150917/reproduction/operator_trust.json
```

Năm ảnh Terminal đã có manifest tên/bytes/width/height/SHA/caption. Ba ảnh UI sau khi chụp sẽ bổ sung nguyên bản vào `report/screenshots/P8/` và manifest; không sửa ảnh/ZIP lịch sử. Chưa tạo file ảnh trống hoặc đánh dấu đã chụp. P9 Word/PPT chưa triển khai.

## Checklist hiện hành sau nghiệm thu kỹ thuật P8

- [x] P8_01_Environment_Reproduction.png —1440×852, nguyên byte.
- [x] P8_02_End_To_End_Pipeline.png —1440×852, nguyên byte.
- [ ] P8_03_HDFS_Benchmark.png —chưa nhận.
- [ ] P8_04_Spark_Benchmark_Applications.png —chưa nhận.
- [x] P8_05_Benchmark_Results.png —1440×852, nguyên byte.
- [x] P8_06_Regression_Validation.png —1440×852, nguyên byte.
- [x] P8_07_Sensitivity_Results.png —1440×852, nguyên byte.
- [ ] P8_08_Dashboard_Reproduced_Bundle.png —chưa nhận.

HDFS/Spark/Dashboard đã kiểm HTTP hoạt động, Spark không bị restart và đủ lịch sử. Chrome tool lỗi selected-page-closed, CUA lỗi khởi tạo; lệnh mở ba URL bằng Start-Process bị bộ kiểm duyệt tự động từ chối “blocked by policy”. Không thử cơ chế khác để vượt chặn. Người dùng cần bấm ba URL phía trên; ở8502 chọn Tổng quan và mở rộng “Thông tin dữ liệu”. Hash cần hiện là manifest thực tế trong `reproduction/dashboard_bundle/manifest.json`, không hash P6 hoặc composite cache fingerprint. AC-11/AC-A2/AC-A3 đã nghiệm thu kỹ thuật; ba ảnh thiếu không được ghi là đã có.

Manifest SHA-256 cần đối chiếu trên Dashboard8502:

`bc09be79f81ef383876698a65d3b6531cde3c391b6873be046b897b72272f74e`

HDFS LISTSTATUS đã xác minh hiện có đúng hai run r1/10x. Spark Master còn giữ application0007 của lần thử đầu lỗi permission; không xóa hoặc giấu lịch sử lỗi khi chụp.
