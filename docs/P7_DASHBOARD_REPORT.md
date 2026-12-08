# P7 — Dashboard Phân tích khách hàng

Ngày kiểm chứng: 08/12/2026. Nhánh làm việc: **develop**. Người dùng đã kiểm tra trực tiếp cả sáu trang sau cải tiến UI/UX và xác nhận nghiệm thu hoàn tất P7 — AC-10 cả kỹ thuật lẫn giao diện ngày 08/12/2026. Đã nhận và lưu bảy ảnh thủ công nguyên bản; P8/P9 chưa triển khai.

## 1. Phiên bản và nguồn dữ liệu

Bản P7 đầu: `p7-20261208T132840`. Đợt cải tiến: **`p7-ux-20261208T141444`**. [ZIP P7 đầu](../outputs/p7-20261208T132840-evidence.zip), manifest, log và source snapshot gốc được giữ nguyên. Đợt UX có [minh chứng riêng](../outputs/p7-ux-20261208T141444/), [ZIP riêng](../outputs/p7-ux-20261208T141444-evidence.zip) và [SHA-256](../outputs/p7-ux-20261208T141444-evidence.zip.sha256).

P6 đã nghiệm thu và commit `9a14b68ca504e1112abba3280fbb0f52a1db28b5`. Nguồn duy nhất: `outputs/p6-20261208T101115-verified/dashboard_bundle/`, 36 file được khai báo + manifest; schema dashboard-bundle-v1, model kmeans-log_standard-k4-s42. Manifest SHA-256 ghim:

`d4ebdedf2d6286544534f446d73cd8245e3eaee8a1f26fdabf53421bfdf8946b`.

Loader vẫn hash tất cả file mỗi rerun, cache proof theo snapshot bytes bất biến, tái sử dụng verifier P6 rồi kiểm nguồn lần nữa sau parse. Không tìm latest, không trộn run hoặc fallback fixture. Lỗi dừng trước render, chi tiết lưu server log; UI không lộ đường dẫn máy. SEGMENT_BUNDLE_DIR chỉ đổi vị trí bản sao cùng bundle được nghiệm thu; không mở guard cho dữ liệu khác. Không có SparkSession, spark-submit, kết nối HDFS, ETL hoặc model fit trong dashboard.

## 2. Thiết kế và sáu luồng sử dụng

[Design system và bố cục](P7_UI_UX_DESIGN.md): nền sáng trung tính, navy/xanh dương, font có sẵn hỗ trợ tiếng Việt, spacing8/16/24/32, border nhẹ, KPI nhất quán; màu phân khúc giữ đúng P6. Native Streamlit/Plotly và một stylesheet nhỏ cho shell, typography, lớp sở hữu bởi ứng dụng. Không thêm framework, font mạng, login hoặc CRUD. Jinja2 đã có trong môi trường, được pin để Styler hiển thị số Việt Nam trong khi giữ kiểu số dùng sort.

| Trang | Bố cục mới |
| --- | --- |
| Tổng quan | Kỳ dữ liệu lịch sử; 4 KPI khách/giá trị mua/hóa đơn/phân khúc; insight VIP tính từ profile; donut khách, bar giá trị mua, tỷ trọng so sánh, bảng bốn nhóm |
| Chất lượng | Dòng đầu vào/hợp lệ/bị loại/tỷ lệ giữ; pipeline; nguyên nhân Việt hóa xếp giảm dần, bỏ nhóm0 khỏi chart; missing. Diagnostic/duplicate/schema thu gọn |
| RFM | 3 KPI trung vị, ngày tham chiếu lịch sử, chọn R/F/M, histogram/boxplot, log10, bảng thống kê numeric-sort; công thức/quantile và mẫu ở expander |
| Mô hình | Mô hình cuối/K/score/cụm nhỏ nhất đặt đầu; Native theo một không gian, Reference riêng có nhãn đúng; đánh dấu K chọn; cơ cấu cụm baseline/standard/log_standard; bảng22/seed/params thu gọn |
| Phân khúc | 4 thẻ quy mô/tỷ trọng/giá trị/hành vi; chọn nhiều nhóm nhãn ngắn; RFM mean/median, so sánh theo đơn vị, scatter mặc định log; hành động/KPI ngắn, giới hạn mở thêm |
| Tra cứu | Ô CustomerID, nhóm nhãn ngắn, R/F/M nâng cao thu gọn, reset; KPI kết quả lọc; bảng số/ngày Việt Nam, chi tiết khách và CSV |

Run/Application/model ID dài, SHA, mã nghiệm thu, đường dẫn nội bộ và trạng thái giảng viên duyệt đã bỏ khỏi nội dung chính. Nguồn/run/model/hash chỉ nằm trong “Thông tin dữ liệu” thu gọn; trạng thái duyệt dataset hoàn toàn không hiện trên ứng dụng. Giới hạn cần hiểu đặt đúng nơi: giá trị mua không phải doanh thu ròng ở Tổng quan; KPI chưa đo/không xác nhận churn ở trang phân khúc.

Số hiển thị: 4.338;65,09%;0,4990;8,91triệuGBP. RFM/Monetary hiển thị là bản sao định dạng, không đổi dữ liệu. Bảng summary dùng kiểu số thật; date của bảng khách có kiểu date và format ngày/tháng/năm. CustomerID nguồn giữ string, Monetary nguồn và phép cộng/filter/CSV giữ Decimal 6 số lẻ. CSV UTF-8 BOM vẫn gồm 7cột nguồn + SegmentName.

## 3. Đối soát số liệu

| Chỉ số nguồn | Giá trị |
| --- | --- |
| Khách hàng / hóa đơn / tổng Frequency | 4.338 / 18.532 / 18.532 |
| Giá trị mua chính xác | 8.911.407,904000 GBP |
| Raw = clean + rejected (dòng hàng) | 541.909 = 397.884 + 144.025 |
| Cụm C0/C1/C2/C3 | 1.164 / 724 / 868 / 1.582 khách |
| Silhouette mô hình chọn | 0,4990315885741662 |
| Ngày tham chiếu RFM | 10/12/2011 |
| VIP | 724 khách;16,69% khách,65,09% giá trị mua |

Các giá trị UI lấy từ bundle, không hardcode KPI. Không tuyên bố K4 có Silhouette cao nhất hoặc tối ưu tuyệt đối. Native so trực tiếp cùng không gian; Reference đối chứng chung log_standard và có giới hạn. Cluster giữa các model/seed không được đồng nhất tên; chart cơ cấu xếp nhóm theo quy mô. num_iter=maxIter30 chưa chứng minh hội tụ.

## 4. Kiểm thử và review

- **14/14 kiểm thử P7 PASS**, gồm hai lỗi cũ được tái hiện trước sửa: sort số RFM theo chuỗi và sys.path tăng khi rerun.
- Regression P2–P7: **86 discovered;57 pass;29 Spark host skip;exit0**. Không chạy lại Spark hoặc coi skip là pass.
- Bundle thật/fixture rejection/thiếu file/sai manifest-schema-model-provenance/hash/cùng-size-mtime tamper và thay CSV/manifest trong phiên vẫn bị chặn; không giữ KPI cũ.
- Filter ID/cụm/R/F/M kết hợp, reset đổi identity widget, empty, chọn khách/chiến lược, tiền Việt Nam/legacy decimal và CSV exact được kiểm.
- Bản sao numeric_summary không sửa P4 CSV hoặc DataFrame nguồn. Kiểu numeric được kiểm trực tiếp ở bảng AppTest.
- `1.000` trong ô tiền là 1000GBP, `1.234,50` là1234.50; số decimal chuẩn1234.50 hoặc1.000000 vẫn hỗ trợ. Trường hợp ba chữ số sau chấm ưu tiên quy ước nghìn Việt Nam; dùng dấu phẩy nếu muốn phần thập phân.
- Khi chuyển Native/Chuẩn hóa sang Reference, selector cũ được bỏ; nhãn hiện Log1p + chuẩn hóa đúng phép tính. Tooltip không còn requested_k/silhouette_native.
- Reviewer độc lập không tìm lỗi Critical/trust/ID/Decimal/CSV; ba Important đã sửa trong một pass (parser tiền, nhãn Reference, viewport). Các ghi chú về đơn vị dòng hàng, mốc lịch sử Recency và tooltip Việt hóa cũng được xử lý theo phạm vi người dùng.

[Lệnh, exit code](../outputs/p7-ux-20261208T141444/commands.jsonl), [logs](../outputs/p7-ux-20261208T141444/logs/), [review](../outputs/p7-ux-20261208T141444/final_review.txt). Giữ cả log RED/lỗi đã xử lý.

## 5. Trình duyệt thật

Đã mở và tự quan sát cả sáu trang. [Ma trận cuối](../outputs/p7-ux-20261208T141444/browser_exact_viewports.json): **18/18 lượt đúng 1920×1080,1440×900,1024×900**, không lỗi render/tràn ngang toàn trang/metadata quản lý trong nội dung chính. Tool native-window resize ban đầu chỉ đạt1920×1051; đã bổ sung viewport bằng API emulation được hỗ trợ, đo innerWidth/innerHeight thật, giữ hồ sơ ban đầu.

Ở1024px, KPI4thẻ chuyển2×2, cặp chart xếp dọc; nhãnbar có khoảng trống nên không bị cắt, nhãn nhóm ngắn không chật. Bảng rộng có cuộn nội bộ. Không khẳng định mọi thiết bị hoặc trình duyệt đều được kiểm.

Browser đã thao tác: nhập cận trên1.000 trả2.670khách; ID12346+khoảng77.183,600000 trả1khách; xem chi tiết; IDkhông có trảempty không có CSV; reset khôi phục input/KPI; đổi Native/Chuẩn hóa→Reference nhãn đúng. [CSV tải thật HTTP200](../outputs/p7-ux-20261208T141444/browser_export.csv) khớp byte-for-byte kết quả nguồn lọc, UTF-8 BOM, 170byte, Monetary77183.600000; [đối soát](../outputs/p7-ux-20261208T141444/csv_validation.json).

Tại lần kiểm chứng UX trước, tool bị giới hạn ghi PNG và chỉ xem được ảnh inline; log/ZIP của mốc đó giữ nguyên. Nay người dùng đã cung cấp **7 PNG chụp thủ công giao diện mới**, được lưu nguyên byte tại [report/screenshots/P7](../report/screenshots/P7/) với [manifest riêng](../report/screenshots/P7/manifest.json). Ảnh bổ sung và xác nhận nghiệm thu mới không thay thế hoặc sửa nội dung ZIP cũ.

## 6. Dataset approval và AC-01

Đã đọc toàn bộ [file Word chính thức](Ke%20hoach%20Do%20an%20mon%20hoc%20Nhap%20mon%20Big%20data_SV%20%281%29.docx). Mục IV, bảng tuần 8–9 ghi “Tìm bộ dữ liệu phù hợp với bài toán (dùng dữ liệu gợi ý hoặc tự tìm, cần được duyệt)”. Vì vậy điều kiện duyệt dataset có căn cứ, không phải yêu cầu tự đặt. AC-01 vẫn mở do chưa có xác nhận, chỉ theo dõi trong tài liệu quản lý; không suy diễn giảng viên đã duyệt và không sửa manifest lịch sử. [Text trích xuất có chỉ mục](../outputs/p7-ux-20261208T141444/official_requirements_extracted.txt).

## 7. Chạy và demo

```powershell
py -3.11 -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements-dashboard.txt
pwsh -File scripts/run_dashboard.ps1
```

Mở [localhost:8501](http://localhost:8501). Launcher bind127.0.0.1, hỗ trợ-Port/-BundleDir, kiểm port bận và dùng UTF-8 vì verifier lịch sử có đọc Unicode theo locale. Lệnh trực tiếp:

```powershell
.venv\Scripts\python.exe -X utf8 -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8501 --server.headless true --browser.gatherUsageStats false
```

Python3.11.9; Streamlit1.68.0; Plotly7.2.0; pandas3.1.2; Jinja2 3.1.6. Dependency Spark không đổi. Bộ test dùng requirements-dashboard-dev.txt; chạy `python -X utf8 -m unittest discover -s tests -v` bằng Python trong venv. Không cần Hadoop/Spark chạy khi demo. Cài dependency lần đầu cần mạng. Ctrl+C dừng đúng server.

Bảy ảnh thực tế đã lưu theo tên người dùng xác nhận tại mục 10, thay cho danh sách tên dự kiến trước đây. Khi đưa vào Word/PPT, giữ tỷ lệ và tách trang/slide cho ảnh dài để đọc được chữ; không cắt, co giãn hoặc ghi đè bản gốc. Ảnh tra cứu thể hiện trạng thái mặc định; minh chứng tương tác empty/reset/CSV nằm trong log kiểm chứng UX trước.

## 8. Git và giới hạn

Đã kiểm status/branch/worktree/remote/history; local/remote develop chưa tồn tại nên đổi tên nhánh tại worktree hiện tại, không checkout main hoặc viết lại lịch sử. Sau kiểm thử/review staged diff, commit P7 và push bình thường theo ủy quyền. [GitHub develop](https://github.com/quocan9999/bigdata-customer-segmentation/tree/develop); proof HEAD local=remote và SHA commit được lưu trong biên bản bàn giao của run UX. Không force push/merge main/xóa nhánh remote. Không commit raw, ZIP, logs, venv/cache hoặc secrets.

Giữ nguyên toàn bộ minh chứng P1–P7 đầu, nguồn P1–P6 và bundle. AC-10 đã được người dùng nghiệm thu cả kỹ thuật và giao diện; đủ 7 ảnh thủ công. AC-01 mở trong tài liệu quản lý, không hiện trên Dashboard; P8/P9 chưa triển khai. Giới hạn còn lại: dữ liệu lịch sử, KPI chiến lược chưa đo, chưa đo benchmark/độ nhạy bổ sung. Lỗi thẩm mỹ P8-UI-01 được ghi ở mục 10, chưa sửa trong lần bổ sung ảnh.

## 9. Xác minh bàn giao develop

Commit mã nguồn/UI P7: [`ecb8c70211887bc84aae91bfc4b78d53edb59cdf`](https://github.com/quocan9999/bigdata-customer-segmentation/commit/ecb8c70211887bc84aae91bfc4b78d53edb59cdf). Đã chạy `git push -u origin develop` thành công và đối chiếu remote HEAD bằng local. Cập nhật tài liệu bàn giao được commit riêng; [Git receipt cuối](../outputs/p7-ux-20261208T141444/git_delivery.json) ghi HEAD cuối và xác minh lần cuối. Nhánh develop giữ toàn bộ lịch sử P1–P7, không force/merge main/xóa nhánh remote; main không checkout hoặc thay đổi.

## 10. Ảnh thủ công và nghiệm thu hoàn tất P7

Ngày 08/12/2026, người dùng xác nhận trực tiếp trong chat: đã kiểm tra cả sáu trang sau cải tiến UI/UX, giao diện mới đạt yêu cầu và nghiệm thu hoàn tất **P7 — AC-10**. Đây là xác nhận cả kỹ thuật lẫn giao diện; không còn chờ review P7. AC-01 tiếp tục mở trong tài liệu quản lý, không hiển thị trên Dashboard.

Đủ **7/7 PNG** mở và giải mã được, SHA-256 nguồn/đích trùng khớp, sao chép nguyên byte; không crop/resize/nén lại. [Manifest ảnh](../report/screenshots/P7/manifest.json) ghi tên, nguồn, số byte, chiều rộng/cao, SHA-256 và caption. Thời điểm chụp không được suy từ mtime clipboard. Run/App ID không hiện trên ảnh; liên hệ phiên bản UX `p7-ux-20261208T141444` và bundle P6 `p6-20261208T101115-verified` dựa trên xác nhận người dùng và hồ sơ phiên bản. P7 đọc offline, không có Spark Application ID riêng.

| Hình | Ảnh nguyên bản | Kích thước (px) | Caption Word/PPT |
| --- | --- | --- | --- |
| P7.UI.1 | [P7_01_Overview.png](../report/screenshots/P7/P7_01_Overview.png) | 1432 × 1488 | Tổng quan Dashboard mới: bốn KPI khách hàng, giá trị mua, hóa đơn và phân khúc; insight VIP, cơ cấu khách, giá trị mua và bảng bốn nhóm. Giá trị mua lịch sử không phải doanh thu ròng hoặc lợi nhuận. |
| P7.UI.2 | [P7_02_Data_Quality.png](../report/screenshots/P7/P7_02_Data_Quality.png) | 1432 × 908 | Chất lượng dữ liệu: dòng ban đầu/hợp lệ/bị loại và tỷ lệ giữ lại, luồng xử lý, lý do loại bỏ đầu tiên và thuộc tính thiếu trong nguồn. Mỗi dòng chỉ tính vào lý do loại bỏ đầu tiên. |
| P7.UI.3 | [P7_03_RFM_Analysis.png](../report/screenshots/P7/P7_03_RFM_Analysis.png) | 1432 × 1196 | Phân tích RFM tại ngày tham chiếu 10/12/2011: KPI trung vị, histogram và boxplot Recency ở thang gốc, bảng thống kê R/F/M. Ảnh thể hiện công tắc log10 tắt; ngoại lệ vẫn được giữ. |
| P7.UI.4 | [P7_04_Model_Evaluation.png](../report/screenshots/P7/P7_04_Model_Evaluation.png) | 1432 × 1111 | Đánh giá mô hình K-means bốn cụm: KPI mô hình chọn, silhouette Native theo K trong không gian Log1p + chuẩn hóa và cơ cấu cụm baseline/chuẩn hóa/log. Native chỉ so trực tiếp cùng không gian đặc trưng; nhãn cụm giữa các mô hình không đồng nhất. |
| P7.UI.5 | [P7_05_Segment_Analysis.png](../report/screenshots/P7/P7_05_Segment_Analysis.png) | 1431 × 1666 | Phân khúc khách hàng: bốn thẻ hồ sơ, bộ lọc nhóm, so sánh trung vị Recency và scatter Recency–Monetary cho toàn bộ khách. Trục log10 chỉ đổi cách hiển thị, không đổi dữ liệu hoặc huấn luyện lại. |
| P7.UI.6 | [P7_06_Marketing_Strategy.png](../report/screenshots/P7/P7_06_Marketing_Strategy.png) | 1195 × 1003 | Phần Chiến lược chăm sóc trong trang Phân khúc khách hàng, gồm hành động và KPI đề xuất cho bốn nhóm. KPI chưa đo, dữ liệu không xác nhận churn. Ảnh giữ nguyên lỗi nhãn lặp “KPI đề xuất: Đề xuất:” để theo dõi sửa tại P8; đây không phải trang Dashboard thứ bảy. |
| P7.UI.7 | [P7_07_Customer_Lookup.png](../report/screenshots/P7/P7_07_Customer_Lookup.png) | 1432 × 1149 | Tra cứu khách hàng ở trạng thái mặc định: bộ lọc, KPI tổng, bảng khách thực tế, nút tải CSV và bộ chọn chi tiết. Ảnh chưa chọn một khách cụ thể; không dùng ảnh tĩnh này để chứng minh thao tác empty/reset/tải CSV đã chạy. |

**P8-UI-01 — lỗi thẩm mỹ nhỏ, hoãn tới P8:** nhãn “KPI đề xuất: Đề xuất:” lặp tiền tố trong phần Chiến lược chăm sóc (ảnh P7.UI.6). Khi triển khai P8, chỉ sửa lớp hiển thị để còn một tiền tố, kiểm tra bốn nhóm; giữ nguyên KPI/CSV/bundle P6 và ảnh gốc. Không cần thiết kế lại Dashboard. Chưa thực hiện thay đổi này; P8/P9 chưa triển khai.

Ảnh là minh chứng bổ sung ngoài ZIP cũ. Các kết quả kiểm thử ở mục 4–5 thuộc thực nghiệm đã lưu, không chạy lại Spark, mô hình hoặc regression trong lượt bổ sung ảnh. Bổ sung ảnh/tài liệu này chưa commit/push; các commit/push ở mục 9 là lịch sử bàn giao trước đó.
