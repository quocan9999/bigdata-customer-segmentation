# Ảnh Dashboard P7 do người dùng chụp thủ công

Người dùng đã nghiệm thu hoàn tất P7 — AC-10 cả kỹ thuật và giao diện ngày 08/12/2026 sau review trực tiếp sáu trang. Bảy ảnh gồm sáu trang và phần Chiến lược chăm sóc trong trang Phân khúc, không phải bảy trang độc lập.

Đủ **7/7 PNG** mở và giải mã được, SHA-256 nguồn/đích trùng khớp, sao chép nguyên byte; không crop/resize/nén lại. [Manifest ảnh](manifest.json) ghi tên, nguồn, số byte, chiều rộng/cao, SHA-256 và caption. Thời điểm chụp không được suy từ mtime clipboard. Run/App ID không hiện trên ảnh; liên hệ phiên bản UX `p7-ux-20261208T141444` và bundle P6 `p6-20261208T101115-verified` dựa trên xác nhận người dùng và hồ sơ phiên bản. P7 đọc offline, không có Spark Application ID riêng.

| Hình | Ảnh nguyên bản | Kích thước (px) | Caption Word/PPT |
| --- | --- | --- | --- |
| P7.UI.1 | [P7_01_Overview.png](P7_01_Overview.png) | 1432 × 1488 | Tổng quan Dashboard mới: bốn KPI khách hàng, giá trị mua, hóa đơn và phân khúc; insight VIP, cơ cấu khách, giá trị mua và bảng bốn nhóm. Giá trị mua lịch sử không phải doanh thu ròng hoặc lợi nhuận. |
| P7.UI.2 | [P7_02_Data_Quality.png](P7_02_Data_Quality.png) | 1432 × 908 | Chất lượng dữ liệu: dòng ban đầu/hợp lệ/bị loại và tỷ lệ giữ lại, luồng xử lý, lý do loại bỏ đầu tiên và thuộc tính thiếu trong nguồn. Mỗi dòng chỉ tính vào lý do loại bỏ đầu tiên. |
| P7.UI.3 | [P7_03_RFM_Analysis.png](P7_03_RFM_Analysis.png) | 1432 × 1196 | Phân tích RFM tại ngày tham chiếu 10/12/2011: KPI trung vị, histogram và boxplot Recency ở thang gốc, bảng thống kê R/F/M. Ảnh thể hiện công tắc log10 tắt; ngoại lệ vẫn được giữ. |
| P7.UI.4 | [P7_04_Model_Evaluation.png](P7_04_Model_Evaluation.png) | 1432 × 1111 | Đánh giá mô hình K-means bốn cụm: KPI mô hình chọn, silhouette Native theo K trong không gian Log1p + chuẩn hóa và cơ cấu cụm baseline/chuẩn hóa/log. Native chỉ so trực tiếp cùng không gian đặc trưng; nhãn cụm giữa các mô hình không đồng nhất. |
| P7.UI.5 | [P7_05_Segment_Analysis.png](P7_05_Segment_Analysis.png) | 1431 × 1666 | Phân khúc khách hàng: bốn thẻ hồ sơ, bộ lọc nhóm, so sánh trung vị Recency và scatter Recency–Monetary cho toàn bộ khách. Trục log10 chỉ đổi cách hiển thị, không đổi dữ liệu hoặc huấn luyện lại. |
| P7.UI.6 | [P7_06_Marketing_Strategy.png](P7_06_Marketing_Strategy.png) | 1195 × 1003 | Phần Chiến lược chăm sóc trong trang Phân khúc khách hàng, gồm hành động và KPI đề xuất cho bốn nhóm. KPI chưa đo, dữ liệu không xác nhận churn. Ảnh giữ nguyên lỗi nhãn lặp “KPI đề xuất: Đề xuất:” để theo dõi sửa tại P8; đây không phải trang Dashboard thứ bảy. |
| P7.UI.7 | [P7_07_Customer_Lookup.png](P7_07_Customer_Lookup.png) | 1432 × 1149 | Tra cứu khách hàng ở trạng thái mặc định: bộ lọc, KPI tổng, bảng khách thực tế, nút tải CSV và bộ chọn chi tiết. Ảnh chưa chọn một khách cụ thể; không dùng ảnh tĩnh này để chứng minh thao tác empty/reset/tải CSV đã chạy. |

**P8-UI-01 — lỗi thẩm mỹ nhỏ, hoãn tới P8:** nhãn “KPI đề xuất: Đề xuất:” lặp tiền tố trong phần Chiến lược chăm sóc (ảnh P7.UI.6). Khi triển khai P8, chỉ sửa lớp hiển thị để còn một tiền tố, kiểm tra bốn nhóm; giữ nguyên KPI/CSV/bundle P6 và ảnh gốc. Không cần thiết kế lại Dashboard. Chưa thực hiện thay đổi này; P8/P9 chưa triển khai.

Giữ tỷ lệ khi đưa vào Word/PPT, dùng trang/slide riêng cho ảnh dài để chữ đọc được. Không sửa ảnh gốc để loại bỏ lỗi nhãn. [Biên bản P7](../../../docs/P7_DASHBOARD_REPORT.md), [caption bàn giao](../../../docs/HANDOFF_WORD_PPT.md). ZIP/manifest/JSON/log/bundle và ảnh lịch sử giữ nguyên; ảnh bổ sung không được nhét lại vào ZIP đã chốt.
