# P7 — Thiết kế trải nghiệm phân tích khách hàng

## Mục tiêu

Dashboard doanh nghiệp tiếng Việt, ưu tiên dữ liệu và các quyết định chăm sóc khách hàng. Giữ Streamlit/Plotly, nguồn bundle P6 và toàn bộ gate kiểm chứng. Thay đổi phân cấp thông tin và tương tác, không thay kết quả nghiên cứu. Nhánh phát triển: `develop`.

## Hệ thống thiết kế

- Nền xám xanh rất nhạt, bề mặt trắng, chữ navy; xanh dương cho thao tác, màu bốn phân khúc giữ nguyên P6.
- Font sans hỗ trợ tiếng Việt có sẵn trong gói; tiêu đề 28–32px, nhãn 14–15px, số tabular. Không tải font ngoài mạng.
- Nhịp spacing 8/16/24/32px; border nhẹ, radius 8–12px; không gradient/animation hoặc shadow nổi bật.
- Theme framework là chính. CSS bổ sung giới hạn ở vỏ ứng dụng, typography và lớp có key do ứng dụng sở hữu; không dựa vào class hash.
- Bốn KPI ngắn ở Tổng quan; KPI gốc chính xác trong tooltip/chi tiết. Hiển thị Việt Nam: dấu chấm phân cách nghìn, dấu phẩy thập phân, triệu/nghìn GBP khi thích hợp. Backend và CSV vẫn Decimal sáu số lẻ.
- Sidebar sáu trang, tên “Phân tích khách hàng”, không có alert/metadata. Nguồn, ngày tham chiếu, run/model/hash nằm trong “Thông tin dữ liệu” thu gọn. Trạng thái giảng viên duyệt chỉ theo dõi trong tài liệu quản lý.

## Bố cục sáu trang

| Trang | Mặc định nhìn thấy | Nội dung xem thêm |
| --- | --- | --- |
| Tổng quan | Kỳ dữ liệu, bốn KPI, insight từ profile, donut khách, giá trị mua, so sánh tỷ trọng, bảng bốn nhóm | Nguồn dữ liệu |
| Chất lượng | Raw/hợp lệ/bị loại/tỷ lệ giữ lại, pipeline, nguyên nhân giảm dần không có nhóm 0, missing | Diagnostic chồng lấn, bảng đầy đủ lý do, duplicate, schema |
| RFM | Ba KPI trung vị, chọn đặc trưng, histogram/boxplot, thống kê ngắn numeric-sort | Công thức/quantile và bảng mẫu |
| Mô hình | Mô hình chọn/K/score, lý do ngắn, đường K theo một không gian, đánh dấu K chọn, cơ cấu cụm ba biến thể | Bộ lọc/bảng 22 ứng viên, tham số, seed/ARI |
| Phân khúc | Bốn thẻ quy mô/giá trị/hành vi, chọn nhóm bằng nhãn ngắn, mean/median theo đơn vị, scatter mặc định log | Chiến lược ngắn, KPI đề xuất và căn cứ đầy đủ |
| Tra cứu | ID, nhóm bằng nhãn ngắn, reset, số kết quả, bảng và CSV, chọn chi tiết | R/F/M nâng cao, hướng dẫn CSV chính xác |

Native silhouette chỉ vẽ/so sánh trong cùng không gian; Reference có công tắc riêng và diễn giải giới hạn ngắn. Baseline một điểm dùng trong biểu đồ cơ cấu cụm, không tạo đường riêng. Không khẳng định K được chọn là score lớn nhất. Chiến lược/KPI chưa đo trình bày tại trang phân khúc, không lặp warning toàn ứng dụng.

## Kiểm chứng và bàn giao

TDD cho hai lỗi đã biết (sort numeric và sys.path), giữ/adapt test trust/cache/CSV/filter/reset. Kiểm browser thật sáu trang ở 1920×1080, 1440×900, 1024px; xem ảnh inline nếu filePath bị giới hạn và giữ server local. Bổ sung minh chứng mới, không sửa gói P7 trước hoặc P1–P6. Rà staged diff, commit P7, push `develop` bình thường và so remote HEAD. Chưa P8/P9.

## Đối chiếu yêu cầu dataset

File Word chính thức, mục IV bảng tuần 8–9 có câu “Tìm bộ dữ liệu phù hợp với bài toán (dùng dữ liệu gợi ý hoặc tự tìm, cần được duyệt)”. Vì vậy yêu cầu duyệt dataset có căn cứ; AC-01 tiếp tục mở khi chưa có xác nhận. Không suy diễn đã được giảng viên duyệt, không sửa manifest lịch sử. Chỉ bỏ trạng thái quản lý học phần khỏi giao diện người dùng.
