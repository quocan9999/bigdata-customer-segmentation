# Checklist nghiệm thu đồ án

Các mục dưới đây là tiêu chí nội bộ đề xuất từ rubric, không phải điểm chính thức. Ngày 08/12/2026 AC-02 và P2 AC-03 kỹ thuật đã được người dùng nghiệm thu; P3 đã được nghiệm thu AC-04 kỹ thuật và có đủ 5 ảnh thủ công; P4 đạt AC-05 kỹ thuật, đã được người dùng nghiệm thu AC-05 kỹ thuật ngày 08/12/2026; cho phép P5. Dataset chưa được giảng viên duyệt nên AC-01 vẫn mở; các mục sau chưa được nghiệm thu. Chỉ đánh dấu khi đã chạy, kiểm tra và có bằng chứng. Nếu mục nâng cao không làm, ghi lý do và không làm ảnh hưởng Core.

| ID | Điều kiện đạt | Cách kiểm chứng / bằng chứng | Trạng thái |
| --- | --- | --- | --- |
| AC-01 | Nhóm xác nhận phạm vi, nguồn dataset và lịch nộp | Nguồn UCI, ghi nhận duyệt, bảng kế hoạch, quyết định phạm vi | [ ] |
| AC-02 | HDFS có DataNode live; Spark có Worker ALIVE; đọc **và ghi** HDFS | docker compose ps, hdfs dfsadmin -report, HDFS/Spark UI, log spark-submit và thử ghi/đọc lại | [x] Người dùng đã nghiệm thu 08/12/2026, `p1-20261208T022333`, app `app-20261207192819-0002`; [biên bản](P1_ENVIRONMENT_REPORT.md), đủ [4 ảnh UI chụp thủ công](../report/screenshots/P1/) cùng log/JSON/HTML gốc |
| AC-03 | Raw trên HDFS đúng nguồn | Checksum file gốc/CSV, schema 8 cột, count thực, hdfs dfs -ls, Spark đọc URI HDFS | [x] Đạt kỹ thuật, `p2-20261208T025322`, app `app-20261207200105-0006`; Excel=CSV=HDFS/Spark 541.909 dòng, SHA-256 đọc lại HDFS khớp; [biên bản P2](P2_DATA_ACQUISITION_REPORT.md). Bổ sung đủ [5 ảnh thực tế và manifest](../report/screenshots/P2/) ngày 08/12/2026, không chạy lại hoặc sửa ZIP/log gốc. Không đồng nghĩa AC-01/dataset được giảng viên duyệt; người dùng đã nghiệm thu AC-03 kỹ thuật ngày 08/12/2026 và cho phép P3 |
| AC-04 | ETL chính xác | Raw = clean + rejected theo lý do độc lập; kiểm tra dữ liệu thiếu, hóa đơn hủy, số âm, parse, duplicate; clean Parquet đọc lại được | [x] Đạt kỹ thuật, `p3-20261208T032545-verified`, app `app-20261207204015-0014`; 541909=397884+144025, exact GBP 8911407.904000; readback/schema/distinct/amount/multiset PASS, 0 vi phạm; [biên bản P3](P3_DATA_CLEANING_REPORT.md). Đủ [5 ảnh thực tế và manifest ảnh](../report/screenshots/P3/), giữ nguyên ZIP/log gốc. Người dùng đã nghiệm thu AC-04 kỹ thuật; không đồng nghĩa giảng viên duyệt dataset/AC-01 |
| AC-05 | RFM đúng | Một dòng/CustomerID, R>=1 F>=1 M>0; F đếm distinct invoice; sum M khớp clean; test mẫu độc lập | [x] Đạt kỹ thuật `p4-20261208T064604`, app `app-20261208000123-0022`; 4338 khách, AnalysisDate=2011-12-10, tổng F=18532, M=8911407.904000 GBP; tập ID/per-customer/readback/multiset PASS; [biên bản P4](P4_RFM_FEATURE_REPORT.md). Đủ [5 ảnh thực tế và manifest ảnh](../report/screenshots/P4/), giữ nguyên ZIP/log/JSON gốc. Người dùng đã nghiệm thu AC-05 kỹ thuật ngày 08/12/2026; AC-01 vẫn mở |
| AC-06 | K-means baseline và cải tiến chạy thực | Log và metrics B0/B1/B2, sweep K, tham số/seed, xử lý trường hợp K suy biến; biểu đồ/bảng số thật | [ ] |
| AC-07 | Mô hình được lựa chọn và có thể tái sử dụng | Model selection có căn cứ, model/preprocessing lưu HDFS, reload thử prediction; đủ customer và không trùng ID | [ ] |
| AC-08 | Hồ sơ và chiến lược từng cụm đúng | Số khách/tổng Monetary theo cụm đối soát RFM; tỷ trọng hợp lệ; tên/chiến lược dựa trên dữ liệu, mỗi cụm có giới hạn/KPI đề xuất | [ ] |
| AC-09 | Export đầy đủ, nhất quán | Bundle đúng DATA_CONTRACT, run_id duy nhất, status=complete sau validation; không trộn phiên bản | [ ] |
| AC-10 | Dashboard chạy với kết quả thật | Tổng quan, data quality/RFM, model evaluation, phân khúc, tra cứu, lọc và tải CSV; không có hardcode số liệu; test thiếu tệp, không tìm thấy ID và filter rỗng | [ ] |
| AC-11 | Quy trình có thể tái lập | README cập nhật, script từ dataset đến dashboard, test, cấu hình, lỗi rõ ràng; chạy lại trên máy nhóm hoặc môi trường sạch nếu có | [ ] |
| AC-12 | Báo cáo Word/PPT đúng yêu cầu | 10 mục Word, nguồn tham khảo, kết quả và ảnh thật, hạn chế, PPT demo; số liệu thống nhất manifest | [ ] |
| AC-13 | Phân công và đóng góp | Bảng tuần, tên/nhiệm vụ/đóng góp thực tế của hai thành viên; cả hai giải thích được pipeline | [ ] |
| AC-14 | Đóng gói nộp | ZIP tên thành viên không dấu, chứa Word, source code, PPT, dữ liệu/link và hướng dẫn; kiểm tra giải nén/chạy | [ ] |
| AC-A1 | Đối chứng Bisecting K-means | Cùng RFM, biến đổi, K và cách đo; bảng đối chiếu, ghi requested/actual K | [ ] Advanced |
| AC-A2 | Benchmark có kiểm soát | 1x/2x/5x nếu khả thi; số liệu đo thật, môi trường, giới hạn và nhãn mô phỏng | [ ] Advanced |
| AC-A3 | Độ ổn định/độ nhạy | Nhiều seed hoặc chính sách duplicate/outlier được so sánh đúng cách | [ ] Advanced |

## Kiểm thử tối thiểu bằng dữ liệu giả lập nhỏ

Dữ liệu test tách riêng, không dùng trong báo cáo kết quả thật. Ví dụ khách A có 2 dòng cùng InvoiceNo I1 ngày 2020-01-01 với tiền 10 và 20 GBP, một dòng I2 ngày 2020-01-03 tiền 5 GBP; khách B có I3 ngày 2020-01-02 tiền 7 GBP. Với analysis_date=2020-01-04, kỳ vọng A: R=1, F=2, M=35; B: R=2, F=1, M=7. Thêm dòng hủy, CustomerID thiếu, số lượng/giá không hợp lệ, ngày sai, duplicate để kiểm tra quy tắc và số loại. Ví dụ là dữ liệu giả lập để kiểm chứng công thức, không phải UCI.

Test thêm: CSV sai header, clean rỗng, tiền overflow, feature constant, K không hợp lệ, model reload, tệp export thiếu hoặc sai schema, dashboard filter không kết quả. Spark test có thể dùng local mode cho unit test nhanh, nhưng nghiệm thu tích hợp bắt buộc chạy cluster + HDFS thật.

## Checklist đóng gói và demo

- [ ] Kiểm tra source không có secret, không đưa image Docker/volume, .venv hoặc cache vào ZIP.
- [ ] Dữ liệu hoặc liên kết, nguồn và hướng dẫn tải lại; xuất bundle kết quả thật nhỏ gọn để demo.
- [ ] Bản Word có mục lục cập nhật, bảng/ảnh chú thích, tham khảo, lịch và phân công; PPT thống nhất.
- [ ] Giải nén thử: đúng tên, đúng cấu trúc, README mở được, dashboard dùng được bundle nếu đã export.
- [ ] Kiểm tra demo HDFS/Spark và pipeline; có ảnh/log thật dự phòng, nói rõ hạn chế nếu demo live gặp lỗi.
- [ ] Không ghi đã đạt tiêu chí khi chưa có bằng chứng; ghi run_id/ngày/đường dẫn và người xác nhận trong biên bản nhóm.
