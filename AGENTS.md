# Hướng dẫn agent phát triển đồ án

Đây là đồ án Nhập môn Big Data, đề tài 6 (phân khúc khách hàng). Mục tiêu là sản phẩm thật, có thể giải thích và tái lập, bám rubric giảng viên.

## Đọc trước khi sửa

1. docs/Ke hoach Do an mon hoc Nhap mon Big data_SV (1).docx (nguồn chính thức).
2. docs/PROJECT_SPEC.md, docs/RUBRIC_MAPPING.md.
3. docs/ARCHITECTURE.md, docs/DATA_CONTRACT.md, docs/EXPERIMENT_PLAN.md.
4. docs/IMPLEMENTATION_PLAN.md, docs/ACCEPTANCE_CRITERIA.md, README.md và tài liệu bàn giao.

Khi có mâu thuẫn: yêu cầu giảng viên ưu tiên, sau đó quyết định của nhóm và các contract kỹ thuật mới nhất. Tài liệu tổng quát cũ là tham khảo. Ghi lại quyết định nếu thay đổi phạm vi, schema, công thức hoặc cách đánh giá.

## Cách làm việc

- Kiểm tra git status và code hiện tại. Không xóa hoặc ghi đè thay đổi chưa commit của người dùng.
- Thực hiện theo phase, ưu tiên Core. Trước khi chuyển phase, chạy test/gate, lưu minh chứng, cập nhật trạng thái bằng kết quả thật. Không triển khai toàn bộ một lượt khi chưa xác nhận môi trường.
- Giữ Hadoop/Spark standalone hiện có; chỉ sửa cấu hình khi có lý do hoặc lỗi thực nghiệm. Không thêm Laravel, Kafka, cloud, database hay auth ngoài yêu cầu.
- PySpark DataFrame/MLlib là công nghệ xử lý chính. Không dùng pandas/sklearn thay toàn bộ pipeline; pandas chỉ được phép cho dữ liệu tổng hợp nhỏ trong dashboard hoặc công cụ phụ có lý do. Không collect/toPandas raw/clean.
- Dùng schema rõ ràng, decimal cho tiền, countDistinct invoice, analysis_date từ dữ liệu; đối soát số dòng/tiền/khách. Không drop duplicate hoặc outlier vô căn cứ. Kiểm tra và giải thích giới hạn.
- Cố định seed/config; dùng phương pháp đánh giá cùng không gian đặc trưng khi so sánh. Không hardcode số cụm, silhouette, số khách, tên nhóm, giá trị mua hoặc biểu đồ giả làm kết quả thật.
- Ghi HDFS trước, export bundle cùng run_id, validate trước khi dashboard sử dụng. Tách dữ liệu thật, unit test và benchmark. Dashboard phải hoạt động với kết quả Spark thật và có lỗi rõ nếu thiếu dữ liệu.
- Viết mã dễ đọc, tham số hóa đường dẫn, có log, exit code và test. Giữ tương thích Windows PowerShell/Docker; ghi rõ lệnh đã chạy và kết quả.
- Không commit dataset raw, log lớn, Docker volumes, model lớn, secrets hoặc môi trường ảo. .gitignore hiện tại bỏ qua outputs và CSV: chuẩn bị bundle nộp bài riêng hoặc quy tắc whitelist có chủ đích, không bỏ qua yêu cầu nộp kết quả.
- Không chạy lệnh xóa volume/HDFS data, force push, công bố thông tin, thay đổi quyền truy cập hoặc cài đặt lớn ngoài phạm vi khi chưa được phép. Không tự commit/push nếu người dùng không yêu cầu.
- Báo cáo mỗi phase: file thay đổi, lệnh đã chạy, pass/fail, run_id, đường dẫn minh chứng, lỗi tồn tại và phase tiếp theo. Không bịa log, ảnh màn hình, số liệu, đóng góp hoặc mốc thời gian.

## Tiêu chí hoàn thành

Đối chiếu docs/ACCEPTANCE_CRITERIA.md và docs/RUBRIC_MAPPING.md. Các mục Advanced không thay thế Core. Không cam kết điểm số. Code, tài liệu, dashboard, Word và PPT phải thống nhất số liệu; cả hai thành viên cần hiểu cách chạy và trả lời phản biện.
