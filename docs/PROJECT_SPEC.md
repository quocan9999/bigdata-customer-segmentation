# Đặc tả đồ án 06 — Phân khúc khách hàng từ dữ liệu giao dịch lớn

**Trạng thái:** Đặc tả triển khai đề xuất, cần được nhóm rà soát; chưa phải báo cáo kết quả thực nghiệm.
**Nguồn yêu cầu:** [Kế hoạch đồ án của giảng viên](Ke%20hoach%20Do%20an%20mon%20hoc%20Nhap%20mon%20Big%20data_SV%20%281%29.docx), mục II, III, IV và đề tài số 6. Nếu có thông báo mới từ giảng viên, cập nhật đặc tả và ghi nhận thay đổi trước khi triển khai.

## 1. Bài toán và giá trị ứng dụng

Doanh nghiệp bán lẻ muốn phân biệt các nhóm khách hàng theo lịch sử mua hàng để phân bổ nguồn lực chăm sóc và tiếp thị hiệu quả hơn. Đồ án trả lời: khách hàng có hành vi mua như thế nào, các nhóm khác nhau ra sao về R/F/M, quy mô và giá trị mua hàng, và nhóm nào nên ưu tiên chiến lược nào?

Đối tượng phân tích là khách hàng có định danh và giao dịch mua hợp lệ trong bộ dữ liệu lịch sử. Không dự đoán chắc chắn khách rời bỏ; chỉ diễn giải dấu hiệu hành vi tại thời điểm tham chiếu. Không đo hiệu quả thực tế của chiến dịch marketing vì không có dữ liệu can thiệp.

## 2. Mục tiêu và đầu vào/đầu ra

- Sử dụng UCI Online Retail (Chen, 2015, DOI 10.24432/C5BW33), dự kiến 541.909 dòng mặt hàng, 8 thuộc tính, giai đoạn 2010–2011; xác minh bằng file tải thực tế. Nhóm phải xác nhận việc duyệt dataset theo kế hoạch của giảng viên.
- Lưu trữ dữ liệu trên HDFS; thực hiện khảo sát, làm sạch, tổng hợp, tạo RFM và phân cụm bằng Spark DataFrame/MLlib, không thay bằng pandas hoặc scikit-learn trên toàn bộ dữ liệu.
- Đầu ra: bộ dữ liệu sạch Parquet, bảng RFM một dòng/khách hàng, kết quả đánh giá mô hình, mô hình đã lưu, bảng khách hàng gán cụm, hồ sơ từng cụm, chiến lược chăm sóc, dashboard có thể chạy lại, Word/PPT và hướng dẫn.
- Chỉ sử dụng dữ liệu thật cho kết luận nghiên cứu; dữ liệu minh họa và dữ liệu benchmark phải ghi nhãn, tách riêng.

## 3. Yêu cầu chức năng

| ID | Yêu cầu | Đầu ra/tiêu chí chính | Phạm vi |
| --- | --- | --- | --- |
| FR-01 | Khởi tạo và xác minh HDFS/Spark standalone | DataNode hoạt động, Worker đăng ký; Spark đọc và ghi HDFS bằng cluster master | Core |
| FR-02 | Thu thập, chuyển định dạng, upload HDFS, khảo sát | Nguồn, checksum, schema, đếm dòng thực tế, bảng chất lượng | Core |
| FR-03 | Làm sạch dữ liệu bằng Spark | Quy tắc kiểm chứng được, số lượng loại trừ đối soát, Parquet trên HDFS | Core |
| FR-04 | Xây dựng RFM | R, F, M đúng định nghĩa; một dòng/CustomerID; kiểm thử mẫu | Core |
| FR-05 | Huấn luyện và đánh giá K-means | Baseline, tiền xử lý đặc trưng, thử nhiều K, silhouette, giải thích lựa chọn | Core |
| FR-06 | Phân tích cụm | Hồ sơ RFM, số khách, tỷ trọng giá trị mua, đề xuất hành động dựa vào kết quả | Core |
| FR-07 | Trực quan hóa và ứng dụng minh họa | Dashboard tương tác dùng kết quả thật; tổng quan, chất lượng, RFM, mô hình, nhóm, tra cứu | Core (lựa chọn thiết kế của nhóm) |
| FR-08 | Tái lập và nộp bài | Script/hướng dẫn chạy, kiểm thử, bằng chứng, báo cáo Word, PPT, phân công | Core |
| FR-09 | Đối chứng Bisecting K-means | Cùng dữ liệu, đặc trưng, K và cách đánh giá | Advanced |
| FR-10 | Benchmark mở rộng dữ liệu | 1x/2x/5x, 10x nếu đủ tài nguyên; ghi điều kiện và thông lượng | Advanced |
| FR-11 | Đánh giá độ ổn định và độ nhạy | Nhiều seed, biến đổi đặc trưng, chính sách trùng lặp nếu phù hợp | Advanced |

Core là phạm vi nhóm cần hoàn thành trước khi mở rộng. FR-09 đến FR-11 là đề xuất để tăng chiều sâu, không phải yêu cầu cứng của đề tài. Đề tài cho phép K-means **hoặc** Bisecting K-means; một thuật toán làm tốt vẫn đáp ứng yêu cầu mô hình.

## 4. Yêu cầu phi chức năng

- NFR-01 Tái lập: cố định phiên bản môi trường, seed, schema, cấu hình thực nghiệm, checksum nguồn; lưu manifest của lần chạy.
- NFR-02 Đúng dữ liệu: kiểm thử, đối soát số dòng, số khách hàng, giá trị mua và dữ liệu xuất dashboard; lỗi phải được báo rõ, không tự thay bằng số mẫu.
- NFR-03 Hiệu năng: xử lý giao dịch phân tán, không collect/toPandas toàn bộ raw/clean; chỉ đưa dữ liệu tổng hợp nhỏ, có giới hạn, về ứng dụng.
- NFR-04 Vận hành: chạy được trên máy cá nhân Windows + Docker Desktop/WSL2 theo cấu hình hiện có; điều chỉnh tài nguyên khi cần và ghi lại thực tế. Không tuyên bố có HA hoặc khả năng chịu lỗi production với cấu hình một DataNode.
- NFR-05 Trải nghiệm: dashboard có bộ lọc phù hợp, chú giải đơn vị GBP, thời gian lịch sử, trạng thái không có dữ liệu và thông báo nếu kết quả không hợp lệ.
- NFR-06 Minh bạch: phân biệt số liệu UCI công bố, số liệu đo thật và minh họa; giải thích hạn chế, nguồn tham khảo và đóng góp thật của thành viên.
- NFR-07 An toàn và phạm vi: chỉ demo cục bộ; không commit bí mật, không công khai dữ liệu định danh bổ sung, không triển khai gửi marketing thật.

## 5. Sản phẩm demo

Người xem có thể mở dashboard, xem quy mô dữ liệu và chất lượng làm sạch, khám phá RFM, xem bảng so sánh K/mô hình, lọc theo cụm, tra cứu CustomerID, đọc chiến lược và xuất bảng đã lọc. Dashboard đọc tệp kết quả của Spark, không tự tính lại toàn bộ mô hình khi mở trang.

Ưu tiên luồng demo: HDFS UI và Spark UI → chạy một bước pipeline → kiểm tra RFM/metrics → mở dashboard → giải thích một cụm và một đề xuất marketing. Thời gian demo theo thông báo của giảng viên.

## 6. Ngoài phạm vi

Không xây hệ thống bán hàng, tài khoản/đăng nhập, CRM đầy đủ, dự báo churn có nhãn, Kafka/streaming, cloud, Kubernetes, YARN hay HA. Không yêu cầu thêm công nghệ nếu không phục vụ bài toán hoặc tiêu chí chấm.

## 7. Tài liệu điều hành

- [RUBRIC_MAPPING.md](RUBRIC_MAPPING.md): tiêu chí và minh chứng.
- [ARCHITECTURE.md](ARCHITECTURE.md): kiến trúc, luồng và giao diện dữ liệu.
- [DATA_CONTRACT.md](DATA_CONTRACT.md): quy tắc tính toán và schema.
- [EXPERIMENT_PLAN.md](EXPERIMENT_PLAN.md): baseline, cải tiến, đánh giá.
- [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md): thứ tự triển khai và trạng thái.
- [ACCEPTANCE_CRITERIA.md](ACCEPTANCE_CRITERIA.md): điều kiện nghiệm thu.
- [HANDOFF_WORD_PPT.md](HANDOFF_WORD_PPT.md): phối hợp viết báo cáo.

Đặc tả, kiến trúc, quy ước dữ liệu và tiêu chí nghiệm thu là quyết định thiết kế; chỉ đánh dấu hoàn thành khi có minh chứng thực tế.

## Đối chiếu yêu cầu dataset và UI ngày 08/12/2026

Yêu cầu duyệt dataset có trong Word chính thức mục IV, bảng tuần 8–9 (“cần được duyệt”), nên AC-01 vẫn theo dõi trong tài liệu quản lý cho đến khi có xác nhận. Không hiển thị trạng thái quản lý học phần trên Dashboard. Manifest lịch sử giữ nguyên pending; không suy diễn giảng viên đã duyệt. P7 mới tách metadata khỏi luồng người dùng nhưng giữ verifier và dữ liệu thật. Nhánh triển khai hiện tại: develop; chưa P8/P9.
