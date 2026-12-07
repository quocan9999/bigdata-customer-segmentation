# Đồ án lớn môn big data

## Đề tài:

| 6   | Phân khúc khách hàng từ dữ liệu giao dịch lớn | Sử dụng bộ dữ liệu khách hàng và lịch sử giao dịch; lưu trữ, tiền xử lý dữ liệu bằng HDFS và Spark; xây dựng các đặc trưng RFM; áp dụng K-means hoặc Bisecting K-means để phân nhóm khách hàng; phân tích đặc trưng từng nhóm và đề xuất chiến lược chăm sóc hoặc tiếp thị. |
| --- | --------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |

## Nội dung thực hiện (phần này đang nói chung cho 15 đề tài có trong file word, chỉ trích xuất những phần sẽ có/liên quan tới đề tài 6 phía trên thôi):

- Xác định bài toán, bối cảnh ứng dụng, mục tiêu, phạm vi, dữ liệu đầu vào, kết quả đầu ra và giá trị dự kiến của sản phẩm.

- Thu thập hoặc lựa chọn bộ dữ liệu phù hợp; mô tả nguồn, quy mô, định dạng, cấu trúc, thuộc tính và các đặc trưng liên quan đến tính chất dữ liệu lớn.

- Khảo sát, làm sạch và tiền xử lý dữ liệu; xử lý dữ liệu thiếu, trùng lặp, ngoại lệ hoặc không nhất quán; thực hiện chuyển đổi dữ liệu phù hợp với bài toán.

- Thiết kế giải pháp lưu trữ và xử lý dữ liệu; trình bày kiến trúc, luồng dữ liệu và lý do lựa chọn HDFS, Spark, Hadoop, Flink, cơ sở dữ liệu NoSQL hoặc công nghệ tương đương.

- Lựa chọn mô hình hoặc kỹ thuật xử lý phù hợp như MapReduce, Spark RDD, Spark DataFrame, Spark Streaming; tùy đề tài có thể áp dụng phân lớp, hồi quy, phân cụm, lọc cộng tác, phân tích đồ thị hoặc kỹ thuật phân tích dữ liệu khác.

- Cài đặt thực nghiệm và xây dựng quy trình xử lý hoàn chỉnh; mô tả tham số, môi trường thực hiện, dữ liệu đầu vào, kết quả đầu ra và các bước vận hành hệ thống.

- Đánh giá kết quả bằng các độ đo phù hợp; phân tích, so sánh và giải thích kết quả, đồng thời nêu hạn chế của giải pháp.

- Trực quan hóa kết quả bằng biểu đồ, bảng thống kê, dashboard, notebook tương tác, giao diện hoặc ứng dụng minh họa; sản phẩm phải thể hiện rõ thông tin có giá trị rút ra từ dữ liệu.

- Hoàn thiện mã nguồn, dữ liệu hoặc liên kết dữ liệu, báo cáo, slide, hướng dẫn cài đặt/chạy sản phẩm và bảng phân công, mức độ đóng góp của từng thành viên.

### Hình thức báo cáo:

- Thời gian nộp bài: Theo yêu cầu giáo viên

- Báo cáo: Bằng ppt và Demo theo yêu cầu giáo viên

- Sinh viên nộp bài trên Classroom bao gồm: Source Code, File word báo cáo và File ppt báo cáo.

- Cấu trúc file báo cáo:
  
  1. Trang bìa
  
  2. Lịch làm việc nhóm trong hàng tuần
  
  3. Công việc mỗi thành viên trong nhóm
  
  4. Mục lục
  
  5. Giới thiệu đề tài
  
  6. Cơ sở lý thuyết
  
  7. Xây dựng ứng dụng, trực quan hoá dữ liệu
  
  8. Kết luận định hướng phát triển
  
  9. Tài liệu tham khảo
  
  10. Phụ lục (nếu có)

### Kế hoạch thực hiện:

| **Tuần**  | **Nội dung công việc**                                                                                                                                                                                                                                                                                                                              | *Sản phẩm cần đạt*                                                                                                                                                          |
| --------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|           |                                                                                                                                                                                                                                                                                                                                                     |                                                                                                                                                                             |
| **4 – 5** | • Tìm hiểu lý thuyết công nghệ liên quan đến bài toán<br/>• Mô hình/công nghệ xử lý bài toán                                                                                                                                                                                                                                                        | • Tài liệu tóm tắt lý thuyết thuật toán dự kiến sử dụng<br/> • Ví dụ minh họa                                                                                               |
| **6 – 7** | • Đánh giá sơ bộ mô hình baseline, xác định điểm cần cải thiện <br/>• NỘP BÁO CÁO TIẾN ĐỘ THỰC HIỆN ĐỒ ÁN — Giai đoạn 1 (theo quy định đề cương)                                                                                                                                                                                                    | • Kết quả đánh giá<br/> • Báo cáo tiến độ                                                                                                                                   |
| **8 – 9** | • Tìm bộ dữ liệu phù hợp với bài toán (dùng dữ liệu gợi ý hoặc tự tìm, cần được duyệt)<br/> • Phân tích sơ bộ, mô tả các đặc trưng (feature) của dữ liệu <br/>• Trực quan hóa/Xây dựng ứng dụng<br/> • Viết báo cáo (bản nháp): tổng hợp lý thuyết, dữ liệu, quy trình thực nghiệm, kết quả. <br/>• Rà soát nội dung, đảm bảo đúng cấu trúc yêu cầu | • Bộ dữ liệu đã qua tiền xử lý, sẵn sàng huấn luyện mô hình • Báo cáo hoàn chỉnh (không lỗi chính tả) <br/>• Slide thuyết trình <br/>• Đã nộp đầy đủ file bài theo quy định |
| **10**    | • Thuyết trình trước lớp (đúng thời gian quy định) <br/>• Trao đổi, trả lời câu hỏi của giảng viên và các nhóm khác                                                                                                                                                                                                                                 | • Buổi thuyết trình hoàn chỉnh, đúng giờ <br/>• Trả lời tốt các câu hỏi phản biện                                                                                           |
