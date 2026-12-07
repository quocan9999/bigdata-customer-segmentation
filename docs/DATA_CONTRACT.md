# Quy ước dữ liệu và mô hình — quyết định kỹ thuật ban đầu

## Nguồn dữ liệu

UCI Online Retail (Chen, 2015): https://archive.ics.uci.edu/dataset/352/online+retail
- 541.909 bản ghi dòng mặt hàng; giai đoạn 01/12/2010 – 09/12/2011.
- 8 trường theo tài liệu UCI. Cần kiểm chứng lại số liệu thực tế khi đọc dữ liệu.
- Giá trị tiền tệ ban đầu: GBP (£); không tự đổi sang VND/USD nếu không có tỷ giá và mốc thời gian tương ứng.

## Schema đầu vào

| Cột | Kiểu kỳ vọng trong Spark | Ghi chú |
|---|---|---|
| InvoiceNo | string | `C...` báo hủy; một hóa đơn có nhiều dòng mặt hàng |
| StockCode | string | Không tự cast thành số |
| Description | string nullable | Mô tả mặt hàng |
| Quantity | integer | Số lượng, có thể âm khi hoàn trả |
| InvoiceDate | timestamp | Mốc thời gian tạo hóa đơn |
| UnitPrice | double hoặc decimal | Đơn giá £ |
| CustomerID | string nullable | ID có thể thiếu; tránh định dạng `12345.0` |
| Country | string | Quốc gia |

## Làm sạch dữ liệu — quy tắc đề xuất, chưa áp dụng

1. Chuẩn hóa kiểu dữ liệu và thời gian; thống kê lỗi parse.
2. Bỏ dòng không có CustomerID hoặc InvoiceDate cho mục tiêu RFM, nhưng giữ số lượng lỗi trong báo cáo chất lượng.
3. Loại hóa đơn hủy (`InvoiceNo` bắt đầu `C`), Quantity <= 0 và UnitPrice <= 0 cho phân tích doanh thu mua hàng hợp lệ. Bảo lưu số bản ghi bị loại để giải thích thiên lệch.
4. Phân biệt dòng trùng dữ liệu thực với nhiều dòng sản phẩm giống nhau hợp lệ trên cùng một hóa đơn. **Không tự động `dropDuplicates()` mọi cột** mà không có nguyên tắc.
5. Thành tiền dòng = Quantity * UnitPrice, dùng độ chính xác và xử lý lỗi số thích hợp.
6. Ghi Parquet vào HDFS, không đưa dữ liệu lớn về driver bằng `collect()`.

## Định nghĩa RFM — quy tắc đề xuất

- `analysis_date = date(max(InvoiceDate hợp lệ)) + 1 ngày` để tránh phụ thuộc đồng hồ 2026.
- R = số ngày giữa analysis_date và ngày mua gần nhất của từng khách.
- F = countDistinct(InvoiceNo) của các giao dịch mua hợp lệ.
- M = sum(Quantity * UnitPrice) trên các dòng mua hợp lệ, giữ đơn vị GBP.
- Mỗi CustomerID hợp lệ chỉ có một dòng trong bảng RFM.
- Khi minh họa trên dashboard cần ghi rõ đây là phân tích **lịch sử 2010–2011**, không phải hành vi khách hàng hiện tại.

## Clustering — quy tắc đề xuất

- Kiểm tra phân phối R/F/M, thử log1p cho các biến lệch phải khi phù hợp, sau đó StandardScaler trong Spark Pipeline.
- Huấn luyện MLlib K-means với seed cố định; thử K=2..8 (điều chỉnh theo số lượng khách thực tế).
- So sánh Silhouette (squared Euclidean) và kích thước các cụm, tránh cluster quá nhỏ hoặc không giải thích được.
- Tên nhóm VIP/trung thành/có nguy cơ chỉ được gán **sau khi** phân tích RFM thực tế.
- Nếu có thời gian, thêm Bisecting K-means làm đối chứng; không cố gắng làm song song khi pipeline chính chưa ổn định.

## Phân vùng dữ liệu dự kiến

- `/bigdata/raw/online_retail/`: CSV sau chuyển định dạng, trước khi làm sạch.
- `/bigdata/clean/transactions/`: Parquet đã làm sạch.
- `/bigdata/features/rfm/`: Parquet RFM.
- `/bigdata/results/customer_segments/`: customer -> cluster + RFM.
- `/bigdata/models/kmeans/`: mô hình đã huấn luyện (nếu MLlib lưu trực tiếp HDFS).

## Điều cần xác minh và đưa vào báo cáo thực nghiệm

- Row count trước/sau mỗi tiêu chí làm sạch.
- Số distinct CustomerID, InvoiceNo sau làm sạch.
- Phân phối RFM (min/median/max, skew/outliers).
- Silhouette theo K và số khách trong từng cụm.
- Tổng doanh thu theo cụm / % đóng góp.
- Kết quả công bố dựa trên log và tệp thực, **không tạo số liệu minh họa rồi gọi là kết quả chạy**.
