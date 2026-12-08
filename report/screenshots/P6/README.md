# Minh chứng P6 do người dùng chụp thủ công

P6 đã được người dùng nghiệm thu AC-08 và AC-09 ngày 08/12/2026; đủ 6 ảnh chụp thủ công nguyên bản. AC-01 vẫn mở vì giảng viên chưa duyệt dataset. P6 chưa commit/push; chưa triển khai P7.

| Chú thích | Ảnh nguyên bản | Kích thước (px) | Nội dung/giới hạn |
| --- | --- | --- | --- |
| P6.UI.1 | [P6_01_HDFS_Segment_Profiles.png](P6_01_HDFS_Segment_Profiles.png) | 1432 × 782 | HDFS Browse Directory hiển thị namespace segment_profiles của đúng run P6, _SUCCESS và part Parquet; tên part khớp log listing đã lưu. Không suy số dòng từ kích thước file. |
| P6.UI.2 | [P6_02_HDFS_Dashboard_Bundle.png](P6_02_HDFS_Dashboard_Bundle.png) | 1432 × 1109 | HDFS Browse Directory hiển thị đúng run P6/bundle, _SUCCESS và 17 entry cấp đầu gồm CSV/JSON/provenance. Thư mục .parts là dữ liệu trung gian; không nhầm 17 entry với 37 file của bundle host. |
| P6.UI.3 | [P6_03_Spark_Master.png](P6_03_Spark_Master.png) | 1432 × 1612 | Spark Master ALIVE, một worker ALIVE; hai ứng dụng P6 Analyze và Export hiện FINISHED và có Application ID khớp JSON/log. Bảng còn gồm lần chạy lỗi, fixture và negative test; dùng exit code/gate để kết luận. |
| P6.UI.4 | [P6_04_Spark_Worker.png](P6_04_Spark_Worker.png) | 1433 × 785 | Phần cuối bảng executor của Spark Worker, hiển thị rõ hai app P6 Analyze/Export. Ảnh người dùng cung cấp không gồm header Worker/tài nguyên. KILLED là trạng thái executor sau cleanup, không thay thế exit code/gate ứng dụng. |
| P6.UI.5 | [P6_05_Segment_Overview.png](P6_05_Segment_Overview.png) | 1440 × 852 | Terminal hiển thị lại CSV/JSON đã lưu: run/app, nguồn HDFS, model/K/seed/AnalysisDate, bốn phân khúc, mean/median RFM, tổng Frequency/Monetary và mức tập trung giá trị mua VIP. Không chạy lại Spark. |
| P6.UI.6 | [P6_06_Strategy_Validation.png](P6_06_Strategy_Validation.png) | 1440 × 852 | Terminal hiển thị lại chiến lược/KPI đề xuất, readback, prediction/RFM unchanged, 0 vi phạm, manifest/hash/provenance, regression, recovery và FSCK. KPI chưa đo, dữ liệu không xác nhận churn. Trạng thái pending trên ảnh là thời điểm trước xác nhận nghiệm thu mới. |

Manifest.json chứa kích thước, SHA-256 nguồn/đích và caption. Sao chép nguyên byte, không resize/crop hoặc nén lại; timestamp chụp không được suy đoán. Worker là ảnh chi tiết executor. Ảnh Terminal có pending thuộc thời điểm trước nghiệm thu; giữ nguyên nội dung.

Bốn biểu đồ thực nghiệm:

- [P6_01_Customer_Count_Share.png](../../../outputs/p6-20261208T101115-verified/charts/P6_01_Customer_Count_Share.png): Hình P6.1. Số lượng và tỷ trọng khách theo Cluster ID; tổng từ bundle đã đối soát.
- [P6_02_Valid_Purchase_Value_Share.png](../../../outputs/p6-20261208T101115-verified/charts/P6_02_Valid_Purchase_Value_Share.png): Hình P6.2. Tỷ trọng và tổng giá trị mua hợp lệ, không phải doanh thu ròng; nhãn làm tròn hai số lẻ.
- [P6_03_RFM_Mean_Median.png](../../../outputs/p6-20261208T101115-verified/charts/P6_03_RFM_Mean_Median.png): Hình P6.3. Mean double và median Spark percentile_approx accuracy=10000; ba trục độc lập, không so trực tiếp đơn vị R/F/M.
- [P6_04_Customer_RFM_Pairs.png](../../../outputs/p6-20261208T101115-verified/charts/P6_04_Customer_RFM_Pairs.png): Hình P6.4. Tất cả khách trong CSV, không lấy mẫu/bỏ outlier; trục log10 chỉ để hiển thị, không fit lại hoặc đổi RFM.

Lần tự chụp trước đây không lưu được PNG được bảo toàn trong [manifest cũ](../../../outputs/p6-manual-ui-20261208/previous/manifest.json). Các hash trong bản cũ là payload của công cụ; không nhầm với SHA ảnh thủ công hiện tại. ZIP/log/JSON/bundle thực nghiệm giữ nguyên, ảnh bổ sung nằm ngoài ZIP gốc.
