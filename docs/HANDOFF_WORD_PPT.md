# Cập nhật theo rubric chính thức (đọc trước)

Nguồn: [Kế hoạch của giảng viên](Ke%20hoach%20Do%20an%20mon%20hoc%20Nhap%20mon%20Big%20data_SV%20%281%29.docx), mục II–IV. Tham chiếu [RUBRIC_MAPPING.md](RUBRIC_MAPPING.md), [PROJECT_SPEC.md](PROJECT_SPEC.md), [EXPERIMENT_PLAN.md](EXPERIMENT_PLAN.md) và [ACCEPTANCE_CRITERIA.md](ACCEPTANCE_CRITERIA.md). Phần phân công bên dưới là gợi ý, chưa xác nhận danh tính hoặc mức đóng góp thực tế.

Rubric: ứng dụng 1 điểm; lưu trữ/xử lý 2; mô hình 2,5; trực quan hóa/ứng dụng 2,5; báo cáo 1; nhóm 1. Ưu tiên viết theo cấu trúc 10 mục của giảng viên: bìa, lịch nhóm, phân công, mục lục, giới thiệu, lý thuyết, xây dựng ứng dụng/trực quan hóa, kết luận/hướng phát triển, tham khảo, phụ lục nếu có. Chuẩn bị cả PPT và demo.

Mục xây dựng ứng dụng nên có: kiến trúc, môi trường, dataset, HDFS, ETL, RFM, baseline/cải tiến, so sánh K và lựa chọn model, hồ sơ cụm, chiến lược marketing, dashboard, benchmark nếu thực hiện, đánh giá hạn chế. Không điền trước K, silhouette, doanh thu, số khách hoặc kết quả benchmark.

Bàn giao theo từng phase: mã nguồn, run_id, manifest và bundle thật, log, ảnh chụp thực tế, biểu đồ và giải thích. Mọi ảnh phải có chú thích, mọi bảng kết quả phải khớp cùng lần chạy. Lưu nhật ký đóng góp thật, không sao chép báo cáo nhóm khác. Các phần nâng cao và lựa chọn Streamlit là đề xuất, không phải trọng số riêng của rubric.

**Bàn giao P1 ngày 08/12/2026:** người dùng đã nghiệm thu AC-02, run `p1-20261208T022333`. Đã có đủ [4 ảnh UI thực tế chụp thủ công](../report/screenshots/P1/) và manifest nguồn/hash; dùng chú thích, application ID cùng giải thích trạng thái executor trong [biên bản P1](P1_ENVIRONMENT_REPORT.md). Log và ZIP gốc không bị sửa; phần ảnh/tài liệu cập nhật có bộ bổ sung riêng. Chưa có kết quả ETL/RFM/ML. P2 đã được triển khai kỹ thuật theo yêu cầu tiếp theo; xem biên bản P2 bên dưới.

---

# Phiếu bàn giao công việc cho thành viên phụ trách Word + PPT

**Bối cảnh:** Đồ án môn Nhập môn Big Data, nhóm 2 người, đề tài 6 "Phân khúc khách hàng từ dữ liệu giao dịch lớn".

## Công việc có thể làm NGAY, không cần chờ code

### A. Báo cáo Word — viết nội dung đã có căn cứ

1. Trang bìa theo mẫu của trường/giảng viên.
2. Bảng kế hoạch làm việc tuần (ghi là *kế hoạch*; chưa ghi các việc dự kiến như đã hoàn tất).
3. Bảng phân công nhóm: người 1 chịu trách nhiệm kiến trúc, Docker, HDFS, Spark, ETL, RFM, MLlib, dashboard; người 2 chịu trách nhiệm thu thập tài liệu, tổng hợp lý thuyết, soạn Word/PPT và kiểm tra tính nhất quán. Cả hai cùng thuyết trình/kiểm tra nội dung.
4. Mục lục tự động dùng heading styles.
5. Giới thiệu đề tài: động cơ kinh doanh, vấn đề tiếp thị đại trà, mục tiêu, đối tượng phân tích, phạm vi, đầu vào/đầu ra, ý nghĩa ứng dụng.
6. Cơ sở lý thuyết:
   - Big Data và đặc tính Volume/Velocity/Variety/Veracity/Value (theo giáo trình môn học).
   - HDFS: NameNode, DataNode, block, replication, DFS (sơ đồ trích dẫn nguồn).
   - Apache Spark: Spark Driver/Executors, DataFrame, transformation/action, shuffle.
   - Mô hình RFM và công thức R/F/M; khái niệm CustomerID khác InvoiceNo.
   - Unsupervised Learning, K-means, centroid, cách chọn K, chuẩn hóa đặc trưng.
   - Silhouette Score và ý nghĩa; hạn chế đối với dữ liệu lệch/outlier.
   - Tổng quan công nghệ Docker Compose, Streamlit, Plotly dùng trong dự án.
7. Phần phương pháp **dự kiến**: sơ đồ pipeline và giải thích công đoạn. Chưa ghi kết quả chạy, số lượng cụm hoặc giá trị Silhouette.
8. Tài liệu tham khảo, trích dẫn đầy đủ có nguồn.

### B. PowerPoint — chuẩn bị slide sớm

- Slide 1: Tên đề tài và nhóm.
- Slide 2: Đặt vấn đề thực tiễn.
- Slide 3: Mục tiêu và phạm vi.
- Slide 4: Bộ dữ liệu UCI Online Retail (nguồn, thời gian, schema).
- Slide 5: Kiến trúc HDFS – Spark – MLlib – Dashboard (vẽ như thiết kế, ghi rõ thiết kế nếu chưa chạy).
- Slide 6: HDFS / Spark phân tán.
- Slide 7: RFM và ví dụ tính minh họa (đánh dấu ví dụ).
- Slide 8: K-means, chuẩn hóa và cách chọn K.
- Slide 9: Quy trình thực nghiệm.
- Slide 10: Thống kê dữ liệu làm sạch [CHỜ LOG].
- Slide 11: Đánh giá K-means [CHỜ SỐ LIỆU].
- Slide 12: Đặc trưng cụm và chiến lược tiếp thị [CHỜ KẾT QUẢ].
- Slide 13: Dashboard và ảnh demo [CHỜ CHỤP MÀN HÌNH].
- Slide 14: Kết luận/hạn chế/hướng phát triển [CHỜ THỰC NGHIỆM].

## Những điều TUYỆT ĐỐI không được điền trước khi có pipeline thực

- Không tự ghi đã xử lý bao nhiêu bản ghi, bao nhiêu khách hàng sau cleaning.
- Không tự ghi K tối ưu, silhouette, runtime, speedup, doanh thu từng cụm.
- Không tự áp tên VIP/trung thành/có nguy cơ vào các nhãn cụm khi chưa xem RFM thực tế.
- Không nói 1 NameNode + 1 DataNode có HDFS replication 3 hay chịu lỗi khi mất DataNode.
- Không quảng bá phân cụm lịch sử 2011 như kết quả marketing hiện tại 2026.

## Mẫu đoạn văn đặt vấn đề (có thể biên tập lại)

Trong hoạt động bán lẻ và thương mại điện tử, dữ liệu giao dịch ghi nhận lịch sử mua hàng của khách hàng theo thời gian. Khi lượng giao dịch tăng lên, doanh nghiệp cần phân tích hành vi mua sắm để phân biệt nhóm khách hàng có giá trị cao, nhóm mua thường xuyên, nhóm ít tương tác và những khách hàng có nguy cơ không quay lại. Việc áp dụng cùng một chính sách tiếp thị cho tất cả khách hàng có thể làm tăng chi phí và giảm hiệu quả chăm sóc.

Đồ án nghiên cứu quy trình phân khúc khách hàng từ dữ liệu giao dịch bằng các công nghệ lưu trữ và xử lý dữ liệu lớn. Dữ liệu đầu vào là bộ Online Retail của UCI Machine Learning Repository, gồm các dòng mặt hàng theo hóa đơn, được công bố dưới dạng dữ liệu giao dịch của một doanh nghiệp bán lẻ tại Anh trong giai đoạn 2010–2011. Nhóm dự kiến sử dụng Hadoop HDFS để lưu trữ, Apache Spark để làm sạch và tổng hợp hành vi mua hàng, xây dựng các đặc trưng Recency, Frequency và Monetary (RFM), sau đó sử dụng thuật toán K-means trong Spark MLlib để phân cụm khách hàng. Kết quả được phân tích và trực quan hóa nhằm đưa ra các gợi ý chăm sóc khách hàng phù hợp với đặc trưng từng nhóm.

Đồ án giới hạn ở phân tích dữ liệu lịch sử và minh họa khả năng ứng dụng phương pháp phân khúc; không triển khai gửi chiến dịch marketing thực tế hoặc dự báo hành vi tương lai. Chất lượng phân cụm và đặc điểm từng nhóm sẽ được xác định sau quá trình thực nghiệm.

## Tài liệu nên tham khảo và ghi nguồn

- Đề cương và rubric: `Ke hoach Do an mon hoc Nhap mon Big data_SV.docx` do giảng viên cung cấp.
- Giáo trình nội bộ: `Chuong_3_Ky_thuat_luu_tru_Du_lieu_lon.pdf`, `Chuong_4_Xu_ly_du_lieu_lon_tren_Apache_Spark.pdf`.
- Spark: Bill Chambers và Matei Zaharia, *Spark: The Definitive Guide* (O'Reilly, 2018) để tham khảo API và kiến trúc (lưu ý sách dùng các phiên bản Spark cũ).
- Dữ liệu: Chen, D. (2015), Online Retail, UCI Machine Learning Repository, DOI https://doi.org/10.24432/C5BW33.
- Data mining: Leskovec, Rajaraman, Ullman, *Mining of Massive Datasets* (2019), phần clustering.

## Điểm giao tiếp giữa hai thành viên

Khi hoàn tất mỗi công đoạn, thành viên kỹ thuật chuyển: file log hoặc thống kê có nguồn, mô tả cách chạy, biểu đồ có nguồn số liệu và ảnh demo. Thành viên Word/PPT cập nhật đúng số liệu đó, hỏi lại những con số chưa rõ, không điền bằng giả định.

## Bàn giao P2 ngày 08/12/2026

[Biên bản P2](P2_DATA_ACQUISITION_REPORT.md), run `p2-20261208T025322`, đã có nguồn/hash, Excel–CSV–HDFS đối soát 541.909 dòng, schema và thống kê raw thật từ Spark. AC-03 đạt kỹ thuật; dataset chưa được giảng viên duyệt, AC-01 chưa hoàn thành. Chỉ dùng số raw và ghi rõ điều kiện chồng lấn; không viết thành kết quả ETL/RFM/ML. Đã bổ sung đủ [5 ảnh thực tế chụp thủ công](../report/screenshots/P2/) nguyên bản, kèm [manifest nguồn/hash](../report/screenshots/P2/manifest.json). Log/JSON/ZIP gốc giữ nguyên; ảnh bổ sung nằm ngoài ZIP gốc. Người dùng đã nghiệm thu P2 về kỹ thuật và cho phép P3; dataset chưa được giảng viên duyệt.

Chèn ảnh với chú thích Hình P2.1–P2.5 trong [biên bản P2, mục 6.1](P2_DATA_ACQUISITION_REPORT.md#61-bổ-sung-5-ảnh-thực-tế-do-người-dùng-chụp-thủ-công):

- HDFS raw: [P2_01_HDFS_Raw_Dataset.png](../report/screenshots/P2/P2_01_HDFS_Raw_Dataset.png), dùng ở phần dataset/lưu trữ HDFS.
- Spark Master: [P2_02_Spark_Master.png](../report/screenshots/P2/P2_02_Spark_Master.png), đối chiếu application P2 FINISHED.
- Spark Worker: [P2_03_Spark_Worker.png](../report/screenshots/P2/P2_03_Spark_Worker.png), đối chiếu executor và app ID; giải thích KILLED theo biên bản, không suy ra job lỗi chỉ từ ảnh Worker.
- Khảo sát raw: [P2_04_Data_Exploration.png](../report/screenshots/P2/P2_04_Data_Exploration.png), dùng cho schema, số dòng, distinct ID và dữ liệu thiếu.
- Chẩn đoán raw: [P2_05_Data_Diagnostics.png](../report/screenshots/P2/P2_05_Data_Diagnostics.png), dùng cho duplicate, bất thường và outlier; các nhóm có thể chồng lấn.

Hai ảnh Terminal chỉ hiển thị lại `exploration.json` đã lưu của cùng run, không phải chạy lại P2. Đưa vào phần khảo sát raw/slide dataset; slide kết quả cleaning/RFM/ML vẫn chờ phase tương ứng. Không chỉnh sửa ảnh nguồn; khi dàn trang giữ tỷ lệ ảnh và chú thích rõ phạm vi.

## Bàn giao P3 ngày 08/12/2026

[Biên bản P3](P3_DATA_CLEANING_REPORT.md), run `p3-20261208T032545-verified`, app `app-20261207204015-0014`: 541909 raw = 397884 clean + 144025 rejected; 4338 khách, 18532 hóa đơn, 18532 cặp ID; tổng mua hợp lệ 8911407.904000 GBP. First reasons loại trừ lẫn nhau, diagnostics chồng lấn; giữ duplicate và outlier dương. Parquet HDFS đọc lại count/schema/distinct/tiền/nội dung khớp, 0 vi phạm. Dùng bảng mục 3 biên bản cho Word/slide cleaning, không coi là RFM hay net revenue.

[Bundle/log/manifest](../outputs/p3-20261208T032545-verified/) và [ZIP](../outputs/p3-20261208T032545-verified-evidence.zip); nguồn P2 và ZIP cũ giữ nguyên. Đã có đủ [5 ảnh P3 thực tế chụp thủ công](../report/screenshots/P3/) nguyên bản và [manifest ảnh](../report/screenshots/P3/manifest.json), bổ sung ngoài ZIP gốc. AC-01 vẫn mở; Người dùng đã nghiệm thu P3 và cho phép P4; chưa có kết quả RFM ở thời điểm chốt P3.

Dùng chú thích Hình P3.1–P3.5 ở [biên bản P3, mục 7](P3_DATA_CLEANING_REPORT.md#7-ảnh-minh-chứng-thủ-công-và-phần-còn-mở), cùng các đường dẫn sau khi chèn Word/PPT:

- Hình P3.1 — [HDFS Clean Parquet](../report/screenshots/P3/P3_01_HDFS_Clean_Parquet.png): thư mục clean có Parquet và `_SUCCESS`.
- Hình P3.2 — [Spark Master](../report/screenshots/P3/P3_02_Spark_Master.png): application `app-20261207204015-0014` FINISHED, Worker ALIVE.
- Hình P3.3 — [Spark Worker](../report/screenshots/P3/P3_03_Spark_Worker.png): ảnh dài toàn trang, app cuối nằm gần cuối; đối chiếu executor KILLED với log/readback, không suy ra thất bại chỉ từ trạng thái này.
- Hình P3.4 — [Cleaning Overview](../report/screenshots/P3/P3_04_Cleaning_Overview.png): số dòng, khách/hóa đơn, schema, tổng GBP và tỷ lệ giữ lại.
- Hình P3.5 — [Rejection Reconciliation](../report/screenshots/P3/P3_05_Rejection_Reconciliation.png): first reasons, diagnostics chồng lấn, duplicate, Parquet/multiset/readback và test.

Hai ảnh Terminal hiển thị lại kết quả đã lưu, không chạy lại Spark. Dùng cho mục cleaning/đối soát, chưa phải RFM hoặc kết quả mô hình. Giữ file ảnh nguồn và tỷ lệ ảnh; ảnh Worker có thể đưa vào phụ lục. Ảnh P3 không thay đổi trạng thái nghiệm thu thay người dùng.

## Bàn giao P4 ngày 08/12/2026

[Biên bản P4](P4_RFM_FEATURE_REPORT.md), run `p4-20261208T064604`, app `app-20261208000123-0022`: 4338 khách, AnalysisDate=2011-12-10, tổng Frequency=18532, Monetary=8911407.904000 GBP; đúng từng khách/tập ID/readback/multiset, 0 vi phạm. [rfm_summary.csv](../outputs/p4-20261208T064604/rfm_summary.csv), [RFM CSV nhỏ](../outputs/p4-20261208T064604/rfm.csv), [validation/manifest/log](../outputs/p4-20261208T064604/), [ZIP riêng](../outputs/p4-20261208T064604-evidence.zip). Quantile xấp xỉ sai số hạng0,001; tiền đối soát decimal, không phải net revenue. Dùng cho mục RFM/chuẩn bị thí nghiệm P5, chưa có model/scaler/log features. Đã có đủ [5 ảnh P4 chụp thủ công nguyên bản](../report/screenshots/P4/) và [manifest ảnh](../report/screenshots/P4/manifest.json), chú thích Hình P4.1–P4.5 tại mục 8 biên bản; minh chứng phase trước giữ nguyên. AC-01 vẫn mở, Người dùng đã nghiệm thu P4 AC-05 kỹ thuật và cho phép chốt commit riêng, triển khai P5.


Ảnh P4 cho Word/PPT, giữ nguyên tỷ lệ và dùng chú thích chi tiết tại [biên bản P4, mục 8](P4_RFM_FEATURE_REPORT.md#8-ảnh-thủ-công-và-phần-còn-mở):

- Hình P4.1 — [HDFS RFM Parquet](../report/screenshots/P4/P4_01_HDFS_RFM_Parquet.png): part Parquet và `_SUCCESS` ở đúng namespace P4.
- Hình P4.2 — [Spark Master](../report/screenshots/P4/P4_02_Spark_Master.png): app `app-20261208000123-0022` FINISHED, Worker ALIVE.
- Hình P4.3 — [Spark Worker](../report/screenshots/P4/P4_03_Spark_Worker.png): ảnh dài toàn trang, executor app P4 ở cuối; đối chiếu KILLED với log/readback, không suy ra job lỗi chỉ từ trạng thái executor.
- Hình P4.4 — [RFM Overview](../report/screenshots/P4/P4_04_RFM_Overview.png): schema/công thức/ngày tham chiếu, 5 dòng mẫu, tổng và các kiểm tra RFM.
- Hình P4.5 — [RFM Statistics](../report/screenshots/P4/P4_05_RFM_Statistics.png): phân vị, độ phân tán/lệch phải, IQR và phương pháp quantile xấp xỉ.

Hai ảnh Terminal chỉ hiển thị lại JSON/CSV/log đã lưu, không phải lần chạy mới. Dùng cho phần RFM/chuẩn bị thực nghiệm, chưa phải đặc trưng đã chuẩn hóa hoặc kết quả mô hình P5. Ảnh Worker có thể đặt trong phụ lục để đọc đủ nội dung. Ảnh và manifest ảnh bổ sung ngoài ZIP gốc; không sửa log, JSON hoặc snapshot thực nghiệm và không thay người dùng nghiệm thu P4.
