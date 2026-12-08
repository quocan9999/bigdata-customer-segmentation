# Cập nhật theo rubric chính thức (đọc trước)

> Trạng thái hiện tại 08/12/2026: P1–P7 đã nghiệm thu. P8 đạt kỹ thuật AC-11, AC-A2 và các phần AC-A3 theo [báo cáo P8](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md); chờ người dùng review/nghiệm thu P8. AC-01 vẫn mở, không hiện trên Dashboard. P9 chưa triển khai. Các đoạn P7 bên dưới là ghi nhận tại mốc lịch sử.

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
- Slide 11: Đánh giá K-means: bảng22 ứng viên và hình P5.1/P5.2 trong biên bản P5; native/reference tách rõ.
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

## Bàn giao P5 — mô hình và hình thực nghiệm

P5 đạt AC-06/07 kỹ thuật, run `p5-20261208T073837`, 15 K-means + 7 Bisecting; chọn `kmeans-log_standard-k4-s42`, silhouette0.499032, 4338 khách; reload/readback/từng khách PASS, 0 vi phạm. AC-A1 và phần seed AC-A3 có minh chứng, P5 đã được người dùng nghiệm thu AC-06/07, AC-A1 và phần seed AC-A3; cho phép chốt commit riêng và triển khai P6, AC-01 vẫn mở. [biên bản P5](P5_MODEL_TRAINING_REPORT.md) gồm bảng22 ứng viên/seed và hồ sơ RFM sơ bộ, công thức/scaler/reference/trade-off, lệnh thật và bảng kiểm thử.

Chèn bốn hình P5.1–P5.4 theo caption ở mục8 biên bản: silhouette theoK, baseline reference, sizes và RFM mean/median. Tệp tại `outputs/p5-20261208T073837/charts/`; giữ tỷ lệ, ghi ngày/invoice/GBP và không so native ngang không gian. Raw reference cao vẫn có cụm rất nhỏ; giải thích lý do chọn bằng hồ sơ, không chỉ score. K4 là lựa chọn có điều kiện sau thực nghiệm. ARI0.88484/0.91490 cho hai seed khác42 chỉ cho thấy khá nhất quán trên ba lượt.

Chưa đặt tên/chiến lược chính thức, chưa có dashboard/benchmark. Đã bổ sung đủ 7 ảnh thủ công nguyên bản, xem mục11 biên bản P5: HDFS prediction/model, Master/Worker và bảng kết quả đã lưu. App chính Core25/A1_26/Final27, phân biệt negative retry28 exit1 đúng kỳ vọng; UI FINISHED không thay thế driver exit0/validation. AC-01 còn chờ giảng viên duyệt.


### Ảnh minh chứng P5 đã nhận và caption Word/PPT

Đủ [7 ảnh chụp thủ công nguyên bản](../report/screenshots/P5/), [manifest nguồn/hash/kích thước](../report/screenshots/P5/manifest.json). Caption **P5.UI.1–P5.UI.7** dành cho ảnh chụp, **P5.1–P5.4** dành cho biểu đồ thực nghiệm; không trộn hai loại minh chứng. Đường dẫn và chú thích sẵn dùng:

| Hình chụp | Tệp nguyên bản | Chú thích |
| --- | --- | --- |
| P5.UI.1 | [P5_01_HDFS_Predictions.png](../report/screenshots/P5/P5_01_HDFS_Predictions.png) | Prediction Parquet và _SUCCESS trên HDFS, namespace /bigdata/results/customer_segments/p5-20261208T073837/; đối soát số khách/ID/RFM và đọc lại xem validation gốc. |
| P5.UI.2 | [P5_02_HDFS_Selected_Model.png](../report/screenshots/P5/P5_02_HDFS_Selected_Model.png) | Ba thư mục model, pipeline, preprocessing đã lưu tại /bigdata/models/p5-20261208T073837/selected/. 0 B hiển thị ở dòng thư mục không phải kích thước toàn bộ artifact bên trong. |
| P5.UI.3 | [P5_03_Spark_Master.png](../report/screenshots/P5/P5_03_Spark_Master.png) | Spark Master có Worker ALIVE và lịch sử P5 Core, A1, Final, audit. Danh sách còn gồm phase cũ, fixture lỗi và negative test; FINISHED trên UI không thay thế driver exit code/validation. |
| P5.UI.4 | [P5_04_Spark_Worker.png](../report/screenshots/P5/P5_04_Spark_Worker.png) | Spark Worker và lịch sử executor, gồm các app P5 ở cuối ảnh dài. Trạng thái KILLED trong lịch sử phải đối chiếu driver exit và validation; không suy ra toàn bộ job thất bại từ nhãn executor. |
| P5.UI.5 | [P5_05_Model_Experiments.png](../report/screenshots/P5/P5_05_Model_Experiments.png) | Terminal hiển thị lại bảng ứng viên từ model_metrics.csv/JSON/log đã lưu, K yêu cầu/thực tế, silhouette native/reference và min cluster size. Native chỉ so trực tiếp cùng không gian đặc trưng; không phải chạy Spark mới. |
| P5.UI.6 | [P5_06_Model_Selection.png](../report/screenshots/P5/P5_06_Model_Selection.png) | Terminal hiển thị lại baseline, kmeans-log_standard-k4-s42, lý do/trade-off, kích thước cụm và mean/median RFM ở thang gốc. MonetaryTotal exact, giá trị mua hợp lệ GBP; không đặt tên/chiến lược P6. |
| P5.UI.7 | [P5_07_Stability_Validation.png](../report/screenshots/P5/P5_07_Stability_Validation.png) | Terminal hiển thị lại seed/ARI, reload/readback, RFM/ID/decimal, regression/guards và audit 0 lần fit; trạng thái AC kỹ thuật còn chờ người dùng nghiệm thu. |

| Biểu đồ | PNG thực nghiệm gốc |
| --- | --- |
| P5.1 | [Silhouette theo K](../outputs/p5-20261208T073837/charts/P5_01_Silhouette_vs_K.png) |
| P5.2 | [So sánh baseline bằng reference silhouette](../outputs/p5-20261208T073837/charts/P5_02_Baseline_Reference.png) |
| P5.3 | [Kích thước cụm được chọn](../outputs/p5-20261208T073837/charts/P5_03_Selected_Cluster_Sizes.png) |
| P5.4 | [RFM mean/median sơ bộ theo cụm](../outputs/p5-20261208T073837/charts/P5_04_Selected_RFM_Profiles.png) |

Giữ tỷ lệ ảnh khi đưa vào Word/PPT. Ảnh Worker dài nên đính kèm đầy đủ trong phụ lục/trang riêng; ba ảnh Terminal là replay số liệu đã lưu, không phải lần chạy mới. Master/Worker hiển thị cả lịch sử kiểm thử lỗi có chủ đích; dùng exit code/validation gốc để kết luận. ZIP/manifest/JSON/log/source snapshot và 4 biểu đồ gốc giữ nguyên. Bổ sung ảnh chưa thay thế người dùng nghiệm thu P5; P5 đã được người dùng nghiệm thu, cho phép commit riêng và triển khai P6.

## P6 — Kết quả đã xác minh

P6 đạt AC-08/09 kỹ thuật, run `p6-20261208T101115-verified`, apps `app-20261208032127-0031`/`app-20261208032223-0032`; 4338 khách, F=18532, exact M=8911407.904000 GBP; 4 nhóm có profile/chiến lược, bundle complete đã kiểm chứng độc lập. P5 đã commit `6b8a91b`. P6 đã được người dùng nghiệm thu AC-08/09 ngày 08/12/2026 và commit `9a14b68`; P7 hiện đã nghiệm thu AC-10; AC-01 vẫn mở. [Biên bản và hướng dẫn ảnh thủ công](P6_SEGMENT_ANALYSIS_REPORT.md).

Dùng bảng hồ sơ, chiến lược/KPI và caption P6.1–P6.4 ở biên bản; bốn hình PNG có source/hash trong charts/manifest.json. Nhấn mạnh 724 VIP/16,69% khách/65,09% giá trị mua, không gọi net revenue/churn hay đo hiệu quả chiến dịch. Đã có đủ 6 ảnh UI P6 thủ công; dùng đúng caption P6.UI.1–6, bốn PNG phân tích là các hình riêng.

Bổ sung ảnh P6 ngày 08/12/2026: đủ [6 ảnh nguyên bản và manifest SHA-256](../report/screenshots/P6/). Người dùng đã nghiệm thu AC-08/09; không sửa ZIP/log/bundle lịch sử. Caption và 4 biểu đồ nằm ở biên bản P6, mục 13; AC-01 vẫn mở; ảnh P6 thuộc mốc trước P7, xem nghiệm thu P7 bên dưới.

## Ảnh P6 thủ công đã lưu và nghiệm thu

P6 đã được người dùng nghiệm thu AC-08 và AC-09 ngày 08/12/2026; đủ 6 ảnh chụp thủ công nguyên bản. AC-01 vẫn mở vì giảng viên chưa duyệt dataset. Tại mốc chụp ảnh P6, P6 chưa commit/push và P7 chưa triển khai; hiện P6 đã commit `9a14b68`, P7 đã nghiệm thu AC-10, xem mục P7 bên dưới.

| Chú thích | Ảnh nguyên bản | Kích thước (px) | Nội dung/giới hạn |
| --- | --- | --- | --- |
| P6.UI.1 | [P6_01_HDFS_Segment_Profiles.png](../report/screenshots/P6/P6_01_HDFS_Segment_Profiles.png) | 1432 × 782 | HDFS Browse Directory hiển thị namespace segment_profiles của đúng run P6, _SUCCESS và part Parquet; tên part khớp log listing đã lưu. Không suy số dòng từ kích thước file. |
| P6.UI.2 | [P6_02_HDFS_Dashboard_Bundle.png](../report/screenshots/P6/P6_02_HDFS_Dashboard_Bundle.png) | 1432 × 1109 | HDFS Browse Directory hiển thị đúng run P6/bundle, _SUCCESS và 17 entry cấp đầu gồm CSV/JSON/provenance. Thư mục .parts là dữ liệu trung gian; không nhầm 17 entry với 37 file của bundle host. |
| P6.UI.3 | [P6_03_Spark_Master.png](../report/screenshots/P6/P6_03_Spark_Master.png) | 1432 × 1612 | Spark Master ALIVE, một worker ALIVE; hai ứng dụng P6 Analyze và Export hiện FINISHED và có Application ID khớp JSON/log. Bảng còn gồm lần chạy lỗi, fixture và negative test; dùng exit code/gate để kết luận. |
| P6.UI.4 | [P6_04_Spark_Worker.png](../report/screenshots/P6/P6_04_Spark_Worker.png) | 1433 × 785 | Phần cuối bảng executor của Spark Worker, hiển thị rõ hai app P6 Analyze/Export. Ảnh người dùng cung cấp không gồm header Worker/tài nguyên. KILLED là trạng thái executor sau cleanup, không thay thế exit code/gate ứng dụng. |
| P6.UI.5 | [P6_05_Segment_Overview.png](../report/screenshots/P6/P6_05_Segment_Overview.png) | 1440 × 852 | Terminal hiển thị lại CSV/JSON đã lưu: run/app, nguồn HDFS, model/K/seed/AnalysisDate, bốn phân khúc, mean/median RFM, tổng Frequency/Monetary và mức tập trung giá trị mua VIP. Không chạy lại Spark. |
| P6.UI.6 | [P6_06_Strategy_Validation.png](../report/screenshots/P6/P6_06_Strategy_Validation.png) | 1440 × 852 | Terminal hiển thị lại chiến lược/KPI đề xuất, readback, prediction/RFM unchanged, 0 vi phạm, manifest/hash/provenance, regression, recovery và FSCK. KPI chưa đo, dữ liệu không xác nhận churn. Trạng thái pending trên ảnh là thời điểm trước xác nhận nghiệm thu mới. |

- [P6_01_Customer_Count_Share.png](../outputs/p6-20261208T101115-verified/charts/P6_01_Customer_Count_Share.png): Hình P6.1. Số lượng và tỷ trọng khách theo Cluster ID; tổng từ bundle đã đối soát.
- [P6_02_Valid_Purchase_Value_Share.png](../outputs/p6-20261208T101115-verified/charts/P6_02_Valid_Purchase_Value_Share.png): Hình P6.2. Tỷ trọng và tổng giá trị mua hợp lệ, không phải doanh thu ròng; nhãn làm tròn hai số lẻ.
- [P6_03_RFM_Mean_Median.png](../outputs/p6-20261208T101115-verified/charts/P6_03_RFM_Mean_Median.png): Hình P6.3. Mean double và median Spark percentile_approx accuracy=10000; ba trục độc lập, không so trực tiếp đơn vị R/F/M.
- [P6_04_Customer_RFM_Pairs.png](../outputs/p6-20261208T101115-verified/charts/P6_04_Customer_RFM_Pairs.png): Hình P6.4. Tất cả khách trong CSV, không lấy mẫu/bỏ outlier; trục log10 chỉ để hiển thị, không fit lại hoặc đổi RFM.

Ảnh Terminal thể hiện pending trước xác nhận mới; không sửa ảnh. Worker là chi tiết executor, không có header. [Manifest ảnh](../report/screenshots/P6/manifest.json).


## P7 — Demo giao diện mới

Nhánh `develop`; mở [localhost:8501](http://localhost:8501). Luồng demo: Tổng quan bốn KPI/donut/insight VIP → chất lượng dòng hàng/pipeline → RFM và ngày tham chiếu 2011 → mô hình chọn/so sánh cụm/Native–Reference → bốn thẻ phân khúc/scatter log/chiến lược → tra cứu và CSV.

KPI thật: 4.338 khách, 18.532 hóa đơn/tổng Frequency, exact Monetary 8911407.904000 GBP. Trên UI hiển thị 8,91 triệu GBP. VIP chiếm 16,69% khách, 65,09% giá trị mua; đây không phải doanh thu ròng, lợi nhuận hoặc hiệu quả chiến dịch. Dữ liệu lịch sử, ngày tham chiếu 10/12/2011; KPI đề xuất chưa đo, không xác nhận churn.

[Biên bản P7](P7_DASHBOARD_REPORT.md), [design system](P7_UI_UX_DESIGN.md), [minh chứng UX](../outputs/p7-ux-20261208T141444/), [ZIP UX](../outputs/p7-ux-20261208T141444-evidence.zip). 14 kiểm thử P7 PASS, regression 57 pass/29 skip, browser 18 lượt ở ba viewport. Các lỗi sort số, sys.path, nhập 1.000 và nhãn Reference đã sửa. Không dùng ảnh giao diện P7 cũ để mô tả bố cục mới.

Người dùng đã trực tiếp review cả sáu trang sau cải tiến và nghiệm thu hoàn tất P7 — AC-10 cả kỹ thuật và UI ngày 08/12/2026. Đã có 7 ảnh nguyên bản với caption bên dưới; ảnh chiến lược là phần tiếp theo của trang Phân khúc. Giữ nguyên toàn bộ gói/ảnh P1–P7 đầu; Word/PPT hoàn chỉnh P9 chưa làm. AC-01 vẫn mở theo Word chính thức mục IV tuần 8–9, chỉ ghi trong tài liệu quản lý và không hiển thị trên Dashboard.

### Bảy ảnh Dashboard mới — caption sẵn dùng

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

Giữ đúng tỷ lệ ảnh; ảnh dài dùng trang phụ lục hoặc slide riêng đủ đọc chữ. Ảnh P7.UI.6 là phần Chiến lược chăm sóc của trang Phân khúc; tổng cộng vẫn sáu trang Dashboard. Các thao tác không hiện trong ảnh tra cứu phải dẫn log/browser UX, không suy từ ảnh mặc định.

**P8-UI-01 — lỗi thẩm mỹ nhỏ, hoãn tới P8:** nhãn “KPI đề xuất: Đề xuất:” lặp tiền tố trong phần Chiến lược chăm sóc (ảnh P7.UI.6). Khi triển khai P8, chỉ sửa lớp hiển thị để còn một tiền tố, kiểm tra bốn nhóm; giữ nguyên KPI/CSV/bundle P6 và ảnh gốc. Không cần thiết kế lại Dashboard. Chưa thực hiện thay đổi này; P8/P9 chưa triển khai.

## P8 — tài nguyên Word/PPT đã sẵn sàng, chưa làm P9

[Báo cáo16mục](P8_REPRODUCIBILITY_BENCHMARK_REPORT.md), [results tổng hợp](../report/P8/results.json), [manifest biểu đồ](../report/P8/manifest.json), [hướng dẫn chụp thủ công](P8_SCREENSHOT_GUIDE.md). Bảng benchmark phân biệt application A1/2/5× và B1/10×, không gộp baseline.15lượt đo +2warmup; resource maximum quan sát, không exactpeak. Dùng bảng sensitivity kèm ARIcommonID/coverage và ghi rõ preprocessing fixed/refit. P8 đạt kỹ thuật để review, chưa tự nghiệm thu người dùng.

| Caption dùng trong Word/PPT | PNG gốc |
| --- | --- |
| Hình P8.1. Median ETL và min–max ba lượt; hai application có warm-up/baseline riêng. CSV read + P3cleaning + Parquet write, không gồm generation/readback. | [ETL time](../report/P8/P8_01_ETL_Time.png) |
| Hình P8.2. Throughput raw rows/elapsed ETL theo scale; dữ liệu replica synthetic giữ phân phối, không khách hàng mới. | [Throughput](../report/P8/P8_02_Throughput.png) |
| Hình P8.3. Input/output HDFS bytes;8file CSV/block đầu vào, output Parquet nén, không biểu diễn RAM. | [HDFS size](../report/P8/P8_03_HDFS_Size.png) |
| Hình P8.4. Maximum RAM quan sát từ tổng container P8 tại samples có timestamp; khoảng5s cộng jitter, không exact peak. | [Observed RAM](../report/P8/P8_04_Observed_RAM.png) |
| Hình P8.5. maxIter30/60/100 với P5preprocessing giữ nguyên; numIter30/37/37, ARI so P5, không chứng minh global optimum. | [MaxIter](../report/P8/P8_05_MaxIter_Sensitivity.png) |
| Hình P8.6. Dedup/P99cap là kịch bản policy riêng có refit; sizes xếp theo quy mô, không đồng nhất label giữa model. Cap là feature-M, không financial loss. | [Policy sensitivity](../report/P8/P8_06_Policy_Sensitivity.png) |

KPI lặp tiền tố đã sửa ở UI;7ảnh P7 nguyên bản vẫn phản ánh mốc trước sửa và giữ manifest/knownissue lịch sử. P8 chưa có screenshot mới vì browser tool từ chối workspace scope, không vượt policy. Terminal5tab saved-results và URL có trong hướng dẫn.

Demo offline: bundle P6 gốc đầy đủ37file hoặc bundle tái lập v2 gồm16file + externaltrust. Mỗi bundle phải đi cùng manifest/provenance; xác minh trước mở. Clone sạch/venv mới mở cả hai bundle và6trang v2 khi chặn mạng ngoài/child processes. Fulltraining E2E chạy riêng trên freshcluster; không gọi cloneoffline là lầntraining thứ hai. Dataset có nguồn/checksum và hướng dẫn tải/tái lập trong README; raw/log/ZIP/models/venv không commit.

Đã sẵn sàng để P9 viết Word/PPT, demo và đóng gói theo yêu cầu tiếp theo; **chưa tạo Word/PPT/bộ ZIP nộp P9**, chưa tự phân công nhóm hoặc xác nhận giảng viên duyệt dataset. AC-01 theo dõi ở tài liệu quản lý, không UI.
