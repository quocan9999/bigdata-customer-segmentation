# Phân khúc khách hàng từ dữ liệu giao dịch lớn

*Customer Segmentation Using Hadoop, Apache Spark and RFM Analysis*

Hệ thống phân tích lịch sử mua hàng để nhận diện các nhóm khách hàng và đề xuất hướng chăm sóc phù hợp. Hadoop HDFS lưu giao dịch và kết quả trung gian; Apache Spark thực hiện ETL, xây dựng RFM và huấn luyện phân cụm bằng MLlib. Dashboard Streamlit gồm sáu trang phân tích, tra cứu và xuất CSV từ Data Bundle đã xác minh.

Hai chế độ vận hành: [Dashboard offline](#chạy-dashboard-mode-a) dùng kết quả có sẵn; [Full Pipeline](#tái-lập-toàn-bộ-pipeline-mode-b) tạo kết quả mới từ dữ liệu gốc.

## Kết quả nổi bật

| Chỉ số | Kết quả thực nghiệm |
| --- | ---: |
| Dòng giao dịch gốc / hợp lệ / bị loại | 541.909 / 397.884 / 144.025 |
| Khách hàng / hóa đơn hợp lệ | 4.338 / 18.532 |
| Tổng giá trị mua hợp lệ | **8.911.407,904000 GBP** |
| Mô hình lựa chọn | K-means, Log1p + StandardScaler |
| Số phân khúc / seed | 4 / 42 |
| Silhouette, squared Euclidean | 0,4990315885741662 |
| Ứng viên phân cụm đã đánh giá | 22 |
| Reproduction ARI | 1,0 |
| Quy mô benchmark lớn nhất | 5.419.090 dòng |
| Median ETL tại 10× | 74,688 giây, ba lượt đo |

Giá trị mua hợp lệ trong kỳ lịch sử không phải doanh thu ròng hoặc lợi nhuận. Benchmark đo workload ETL riêng trên dữ liệu nhân bản, không phải thời gian toàn bộ pipeline.

## Demo Dashboard

Sáu trang: Tổng quan, Chất lượng dữ liệu, Phân tích RFM, Đánh giá mô hình, Phân khúc khách hàng và Tra cứu khách hàng. Chiến lược chăm sóc nằm trong trang Phân khúc.

![Tổng quan Dashboard: KPI, cơ cấu khách và tỷ trọng giá trị mua theo phân khúc](report/screenshots/P7/P7_01_Overview.png)

<details>
<summary>Đánh giá mô hình, phân khúc và tra cứu khách hàng</summary>

![Đánh giá mô hình: silhouette theo K và cơ cấu cụm trong các không gian đặc trưng](report/screenshots/P7/P7_04_Model_Evaluation.png)

![Phân tích bốn phân khúc và biểu đồ RFM của khách hàng](report/screenshots/P7/P7_05_Segment_Analysis.png)

![Tra cứu khách hàng theo mã, phân khúc và bộ lọc RFM](report/screenshots/P7/P7_07_Customer_Lookup.png)

</details>

Ảnh là giao diện thực tế từ dữ liệu đã xác minh. [Ảnh gốc và chú thích](report/screenshots/P7/README.md) có manifest nguồn riêng.

## Kiến trúc hệ thống

```mermaid
flowchart LR
    subgraph Source["Data source"]
        UCI["UCI Online Retail"]
    end
    subgraph Storage["Storage layer"]
        Raw["Hadoop HDFS Raw Storage"]
        Clean["Clean Parquet"]
    end
    subgraph Processing["Processing layer"]
        Prep["Dataset Preparation"]
        ETL["Apache Spark ETL"]
        RFM["RFM Feature Engineering"]
    end
    subgraph ML["Machine Learning layer"]
        Models["Spark MLlib"]
        Select["Model Evaluation and Selection"]
    end
    subgraph Analytics["Analytics layer"]
        Segments["Customer Segments and Strategies"]
        Bundle["Verified Dashboard Data Bundle"]
    end
    subgraph Presentation["Presentation layer"]
        Dashboard["Streamlit Dashboard"]
    end
    UCI --> Prep --> Raw --> ETL --> Clean --> RFM
    RFM --> Models --> Select --> Segments --> Bundle --> Dashboard
```

Raw, clean, RFM, model và prediction được lưu trên HDFS. Chỉ bảng khách hàng và tổng hợp có kích thước giới hạn được xuất thành CSV/JSON. Bundle phải vượt qua kiểm hash, schema, provenance và đối soát ngữ nghĩa; Dashboard không huấn luyện khi mở trang.

## Công nghệ

| Thành phần | Phiên bản đã kiểm chứng | Vai trò |
| --- | --- | --- |
| Apache Hadoop HDFS | 3.4.2 | Lưu trữ raw và kết quả |
| Apache Spark / PySpark / MLlib | 3.5.7 | ETL, RFM, clustering và đánh giá |
| Python host / Spark container | 3.11.9 / 3.8.10 | Host điều phối, Dashboard; container chạy driver/executor |
| Java trong Spark image | OpenJDK 11.0.27, Temurin | JVM; không cần Java host |
| Docker Engine / Compose | 29.6.2 / 5.3.1 | Môi trường container đã chạy |
| NumPy / SciPy trong Spark | 1.24.4 / 1.10.1 | Phép toán số và Spark ML |
| pandas | 3.1.2 | Bảng nhỏ phục vụ giao diện |
| Streamlit / Plotly | 1.68.0 / 7.2.0 | Dashboard và biểu đồ tương tác |
| OpenPyXL | 3.1.5 | Chuyển XLSX sang CSV theo luồng |
| Apache Parquet | Qua Spark 3.5.7, Snappy | Lưu clean, RFM và prediction |

[Host lock](requirements-host.lock.txt) ghim toàn bộ dependency; [Dashboard requirements](requirements-dashboard.txt) là tập trực tiếp của giao diện. [Dockerfile Spark](infra/spark/Dockerfile) và [wheel hash lock](requirements-ml.lock.txt) dùng cho cả driver/executor. Không cài NumPy/SciPy thủ công vào container. Phiên bản Docker trong bảng là cấu hình đã thử, không phải tuyên bố phiên bản tối thiểu.

## Dataset và phương pháp

[UCI Online Retail](https://archive.ics.uci.edu/dataset/352/online+retail) có 541.909 dòng trong kỳ 01/12/2010–09/12/2011, tiền tệ GBP. File XLSX có tám thuộc tính, gồm hai trường định danh:

| Thuộc tính | Ý nghĩa |
| --- | --- |
| InvoiceNo | Mã hóa đơn; tiền tố C biểu thị hủy |
| StockCode | Mã sản phẩm |
| Description | Mô tả sản phẩm |
| Quantity | Số lượng |
| InvoiceDate | Thời điểm giao dịch |
| UnitPrice | Đơn giá GBP |
| CustomerID | Mã khách hàng |
| Country | Quốc gia |

### Tiền xử lý

Kiểm cấu trúc CSV, chuẩn hóa schema/chuỗi; loại CustomerID thiếu hoặc sai, hóa đơn hủy, ngày không đọc được, Quantity/UnitPrice không hợp lệ và tiền vượt giới hạn biểu diễn. `LineAmount = Quantity × UnitPrice`; tổng tiền dùng `decimal(38,6)`. Clean Parquet được đọc lại để kiểm tra.

Mỗi dòng loại chỉ được tính vào lý do đầu tiên, nên raw = clean + rejected; diagnostic counts có thể chồng lấn. Duplicate và giá trị dương lớn được giữ trong nghiên cứu chính. Dedup/outlier chỉ được thử trong sensitivity riêng. [Data contract](docs/DATA_CONTRACT.md) mô tả quy tắc và schema.

### RFM và clustering

- **Recency:** số ngày từ lần mua gần nhất đến AnalysisDate.
- **Frequency:** số InvoiceNo phân biệt theo CustomerID.
- **Monetary:** tổng LineAmount hợp lệ theo CustomerID.

AnalysisDate = ngày giao dịch lớn nhất + một ngày, bằng **10/12/2011**. CustomerID giữ dạng chuỗi. Thống kê mô tả/quantile có thể xấp xỉ theo hạng; tiền đối soát bằng Decimal.

Thực nghiệm raw RFM, StandardScaler, Log1p + StandardScaler với K-means và Bisecting K-means. Chọn K-means log_standard K=4/seed 42 theo đánh đổi chất lượng, kích thước nhóm và khả năng diễn giải, không vì silhouette cao nhất tuyệt đối. **Native silhouette chỉ so trực tiếp cùng không gian đặc trưng**; reference silhouette dùng không gian chung. [Báo cáo mô hình](docs/P5_MODEL_TRAINING_REPORT.md) có bảng 22 ứng viên và lý do lựa chọn.

## Kết quả phân khúc

| Phân khúc | Khách | Tỷ trọng khách | Tỷ trọng giá trị mua | Hướng chăm sóc đề xuất |
| --- | ---: | ---: | ---: | --- |
| Thường xuyên | 1.164 | 26,83% | 23,50% | Gợi ý mua bổ sung, nhắc mua theo chu kỳ |
| VIP | 724 | 16,69% | 65,09% | Ưu tiên dịch vụ, kiểm tra nhu cầu đơn lớn |
| Tiềm năng | 868 | 20,01% | 5,20% | Hướng dẫn sau mua, gợi ý sản phẩm liên quan |
| Ít hoạt động | 1.582 | 36,47% | 6,21% | Khảo sát, thử tái tương tác có kiểm soát |

VIP chiếm 16,69% khách nhưng đóng góp 65,09% giá trị mua hợp lệ. Đây là tập trung giá trị lịch sử, không hiệu quả marketing đã đo hoặc dự đoán churn. [Hồ sơ và chiến lược](docs/P6_SEGMENT_ANALYSIS_REPORT.md) có mean/median, tiền và giới hạn.

## Cấu trúc repository

```text
.
├── config/                    # Source identity, cấu hình phân tích
├── dashboard/                 # Loader, analytics, presentation, sáu views
├── data/raw/                  # Dataset cục bộ, ngoài Git
├── docs/                      # Kiến trúc, contract và báo cáo
├── infra/hadoop/              # Cấu hình HDFS
├── infra/spark/Dockerfile     # Image Spark có dependency ghim
├── jobs/                      # Spark ETL, RFM, ML và thực nghiệm
├── outputs/                   # Artifact theo run, ngoài Git
├── report/P8/                 # Biểu đồ và results tổng hợp
├── report/screenshots/        # Ảnh thực tế và manifest nguồn
├── scripts/                   # Orchestrator, launcher, verifier
├── tests/                     # Unit, regression, Spark fixtures
├── .streamlit/                # Theme
├── docker-compose.p8.yml      # Cluster tái lập độc lập
├── docker-compose.yml         # Môi trường nghiên cứu ban đầu
├── requirements-host.lock.txt
├── requirements-dashboard.txt
├── requirements-ml.lock.txt
└── README.md
```

## Chạy Dashboard (Mode A)

Cần **Git, Python 3.11 và PowerShell 7 (`pwsh`)** trên Windows. Không cần chạy Hadoop/Spark/Docker. Sau khi cài dependency và nhận bundle, Dashboard hoạt động offline.

### 1. Clone và cài môi trường

Bản đầy đủ hiện ở `develop` trong khi PR sang `main` chưa merge:

```powershell
git clone --branch develop https://github.com/quocan9999/bigdata-customer-segmentation.git
cd bigdata-customer-segmentation
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-host.lock.txt
python -m pip check
```

Sau khi PR được merge, bản clone mới có thể dùng nhánh mặc định `main`. Tất cả lệnh sau chạy tại root repository. Dùng `.venv/Scripts/python.exe` thay `python` nếu không activation. Lock đầy đủ là môi trường đã kiểm cho cả hai mode; chỉ cài giao diện có thể dùng `requirements-dashboard.txt`.

### 2. Nhận verified Data Bundle

**Clone GitHub chưa có bundle đầy đủ.** Bundle chưa được phát hành qua một URL tải công khai. Có hai nguồn hợp lệ:

1. Bundle nguyên bản đi kèm một gói source/evidence đã được cung cấp.
2. Bundle mới tự tạo bằng [Mode B](#tái-lập-toàn-bộ-pipeline-mode-b) nếu chưa có gói artifact.

Đặt bundle tại `artifacts/dashboard_bundle/`. Gói evidence hiện hành chứa bundle lịch sử ở `handoff/historical_bundle/`; bundle tái lập ở `evidence/reproduction/dashboard_bundle/`, trust ở `evidence/reproduction/operator_trust.json`. Kiểm SHA-256 của gói với checksum từ nguồn bàn giao trước giải nén. Không tự tạo trust cho artifact không rõ nguồn.

Ví dụ sau khi giải nén artifact vào `bundle-package/`, chọn **một** loại bundle, với thư mục đích chưa tồn tại:

```powershell
New-Item -ItemType Directory -Force ./artifacts | Out-Null
# Bundle lịch sử v1
Copy-Item ./bundle-package/handoff/historical_bundle ./artifacts/dashboard_bundle -Recurse
```

Hoặc thay lệnh Copy-Item bằng hai lệnh cho v2:

```powershell
Copy-Item ./bundle-package/evidence/reproduction/dashboard_bundle ./artifacts/dashboard_bundle -Recurse
Copy-Item ./bundle-package/evidence/reproduction/operator_trust.json ./artifacts/operator_trust.json
```

Không copy hai loại vào cùng đích. Bản phân phối kèm source có thể đặt sẵn bundle và trust tại `artifacts/` để bỏ qua copy.

```text
artifacts/
├── dashboard_bundle/
│   ├── manifest.json
│   ├── customer_segments.csv
│   ├── segment_profiles.csv
│   ├── segment_strategies.csv
│   ├── data_quality.json
│   ├── exploration.json
│   ├── rfm_summary.csv
│   ├── model_metrics.csv
│   ├── model_selection.json
│   ├── stability.json
│   ├── mapping.json
│   ├── validation.json
│   └── provenance/            # Toàn bộ file theo manifest
└── operator_trust.json        # Chỉ v2, nằm ngoài bundle
```

Manifest quy định toàn bộ payload: v1 đã xác minh có 37 file tổng cộng; v2 có 16 file cộng trust bên ngoài. Không bỏ provenance hoặc chỉ copy bảng khách hàng.

### 3. Xác minh và mở Dashboard

Với **v1 lịch sử**:

```powershell
python -X utf8 scripts/verify_dashboard_bundle.py --bundle ./artifacts/dashboard_bundle
pwsh -File scripts/run_dashboard.ps1 -BundleDir ./artifacts/dashboard_bundle -Port 8501
```

Với **v2 tái lập**:

```powershell
python -X utf8 scripts/verify_reproduction_bundle.py --bundle ./artifacts/dashboard_bundle --trust ./artifacts/operator_trust.json
pwsh -File scripts/run_dashboard.ps1 -BundleDir ./artifacts/dashboard_bundle -TrustFile ./artifacts/operator_trust.json -Port 8502
```

Mở [localhost:8501](http://localhost:8501/) hoặc [localhost:8502](http://localhost:8502/) tương ứng. Verifier phải PASS. Launcher không thay dữ liệu hay tự chọn run mới nhất. `Ctrl+C` tại cửa sổ launcher dừng Dashboard đó.

## Tái lập toàn bộ pipeline (Mode B)

### 1. Điều kiện môi trường

Đã kiểm trên **Windows 11, PowerShell 7, Docker Desktop Linux containers, WSL2**, host Python 3.11. Java/Python Spark nằm trong image. Chưa có quy trình kiểm thử đầy đủ trên macOS/Linux host.

Cấu hình đã chạy: khoảng **16 GiB RAM/16 logical CPU**, Docker khoảng **7,57 GiB**, một Worker 2 core/3g, executor 2g, driver 768m. Chưa xác lập cấu hình tối thiểu. Khuyến nghị ít nhất RAM ở mức đã chạy và SSD đủ chỗ cho image, scratch, output lặp; thêm khoảng 20 GiB trống là dự trù vận hành, không phải minimum đã đo. Cần kiểm cả ổ chứa Docker VHD và bind storage.

Cổng localhost: HDFS 19870, Master 18080, Worker 18081, Dashboard 8501 hoặc 8502. HDFS/Spark dùng mạng nội bộ container. Dùng lệnh clone/venv/dependency tại Mode A, sau đó kiểm:

```powershell
docker version
docker compose version
wsl --list --verbose
```

### 2. Dựng cluster mới

Khối sau dành cho cài đặt mới. Giữ `P8_STORAGE_DIR` khi dừng/start lại cùng cluster; không trỏ vào dữ liệu của môi trường khác.

```powershell
$runId = 'p8-e2e-' + (Get-Date -Format 'yyyyMMddTHHmmss')
$outDir = Join-Path (Get-Location) "outputs/$runId"
$env:P8_STORAGE_DIR = Join-Path (Get-Location) "outputs/storage-$runId"
if (Test-Path -LiteralPath $env:P8_STORAGE_DIR) { throw 'Storage đã tồn tại; cần giữ đúng cấu hình cluster hiện có.' }
New-Item -ItemType Directory -Path $env:P8_STORAGE_DIR | Out-Null

docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml config --quiet
docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml build
docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml up -d --no-build
docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml ps
```

Có thể thay storage bằng ổ khác đủ dung lượng trước khi tạo cluster. Nếu đã có project `customer-segmentation-p8`, dùng đúng storage hiện có, không chạy khối này với storage mới vì Compose có thể recreate dịch vụ. `docker-compose.p8.yml` độc lập, không phải override của `docker-compose.yml`.

Kiểm DataNode live và safemode OFF trước khi chạy dữ liệu:

```powershell
docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml exec -T namenode hdfs dfsadmin -report
docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml exec -T namenode hdfs dfsadmin -safemode get
```

Web UI: [HDFS](http://localhost:19870/), [Master](http://localhost:18080/), [Worker](http://localhost:18081/). Master cần có Worker ALIVE. Kiểm driver và probe standalone nhỏ cho executor:

```powershell
docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml exec -T spark-master python3 /opt/project/scripts/check_environment.py
docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.memory=768m --conf spark.executor.memory=2g --conf spark.executor.cores=2 --conf spark.cores.max=2 /opt/project/scripts/check_environment.py --spark
```

Probe chỉ kiểm import/binary operation, không đọc dataset. Image ghim NumPy/SciPy cho cả driver/worker; không cần cài package thủ công trong container.

### 3. Dataset và các stage đến Train

```powershell
python -X utf8 scripts/download_dataset.py --output-dir ./data/raw
$dataset = (Resolve-Path './data/raw/Online Retail.xlsx').Path
pwsh -File scripts/run_pipeline.ps1 -RunId $runId -OutputDir $outDir -Dataset $dataset -StorageDir $env:P8_STORAGE_DIR -Through train
```

Downloader tải archive chính thức UCI, kiểm member XLSX và ghi metadata/checksum, không ghi đè raw có sẵn. Nếu có XLSX, chỉ cần đặt `$dataset` trỏ đúng file. Orchestrator kiểm workbook/CSV bằng [source identity](config/online_retail_source.json), chuyển XLSX thành CSV UTF-8 tám cột, upload HDFS và hash readback; không cần convert/upload thủ công lần nữa.

| Stage | Nơi chạy | Output |
| --- | --- | --- |
| Prepare | Host | CSV, conversion metadata/source config |
| Upload | Host → HDFS | Raw CSV, checksum readback |
| Explore | Spark | Thống kê, diagnostics |
| Clean | Spark | Clean Parquet, rejection audit |
| RFM | Spark | RFM Parquet, thống kê |
| Train | Spark | Metrics/profiles ứng viên, preprocessing/models |
| Select | Spark | Model/pipeline, prediction/profile readback |
| Profile | Spark | Mapping, chiến lược, validation |
| Export | Host → HDFS | Verified bundle, external trust, completion marker |

Namespace là `hdfs://namenode:8020/bigdata/reproduction/$runId`; output host ở `$outDir`. Run ID bắt đầu `p8-`, ví dụ tạo timestamp mới. Seed 42/maxIter 30 là mặc định; `python scripts/pipeline.py --help` có thêm `--seed`, `--max-iter`, `--project`, `--compose-file`. Wrapper PowerShell dùng cấu hình mặc định đã kiểm.

### 4. Gate chọn model

Pipeline có hai gate vận hành: chọn model và duyệt mapping. Một lệnh `-Stage all` không tự quyết định model; pipeline dừng trước Select nếu thiếu decision hợp lệ. Xem metrics và profiles từ chính run mới:

```powershell
$metrics = Get-Content "$outDir/exports/model_metrics.json" -Raw | ConvertFrom-Json
$metrics | Select-Object model_id,actual_k,silhouette_native,silhouette_reference,min_cluster_size | Format-Table
Get-Content "$outDir/exports/candidate_profiles.json" -Raw
$modelId = Read-Host 'Model ID sau khi đối chiếu metrics và profiles'
$reason = Read-Host 'Lý do chọn và đánh đổi giữa các ứng viên'
if (-not ($metrics | Where-Object { $_.model_id -eq $modelId -and $_.status -eq 'ok' })) { throw 'Model không thuộc các ứng viên đo thành công.' }
$selection = [ordered]@{
    run_id=$runId; selected_model_id=$modelId; approved=$true; approved_by='operator'
    contenders=@($metrics | ForEach-Object { $_.model_id }); reason=$reason
}
$selectionPath = Join-Path $outDir 'model_decision.json'
[IO.File]::WriteAllText($selectionPath, ($selection | ConvertTo-Json -Depth 20), [Text.UTF8Encoding]::new($false))
pwsh -File scripts/run_pipeline.ps1 -RunId $runId -OutputDir $outDir -StorageDir $env:P8_STORAGE_DIR -Stage select -SelectionFile $selectionPath -Resume
```

Model tham chiếu là `kmeans-log_standard-k4-s42`. Run mới vẫn phải dựa trên metrics/profiles mới; không xếp hạng native silhouette trực tiếp giữa các feature space.

### 5. Gate mapping và export

Đặt tên nhóm theo profile mới, không áp C0–C3 từ model khác:

```powershell
$profiles = Import-Csv "$outDir/exports/segment_profiles.csv"
$profiles | Format-Table Cluster,CustomerCount,RecencyMedian,FrequencyMedian,MonetaryMedian,MonetaryTotal
$entries = @($profiles | ForEach-Object {
    $clusterId = [int]$_.Cluster
    [ordered]@{
        Cluster=$clusterId
        SegmentName=(Read-Host "Tên phân khúc cho Cluster $clusterId theo hồ sơ")
        Strategy=(Read-Host "Chiến lược đề xuất cho Cluster $clusterId")
        SuggestedKPI=(Read-Host "KPI đề xuất, chưa đo, cho Cluster $clusterId")
        Limitation=(Read-Host "Giới hạn diễn giải cho Cluster $clusterId")
    }
})
$mapping = [ordered]@{
    schema_version='segment-mapping-v2'; run_id=$runId; selected_model_id=$modelId
    profile_sha256=(Get-FileHash "$outDir/exports/segment_profiles.csv" -Algorithm SHA256).Hash.ToLowerInvariant()
    approved=$true; approved_by='operator'; reason=(Read-Host 'Căn cứ đặt tên nhóm từ RFM mới')
    clusters=$entries
}
$mappingPath = Join-Path $outDir 'mapping_decision.json'
[IO.File]::WriteAllText($mappingPath, ($mapping | ConvertTo-Json -Depth 20), [Text.UTF8Encoding]::new($false))
pwsh -File scripts/run_pipeline.ps1 -RunId $runId -OutputDir $outDir -StorageDir $env:P8_STORAGE_DIR -Stage profile -MappingFile $mappingPath -Resume
pwsh -File scripts/run_pipeline.ps1 -RunId $runId -OutputDir $outDir -StorageDir $env:P8_STORAGE_DIR -Stage export -Resume
```

Decision phải có căn cứ và đủ cluster entries. Nếu model/mapping đã thay đổi sau stage complete, tạo run mới; không sửa ledger để ép resume.

### 6. Xác minh và mở Dashboard mới

```powershell
Get-Content "$outDir/exports/data_quality.json" -Raw
Get-Content "$outDir/exports/validation.json" -Raw
Get-Content "$outDir/bundle_validation.json" -Raw
python -X utf8 scripts/verify_reproduction_bundle.py --bundle "$outDir/dashboard_bundle" --trust "$outDir/operator_trust.json"
pwsh -File scripts/run_dashboard.ps1 -BundleDir "$outDir/dashboard_bundle" -TrustFile "$outDir/operator_trust.json" -Port 8502
```

Export tạo trust bên ngoài bundle sau khi source/stage/model/mapping và semantic gate đã được kiểm. Không tự hash bundle bất kỳ để tạo trust. Verifier kiểm hashes, raw=clean+rejected, ID sets, Frequency, exact Monetary, RFM từng khách, prediction và profiles. JSON stage ghi model/pipeline reload, Parquet readback và violation count. Bảng đầu README là kết quả tham chiếu; [báo cáo tái lập](docs/P8_REPRODUCIBILITY_BENCHMARK_REPORT.md) có đối chiếu đầy đủ.

Với cùng nguồn/chính sách, RFM/Frequency/Monetary cần khớp. Cluster ID có thể đổi thứ tự; dùng ARI hoặc phép đối chiếu label-invariant trên common CustomerID, không coi đổi số label là sai. ARI không phải phần trăm khách hàng gán đúng.

### 7. Từng stage, resume và recovery

```powershell
pwsh -File scripts/run_pipeline.ps1 -RunId $runId -OutputDir $outDir -StorageDir $env:P8_STORAGE_DIR -Stage preflight -Resume
pwsh -File scripts/run_pipeline.ps1 -RunId $runId -OutputDir $outDir -StorageDir $env:P8_STORAGE_DIR -Stage clean -Resume
```

`-Stage` cần dependency trước complete. `-Resume` kiểm source/config/artifacts rồi bỏ qua stage complete hợp lệ, không fit lại stage đó. `-RecoverOnly -Stage <stage> -Resume` chỉ lấy lại export của Spark stage đã có report complete trên HDFS. Run dở dang chưa complete không tự xóa để retry; giữ log, dùng run mới hoặc recovery sau kiểm chứng. stdout/stderr, exit code và ledger ở `$outDir`.

### 8. Dừng an toàn

`Ctrl+C` dừng Dashboard. Giữ cùng storage và dừng cluster mà bảo toàn dữ liệu:

```powershell
docker compose -p customer-segmentation-p8 -f docker-compose.p8.yml stop
```

Start lại với `docker compose ... start`, đúng project/file/storage. Không xóa volume/dữ liệu trong quy trình mặc định. Sau khi đổi module Python đang import, restart riêng Streamlit để nạp mã mới.

## Benchmark và độ nhạy

Replica xác định, một Worker, executor 2 core/2g, driver 768m, shuffle 8. ETL gồm CSV read + cleaning + completed Parquet write; generation/readback ngoài timing. Một warm-up 1× mỗi application, ba lượt đo mỗi scale; OS/HDFS cache không flush.

| Application / scale | Raw rows | Input MiB | Median ETL s | Median rows/s | Lượt đo |
| --- | ---: | ---: | ---: | ---: | ---: |
| A / 1× | 541.909 | 45,03 | 17,370 | 31.198 | 3 |
| A / 2× | 1.083.818 | 90,06 | 24,614 | 44.032 | 3 |
| A / 5× | 2.709.545 | 225,15 | 38,573 | 70.244 | 3 |
| B / 1× | 541.909 | 45,03 | 15,107 | 35.872 | 3 |
| B / 10× | 5.419.090 | 450,30 | 74,688 | 72.556 | 3 |

**A/B có baseline 1× riêng, không gộp.** Replica không phải khách mới; một Worker không chứng minh scale-out đa máy. RAM là sampled maximum của NameNode/DataNode/Spark Master/Spark Worker trong project, không exact peak hoặc tổng RAM máy.

![Median ETL theo quy mô, với hai application và baseline riêng](report/P8/P8_01_ETL_Time.png)

Nhiều seed có ARI so seed 42 khoảng 0,884841/0,914904; E2E tái lập có ARI 1,0. MaxIter 60/100 cùng dừng ở 37; dedup làm đổi Monetary/phân nhóm; Monetary P99 cap là biến đổi feature, không tổn thất tài chính. Native scores giữa các không gian refit khác nhau không xếp hạng trực tiếp. [Báo cáo thực nghiệm](docs/P8_REPRODUCIBILITY_BENCHMARK_REPORT.md) và [results tổng hợp](report/P8/results.json) có số liệu/giới hạn chi tiết.

## Kiểm thử và thực nghiệm bổ sung

Dashboard không yêu cầu chạy benchmark/sensitivity. Lệnh dùng venv tại root:

| Phạm vi | Lệnh | Tài nguyên |
| --- | --- | --- |
| Unit chuẩn bị dữ liệu | `python -X utf8 -m unittest discover -s tests -p test_prepare_dataset.py -v` | Host, nhẹ |
| Host regression | `python -X utf8 -m unittest discover -s tests -v` | Host; Spark cases skip nếu thiếu PySpark |
| Dashboard | `python -X utf8 -m unittest discover -s tests -p 'test_dashboard*.py' -v` | Host; cần fixture bundle lịch sử |
| Bundle/tamper guards | `python -X utf8 -m unittest discover -s tests -p test_reproduction_bundle.py -v` | Host; một case cần bundle lịch sử |
| Spark container suites | `python -X utf8 scripts/test_spark.py --output-dir "./outputs/spark-tests-$(Get-Date -Format yyyyMMddTHHmmss)"` | Cluster; local[2] unit tests trong image |
| Integration audit, không fit | `python -X utf8 scripts/audit_reproduction.py --run-dir $outDir --output-dir "$outDir-audit" --storage-dir $env:P8_STORAGE_DIR` | Standalone/HDFS, cần run complete |

Kết quả đã lưu: host 96 pass / 34 skip / 0 fail; container 62 pass / 4 skip / 0 fail. Cả 34 Spark cases skip ở host đã pass container. Bốn container skips là host-evidence guards đã pass host. Không cộng hai tổng thành unique tests; local[2] unit không thay integration standalone/HDFS.

Một số tests cần bundle lịch sử ở `outputs/p6-20261208T101115-verified/dashboard_bundle/`. Đây là fixture reference, không output mới. Clone sạch cần copy nguyên bundle lịch sử từ artifact vào vị trí này trước khi chạy tests đó. Quick Start vẫn dùng `artifacts/dashboard_bundle/` tường minh.
Chuẩn bị fixture từ gói artifact đã xác minh trước khi chạy các suite phụ thuộc dữ liệu (thư mục đích phải chưa tồn tại):

```powershell
New-Item -ItemType Directory -Force ./outputs/p6-20261208T101115-verified | Out-Null
Copy-Item ./bundle-package/handoff/historical_bundle ./outputs/p6-20261208T101115-verified/dashboard_bundle -Recurse
```

### Benchmark riêng

Sau Mode B prepare/upload, giữ `$runId`, `$outDir`, `P8_STORAGE_DIR` và cluster:

```powershell
$rawSha = (Get-Content "$outDir/config.json" -Raw | ConvertFrom-Json).raw_source_sha256
$benchmarkRun = 'p8-benchmark-' + (Get-Date -Format 'yyyyMMddTHHmmss')
python -X utf8 scripts/run_benchmark.py --compose-file docker-compose.p8.yml --project customer-segmentation-p8 --run-id $benchmarkRun --output-dir "./outputs/$benchmarkRun" --source-run-id $runId --source-uri "hdfs://namenode:8020/bigdata/reproduction/$runId/raw/online_retail.csv" --source-sha256 $rawSha --scales 1 2 5 --trials 3 --input-partitions 8 --shuffle-partitions 8
```

Chỉ thêm 10× khi đủ RAM/disk. Application khác cần baseline 1× riêng.

### Sensitivity riêng

Runner cần năm URI và SHA: clean, RFM, fitted preprocessing/model và prediction CSV tham chiếu. Contract cố định model K-means log_standard K=4 / seed=42 / maxIter=30 và prediction CSV đã ghim; không nhận model bất kỳ hoặc bỏ guard. Có thể dùng run tái lập nếu khớp contract/reference:

```powershell
$base = "hdfs://namenode:8020/bigdata/reproduction/$runId"
$inputArgs = @('--source-clean-uri',"$base/clean",'--source-rfm-uri',"$base/rfm",
    '--historical-preprocessing-uri',"$base/selected/preprocessing",
    '--historical-model-uri',"$base/selected/model",'--historical-predictions-uri',"$base/exports/customer_segments.csv")
$inspectRun = 'p8-sensitivity-inspect-' + (Get-Date -Format 'yyyyMMddTHHmmss')
$inspectOut = "./outputs/$inspectRun"
python -X utf8 scripts/run_sensitivity.py --compose-file docker-compose.p8.yml --project customer-segmentation-p8 --run-id $inspectRun --output-dir $inspectOut --inspect-inputs-only @inputArgs
$pin = (Get-Content "$inspectOut/sensitivity_report.json" -Raw | ConvertFrom-Json).source_snapshots_before
$hashArgs = @('--source-clean-sha256',$pin.source_clean.sha256,'--source-rfm-sha256',$pin.source_rfm.sha256,
    '--historical-preprocessing-sha256',$pin.historical_preprocessing.sha256,
    '--historical-model-sha256',$pin.historical_model.sha256,'--historical-predictions-sha256',$pin.historical_predictions.sha256)
$sensitivityRun = 'p8-sensitivity-' + (Get-Date -Format 'yyyyMMddTHHmmss')
python -X utf8 scripts/run_sensitivity.py --compose-file docker-compose.p8.yml --project customer-segmentation-p8 --run-id $sensitivityRun --output-dir "./outputs/$sensitivityRun" @inputArgs @hashArgs --max-iters 30 60 100 --outlier
```

Inspection mô tả live hashes, chưa phải nguồn trust độc lập: đối chiếu identity với stage reports/reference đã xác minh trước khi chấp nhận `$pin`. Lượt sau mới fit trong `/bigdata/sensitivity/`. Chạy tuần tự, không thay model/bundle chính.

## Xử lý lỗi thường gặp

| Hiện tượng | Kiểm tra và cách xử lý |
| --- | --- |
| Docker không kết nối daemon | Mở Docker Desktop, chờ Engine sẵn sàng rồi chạy `docker version`. |
| WSL2 chưa sẵn sàng | Kiểm tra `wsl --status` và `wsl --list --verbose`; bật backend WSL2 của Docker Desktop. |
| Port đang được sử dụng | Xem `Get-NetTCPConnection -State Listen`; chọn `-Port` khác cho Dashboard. Với cluster mới, đổi port host trong Compose và cập nhật URL tương ứng. |
| Network/subnet Docker xung đột | Kiểm tra `docker network ls` và `docker network inspect`; chọn subnet chưa dùng trong Compose cho project mới. Không xóa network của project khác. |
| HDFS safemode | Xem `hdfs dfsadmin -report` và `-safemode get` qua NameNode; chờ DataNode đăng ký, kiểm tra dung lượng và log. Không ép thoát safemode khi chưa hiểu nguyên nhân. |
| HDFS permission denied | Kiểm tra owner/quyền của namespace bằng `hdfs dfs -ls`; dùng tài khoản `spark` theo cấu hình và cấp quyền đúng thư mục run. Không dùng chmod toàn HDFS. |
| Worker không nối Master | Kiểm tra `docker compose ... ps`, log `spark-worker`/`spark-master`, cùng project/network và URL `spark://spark-master:7077`. |
| Spark thiếu RAM | Kiểm tra RAM Docker Desktop, log executor và cấu hình memory. Giảm workload benchmark; giữ cấu hình tài nguyên nhất quán khi so thời gian. |
| Python/dependency sai | Dùng đúng `.venv`, chạy `python --version`, `python -m pip check`; cài lại từ lock trong môi trường mới. Build image Spark từ Dockerfile, không vá package tạm trong container. |
| PowerShell chặn activation | Dùng trực tiếp `.venv/Scripts/python.exe`, hoặc cho phép script chỉ trong phiên hiện tại bằng `Set-ExecutionPolicy -Scope Process Bypass`; không đổi policy toàn máy. |
| Dataset không tồn tại | Chạy script tải chính thức, kiểm tra `Test-Path` và `Resolve-Path`; đường dẫn có khoảng trắng phải được đặt trong dấu nháy. |
| Checksum/manifest sai | Dừng dùng artifact đó; đối chiếu nguồn và nhận lại bản nguyên vẹn. Không sửa manifest/trust để hợp thức hóa file khác. |
| Dashboard không tìm thấy bundle | Chỉ định `-BundleDir` tới thư mục chứa `manifest.json`, không phải thư mục cha; v2 cần `-TrustFile` bên ngoài bundle. |
| Streamlit không khởi động | Kiểm tra port, dependency và output launcher; dừng tiến trình Dashboard thuộc phiên đó bằng Ctrl+C rồi chạy lại launcher. |
| Dashboard còn lỗi sau khi cập nhật module | Khởi động lại tiến trình Streamlit để nạp module mới; kiểm lại bundle bằng verifier trước khi mở trang. |
| Run hoặc output đã tồn tại | Dùng đúng `-Resume` cho run đã claim, hoặc Run ID/output mới. Không ghi đè hay xóa kết quả cũ để chạy lại. |

Trong các lệnh Compose viết tắt ở bảng, dùng cùng `-p customer-segmentation-p8 -f docker-compose.p8.yml` và `P8_STORAGE_DIR` như lúc khởi động. Xem thêm [hướng dẫn tái lập](docs/P8_REPRODUCIBILITY_BENCHMARK_REPORT.md).

## Tài liệu bổ sung

| Tài liệu | Nội dung |
| --- | --- |
| [Kiến trúc](docs/ARCHITECTURE.md) | Thành phần, lưu trữ và luồng xử lý |
| [Data contract](docs/DATA_CONTRACT.md) | Schema, kiểu dữ liệu, chính sách chất lượng |
| [Tái lập và vận hành](docs/P8_REPRODUCIBILITY_BENCHMARK_REPORT.md) | Môi trường, orchestrator và trust |
| [Khảo sát dữ liệu](docs/P2_DATA_ACQUISITION_REPORT.md) | Thống kê nguồn và diagnostic |
| [Tiền xử lý](docs/P3_DATA_CLEANING_REPORT.md) | Quy tắc làm sạch và đối soát |
| [Đặc trưng RFM](docs/P4_RFM_FEATURE_REPORT.md) | Công thức và thống kê khách hàng |
| [Thực nghiệm mô hình](docs/P5_MODEL_TRAINING_REPORT.md) | Ứng viên, lựa chọn và nhiều seed |
| [Phân tích phân khúc](docs/P6_SEGMENT_ANALYSIS_REPORT.md) | Hồ sơ, chiến lược và KPI đề xuất |
| [Dashboard](docs/P7_DASHBOARD_REPORT.md) | Sáu trang, bộ lọc và bảo vệ dữ liệu |
| [Benchmark, độ nhạy và tái lập](docs/P8_REPRODUCIBILITY_BENCHMARK_REPORT.md) | Kết quả, phạm vi đo và kiểm thử |
| [Ảnh minh chứng](report/screenshots/) | Ảnh nguyên bản và manifest từng nhóm |

## Giới hạn và hướng phát triển

- Dữ liệu bán lẻ lịch sử từ một nguồn; kết quả chưa chứng minh khả năng khái quát sang doanh nghiệp hoặc thời kỳ khác.
- Clustering là phân tích không giám sát. Silhouette phụ thuộc không gian đặc trưng; ARI đo sự tương đồng phân hoạch, không phải độ chính xác dự đoán.
- Giá trị mua hợp lệ loại giao dịch không thỏa contract; không đo doanh thu ròng, lợi nhuận hay tác động chiến dịch. Các KPI chăm sóc là đề xuất chưa được đo; dữ liệu không xác nhận churn.
- Benchmark dùng dữ liệu nhân bản và một Spark Worker, không phải thử nghiệm scale-out đa máy. RAM được lấy mẫu theo thời điểm, không phải peak chính xác; baseline của hai application được giữ riêng.
- Hướng dẫn được kiểm trên Windows với Docker Desktop/WSL2. Chưa xác nhận quy trình tương đương trên macOS/Linux hoặc một cấu hình phần cứng tối thiểu.
- Bundle, dataset và model đầy đủ không nằm trong Git. Cần gói artifact đáng tin cậy hoặc tự tái lập trước khi chạy Dashboard; GitHub hiện không cung cấp link tải artifact công khai trong README này.

Hướng mở rộng gồm kiểm chứng trên dữ liệu mới, đánh giá chiến dịch có nhóm đối chứng, tự động hóa vận hành và thử nghiệm nhiều Worker. Đây là hướng phát triển, chưa phải chức năng đã triển khai.

## Tác giả, nguồn tham khảo và điều kiện sử dụng

Repository chưa công bố danh sách tác giả hoặc tệp LICENSE cho mã nguồn. Không suy diễn một giấy phép mã nguồn từ giấy phép dataset; cần thống nhất điều kiện sử dụng trước khi phân phối lại mã.

- Chen, D. (2015). *Online Retail* [Dataset]. UCI Machine Learning Repository. [DOI: 10.24432/C5BW33](https://doi.org/10.24432/C5BW33). Dataset được công bố theo [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/); việc sử dụng/phân phối dữ liệu cần ghi nguồn và tuân thủ giấy phép.
- [Apache Hadoop 3.4.2](https://hadoop.apache.org/docs/r3.4.2/).
- [Apache Spark 3.5.7](https://spark.apache.org/docs/3.5.7/) và [Spark MLlib Guide](https://spark.apache.org/docs/3.5.7/ml-guide.html).
- [Streamlit Documentation](https://docs.streamlit.io/).
