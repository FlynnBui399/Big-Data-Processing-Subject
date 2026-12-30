# Lịch tàu, thời tiết và thông báo hàng hải

## Chạy trên máy cá nhân

Từ thư mục gốc, dùng Python và PowerShell. Snapshot đi kèm dùng Silver v2 của nhóm. Dữ liệu bổ sung đã được ghép bằng DuckDB trên snapshot đó. Chạy lại bằng các lệnh sau.

```powershell
python -m pip install -r consumption/requirements.txt
python -m ingestion.context
python -m processing.context
python -m unittest processing.test_context
python -m streamlit run consumption/dashboard/app.py
```

Tab 5 hiển thị thời tiết của một điểm và lịch tàu toàn cảng theo khoảng ngày. Chọn chỉ số để đổi đường biểu diễn và tải CSV. Tìm `2947/` để thấy chênh lệch giữa tiêu đề web và ngày trên PDF. Tab 4 cho phép chuyển mô hình và chuỗi dự báo. Cả hai tab dùng giờ Việt Nam.

## Thu thập lại hai nguồn từ website

Chạy từ thư mục gốc trên máy host có Internet, Python 3.10 trở lên. Không cần thư mục nào bên ngoài repo. Crawler lịch tàu có hướng dẫn riêng trong [ingestion](../ingestion/README.md).

```powershell
python -m pip install -r ingestion/requirements.txt
python -m ingestion.collect_context
python -m ingestion.context ingestion/staging/context
```

[Bộ thu thập](../ingestion/collect_context.py) tạo gói trong `ingestion/staging/context/`, được Git bỏ qua. Khi chạy lại, chương trình tải lại thời tiết và chỉ tải những PDF thiếu hoặc sai SHA-256. Nếu website hoặc dữ liệu thay đổi, kiểm tra lỗi trước khi cập nhật bản chuẩn. Không dùng gói khi lệnh trả mã lỗi.

- [Thời tiết](../ingestion/weather.py) dựng truy vấn từ bốn tọa độ trong repo, tải JSON từ Open-Meteo, kiểm tra giờ Việt Nam, độ phủ và miền giá trị. Kết quả gồm bốn JSON gốc, bảng vị trí và CSV theo giờ. Thời gian xử lý API có thể đổi nên kiểm tra SHA-256 của CSV đã chuẩn hóa.
- [Thông báo](../ingestion/notices.py) dùng 100 mục đã rà soát trong `Dataset/context/maritime_notices/manifest.csv` để xác định đúng trang nguồn, tệp, ngày và số hiệu. Crawler tìm liên kết trên HTML, tải PDF, kiểm tra SHA-256, số trang và trích lớp chữ từng trang vào `maritime_notices/text/`. Trang scan có thể trả chuỗi rỗng. Bước này chưa chạy OCR. Ngày, số hiệu và ghi chú đã rà soát được giữ nguyên.
- Lệnh tùy chọn `python -m ingestion.collect_context --discover` quét các trang danh mục của Cảng vụ và bốn trang đầu của MHE-S, lưu `candidates.csv` để rà soát. Danh mục hiện hành có thể thiếu bài cũ hoặc chứa bài ngoài phạm vi. Bước này không tự thêm văn bản vào tập chuẩn.
- `SHA256SUMS.txt` trong staging kiểm tra 207 tệp gồm 100 PDF, 100 JSON văn bản, bốn JSON thời tiết và ba CSV. Bản [mô tả nguồn](../Dataset/context/README.md) trong Dataset mô tả gói lịch sử. Hai CSV đầu vào và 100 PDF phải khớp SHA-256 của gói lịch sử.

Để cho DuckDB đọc gói vừa tải trên máy đã cài thư viện ứng dụng, chạy `python -m processing.context --source ingestion/staging/context`. Lệnh này cập nhật ba bảng bổ sung trong snapshot mặc định. Chế độ ngoại tuyến ở đầu tài liệu vẫn dùng hai CSV có sẵn.

## Nguồn và cách ghép

- Open-Meteo / ECMWF IFS, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Bảng `silver_weather_hourly` có 48.672 khóa duy nhất theo điểm và giờ. Thời tiết là ước tính theo ô lưới. Mỗi giờ lấy trung bình nhiệt độ, mưa, tốc độ gió và giá trị gió giật lớn nhất của bốn điểm. Từng điểm vẫn giữ đủ tám biến để tra cứu.
- Bảng `silver_maritime_notices` lưu 100 số hiệu trong 81 ngày theo manifest của Cảng vụ, gồm URL, ngày ban hành, SHA-256 và trạng thái đọc trang đầu. 39 văn bản cần xem lại hoặc OCR. Đếm các văn bản được ghi nhận vào ngày liền trước mỗi giờ. Số 0 chỉ thể hiện danh mục không có bản ghi. Việc xác định hạn chế thực tế cần kiểm tra từng tuyến và khoảng hiệu lực trong PDF.
- [SQL dùng chung](../processing/context.py) ghép hai tập đã tổng hợp với chuỗi `ALL` theo giờ địa phương. Bảng `gold_port_context` có đúng 12.168 giờ, tổng 115.636 lượt. Không cộng lại lượt của các chuỗi tuyến. Không cộng số thông báo trên 24 giờ để tính số văn bản. Thông tin lần chạy nằm ở `_context.json` cạnh `_serving_meta.json`.

## Chạy trên Hadoop và YARN

Dựng cụm theo [runbook](RUNBOOK.md) mục 2. Chờ hai DataNode, hai NodeManager và Hive Metastore sẵn sàng. Trên cụm mới, script nạp lịch tàu từ batch chuẩn và tạo Silver v0. Với cụm đã có Silver, script dùng v0 theo mặc định và ghi phiên bản Gold mới. Truyền `-e SILVER_VERSION=2` cho docker exec khi đã có v2. Batch hiệu chỉnh để tạo v2 không được lưu trong Git.

```powershell
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master bash infra/run_pipeline.sh
```

Master đọc gói đã thu thập qua volume `/workspace`. Bản đầy đủ đưa cả tài liệu và lớp chữ vào `/lakehouse/bronze/context`. Để chạy ngoại tuyến với bản gọn, thêm đối số `/workspace/Dataset/context` sau tên script. Script kiểm tra Gold lịch tàu trước khi xuất thêm hai bảng Silver và một bảng Gold dạng Delta lên HDFS, đăng ký trong `ship_lakehouse` rồi đọc đúng phiên bản để xuất Parquet.

Lấy đường dẫn sau `SNAPSHOT=` từ dòng cuối của script để sao chép sang thư mục mới. Biến môi trường dưới đây giúp giữ nguyên bản v2 đi kèm.

```powershell
$remote = Read-Host 'Đường dẫn snapshot trong container'
$env:SHIP_SNAPSHOT = Join-Path $env:TEMP ("ship-" + [guid]::NewGuid())
docker cp "dinhkhuong-master:$remote" $env:SHIP_SNAPSHOT
if ($LASTEXITCODE -ne 0) { throw 'Lỗi sao chép snapshot' }
python -m unittest processing.test_context.ContextTests.test_port_context
$env:OMP_NUM_THREADS = '1'
foreach ($series in 'ALL','VUNG_TAU_THI_VAI') {
    python -m consumption.forecasting.train_gru --series-id $series --epochs 25
    python -m consumption.forecasting.train_gru --series-id $series --epochs 25 --context
}
python -m streamlit run consumption/dashboard/app.py
```

Dùng `Remove-Item Env:SHIP_SNAPSHOT` trong PowerShell để trở lại snapshot đi kèm. Để chạy riêng hai nguồn sau job Gold, dùng `python3 -m ingestion.context --hdfs` rồi `spark-submit processing/context.py --yarn --snapshot <thư_mục_snapshot>` trong master tại `/workspace`. Nếu muốn tự chạy từng lệnh `python -m pipeline` / `python3 -m pipeline` cho cả ba nguồn từ raw hoặc từ Bronze đến snapshot Consumption mà không dùng script điều phối, xem [hướng dẫn chạy tay 25 bước (44 lệnh)](reports/tasks/manual-bronze-to-serving/README.md).

## Đánh giá hồi cứu trên snapshot đi kèm

Lần chạy cụm ngày 29/12/2026 dùng Silver v0. Bốn ứng dụng YARN `application_1798534129656_0001` đến `_0004` lần lượt nạp Silver, tạo Gold, kiểm tra Gold và tích hợp hai nguồn. Hive Metastore ghi nhận 11 bảng. HDFS báo `HEALTHY`, hệ số nhân bản trung bình 2,0. Thư mục PDF có 100 tệp với tổng dung lượng 142.834.093 byte. Ba bảng bổ sung từ Spark khớp bản cục bộ theo khóa và từng cột. Số lượt của cả 60.840 dòng theo giờ khớp giữa v0 và v2. Kiểm tra này không xác nhận mọi trường chi tiết của từng tàu giống nhau giữa hai phiên bản.

So sánh dự báo một giờ tiếp theo, 25 epoch, seed 42, chọn trạng thái tốt nhất theo validation. Cả hai mô hình dùng cùng 1.200 mốc kiểm tra từ 01/11 đến 20/12/2026 và cùng giá trị đích. Mô hình mở rộng dùng cửa sổ từ t−24 đến t−1 của bốn biến thời tiết toàn vùng và số văn bản ngày trước. Cùng bộ biến vùng được dùng cho tuyến Vũng Tàu – Thị Vải. Kho lịch sử không ghi thời điểm từng giá trị được công bố, nên chưa thể suy ra hiệu quả trực tuyến.

| Chuỗi | MAE gốc | MAE mở rộng | RMSE gốc | RMSE mở rộng |
|---|---:|---:|---:|---:|
| ALL | 2,7261 | 2,8153 | 3,5143 | 3,6060 |
| VUNG_TAU_THI_VAI | 1,3282 | 1,3610 | 1,7287 | 1,7672 |

Sai số tăng trên cả hai chuỗi. Giữ mô hình gốc làm mặc định. [Kết quả và dự báo từng giờ](../consumption/forecasting/outputs/) của thử nghiệm mới có hậu tố `_context`. Kết quả ACID và benchmark trong đặc tả gốc chỉ áp dụng cho dữ liệu lịch tàu.
