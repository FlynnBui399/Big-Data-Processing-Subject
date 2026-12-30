# Tự chạy 25 lệnh từ raw đến dữ liệu cho Consumption

Chạy **mỗi dòng `python... -m pipeline` riêng**. Trước khi sang bước kế, xem mã thoát và đầu ra. Dừng ở bước 24 khi chỉ cần Gold HDFS. Bước 25 tạo bộ Parquet mới cho Consumption. Bạn có thể tiếp tục từ Bronze ở [bước 6](#silver) hoặc từ các tệp JSON giữ lại giữa các lần chạy.

Hướng dẫn dùng bộ chuẩn 507 ngày của đồ án. Cụm thử có HDFS, hai worker YARN và Hive Metastore theo [runbook](../../../RUNBOOK.md). Các lệnh ghi Delta dùng chung vị trí mặc định của dự án. Các bước 15, 16, 18, 20, 22 và 23 thay dữ liệu tại đích bằng phiên bản Delta mới. Dùng cụm riêng khi muốn giữ nguyên các bảng đang trình diễn.

## 1–3 · Chuẩn bị từng nguồn raw

Mở PowerShell tại gốc repo. Dùng Python trên máy có `ingestion/requirements.txt`. Ba CSV trong `Dataset` đã có mã đợt và giờ lấy dữ liệu. Đặt JSON Open-Meteo vào `ingestion/staging/context/weather/`, PDF vào `ingestion/staging/context/maritime_notices/PDF/` và JSON văn bản vào thư mục `text/` cạnh PDF. Gói đầy đủ có thể lấy theo [hướng dẫn nguồn](../../../CONTEXT.md). Ba lệnh xử lý tệp đã có chạy ngoại tuyến.

```powershell
$run = 'manual-' + [guid]::NewGuid().ToString('N')
$work = "ingestion/staging/$run"

python -m pipeline prepare_ships --input Dataset --arg destination=$work/ships --output $work/ships.json
python -m pipeline prepare_weather --input ingestion/staging/context --arg destination=$work/context --output $work/weather.json
python -m pipeline prepare_notices --input ingestion/staging/context --arg destination=$work/context --output $work/notices.json

Get-Content "$work/ships.json", "$work/weather.json", "$work/notices.json"
```

1. `prepare_ships` kiểm tra ba CSV, dựng nhật ký và manifest trong thư mục mang tên batch. Có thể truyền thư mục staging chứa đủ metadata để kiểm lại. Kết quả kỳ vọng là 115.636 dòng.
2. `prepare_weather` chuẩn hóa bốn JSON thời tiết thành 48.672 dòng theo điểm và giờ. Thư mục đầu ra chứa cả bản gốc và CSV.
3. `prepare_notices` khớp mã kiểm tra của 100 PDF với danh mục đã rà soát, đối chiếu mã tài liệu và số trang trong JSON. Nếu thiếu JSON, lệnh trích lớp chữ bằng PyMuPDF. Ngày ban hành và số hiệu lấy từ danh mục đã kiểm cùng mã SHA-256. Các bản scan thiếu chữ giữ ghi chú cần rà soát.

## 4–5 · Nạp hai nhánh vào Bronze

Từ PowerShell, mở Bash trong master. Thư mục repo trên Windows được gắn vào `/workspace`.

```powershell
docker exec -it -u hadoopdinhkhuong -w /workspace -e MANUAL_RUN=$run dinhkhuong-master bash
```

Các đoạn dưới chạy trong **cùng cửa sổ Bash**. Để bắt đầu từ Bronze, mở shell như trên và thiết lập các biến này. Dùng đúng batch đã nạp trên HDFS.

```bash
export PYTHONPATH=/workspace
BATCH=20261222T212424_4fff9eb8
BRONZE=/lakehouse/bronze/ship_schedule
OUT=$(mktemp -d /tmp/manual.XXXXXXXX)
TMP="/lakehouse/tmp/$(basename "$OUT")"
GOLD="$(hdfs getconf -confKey fs.defaultFS)/lakehouse/gold"
WORK="ingestion/staging/$MANUAL_RUN"
echo "$OUT"
echo "$TMP"
```

`$OUT` là đường dẫn cục bộ trên master chứa phiên bản, đường dẫn bảng và kết quả kiểm tra. `$TMP` là nơi lưu các bảng Parquet trung gian trên HDFS. Ghi lại hai giá trị để tiếp tục trong shell khác. Khi chạy lại một phép biến đổi Parquet, chọn đường dẫn đầu ra mới.

Nếu kho đã có đủ Bronze, bỏ qua hai dòng dưới. Nếu chưa, nạp lịch tàu trước, sau đó kiểm tra và nạp gói thời tiết, thông báo.

```bash
python3 -m pipeline publish --input $WORK/ships/$BATCH --output $OUT/bronze.json
python3 -m pipeline publish_context --input $WORK/context --output $OUT/context.json
```

Trong `bronze.json` có địa chỉ batch. Trong `context.json` có hai đường dẫn CSV dùng ở bước 15–16. Khi bắt đầu từ Bronze, dùng trực tiếp đường dẫn ở mục dưới. Nếu chỉ có gói chuẩn hóa trong `Dataset/context`, có thể dùng `--input Dataset/context` cho bước 5.

<a id="silver"></a>
## 6–16 · Tạo Silver

Mỗi dòng sau là một tiến trình Spark riêng. Chạy lệnh đọc rồi lệnh chuẩn hóa cho từng bảng. Xem các đường dẫn đầu ra trước khi ghép.

```bash
python3 -m pipeline read_bronze_csv --input hdfs://$BRONZE/$BATCH/tau_den.csv --output $TMP/ARRIVAL-raw

python3 -m pipeline normalize_table --activity ARRIVAL --input $TMP/ARRIVAL-raw --output $TMP/ARRIVAL

python3 -m pipeline read_bronze_csv --input hdfs://$BRONZE/$BATCH/tau_roi.csv --output $TMP/DEPARTURE-raw

python3 -m pipeline normalize_table --activity DEPARTURE --input $TMP/DEPARTURE-raw --output $TMP/DEPARTURE

python3 -m pipeline read_bronze_csv --input hdfs://$BRONZE/$BATCH/tau_di_chuyen.csv --output $TMP/SHIFTING-raw

python3 -m pipeline normalize_table --activity SHIFTING --input $TMP/SHIFTING-raw --output $TMP/SHIFTING
```

Bước 12 kiểm tra loại hoạt động và batch. Bước 13 tạo khóa và cờ trùng trên bảng hợp nhất. Bước 14 đọc trực tiếp bảng đã gắn khóa, ghi Silver Delta, audit và đăng ký Hive. Lần đầu dùng chế độ `init`. Chạy lại cùng batch sẽ thực hiện MERGE theo khóa. Nếu bạn dùng batch điều chỉnh, chỉ dùng `--arg mode=merge` khi batch bao phủ toàn bộ phạm vi ngày và loại hoạt động cần thay thế.

```bash
python3 -m pipeline union_activities --input $TMP/ARRIVAL --arg departure=$TMP/DEPARTURE --arg shifting=$TMP/SHIFTING --output $TMP/combined

python3 -m pipeline add_keys_and_duplicate_flags --input $TMP/combined --output $TMP/keyed

python3 -m pipeline write_silver --input $TMP/keyed --output $OUT/silver.json
cat "$OUT/silver.json"
```

Xem `rows` và `version`. Với cụm trống, kết quả là 115.636 và 0. Tệp này giữ cả đường dẫn, batch và phiên bản audit.

Hai lệnh độc lập tiếp theo tạo Silver thời tiết và thông báo. Dùng **một** trong hai nhóm bên dưới.

**Có JSON từ bước 5**

```bash
python3 -m pipeline silver_weather --input $OUT/context.json --output $OUT/weather.json
python3 -m pipeline silver_notices --input $OUT/context.json --output $OUT/notices.json
```

**Đã có Bronze trên HDFS**, dùng hai tệp chuẩn sau.

```bash
python3 -m pipeline silver_weather --input /lakehouse/bronze/context/weather/weather_hourly.csv --output $OUT/weather.json
python3 -m pipeline silver_notices --input /lakehouse/bronze/context/maritime_notices/manifest.csv --output $OUT/notices.json
```

Kiểm tra 48.672 dòng của `weather.json` và 100 dòng của `notices.json`. Có thể xem schema và dữ liệu bằng Spark SQL như sau trên master.

```bash
cat "$OUT/weather.json" "$OUT/notices.json"
spark-sql -e "SHOW TABLES IN ship_lakehouse"
```

## 17–24 · Tính và kiểm tra bốn bảng Gold

Ba cặp lệnh dưới đều đọc lại đúng phiên bản Delta trong `silver.json`. Lệnh đầu mỗi cặp tạo Parquet để xem riêng. Lệnh sau đăng ký bảng Delta và lưu phiên bản vào JSON.

**17–18. Lưu lượng theo giờ và tuyến**

```bash
python3 -m pipeline build_traffic_hourly_route --input $OUT/silver.json --output $TMP/gold_traffic_hourly_route

python3 -m pipeline save_and_register_delta --input $TMP/gold_traffic_hourly_route --arg table_name=gold_traffic_hourly_route --arg hdfs_path=$GOLD/gold_traffic_hourly_route --arg partition_col=year_month --output $OUT/traffic.json
```

**19–20. Chi tiết từng lượt tàu**

```bash
python3 -m pipeline build_ship_details --input $OUT/silver.json --output $TMP/gold_ship_details

python3 -m pipeline save_and_register_delta --input $TMP/gold_ship_details --arg table_name=gold_ship_details --arg hdfs_path=$GOLD/gold_ship_details --arg partition_col=year_month --output $OUT/details.json
```

**21–22. Đặc trưng chuỗi thời gian**

```bash
python3 -m pipeline build_hourly_features --input $OUT/silver.json --output $TMP/gold_hourly_features

python3 -m pipeline save_and_register_delta --input $TMP/gold_hourly_features --arg table_name=gold_hourly_features --arg hdfs_path=$GOLD/gold_hourly_features --output $OUT/features.json
```

**23. Bối cảnh cảng theo giờ**

Lệnh này đọc ba tệp JSON ghi phiên bản Delta của chuỗi giờ, thời tiết và thông báo. Dữ liệu thời tiết được tổng hợp từ bốn điểm. Số thông báo lấy từ ngày hôm trước theo giờ Việt Nam. Bảng kết quả được ghi trực tiếp ở lớp Gold.

```bash
python3 -m pipeline build_port_context --input $OUT/features.json --arg weather=$OUT/weather.json --arg notices=$OUT/notices.json --output $OUT/port.json
```

**24. Đối soát Silver và bốn Gold**

```bash
python3 -m pipeline verify_layers --input $OUT/silver.json --arg traffic=$OUT/traffic.json --arg details=$OUT/details.json --arg port=$OUT/port.json --output $OUT/verified.json
cat "$OUT/verified.json"
```

Kiểm tra `verified=true`, tổng 115.636 lượt, 12.168 giờ riêng biệt cho chuỗi toàn cảng, các khóa tàu, tổng DWT và phiên bản nguồn. Dừng tại đây để truy vấn Gold. Biên nhận giữ từng đường dẫn và phiên bản, vì thế bạn có thể xuất lại đúng dữ liệu sau khi bảng đã thay đổi, miễn là Delta còn giữ phiên bản đó.

## 25 · Xuất cho Consumption

```bash
python3 -m pipeline export_consumption --input $OUT/verified.json --output $OUT/snapshot
ls -1 "$OUT/snapshot"
echo "$OUT/snapshot"
```

Bước cuối xuất bốn Gold, hai Silver bổ sung, audit, `_serving_meta.json` và `_context.json`. Thư mục phải mới hoặc trống. Khi cần xuất lần nữa, có thể dùng lại `verified.json` và chọn thư mục đích khác.

Quay lại PowerShell bằng `exit`. Dán đường dẫn vừa in để chép ra máy và kiểm tra bằng lớp đọc dữ liệu của ứng dụng.

```powershell
$src = Read-Host 'Đường dẫn snapshot trên master'
$env:SHIP_SNAPSHOT = Join-Path $env:TEMP ("ship-" + [guid]::NewGuid())
docker cp "dinhkhuong-master:$src" "$env:SHIP_SNAPSHOT"
if ($LASTEXITCODE -ne 0) { throw 'Sao chép snapshot thất bại' }
python -m pip install -r consumption/requirements.txt
python -m unittest processing.test_context.ContextTests.test_port_context
python -c "from consumption import serving_client as sc; print(sc.load_metadata()); print(len(sc.load_traffic_hourly_route()), len(sc.load_ship_details()), len(sc.load_hourly_features()), len(sc.load_ingestion_audit()))"
```

Kết quả mong đợi gồm `test_port_context ... ok` (12.168 giờ, 115.636 lượt, 48.672 dòng thời tiết, 100 thông báo) và bốn số dòng `75944 115636 60840 1` cho ba bảng Gold lịch tàu và bảng audit. Đường dẫn trong `SHIP_SNAPSHOT` là đầu vào cho ứng dụng Dashboard/GRU; dùng `Remove-Item Env:SHIP_SNAPSHOT` khi muốn trở lại snapshot đi kèm repo. Các bước huấn luyện dự báo thuộc công đoạn sau khi đã có dữ liệu.

## Danh mục 44 lệnh (ý nghĩa, Input, Output)

Chạy `python -m pipeline --list` (Windows) hoặc `python3 -m pipeline --list` (container master) để liệt kê đầy đủ 44 hàm trong [pipeline.py](../../../../pipeline.py), gồm **11 lệnh mới** cho luồng chạy tay và **33 lệnh giữ nguyên** từ [bộ CLI Bronze → Gold](../bronze-hdfs-function-cli/README.md).

Các lệnh đánh dấu **⭐** dùng trực tiếp trong chuỗi chạy tay 25 bước ở trên; các lệnh còn lại là hàm nguyên tử (xử lý cột, tiện ích HDFS, kiểm tra cục bộ) hoặc job gộp cũ giữ tương thích ngược.

### Quy ước tham số chung

- `--input`: đầu vào chính (thư mục, CSV, Parquet, Delta hoặc tệp biên nhận `.json` từ bước trước).
- `--arg TEN=GIA_TRI` / `--arguments file.json`: truyền tham số bổ sung theo chữ ký hàm Python.
- `--output`: tệp biên nhận `.json`, thư mục bảng Parquet/CSV hoặc thư mục snapshot đích.
- `--`: truyền đối số gốc cho lệnh native (`hdfs`, `parse_args`, `silver.main`, `gold.main`, `context.main`).

### 1. Tầng Raw — Chuẩn bị dữ liệu ngoại tuyến (3 lệnh)

| # | Lệnh | Nhiệm vụ / Ý nghĩa | Input | Output |
|---|---|---|---|---|
| 1 | ⭐ `prepare_ships` | Kiểm tra 3 CSV lịch tàu (`tau_den`, `tau_roi`, `tau_di_chuyen`), dựng `_audit.jsonl` và `_manifest.json` nếu thiếu rồi xác thực SHA-256 và số dòng (`115.636`). | `--input` thư mục 3 CSV (vd `Dataset`) hoặc batch sẵn; `--arg destination=...`. | Thư mục `<destination>/<batch_id>/` đủ 3 CSV + `_audit.jsonl` + `_manifest.json`; biên nhận JSON (`folder`, `batch_id`, `rows`). |
| 2 | ⭐ `prepare_weather` | Đọc 4 tệp JSON Open-Meteo ngoại tuyến, kiểm tra múi giờ VN (`+07:00`), độ phủ 507 ngày và miền giá trị vật lý, xuất CSV theo giờ (`48.672` dòng). | `--input` thư mục chứa `weather/*.json`; `--arg destination=...`. | `<destination>/weather/` gồm `weather_hourly.csv`, `locations.csv`, 4 JSON gốc; biên nhận JSON (`path`, `rows`). |
| 3 | ⭐ `prepare_notices` | Đối chiếu SHA-256 của 100 PDF với danh mục đã duyệt, kiểm tra/trích văn bản `text/*.json` (không OCR bản scan), tái tạo `manifest.csv`. | `--input` thư mục chứa `maritime_notices/PDF/` (+ `text/`); `--arg destination=...`. | `<destination>/maritime_notices/` gồm `PDF/`, `text/`, `manifest.csv` (`100` dòng); biên nhận JSON (`path`, `rows`). |

### 2. Tầng Bronze & Tiện ích HDFS (5 lệnh)

| # | Lệnh | Nhiệm vụ / Ý nghĩa | Input | Output |
|---|---|---|---|---|
| 4 | ⭐ `publish` | Kiểm tra batch lịch tàu, tải vào thư mục tạm trên HDFS, đọc ngược kiểm tra SHA-256 (`check_remote`) rồi công bố nguyên tử sang Bronze (nếu đã tồn tại thì chỉ đối chiếu, không ghi đè). | `--input` thư mục batch cục bộ; tùy chọn `--arg root=...`. | Batch trên HDFS `/lakehouse/bronze/ship_schedule/<batch_id>`; biên nhận JSON (`remote`, `uri`, `batch_id`, `folder`). |
| 5 | ⭐ `publish_context` | Xác thực toàn bộ gói thời tiết + thông báo (207 tệp với gói đầy đủ hoặc 4 tệp với `Dataset/context`, không để lại `SHA256SUMS.txt` nếu lỗi) rồi tải lên HDFS Bronze. | `--input` gói bối cảnh (`$WORK/context` hoặc `Dataset/context`); tùy chọn `--arg root=...`. | Hai nguồn bối cảnh + `SHA256SUMS.txt` trên HDFS; biên nhận JSON (`root`, `weather`, `notices` dạng `hdfs://...`, `collection_sha256`). |
| 6 | `command_prefix` | Tạo tiền tố lệnh Hadoop CLI theo HĐH (Linux dùng `hdfs`, Windows dùng `java -cp ... FsShell/GetConf` để nhận đúng mã thoát). | `--input dfs` hoặc `--input getconf`. | Mảng JSON các tham số tiền tố lệnh Hadoop. |
| 7 | `hdfs` | Chạy trực tiếp một lệnh con HDFS (`-ls`, `-test`, `-cat`, ...) qua `command_prefix`. | `--input dfs\|getconf` (hoặc JSON từ `command_prefix`) + đối số HDFS sau `--`. | JSON gồm `returncode`, `stdout`, `stderr`. |
| 8 | `check_remote` | Tải batch Bronze từ HDFS về thư mục tạm và chạy `verify_batch` đối chiếu toàn bộ manifest và SHA-256. | `--input bronze.json`, hoặc đường dẫn HDFS kèm `--arg folder=...` / `--arg expected=...`. | JSON `{"ok": true, "remote": "..."}` (báo lỗi nếu sai khác). |

### 3. Tầng Silver — Chuẩn hóa lịch tàu trên Spark (10 lệnh)

| # | Lệnh | Nhiệm vụ / Ý nghĩa | Input | Output |
|---|---|---|---|---|
| 9 | ⭐ `read_bronze_csv` | Đọc 1 tệp CSV Bronze (UTF-8, xử lý ngoặc kép) thành bảng Spark trung gian chưa biến đổi nghiệp vụ. | `--input` đường dẫn CSV trên HDFS hoặc cục bộ. | Thư mục bảng Parquet (hoặc CSV) tại `--output` + JSON `{"path", "format"}`. |
| 10 | ⭐ `normalize_table` | Chuẩn hóa 1 loại hoạt động (`ARRIVAL`/`DEPARTURE`/`SHIFTING`): làm sạch chuỗi, tách dấu `*`, ép số `DWT`/chiều dài/mớn nước, tách hàng hóa, mảng tàu lai, ánh xạ tuyến và chuẩn hóa `event_ts` (`+07:00`). | `--input` bảng từ `read_bronze_csv`; `--activity ARRIVAL\|DEPARTURE\|SHIFTING`; tùy chọn `--maps`. | Bảng Parquet đã chuẩn hóa schema chung tại `--output`. |
| 11 | ⭐ `union_activities` | Ghép đúng 3 bảng đã chuẩn hóa (`ARRIVAL`, `DEPARTURE`, `SHIFTING`), chặn trộn `batch_id`, thiếu loại hoạt động hoặc sai thứ tự. | `--input` bảng `ARRIVAL`; `--arg departure=...`; `--arg shifting=...`. | Bảng Parquet hợp nhất 3 hoạt động tại `--output`. |
| 12 | ⭐ `add_keys_and_duplicate_flags` | Sinh khóa duy nhất `event_key` (SHA-256 có `source_stt`) và gắn cờ `is_exact_duplicate` cho bản sao trùng hệt nguồn. | `--input` bảng hợp nhất từ `union_activities`. | Bảng Parquet đủ 30 cột chuẩn Silver (`SILVER_COLUMNS`) tại `--output`. |
| 13 | ⭐ `write_silver` | Kiểm tra bảng chỉ gồm 1 `batch_id` với `event_key` duy nhất rồi ghi trực tiếp xuống Delta `silver_ship_events` (không đọc lại CSV Bronze), ghi `ingestion_audit` và đăng ký Hive. | `--input` bảng đã gắn khóa; tùy chọn `--arg mode=init\|merge`, `silver_path`, `audit_path`, `register_catalog`. | Bảng Delta Silver + Audit + Hive; biên nhận JSON (`path`, `version`, `silver_delta_version`, `audit_path`, `audit_version`, `rows`, `operation_type`, `application_id`). |
| 14 | `load_route_maps` | Đọc tệp JSON ánh xạ tuyến luồng thành 2 từ điển `route_id_map` và `route_name_map`. | `--input governance/schemas/route_mapping.json`. | Tệp JSON chứa `route_id_map` và `route_name_map` dùng với `--maps`. |
| 15 | `clean_text` | Hàm cột nguyên tử: cắt khoảng trắng thừa, gộp khoảng trắng liên tiếp và chuyển chuỗi rỗng thành `NULL`. | `--input` bảng; `--column <cột>`; tùy chọn `--as-column`. | Bảng Parquet mới với cột đã làm sạch tại `--output`. |
| 16 | `to_double` | Hàm cột nguyên tử: chuẩn hóa chuỗi số rồi ép kiểu `DOUBLE`. | `--input` bảng; `--column <cột>`; tùy chọn `--as-column`. | Bảng Parquet mới với cột số thực tại `--output`. |
| 17 | `strip_vn_accents` | Hàm cột nguyên tử: bỏ dấu tiếng Việt (kể cả `Đ/đ` → `D/d`). | `--input` bảng; `--column <cột>`; tùy chọn `--as-column`. | Bảng Parquet mới với cột không dấu tại `--output`. |
| 18 | `build_silver_dataframe` | Hàm gộp cũ: chạy liền một mạch đọc 3 CSV + chuẩn hóa + ghép + gắn khóa từ thư mục batch. | `--input` thư mục batch HDFS hoặc `bronze.json`; tùy chọn `--arg route_mapping_path=...`. | Bảng Parquet Silver hoàn chỉnh tại `--output`. |

### 4. Tầng Silver — Bối cảnh, Audit, Catalog & Job Silver cũ (9 lệnh)

| # | Lệnh | Nhiệm vụ / Ý nghĩa | Input | Output |
|---|---|---|---|---|
| 19 | ⭐ `silver_weather` | Đọc CSV thời tiết Bronze với schema `FAILFAST`, xác nhận đủ đúng `48.672` cặp `(location_id, hour_vn)` không rỗng/không trùng rồi ghi Delta và đăng ký Hive. | `--input context.json` hoặc CSV thời tiết trên HDFS; tùy chọn `--arg hdfs_path=...`. | Bảng Delta `silver_weather_hourly` + Hive; biên nhận JSON (`name`, `path`, `version`, `rows`). |
| 20 | ⭐ `silver_notices` | Đọc `manifest.csv` thông báo với schema `FAILFAST`, xác nhận đủ đúng `100` `document_id` duy nhất có ngày ban hành & SHA-256 rồi ghi Delta và đăng ký Hive. | `--input context.json` hoặc `manifest.csv` trên HDFS; tùy chọn `--arg hdfs_path=...`. | Bảng Delta `silver_maritime_notices` + Hive; biên nhận JSON (`name`, `path`, `version`, `rows`). |
| 21 | `register_catalog_tables` | Đăng ký database `ship_lakehouse`, 3 bảng ngoài `bronze_*` (CSV) và 2 bảng Delta `silver_ship_events`, `ingestion_audit` lên Hive Metastore. | `--input` đường dẫn batch Bronze; `--arg silver_path=...`; `--arg audit_path=...`. | Bảng đăng ký trên Hive Metastore + JSON `{"ok": true}`. |
| 22 | `get_latest_delta_metrics` | Đọc `_delta_log` phiên bản mới nhất của bảng Silver Delta để lấy thống kê thao tác. | `--input` đường dẫn Silver Delta (hoặc `silver.json`). | JSON gồm `version`, `inserted`, `updated`, `deleted`. |
| 23 | `build_scope_condition` | Sinh điều kiện SQL theo `year_month` và `(schedule_date, activity_type)` phục vụ `MERGE INTO` có xóa dòng thừa theo phạm vi. | `--input` bảng Silver. | JSON gồm `partition_cond` và `delete_scope_cond`. |
| 24 | `write_audit_row` | Tính thống kê chất lượng và ghi 1 bản ghi mới vào bảng Delta `ingestion_audit`. | `--input` bảng Silver; `--output` hoặc `--arg audit_path=...`; các tham số chỉ số và siêu dữ liệu batch. | Bản ghi mới trong Delta `ingestion_audit` + JSON kết quả. |
| 25 | `parse_args` | Phân tích đối số CLI của job Silver cũ thành JSON để truyền cho `run_silver_job --arguments`. | Đối số gốc sau `--` (vd `-- --batch-id ... --mode init`). | JSON chứa `mode`, `batch_id`, `bronze_root`, `silver_path`, `audit_path`, `route_mapping`. |
| 26 | `run_silver_job` | Job gộp cũ: chạy trọn `build_silver_dataframe` + `persist_silver` (`init` hoặc `merge`) + ghi audit + đăng ký Hive. | `--arguments args.json` hoặc `--arg batch_id=... --arg mode=init\|merge`. | Delta Silver + Audit + Hive; JSON phiên bản và số dòng. |
| 27 | `silver.main` | Điểm vào gốc của `processing/bronze_to_silver/job.py` từ đối số CLI nguyên bản. | Đối số gốc sau `--`. | Giống `run_silver_job` (in hoặc lưu JSON khi có `--output`). |

### 5. Tầng Gold, Đối soát & Xuất Consumption (12 lệnh)

| # | Lệnh | Nhiệm vụ / Ý nghĩa | Input | Output |
|---|---|---|---|---|
| 28 | ⭐ `build_traffic_hourly_route` | Tổng hợp lưu lượng tàu (`event_count`, `total_dwt`, `avg_dwt`, `total_tug_count`) theo giờ × ngày × thứ ISO × tuyến × hoạt động, gắn `source_silver_version`. | `--input silver.json` (ghim phiên bản Delta) hoặc Silver Parquet/Delta; tùy chọn `--silver-version`. | Bảng Parquet lưu lượng (`75.944` nhóm) tại `--output`. |
| 29 | ⭐ `build_ship_details` | Trích bảng chi tiết từng lượt tàu phục vụ bộ lọc giờ/tuyến trên Dashboard, gắn `source_silver_version`. | `--input silver.json` hoặc Silver Parquet/Delta. | Bảng Parquet chi tiết lượt tàu (`115.636` dòng) tại `--output`. |
| 30 | ⭐ `build_hourly_features` | Sinh trục giờ kín 507 ngày × 24 giờ (`12.168` giờ) cho 5 chuỗi (`ALL` + 4 tuyến trọng điểm = `60.840` dòng), điền 0 cho giờ trống và tính 6 đặc trưng lag/rolling chỉ nhìn về quá khứ (0% rò rỉ). | `--input silver.json` hoặc Silver Parquet/Delta; tùy chọn `start_ts`, `end_ts`, `focus_routes`. | Bảng Parquet đặc trưng chuỗi thời gian (`60.840` dòng) tại `--output`. |
| 31 | ⭐ `save_and_register_delta` | Ghi bảng Parquet/DataFrame thành bảng Delta trên HDFS và đăng ký lên Hive `ship_lakehouse.<table_name>`. | `--input` bảng Parquet Gold; `--arg table_name=...`; `--arg hdfs_path=...` (hoặc `--output`); tùy chọn `--arg partition_col=year_month`. | Bảng Delta trên HDFS + đăng ký Hive; biên nhận JSON (`name`, `path`, `version`). |
| 32 | ⭐ `build_port_context` | Ghép đúng phiên bản Delta đã ghim của `gold_hourly_features` (`series_id = 'ALL'`), `silver_weather_hourly` (tổng hợp 4 điểm) và `silver_maritime_notices` (số thông báo ngày liền trước), kiểm tra tổng rồi ghi Gold thứ 4. | `--input features.json`; `--arg weather=weather.json`; `--arg notices=notices.json`; tùy chọn `--arg hdfs_path=...`. | Bảng Delta `gold_port_context` (`12.168` giờ) + Hive; biên nhận JSON kèm `application` và `sources`. |
| 33 | ⭐ `verify_layers` | Đối soát liên tầng: khớp `115.636` lượt, `event_key`, tổng DWT, `source_silver_version`, đủ 5 chuỗi × `12.168` giờ, xác thực lại 2 Silver bối cảnh (`48.672` & `100`), đối chiếu đủ 12.168 giờ + mọi cột của `gold_port_context` và dòng `ingestion_audit`. | `--input silver.json`; `--arg traffic=traffic.json`; `--arg details=details.json`; `--arg port=port.json`. | Biên nhận JSON `verified=true` ghim đường dẫn và phiên bản cả 7 bảng phục vụ. |
| 34 | ⭐ `export_consumption` | Đọc `verified.json`, tải chính xác phiên bản Delta đã ghim của đủ 7 bảng (4 Gold + 2 Silver bối cảnh + `ingestion_audit`, bất kể có lượt ghi mới sau đó) ra Parquet kèm `_serving_meta.json` và `_context.json` vào thư mục mới/trống. | `--input verified.json`; `--output <thư_mục_snapshot_mới_hoặc_trống>`. | Thư mục snapshot hoàn chỉnh cho `consumption/serving_client.py` (`SHIP_SNAPSHOT`) + JSON tóm tắt. |
| 35 | `iso_weekday` | Hàm cột nguyên tử: đổi ngày sang số thứ chuẩn ISO (`Thứ 2 = 1 ... Chủ Nhật = 7`). | `--input` bảng; `--column <cột_ngày>`; tùy chọn `--as-column`. | Bảng Parquet có cột số thứ ISO. |
| 36 | `weekday_label_expr` | Hàm cột nguyên tử: đổi số thứ ISO (`1..7`) sang nhãn tiếng Việt (`Thứ 2` ... `Chủ Nhật`). | `--input` bảng; `--column <cột_số_thứ>`; tùy chọn `--as-column`. | Bảng Parquet có cột nhãn thứ tiếng Việt. |
| 37 | `aggregate_hourly` | Hàm nguyên tử: gom số lượt (`event_count`, `arrival/departure/shifting_count`) và `total_dwt` theo giờ cho chuỗi `ALL` hoặc theo cột chỉ định. | `--input` bảng Silver; tùy chọn `--column route_id`. | Bảng Parquet tổng hợp theo `(series_id, hour_ts)`. |
| 38 | `export_serving_snapshot` | Lệnh xuất cũ (chỉ lịch tàu): xuất 3 Gold lịch tàu + `ingestion_audit` và `_serving_meta.json` vào thư mục mới/trống. | `--input` JSON từ `gold.main` hoặc `--arg gold_versions=... --arg silver_version=... --arg gold_root=...`; `--output` thư mục mới. | Thư mục snapshot lịch tàu + JSON đường dẫn. |
| 39 | `gold.main` | Job gộp cũ: đọc 1 phiên bản Silver Delta, dựng liền 3 bảng Gold lịch tàu rồi xuất snapshot. | Đối số gốc sau `--` (bắt buộc `--snapshot-dir <thư_mục_mới>` và `--silver-version ...`). | 3 Gold Delta trên HDFS + snapshot + JSON báo cáo. |

### 6. Tiện ích & Job gộp tầng Context (5 lệnh)

| # | Lệnh | Nhiệm vụ / Ý nghĩa | Input | Output |
|---|---|---|---|---|
| 40 | `check` | Kiểm tra mảng 6 chỉ số tổng kiểm soát của `gold_port_context` phải khớp đúng `(12168, 12168, 115636, 4, 4, 2400)`. | `--input` tệp JSON mảng 6 số (hoặc `--arg stats=[...]`). | JSON `{"ok": true}` (báo `ValueError` nếu sai). |
| 41 | `local` | Ghép bối cảnh cục bộ bằng **DuckDB** trên máy host từ CSV thời tiết, thông báo và `gold_hourly_features` trong snapshot. | `--input` thư mục snapshot; tùy chọn `--arg source=...` (mặc định `Dataset/context`). | 3 bảng Parquet bối cảnh trong snapshot + JSON `{"engine": "duckdb", "snapshot_dir"}`. |
| 42 | `yarn` | Job gộp cũ trên **Spark/YARN**: đọc 2 CSV bối cảnh từ Bronze, ghi Delta 2 Silver + `gold_port_context` theo `gold_hourly_features` trong `_serving_meta.json`, và chép Parquet vào snapshot. | `--input` thư mục snapshot (chứa `_serving_meta.json`, hoặc `--arg meta=...`). | 3 bảng Delta trên HDFS/Hive + 3 Parquet trong snapshot + JSON báo cáo. |
| 43 | `context.publish` | Ghi 1 bảng bối cảnh (`silver_weather_hourly`, `silver_maritime_notices` hoặc `gold_port_context`) xuống Delta, đăng ký Hive và chép 1 tệp `context.parquet` vào snapshot. | `--input` bảng; `--arg snapshot=...`; `--arg name=...`; tùy chọn `--arg base=...`. | Bảng Delta trên HDFS/Hive + `<snapshot>/<name>/context.parquet` + JSON phiên bản. |
| 44 | `context.main` | Điểm vào gốc của `processing/context.py`: chọn `local` (DuckDB) hoặc `yarn` (khi có `--yarn`), rồi ghi `_context.json` vào snapshot. | Đối số gốc sau `--` (`--snapshot`, `--source`, tùy chọn `--yarn`). | 3 bảng bối cảnh + `_context.json` trong snapshot + JSON báo cáo. |

Chi tiết đối số cho 33 lệnh giữ nguyên xem thêm tại [tài liệu CLI 33 hàm](../bronze-hdfs-function-cli/README.md#gọi-các-hàm-khác).

## Kiểm chứng và hồ sơ thực hiện

- [Đặc tả](superpowers/spec.md) · [Kế hoạch](superpowers/plan.md) · [Nhật ký thực hiện](evidence/workflow.md)
- [Kiểm thử Python trên Windows](evidence/python-tests.txt) · [Kiểm thử Spark trong Docker](evidence/spark-tests.txt)
- [Chạy chuỗi cụm cô lập & ghim phiên bản](evidence/cluster-verify-export.log) · [Đối soát snapshot qua serving_client](evidence/serving-client-check.txt)
- [Kiểm tra CLI 44 lệnh](evidence/cli-check.txt) · [Dọn cụm thử](evidence/docker-cleanup.txt) · [SHA-256 bàn giao](evidence/sha256.txt)

> **Phạm vi chưa xác minh trong đợt này:** Chưa chạy lại mạng overlay 3 máy vật lý (Tailscale), chưa tải mới dữ liệu trực tiếp từ website ngoài Internet và chưa huấn luyện lại mô hình GRU (thuộc bước sau Consumption).
