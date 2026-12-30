# Chạy riêng 33 hàm từ Bronze đến Gold

Chạy từ thư mục gốc repo. Với hàm Spark chạy trên cụm, mở shell tại `/workspace` trong master. Mỗi lệnh nhận tên hàm rồi đọc đầu vào và lưu kết quả vào đường dẫn bạn chọn.

```bash
python3 -m pipeline --list
python3 -m ingestion.hdfs command_prefix dfs --output prefix.json
python3 -m pipeline hdfs --input prefix.json --output bronze-list.json -- -ls /lakehouse/bronze
```

## Từ Bronze đến bảng tổng hợp Gold

```bash
python3 -m pipeline build_silver_dataframe \
  --input hdfs:///lakehouse/bronze/ship_schedule/20261222T212424_4fff9eb8 \
  --output silver.parquet

python3 -m pipeline build_traffic_hourly_route \
  --input silver.parquet --output traffic.parquet
```

Spark lưu `silver.parquet` và `traffic.parquet` dưới dạng thư mục bảng. Bạn cũng có thể dùng đường dẫn `hdfs:///...` để ghi trung gian lên HDFS. `--output traffic.csv` dùng được cho bảng tổng hợp có các cột đơn. Parquet giữ kiểu ngày, giờ, số và mảng cho những bảng chi tiết. Truyền `--silver-version` để đọc một phiên bản Delta cố định. Bảng trung gian Parquet chưa có phiên bản Silver thì cột phiên bản nguồn để trống.

PowerShell trên máy Windows dùng `python -m pipeline` cho các lệnh chạy cục bộ nếu môi trường Python đã được kích hoạt. Lệnh `local` xử lý bối cảnh bằng DuckDB và cần các thư viện trong `consumption/requirements.txt`. Dùng tùy chọn `--local` để chạy các phép biến đổi Spark trên một máy có PySpark và Delta Lake. Với bảng trên HDFS và Spark on YARN, dùng `python3 -m pipeline` từ master.

## Nạp rồi kiểm tra lại một batch Bronze

```bash
python3 -m pipeline publish --input ingestion/staging/20261222T212424_4fff9eb8 --output bronze.json
python3 -m pipeline check_remote --input bronze.json --output check.json
python3 -m pipeline build_silver_dataframe --input bronze.json --output silver.parquet
```

`bronze.json` giữ cả địa chỉ HDFS và thư mục nguồn của batch. `check.json` ghi kết quả xác minh. Chọn một đường dẫn Parquet mới khi chạy lại ví dụ.

## Chuyển tham số và phiên bản qua JSON

Ví dụ trên cụm thử có bảng Silver mới. Chạy `init` trên bảng đã có sẽ thực hiện MERGE. Lệnh cuối đọc đúng phiên bản Delta trong `silver.json` và ghi ra một thư mục Parquet mới.

```bash
python3 -m pipeline parse_args --output args.json -- \
  --batch-id 20261222T212424_4fff9eb8 --mode init
python3 -m pipeline run_silver_job --arguments args.json --output silver.json
python3 -m pipeline build_ship_details --input silver.json --output details.parquet
```

Dùng `--output` cho tệp JSON cục bộ. Với lệnh tạo bảng, `--output` chỉ thư mục dữ liệu. Khi chạy `gold.main`, đặt `--snapshot-dir` sau `--` và chọn thư mục mới hoặc trống. Lệnh này kiểm tra thư mục trước khi khởi động Spark.

## Gọi các hàm khác

Truyền thêm đối số bằng `--arg ten=gia_tri`, hoặc dùng `--arguments cau-hinh.json` với các cặp tên và giá trị. Tên đối số theo chữ ký hàm Python. Các tùy chọn hay dùng gồm `--column`, `--as-column`, `--activity`, `--maps` và `--silver-version`. Đối số gốc của lệnh Hadoop, `parse_args` và ba job `main` đặt sau `--`.

| Lệnh | Đầu vào chính và tham số riêng | Kết quả |
|---|---|---|
| `command_prefix` | `--input dfs` hoặc `getconf` | Tiền tố lệnh Hadoop dạng JSON |
| `hdfs` | `--input prefix.json` hoặc `dfs`, rồi `-- -ls ...` | JSON gồm mã thoát, stdout và stderr |
| `check_remote` | `--input bronze.json`, hoặc đường dẫn HDFS và `--arg folder=...` | JSON xác nhận batch khớp |
| `publish` | `--input` thư mục batch, có thể thêm `--arg root=...` | Batch trên HDFS và JSON địa chỉ |
| `read_bronze_csv` | `--input` CSV | Bảng đọc từ CSV |
| `clean_text`, `to_double`, `strip_vn_accents` | `--input` bảng, `--column` cột cần biến đổi | Bảng sau khi biến đổi cột |
| `load_route_maps` | `--input governance/schemas/route_mapping.json` | JSON hai bảng ánh xạ dùng với `--maps` |
| `normalize_table` | `--input` bảng thô, `--activity ARRIVAL` / `DEPARTURE` / `SHIFTING` | Bảng đã chuẩn hóa một loại hoạt động |
| `add_keys_and_duplicate_flags` | `--input` bảng đã chuẩn hóa | Bảng có khóa và cờ trùng |
| `build_silver_dataframe` | `--input` thư mục ba CSV hoặc `bronze.json` | Bảng Silver chuẩn hóa |
| `register_catalog_tables` | `--input` thư mục batch, `--arg silver_path=... --arg audit_path=...` | Các bảng ngoài trong catalog và JSON trạng thái |
| `get_latest_delta_metrics` | `--input` vị trí Silver Delta | JSON gồm `version`, `inserted`, `updated`, `deleted` |
| `build_scope_condition` | `--input` bảng Silver | JSON điều kiện giới hạn theo tháng, ngày và hoạt động |
| `write_audit_row` | `--input` bảng Silver, `--arguments` JSON chỉ số, thêm `--arg batch_id=... --arg operation_type=... --arg silver_rows_after=...` | Bảng audit Delta tại `--output` hoặc `--arg audit_path=...` |
| `parse_args` | `-- --batch-id ... --mode init` | JSON tham số job Silver, dùng tiếp với `run_silver_job --arguments ...` |
| `run_silver_job` | `--arguments` JSON của `parse_args`, hoặc `--arg batch_id=... --arg mode=init` | Silver Delta, audit và JSON chứa đường dẫn, phiên bản |
| `silver.main` | Đối số job Silver sau `--` | Cùng đầu ra job Silver và báo cáo JSON nếu có `--output` |
| `iso_weekday`, `weekday_label_expr` | `--input` bảng, `--column` cột ngày hoặc số thứ | Bảng có cột kết quả |
| `build_traffic_hourly_route`, `build_ship_details`, `build_hourly_features` | `--input` Silver Parquet, Delta hoặc JSON kết quả job Silver | Bảng Gold tương ứng |
| `aggregate_hourly` | `--input` bảng Silver. Mặc định chuỗi `ALL`, hoặc `--column route_id` | Bảng số lượt và DWT theo giờ |
| `save_and_register_delta` | `--input` bảng, `--arg table_name=...` | Bảng Delta tại `--output` hoặc `--arg hdfs_path=...`, có đăng ký catalog |
| `export_serving_snapshot` | `--input` JSON kết quả `gold.main`, hoặc truyền `gold_versions`, `silver_version`, `gold_root` | Snapshot tại thư mục mới `--output` hoặc `--arg snapshot_dir=...` |
| `gold.main` | Sau `--` truyền `--silver-version ... --snapshot-dir ...` | Các bảng Gold, snapshot và tùy chọn báo cáo JSON |
| `check` | `--input` JSON chứa sáu chỉ số kiểm tra bối cảnh | JSON trạng thái kiểm tra |
| `local`, `yarn` | `--input` thư mục snapshot, `local` nhận thêm `--arg source=...` | Bảng bối cảnh trong snapshot và JSON trạng thái |
| `context.publish` | `--input` bảng bối cảnh, `--arg snapshot=... --arg name=...` | Bảng Delta, bản Parquet theo tên và JSON phiên bản |
| `context.main` | Sau `--` truyền `--snapshot`, `--source` và `--yarn` khi dùng cụm | Các bảng bối cảnh và `_context.json` trong snapshot |

## Kiểm chứng

- Đã kiểm tra danh sách, trang trợ giúp và hàm Python tương ứng của 33 lệnh. [Kết quả CLI](evidence/resume-cli.txt)
- Cả 27 ca Python trên Windows và 4 ca Spark trong Docker đều đạt. Các ca hồi quy bao gồm JSON UTF-16 do PowerShell ghi, đường dẫn HDFS tùy chỉnh, phiên bản Delta của phép xử lý cột và thư mục snapshot đã chứa dữ liệu. [Python](evidence/resume-python.txt) · [Spark](evidence/resume-spark.txt)
- Chạy lại hai lệnh Spark riêng với `--local` trên batch gốc cho **75.944 nhóm** và **115.636 lượt tàu**. Cả 75.944 nhóm đều có `source_silver_version` trống, đúng với nguồn Parquet. [Lệnh và kết quả](evidence/resume-parquet.txt)
- Cụm thử gồm 1 master, 2 worker và Hive Metastore. Chuỗi lệnh Bronze → Silver Parquet → Gold Parquet cho 75.944 dòng tổng hợp và 115.636 lượt tàu. [Lần chạy Parquet](evidence/replay.txt)
- Luồng `parse_args` → `run_silver_job` tạo 115.636 dòng Silver Delta `v0`. `gold.main` và `context.main --yarn` tạo snapshot và Gold bối cảnh với 12.168 giờ. `export_serving_snapshot` tạo bản xuất riêng từ JSON kết quả Gold. [Lần chạy Delta](evidence/replay-delta.txt) · [Xuất snapshot](evidence/final-export.log)
- Đã chạy lệnh `local` trong môi trường DuckDB tạm, tạo đủ ba bảng bối cảnh và JSON kết quả. [Lần chạy DuckDB](evidence/local-context.log)

Các lệnh đã chạy trên cụm được ghi trong [kịch bản Parquet](evidence/replay.py) và [kịch bản Delta](evidence/replay_delta.py). Cụm thử đã được [thu dọn](evidence/docker-cleanup.txt).

## Hồ sơ thực hiện

- [Đặc tả](superpowers/spec.md)
- [Kế hoạch](superpowers/plan.md)
- [Nhật ký quy trình](evidence/workflow.md)
- [Hash dùng để đối chiếu](evidence/sha256.txt)
