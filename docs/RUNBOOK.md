# Chạy lại Lakehouse lịch tàu

Xem [quy trình chạy cả ba nguồn](CONTEXT.md) để nạp thời tiết, thông báo hàng hải và kiểm tra mô hình mở rộng sau bước dựng cụm.

Chạy các lệnh từ thư mục gốc của repo. Phần Docker dưới đây dùng **Windows PowerShell**. Thành viên dùng Ubuntu hoặc ghép ba máy có thể chọn lệnh tương ứng trong [hướng dẫn Hadoop](../infra/hadoop/README.md).

## 1. Mở Dashboard từ snapshot

Cần Python khả dụng qua lệnh `python` và các thư viện phía ứng dụng. Snapshot đã có trong `consumption/serving_snapshot/`.

```powershell
python --version
python -m pip install -r consumption/requirements.txt
python -m streamlit run consumption/dashboard/app.py
```

Mở `http://localhost:8501`. Kiểm tra KPI mặc định **115.636 lượt** và thử chuyển chuỗi dự báo sang `ALL`. Có thể làm bước này trước khi bật Docker. [Mã Dashboard](../consumption/dashboard/app.py)

Để thử riêng một hàm Bronze → Gold từ terminal, dùng [`python3 -m pipeline`](reports/tasks/bronze-hdfs-function-cli/README.md) với tên hàm, `--input` và `--output`. Để chạy tay trọn chuỗi 25 bước từ raw (hoặc 20 bước từ Bronze) đến snapshot Consumption bằng 44 lệnh độc lập, xem [hướng dẫn chạy tay từng lệnh](reports/tasks/manual-bronze-to-serving/README.md).

## 2. Dựng cụm local

Bật Docker Desktop với Linux Engine. Cụm local gồm ba container Hadoop/Spark và hai container Hive/PostgreSQL trên một máy. Chạy với các volume mới khi cần tái lập lịch sử phiên bản từ đầu. Các service đặt tên container cố định, nên khi dựng cụm thử song song cần dùng tên và mạng riêng. [Cấu hình và yêu cầu tài nguyên](../infra/hadoop/README.md)

```powershell
docker info --format '{{.ServerVersion}}'
docker network inspect hadoop-local *> $null
if ($LASTEXITCODE -ne 0) { docker network create hadoop-local }
$env:HADOOP_NETWORK = 'hadoop-local'
docker compose -p lakehouse-local -f infra/hadoop/compose.yml --profile master --profile slave1 --profile slave2 up -d --build
docker compose -p lakehouse-local -f infra/hive/compose.yml up -d --build
docker exec -u hadoopdinhkhuong dinhkhuong-master hdfs dfsadmin -report
docker exec -u hadoopdinhkhuong dinhkhuong-master yarn node -list
```

Chờ **2 Live DataNodes** và **2 NodeManagers `RUNNING`** trước khi nạp Bronze. Có thể chạy `docker exec -u hadoopdinhkhuong dinhkhuong-master test.sh` để kiểm tra WordCount. Kết quả mong đợi là `Hadoop 1`, `Hello 2`, `World 1`.

## 3. Nạp Bronze và kiểm tra Spark/Hive

Batch chuẩn đã có đủ ba CSV, `_manifest.json` và `_audit.jsonl` trong staging. Lệnh `--resume` kiểm tra chính bộ dữ liệu này, rồi `--hdfs` đưa batch lên HDFS.

```powershell
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master python3 -m ingestion --resume 20261222T212424_4fff9eb8 --hdfs
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/infra/spark/smoke_test.py
```

Kết quả mong đợi là **115.636 dòng trong 507 ngày**. Smoke test cần Bronze trước vì nó đọc `tau_den.csv` từ batch chuẩn. Nó ghi 10 dòng Delta, rồi phiên Spark thứ hai đọc đủ 10 dòng qua Hive Metastore. [Mã smoke test](../infra/spark/smoke_test.py)

## 4. Tạo Silver và chọn phiên bản

Trên bảng Silver mới, chạy `init` để tạo `v0`. Kiểm tra `silver_rows_after=115636` và `silver_delta_version=0`. Lệnh `init` trên bảng đã tồn tại sẽ chạy MERGE theo khóa, nên dùng môi trường thử riêng khi bảng đang chứa các bản điều chỉnh cần giữ. [Mã job Silver](../processing/bronze_to_silver/job.py#L148)

```powershell
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/bronze_to_silver/job.py --batch-id 20261222T212424_4fff9eb8 --mode init
if ($LASTEXITCODE -ne 0) { throw 'Tạo Silver thất bại. Kiểm tra log trước khi chạy Gold.' }
$silverVersion = 0
```

**Để tái lập Silver `v2` của đồ án**, lấy cả thư mục `20261223T221422_b41a2602` từ thành viên giữ batch và đặt vào `ingestion/staging/`. Thư mục này bị Git ignore. Giữ đủ ba CSV, `_manifest.json` và `_audit.jsonl`. Chạy tiếp ngay sau khi tạo `v0` để replay tạo `v1` và MERGE tạo `v2`.

```powershell
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master python3 -m ingestion --resume 20261223T221422_b41a2602 --hdfs
if ($LASTEXITCODE -ne 0) { throw 'Kiểm tra hoặc nạp batch điều chỉnh thất bại.' }
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/bronze_to_silver/verify_acid.py --adjust-batch 20261223T221422_b41a2602
if ($LASTEXITCODE -ne 0) { throw 'Kiểm chứng Silver thất bại. Xem log trước khi chọn v2.' }
$silverVersion = 2
```

Đợi `ALL PASS` trước khi chọn `2`. Batch gốc có **206 dòng khớp khóa**, trong đó **5 dòng đổi nội dung nghiệp vụ** khi đọc lại `v0` và `v2`. Nếu chỉ có batch chuẩn, giữ `$silverVersion = 0` và sang bước Gold. [Mã kiểm chứng](../processing/bronze_to_silver/verify_acid.py)

## 5. Dựng Gold và kiểm tra API

`--silver-version` phải trỏ đến phiên bản vừa tạo. Dùng thư mục `/tmp` trong container để xuất thử vì job thay thế nội dung thư mục snapshot đích.

```powershell
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/silver_to_gold/job.py --silver-version $silverVersion --snapshot-dir /tmp/lakehouse-serving-snapshot
if ($LASTEXITCODE -ne 0) { throw 'Gold thất bại. Kiểm tra phiên bản Silver và log Spark.' }
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/silver_to_gold/verify_gold.py --silver-version $silverVersion
if ($LASTEXITCODE -ne 0) { throw 'Đối soát Gold thất bại. Kiểm tra log trước khi dùng snapshot.' }
$snapshotPath = Join-Path ([IO.Path]::GetTempPath()) ('lakehouse-serving-' + [guid]::NewGuid().ToString('N'))
docker cp dinhkhuong-master:/tmp/lakehouse-serving-snapshot $snapshotPath
if ($LASTEXITCODE -ne 0) { throw 'Không sao chép được snapshot ra máy host.' }
python -c "import sys; from pathlib import Path; from consumption.serving_client import load_metadata, load_ship_details; path=Path(sys.argv[1]); print(load_metadata(path)); print(len(load_ship_details(path)))" $snapshotPath
```

Kiểm tra `PASS` trong `verify_gold.py`, `silver_version` trong metadata và số dòng chi tiết `115636`. Dùng Python đã cài thư viện ở bước 1 để kiểm tra bản xuất. Dashboard và GRU mặc định đọc `consumption/serving_snapshot/`. Khi muốn thử giao diện bằng Gold vừa tạo, có thể xuất vào đường dẫn mặc định trong bản clone dành riêng cho demo. [Job xuất Gold](../processing/silver_to_gold/job.py) · [Hàm đọc snapshot](../consumption/serving_client.py)

## 6. Chạy dự báo và benchmark

Hai lệnh GRU sau dùng snapshot đặt ở đường dẫn mặc định và ghi kết quả vào `consumption/forecasting/outputs/`. Kết quả đã công bố dùng 25 epochs cho mỗi chuỗi.

```powershell
python -m consumption.forecasting.train_gru --series-id VUNG_TAU_THI_VAI --epochs 25
python -m consumption.forecasting.train_gru --series-id ALL --epochs 25
```

Benchmark dùng Silver `v2`. Chỉ định rõ bốn mức nhân bản để lấy đủ mốc `10×`. Kết quả nằm tại `processing/benchmark/outputs/`.

```powershell
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/benchmark/run_benchmark.py --scales 1 2 5 10
python processing/benchmark/plot_benchmark.py
```

Khi mô tả số liệu benchmark, theo truy vấn trong code. Q1 lọc tháng 10–12/2026 và nhóm theo giờ, tuyến, loại hoạt động. Q2 lọc tháng 11/2026 và nhóm theo tuyến. [Code benchmark](../processing/benchmark/run_benchmark.py#L78)

## Mốc đã xác minh

Lần tái lập **28/12/2026** dùng commit `d6eb8a2`, image có sẵn và cụm Docker local với volume mới. Kết quả batch gốc:

| Công đoạn | Kết quả |
| --- | --- |
| Bronze / Storage | 115.636 dòng, HDFS `HEALTHY`, replication `2.0`. |
| Metadata / Spark SQL | Hai Spark application, phiên thứ hai đọc đủ 10 dòng Delta bằng tên bảng đã đăng ký. |
| Silver | Tạo `v0`, replay lên `v1`, MERGE batch gốc lên `v2`, bốn ca kiểm chứng đạt. |
| Gold và Serving API | Snapshot mới khớp bản trong repo theo khóa với **115.636 dòng chi tiết**, **75.944 dòng tổng hợp** và **60.840 dòng đặc trưng**. |
| Consumption | Dashboard mở bốn tab và đọc được chuỗi `ALL`. GRU chạy thử một epoch tạo kết quả. |

Các mục còn mở là tái kiểm chứng overlay trên ba máy, chia sẻ batch điều chỉnh cho bản clone mới và ghi bằng chứng khi đổi đầu vào hoặc phiên bản. Dashboard hiện lỗi nếu ô tìm tàu nhận ký tự `[` do truy vấn được hiểu như regex. [Checklist bàn giao](README.md#trạng-thái-bàn-giao)
