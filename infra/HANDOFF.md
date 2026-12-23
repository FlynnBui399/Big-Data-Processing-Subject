# Hướng dẫn bàn giao hạ tầng Lakehouse cho Phát và Thanh

Toàn bộ hạ tầng **Hadoop 3.4.3 + YARN + Apache Spark 3.5.10 + Delta Lake 3.3.0 + Hive Metastore (PostgreSQL)** đã được kiểm chứng chạy ổn định và gộp vào nhánh **`main`**. Hai bạn kéo nhánh `main` về là có thể bật cụm chạy thật ngay trên máy mình để code và kiểm thử Silver (`Phát`) và Gold/BI/GRU (`Thanh`).

> **Lịch làm việc & Hợp đồng cột chi tiết (hạn nộp 27/12/2026):**
> - [Kế hoạch từng ngày theo buổi cho 3 người](../docs/reports/tasks/lakehouse-team-plan/daily-plan.md)
> - [Hợp đồng kỹ thuật (30 cột Silver, 13 tuyến luồng, 3 bảng Gold, phân công Word)](../docs/reports/tasks/lakehouse-team-plan/superpowers/plan.md)

---

## 1. Lấy code mới nhất từ `main` và tạo nhánh riêng

Các nhánh cũ (`feature/ingestion`, `feature/hadoop-docker`) đã được gộp hết vào `main` và xóa cho gọn. Hai bạn chạy:

```bash
git fetch origin --prune
git checkout main
git pull origin main

# Phát tạo nhánh làm Silver + ACID + Catalog:
git checkout -b feature/silver-delta

# Thanh tạo nhánh làm Gold + Dashboard + GRU:
git checkout -b feature/gold-serving
```

---

## 2. Cách bật toàn bộ cụm trên 1 máy để tự dev (`lakehouse-local`)

Mở terminal tại thư mục gốc `Big-Data-Processing-Subject` (bật sẵn Docker Desktop trên Windows hoặc Docker Engine trên Ubuntu):

```bash
# 1. Tạo mạng Docker cục bộ (chỉ cần chạy 1 lần)
docker network create hadoop-local

# 2. Bật 3 node Hadoop + Spark (Master + 2 Slave)
# PowerShell trên Windows:
$env:HADOOP_NETWORK="hadoop-local"
docker compose -p lakehouse-local -f infra/hadoop/compose.yml --profile master --profile slave1 --profile slave2 up -d --build
docker compose -p lakehouse-local -f infra/hive/compose.yml up -d --build

# (Nếu chạy trên Ubuntu/Linux, thay 2 dòng trên bằng:)
# sudo HADOOP_NETWORK=hadoop-local docker compose -p lakehouse-local -f infra/hadoop/compose.yml --profile master --profile slave1 --profile slave2 up -d --build
# sudo HADOOP_NETWORK=hadoop-local docker compose -p lakehouse-local -f infra/hive/compose.yml up -d --build
```

*(Lần build đầu mất khoảng 3–5 phút để tải Hadoop, Spark, Delta JARs và Hive Metastore. Từ lần sau bật lên chỉ mất vài chục giây.)*

**Kiểm tra cụm đã sẵn sàng (đủ 5 container chạy xanh):**

```bash
docker ps
docker exec -u hadoopdinhkhuong dinhkhuong-master hdfs dfsadmin -report
docker exec -u hadoopdinhkhuong dinhkhuong-master yarn node -list
```

- Mở xem trực tiếp trên trình duyệt: HDFS UI `http://127.0.0.1:9870`, YARN UI `http://127.0.0.1:8088`, JobHistory `http://127.0.0.1:19888`.
- Khi tắt máy (nhớ **KHÔNG thêm `-v`** để giữ nguyên dữ liệu HDFS & bảng Hive):
  ```bash
  docker compose -p lakehouse-local -f infra/hive/compose.yml down
  docker compose -p lakehouse-local -f infra/hadoop/compose.yml --profile master --profile slave1 --profile slave2 down
  ```
- Khi ghép **3 máy thật qua Tailscale** (ngày 25/12 chạy lấy số liệu thật và ngày 27/12 Demo), xem lệnh chi tiết chế độ `-p lakehouse-cluster` (`HADOOP_NETWORK=hadoop-multi`) tại [infra/hadoop/README.md](hadoop/README.md).

---

## 3. Nạp dữ liệu Bronze lên HDFS và chạy thử Spark on YARN

Thư mục gốc project trên máy bạn đã được mount sẵn vào `/workspace` bên trong container `dinhkhuong-master`.

```bash
# 1. Nạp batch chuẩn 507 ngày (115.636 dòng) lên HDFS Bronze
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master \
  python3 -m ingestion --resume 20261222T212424_4fff9eb8 --hdfs

# 2. (Tùy chọn cho Phát test MERGE INTO) Nạp thêm 1 đợt riêng ngày 2026-12-20
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master \
  python3 -m ingestion --start 2026-12-20 --hdfs

# 3. Chạy smoke test Spark on YARN + Delta Lake + Hive Metastore (2 phiên độc lập)
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master \
  spark-submit /workspace/infra/spark/smoke_test.py
```

Nếu cuối log in `PASS: Spark on YARN + Delta Lake + Hive Metastore hoạt động ổn định.` là môi trường trên máy bạn đã hoàn hảo.

---

## 4. Quy ước kỹ thuật để Phát và Thanh code không gặp lỗi

### 4.1. Dùng chung `get_spark()` và `spark-defaults.conf`

Tất cả cấu hình YARN, bộ nhớ, Delta Lake, múi giờ `Asia/Ho_Chi_Minh` và Hive Metastore (`thrift://hive-metastore:9083`) đã nằm sẵn trong [infra/spark/spark-defaults.conf](spark/spark-defaults.conf). Trong code PySpark, chỉ cần gọi:

```python
from governance.catalog.spark_session import get_spark

spark = get_spark("Ten-Job-Cua-Ban")         # Chạy trên cụm YARN + Hive Metastore
# spark = get_spark("Test-Local", local=True) # Chạy unit test nhanh không cần YARN
```

Cách chạy bất kỳ script `.py` nào của Phát hoặc Thanh trên cụm YARN:

```bash
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master \
  spark-submit /workspace/processing/<duong_dan_script>.py
```

### 4.2. Lưu ý quan trọng khi ghi bảng Delta và đăng ký vào Hive Metastore

Khi ghi bảng Delta kết hợp với Hive Metastore (`Delta 3.3.0` + `Spark 3.5.10`), **KHÔNG dùng `df.write.format("delta").mode("overwrite").saveAsTable(...)`** (dễ gặp lỗi V2 truncate). Luôn dùng đúng 2 bước chuẩn bảng ngoài (đã kiểm chứng qua `smoke_test.py`):

```python
path = "hdfs://dinhkhuong-master:9000/lakehouse/silver/silver_ship_events"

# Bước 1: Ghi dữ liệu Delta (phân vùng theo year_month) xuống đường dẫn HDFS
df.write.format("delta").mode("overwrite").partitionBy("year_month").save(path)

# Bước 2: Đăng ký bảng với Hive Metastore để phiên Spark khác đọc bằng tên bảng
spark.sql("CREATE DATABASE IF NOT EXISTS ship_lakehouse")
spark.sql(f"CREATE TABLE IF NOT EXISTS ship_lakehouse.silver_ship_events USING DELTA LOCATION '{path}'")
```

Đọc bảng theo phiên bản cố định (Time Travel / ghim version cho Gold, BI và GRU):

```python
df_v0 = spark.read.format("delta").option("versionAsOf", 0).table("ship_lakehouse.silver_ship_events")
```

### 4.3. Danh sách đường dẫn HDFS & tên bảng đã chốt

| Tầng | Đường dẫn HDFS (`hdfs://dinhkhuong-master:9000...`) | Tên bảng Catalog (`ship_lakehouse.*`) | Phụ trách |
| --- | --- | --- | --- |
| Bronze chuẩn | `/lakehouse/bronze/ship_schedule/20261222T212424_4fff9eb8/` | `bronze_tau_den`, `bronze_tau_roi`, `bronze_tau_di_chuyen` | Khương nạp · Phát đăng ký |
| Silver | `/lakehouse/silver/silver_ship_events` | `ship_lakehouse.silver_ship_events` | Phát |
| Audit DQ | `/lakehouse/silver/ingestion_audit` | `ship_lakehouse.ingestion_audit` | Phát |
| Gold BI | `/lakehouse/gold/gold_traffic_hourly_route` | `ship_lakehouse.gold_traffic_hourly_route` | Thanh |
| Gold tra cứu | `/lakehouse/gold/gold_ship_details` | `ship_lakehouse.gold_ship_details` | Thanh |
| Gold chuỗi 12.168h | `/lakehouse/gold/gold_hourly_features` | `ship_lakehouse.gold_hourly_features` | Thanh |
| Benchmark | `/lakehouse/benchmark/` *(tách biệt khỏi bảng thật)* | Không đăng ký vào bảng phục vụ BI/AI | Khương |

---

## 5. Trạng thái hoàn thành các lớp trên nhánh `main` và bước cuối trước Demo

Toàn bộ mã nguồn kỹ thuật từ `LH-01` đến `LH-06` (Hạ tầng, Bronze, Silver + 4 ACID + đối soát, Gold 12.168h, Benchmark `1×–10×`, GRU và Dashboard Streamlit) đã được kiểm chứng trên cụm YARN và gộp hoàn chỉnh vào nhánh **`main`**. Xem đặc tả chi tiết và giải thích từng tệp tại [docs/SPECIFICATION.md](../docs/SPECIFICATION.md).

Các lệnh kiểm thử nhanh từng phần cho từng thành viên sau khi `git pull origin main`:

- **Phát (`Silver + ACID + Đối soát`):**
  ```bash
  docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/bronze_to_silver/job.py --batch-id 20261222T212424_4fff9eb8 --mode init
  docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/bronze_to_silver/verify_acid.py --adjust-batch <batch_id_2026_12_20>
  docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/validation/reconcile_silver.py
  ```
- **Thanh (`Gold + GRU + Dashboard`):**
  ```bash
  docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/silver_to_gold/job.py
  docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/silver_to_gold/verify_gold.py
  python consumption/forecasting/train_gru.py
  python -m streamlit run consumption/dashboard/app.py
  ```
- **Khương (`Hạ tầng + Benchmark + Ghép 3 máy Tailscale`):**
  ```bash
  docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/benchmark/run_benchmark.py
  python processing/benchmark/plot_benchmark.py
  ```
  Phối hợp cả 3 máy ghép Tailscale (`lakehouse-cluster`, `HADOOP_NETWORK=hadoop-multi`) để chụp ảnh minh chứng chạy phân tán thật cho báo cáo Word và tổng duyệt Demo 15 phút trước ngày `27/12/2026`.
