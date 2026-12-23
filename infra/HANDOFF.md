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

## 5. Việc cần làm tiếp ngay sau khi nhận bàn giao

- **Phát (`feature/silver-delta`):**
  1. Chốt `governance/schemas/silver_schema.json` (30 cột), `route_mapping.json` (13 tuyến) và đẩy fixture Silver mẫu lên Git cho Thanh.
  2. Xây dựng `processing/bronze_to_silver/` đọc Bronze, chuẩn hóa (lưu ý: tiền tố `* ` ở `Tên tàu`, `Hô hiệu` rỗng/`KHONG` → `NULL`, regex tách số cuối chuỗi cho `Loại hàng hóa` như `XANG MOGAS 95 6884` + chuẩn hóa dấu tiếng Việt, tách đếm `Tàu lai`, 183 cảnh báo trùng khóa gồm 170 khác tàu và 13 giống hệt), ghi Delta phân vùng `year_month` + `ingestion_audit`.
  3. Viết và chạy kiểm chứng đủ 4 ca ACID: **Idempotency**, **`MERGE INTO` ngày `2026-12-20`**, **Schema Enforcement**, **Time Travel**.
- **Thanh (`feature/gold-serving`):**
  1. Tạo `governance/catalog/gold_ddl.sql` và xây dựng `processing/silver_to_gold/` sinh 3 bảng Gold (đảm bảo `gold_hourly_features` có đúng **12.168 mốc giờ kín** `2025-08-01 00:00` → `2026-12-20 23:00`, điền 0 giờ rỗng, 6 biến lag/rolling chỉ dùng quá khứ `PRECEDING`).
  2. Dựng Dashboard Streamlit (`consumption/dashboard/app.py`: Heatmap giờ × thứ, xếp hạng tuyến theo lượt/DWT, tra cứu tàu, thẻ giám sát cập nhật từ `ingestion_audit`) và mô hình GRU cơ bản so `MAE`/`RMSE` với `Naive Seasonal (168h)` + ngưỡng cảnh báo `P90/P95` từ tập Train.
- **Khương (`main` / `feature/cluster-bronze`):**
  1. Chuẩn bị script Benchmark `processing/benchmark/` (CSV thô vs Delta phân vùng tháng, ≥3 lượt đo + thử tải `2×`/`5×`).
  2. Phối hợp hẹn cả 3 máy ghép Tailscale (`lakehouse-cluster`) để chạy lấy bằng chứng phân tán thật ngày `25/12` và tổng duyệt Demo ngày `27/12`.
