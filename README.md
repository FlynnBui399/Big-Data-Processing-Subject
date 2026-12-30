# Data Lakehouse lịch tàu Cảng vụ Hàng hải TP.HCM

Đồ án học phần **Xử lý Dữ liệu lớn (HKI 2026–2027)** xây dựng **kiến trúc Data Lakehouse 5 lớp** trên cụm **Hadoop HDFS 3.4.3 + YARN + Apache Spark 3.5.10 + Delta Lake 3.3.0 + Hive Metastore 3.1.3 (PostgreSQL 15)** để chuẩn hóa, quản trị phiên bản ACID và phân tích lịch điều động tàu thuyền kết hợp thời tiết và thông báo hàng hải.

## Thành viên thực hiện

| MSSV | Họ và tên | Nút cụm | Phạm vi chính |
| :---: | :--- | :--- | :--- |
| `23110035` | **Trần Đình Khương** | `dinhkhuong-master` | Hạ tầng Docker/Hadoop/Spark/HMS, nạp Bronze, Benchmark `1×`–`10×` |
| `23110052` | **Bùi Trần Tấn Phát** | `tanphat-slave2` | Bronze → Silver (Delta Lake), 4 kiểm chứng ACID, Audit & đối soát |
| `23110060` | **Trần Huỳnh Xuân Thanh** | `xuanthanh-slave1` | Silver → Gold (12.168h), Serving API, Dashboard Streamlit, dự báo GRU |

## Dữ liệu và 5 lớp Lakehouse

- **Lịch tàu (`Dataset/`):** **115.636 mục** trong **507 ngày** (`2025-08-01` → `2026-12-20`) gồm [tau_den.csv](Dataset/tau_den.csv) (`44.829`), [tau_roi.csv](Dataset/tau_roi.csv) (`44.536`) và [tau_di_chuyen.csv](Dataset/tau_di_chuyen.csv) (`26.271`), tương ứng đợt chuẩn `20261222T212424_4fff9eb8`.
- **Dữ liệu bối cảnh (`Dataset/context/`):** **48.672 bản ghi thời tiết** Open-Meteo/ECMWF (4 điểm × 12.168 giờ) và **100 thông báo hàng hải** đã rà soát.

| Lớp | Thư mục / Điểm vào | Vai trò |
| :--- | :--- | :--- |
| **1. Ingestion** | [ingestion/](ingestion/) | Crawler + kiểm định chất lượng + nạp Bronze (`python -m ingestion`, `python -m ingestion.collect_context`, `python -m ingestion.context`) |
| **2. Storage** | [storage/](storage/), [infra/hadoop/](infra/hadoop/) | HDFS (`rep=2`, 1 Master – 2 Slave) tổ chức Medallion: Bronze (CSV) → Silver (Delta phân vùng `year_month`) → Gold (Delta) |
| **3. Processing** | [processing/](processing/), [pipeline.py](pipeline.py) | PySpark on YARN: Bronze → Silver (`bronze_to_silver/`), Silver → Gold 12.168h (`silver_to_gold/`), ghép bối cảnh (`context.py`), kiểm chứng (`verify_acid.py`, `reconcile_silver.py`, `verify_gold.py`), Benchmark `1×–10×` (`benchmark/`) và CLI chạy tay 44 lệnh (`pipeline.py`) |
| **4. Metadata, Catalog & API** | [governance/](governance/), [infra/hive/](infra/hive/), [consumption/serving_client.py](consumption/serving_client.py) | Hive Metastore + PostgreSQL (11 bảng `ship_lakehouse.*`), JSON schemas, Delta `_delta_log`, bảng `ingestion_audit`, Spark SQL và API đọc snapshot Parquet |
| **5. Consumption** | [consumption/](consumption/) | Dashboard Streamlit 5 tab ([app.py](consumption/dashboard/app.py)), dự báo chuỗi thời gian GRU & cảnh báo `P90/P95` ([train_gru.py](consumption/forecasting/train_gru.py)) |

## Kết quả kiểm chứng chính

- **ACID & Governance (`verify_acid.py` — ALL PASS):** Idempotency (`115.636 → 115.636`, `rows_inserted=0`), `MERGE INTO` ngày `2026-12-20` cập nhật đúng **5 bản ghi thay đổi thật** mà 19 ngày còn lại nguyên vẹn, Schema Enforcement chặn sai kiểu/thừa cột, Time Travel đối chiếu `VERSION AS OF 0` vs `2`.
- **Đối soát (`reconcile_silver.py`, `verify_gold.py`, `verify_layers`):** Khớp 100% **115.636 lượt**, tổng **1.812.392.121 tấn DWT**, 17 tháng, 13 tuyến, **12.168 giờ/chuỗi**, **48.672** thời tiết, **100** thông báo, HDFS `HEALTHY` (`rep=2.0`).
- **Benchmark CSV vs Delta (`run_benchmark.py`):** Quy mô `1×` → `10×` (`1.156.360` dòng): Delta giảm **83,85% → 97,41%** dung lượng và truy vấn nhanh hơn **1,42× – 1,48×** ở `10×` ([biểu đồ](processing/benchmark/outputs/benchmark_chart.png)).
- **Dự báo GRU (`train_gru.py`):** Trên 1.200 giờ kiểm tra, GRU giảm **31,15% MAE / 34,12% RMSE** trên `VUNG_TAU_THI_VAI` (`MAE 1,3282` vs Naive 168h `1,9292`) và giảm **29,30% MAE & RMSE** trên toàn cảng `ALL`.

## Khởi chạy nhanh (Windows PowerShell)

### 1. Mở Dashboard ngay từ snapshot có sẵn

```powershell
python -m pip install -r consumption/requirements.txt
python -m streamlit run consumption/dashboard/app.py
```

Mở `http://localhost:8501`.

### 2. Bật cụm 5 container local (1 Master – 2 Slave + Hive Metastore)

```powershell
docker network create hadoop-local
$env:HADOOP_NETWORK = "hadoop-local"
docker compose -p lakehouse-local -f infra/hadoop/compose.yml --profile master --profile slave1 --profile slave2 up -d --build
docker compose -p lakehouse-local -f infra/hive/compose.yml up -d --build

docker exec -u hadoopdinhkhuong dinhkhuong-master hdfs dfsadmin -report
docker exec -u hadoopdinhkhuong dinhkhuong-master yarn node -list
```

Web UI: HDFS `http://127.0.0.1:9870`, YARN `http://127.0.0.1:8088`, History `http://127.0.0.1:19888`.

### 3. Chạy pipeline trên cụm YARN

**Chạy trọn luồng bằng script:**

```powershell
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master bash infra/run_pipeline.sh /workspace/Dataset/context
```

**Hoặc chạy tay từng bước bằng CLI 44 lệnh ([pipeline.py](pipeline.py)):**

```powershell
# Liệt kê đủ 44 lệnh (25 bước từ raw / 20 bước từ Bronze đến Consumption)
python -m pipeline --list
```

### 4. Kiểm chứng ACID, đối soát, Benchmark & dự báo GRU

```powershell
# Kiểm chứng Spark/HMS, đối soát Silver và Benchmark trên YARN
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/infra/spark/smoke_test.py
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/validation/reconcile_silver.py
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/silver_to_gold/verify_gold.py --silver-version 0
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/benchmark/run_benchmark.py --scales 1 2 5 10
python processing/benchmark/plot_benchmark.py

# Kiểm chứng 4 tính chất ACID (cần batch điều chỉnh 2026-12-20 trong ingestion/staging/)
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/bronze_to_silver/verify_acid.py --adjust-batch 20261223T221422_b41a2602

# Huấn luyện dự báo GRU (25 epochs)
python -m consumption.forecasting.train_gru --series-id VUNG_TAU_THI_VAI --epochs 25
python -m consumption.forecasting.train_gru --series-id ALL --epochs 25
```
