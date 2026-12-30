# Lakehouse lịch tàu Cảng vụ Hàng hải TP.HCM

**[Bản mở rộng 507 ngày và hướng dẫn chạy](docs/CONTEXT.md)** bổ sung 48.672 bản ghi thời tiết từ Open-Meteo / ECMWF và 100 thông báo hàng hải. Tab 5 hỗ trợ tra cứu và tải dữ liệu theo giờ. Tab 4 so sánh GRU gốc với GRU có thêm hai nguồn. Các số liệu kiểm chứng bên dưới mô tả hệ thống lịch tàu ban đầu.

Đồ án học phần **Xử lý Dữ liệu lớn (HKI 2026–2027)** xây dựng hoàn chỉnh **kiến trúc Data Lakehouse 5 lớp** trên cụm **Hadoop HDFS + YARN + Apache Spark 3.5.10 + Delta Lake 3.3.0 + Hive Metastore (PostgreSQL)** để phân tích lịch điều động tàu thuyền và dự báo lưu lượng theo giờ, tuyến luồng.

> **Tài liệu chính của dự án:**
> - [Bắt đầu và bàn giao cho người tiếp quản](docs/README.md)
> - [Đặc tả kỹ thuật hệ thống đầy đủ (kiến trúc, lược đồ, kết quả kiểm chứng & hướng dẫn giải thích code)](docs/SPECIFICATION.md)
> - [Hướng dẫn vận hành & bàn giao cho nhóm](infra/HANDOFF.md)
> - [Hướng dẫn triển khai cụm Docker Dual-Mode (1 máy local & 3 máy qua Tailscale)](infra/hadoop/README.md)
> - [Kế hoạch thực hiện từng ngày cho 3 thành viên](docs/reports/tasks/lakehouse-team-plan/daily-plan.md)

---

## Thành viên thực hiện

| MSSV | Họ và tên | Nút cụm | Phạm vi chính |
| :---: | :--- | :--- | :--- |
| `23110035` | **Trần Đình Khương** | `dinhkhuong-master` | Hạ tầng Docker/Hadoop/Spark/HMS, nạp Bronze, Benchmark `1×`–`10×` |
| `23110052` | **Bùi Trần Tấn Phát** | `tanphat-slave2` | Bronze → Silver (Delta Lake), 4 kiểm chứng ACID, Audit & đối soát |
| `23110060` | **Trần Huỳnh Xuân Thanh** | `xuanthanh-slave1` | Silver → Gold (12.168h), Serving Client, Dashboard Streamlit, dự báo GRU |

---

## Dữ liệu dùng chung

Thư mục [Dataset/](Dataset/) chứa **115.636 mục kế hoạch trong 507 ngày**, từ `2025-08-01` đến `2026-12-20`, thu thập từ [Cảng vụ Hàng hải TP.HCM](https://cangvuhanghaitphcm.gov.vn/index.aspx?page=shipschedule&cat=3146) (đợt chuẩn [20261222T212424_4fff9eb8](ingestion/staging/20261222T212424_4fff9eb8/)).

| Hoạt động | Tệp CSV | Số dòng | Cột giờ nguồn | Giờ cao điểm |
| --- | --- | ---: | --- | --- |
| Tàu đến (`ARRIVAL`) | [tau_den.csv](Dataset/tau_den.csv) | 44.829 | `Dự kiến đến VT` | `10:00–10:59` (3.160 lượt) |
| Tàu rời (`DEPARTURE`) | [tau_roi.csv](Dataset/tau_roi.csv) | 44.536 | `Dự kiến rời SG` | `13:00–13:59` (2.854 lượt) |
| Tàu di chuyển (`SHIFTING`) | [tau_di_chuyen.csv](Dataset/tau_di_chuyen.csv) | 26.271 | `Giờ dời` | `10:00–10:59` (1.719 lượt) |
| **Tổng cộng** | **3 tệp CSV** | **115.636** | — | **507 ngày / 17 tháng** |

---

## Kiến trúc 5 lớp Lakehouse đã triển khai

| Lớp | Thư mục | Triển khai thực tế |
| --- | --- | --- |
| **1. Ingestion** | [ingestion/](ingestion/) | Crawler + validator Python (`requests`, `lxml`), hỗ trợ `--resume` và nạp HDFS Bronze kèm `_manifest.json`, `_audit.jsonl` |
| **2. Storage** | [storage/](storage/), [infra/hadoop/](infra/hadoop/) | Hadoop HDFS 3.4.3 (`rep=2`, 1 Master – 2 Slave) lưu 3 tầng Medallion Bronze (CSV) → Silver (Delta) → Gold (Delta) |
| **3. Processing** | [processing/](processing/) | Apache Spark 3.5.10 on YARN: chuẩn hóa Bronze→Silver (`bronze_to_silver/`), tổng hợp Silver→Gold 12.168h (`silver_to_gold/`), đối soát (`validation/`), Benchmark `1×`–`10×` (`benchmark/`) |
| **4. Metadata, Catalog & Governance** | [governance/](governance/), [infra/hive/](infra/hive/) | Hive Metastore 3.1.3 + PostgreSQL 15 đăng ký 8 bảng (`ship_lakehouse.*`), JSON schemas, Delta `_delta_log`, kiểm toán `ingestion_audit` |
| **5. Consumption** | [consumption/](consumption/) | Serving Snapshot Parquet (`serving_client.py`), Dashboard Streamlit 4 tab (`dashboard/app.py`), dự báo GRU PyTorch & cảnh báo `P90/P95` (`forecasting/train_gru.py`) |

---

## Tóm tắt kết quả đã kiểm chứng

- **ACID & Governance (`verify_acid.py` — ALL PASS):** Idempotency (`115.636 → 115.636`, `rows_inserted=0`), `MERGE INTO` ngày `2026-12-20` cập nhật đúng **5 bản ghi thay đổi thật** mà 19 ngày còn lại nguyên vẹn 100%, Schema Enforcement chặn sai kiểu và thừa cột, Time Travel đối chiếu `VERSION AS OF 0` vs `2`.
- **Đối soát (`reconcile_silver.py` — PASS):** Khớp 100% 115.636 dòng, tổng trọng tải **1.812.392.121 tấn DWT**, 17 phân vùng tháng, 13 tuyến luồng, HDFS `HEALTHY` (`rep=2.0`).
- **Benchmark CSV vs Delta (`run_benchmark.py`):** Quy mô `1×` → `10×` (**1.156.360 dòng**): Delta tiết kiệm **83,85% → 97,41%** dung lượng lưu trữ và truy vấn nhanh hơn **1,42× – 1,48×** ở quy mô `10×` ([biểu đồ Benchmark](processing/benchmark/outputs/benchmark_chart.png)).
- **Dự báo GRU (`train_gru.py`):** Trên tập Test 1.200 giờ liên tiếp, GRU giảm **31,15% MAE / 34,12% RMSE** trên tuyến `VUNG_TAU_THI_VAI` (`MAE 1,3282` vs Naive 168h `1,9292`) và giảm **29,30% MAE & RMSE** trên toàn hệ thống `ALL`.

---

## Khởi chạy nhanh

```powershell
# 1. Lấy mã nguồn
git clone https://github.com/FlynnBui399/Big-Data-Processing-Subject.git
cd Big-Data-Processing-Subject

# 2. Bật cụm 5 container local (Hadoop + Spark + Delta + Hive Metastore)
docker network create hadoop-local
$env:HADOOP_NETWORK="hadoop-local"
docker compose -p lakehouse-local -f infra/hadoop/compose.yml --profile master --profile slave1 --profile slave2 up -d --build
docker compose -p lakehouse-local -f infra/hive/compose.yml up -d --build

# 3. Xem Dashboard Streamlit ngay từ Serving Snapshot có sẵn
pip install -r consumption/requirements.txt
python -m streamlit run consumption/dashboard/app.py
```

Xem các lệnh chạy lại từng tầng và cách chọn phiên bản Silver trong [hướng dẫn vận hành](docs/RUNBOOK.md), hoặc [hướng dẫn tự chạy tay 25 bước từ raw đến Consumption (44 lệnh CLI)](docs/reports/tasks/manual-bronze-to-serving/README.md).
