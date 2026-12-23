# Đặc tả kỹ thuật hệ thống Data Lakehouse lịch tàu Cảng vụ Hàng hải TP.HCM

> **Học phần:** Xử lý Dữ liệu lớn (HKI 2026–2027) · **Giảng viên:** ThS. Lê Thị Minh Châu  
> **Đề tài:** Thiết kế và triển khai kiến trúc Data Lakehouse phân tích lịch tàu và hỗ trợ dự báo lưu lượng, nguy cơ tắc nghẽn theo giờ và tuyến luồng  
> **Trạng thái:** Đã triển khai và kiểm chứng đầy đủ 5 lớp Lakehouse (`LH-01` → `LH-06`) trên cụm Hadoop + YARN + Spark + Delta Lake + Hive Metastore

---

## 1. Tổng quan đề tài và phân công nhóm

### 1.1. Mục tiêu và phạm vi

Hệ thống giải quyết bài toán tiếp nhận, lưu trữ phân tán, chuẩn hóa, quản trị phiên bản và khai thác dữ liệu **kế hoạch điều động tàu thuyền** công bố hằng ngày trên cổng thông tin [Cảng vụ Hàng hải TP.HCM](https://cangvuhanghaitphcm.gov.vn/index.aspx?page=shipschedule&cat=3146).

- **Trọng tâm kỹ thuật:** **85% hạ tầng & kỹ thuật Big Data Lakehouse** (HDFS, YARN, Spark, Delta Lake ACID, Hive Metastore, đối soát và Benchmark quy mô lớn) + **15% tầng Consumption** (Dashboard BI cơ bản & dự báo chuỗi thời gian GRU cơ bản từ bảng Gold).
- **Nguyên tắc thiết kế mã nguồn:** Tách rõ từng lớp, giữ mã nguồn ngắn gọn, tường minh, dễ đọc và dễ giải thích trực tiếp khi bảo vệ đồ án.

### 1.2. Phân công thành viên và nút cụm

| STT | MSSV | Họ và tên | Nút cụm | Phạm vi phụ trách chính |
| :---: | :---: | :--- | :--- | :--- |
| 1 | `23110035` | **Trần Đình Khương** | `dinhkhuong-master` (Master) | Hạ tầng Docker Dual-Mode, Hadoop HDFS/YARN, Spark on YARN, Delta Lake, Hive Metastore (PostgreSQL), nạp Bronze, Benchmark CSV vs Delta (`1×`–`10×`) |
| 2 | `23110052` | **Bùi Trần Tấn Phát** | `tanphat-slave2` (Slave 2) | Lược đồ Silver (30 cột) & danh mục 13 tuyến luồng, luồng Bronze → Silver, bảng Audit, 4 kiểm chứng ACID (Idempotency, `MERGE INTO`, Schema Enforcement, Time Travel), đối soát tự động |
| 3 | `23110060` | **Trần Huỳnh Xuân Thanh** | `xuanthanh-slave1` (Slave 1) | Luồng Silver → Gold (3 bảng Delta, chuỗi thời gian kín 12.168 giờ), xuất Serving Snapshot, Dashboard Streamlit 4 tab, mô hình dự báo GRU (PyTorch) & ngưỡng cảnh báo |

---

## 2. Kiến trúc Data Lakehouse 5 lớp và luồng dữ liệu

### 2.1. Sơ đồ kiến trúc tổng thể

```mermaid
flowchart LR
    SRC["Cổng Cảng vụ Hàng hải TP.HCM<br/>3 nhóm lịch: Đến · Rời · Di chuyển"]

    subgraph L1["1. Ingestion Layer"]
        ING["Python Crawler & Validator<br/>ingestion/ (requests + lxml)<br/>Sinh batch_id, _manifest.json, _audit.jsonl"]
    end

    subgraph L2["2. Storage Layer (HDFS rep=2 · Delta Lake 3.3.0)"]
        BRZ["Tầng Bronze (CSV gốc)<br/>/lakehouse/bronze/ship_schedule/<batch_id>/"]
        SLV["Tầng Silver (Delta · partition year_month)<br/>/lakehouse/silver/silver_ship_events<br/>/lakehouse/silver/ingestion_audit"]
        GLD["Tầng Gold (Delta)<br/>gold_traffic_hourly_route<br/>gold_ship_details<br/>gold_hourly_features (12.168h)"]
    end

    subgraph L3["3. Processing Layer (Spark 3.5.10 on YARN)"]
        P1["Bronze → Silver<br/>processing/bronze_to_silver/job.py<br/>Chuẩn hóa, MERGE INTO, Audit"]
        P2["Silver → Gold<br/>processing/silver_to_gold/job.py<br/>Tổng hợp BI & chuỗi 12.168h"]
        P3["Kiểm chứng & Benchmark<br/>verify_acid.py · reconcile_silver.py<br/>run_benchmark.py (1x–10x)"]
    end

    subgraph L4["4. Metadata, Catalog & Governance Layer"]
        HMS["Hive Metastore 3.1.3 + PostgreSQL 15<br/>Database: ship_lakehouse<br/>Schemas JSON · Delta _delta_log · Audit"]
    end

    subgraph L5["5. Consumption / Serving Layer"]
        SNAP["Serving Snapshot (Parquet)<br/>consumption/serving_snapshot/<br/>serving_client.py"]
        BI["Dashboard Streamlit (4 tab)<br/>consumption/dashboard/app.py"]
        AI["Dự báo GRU & Cảnh báo P90/P95<br/>consumption/forecasting/train_gru.py"]
    end

    SRC --> ING --> BRZ
    BRZ --> P1 --> SLV
    SLV --> P2 --> GLD
    SLV -.-> P3
    P1 <--> HMS
    P2 <--> HMS
    GLD --> SNAP --> BI
    SNAP --> AI
```

### 2.2. Ánh xạ 5 lớp Lakehouse sang mã nguồn và đối tượng lưu trữ

| Lớp Lakehouse | Thành phần công nghệ | Thư mục mã nguồn | Đường dẫn HDFS / Đầu ra |
| :--- | :--- | :--- | :--- |
| **1. Ingestion** | Python 3.12 (`requests`, `lxml`), CLI hỗ trợ `--resume` và `--hdfs` | `ingestion/` | `ingestion/staging/<batch_id>/` → `/lakehouse/bronze/ship_schedule/<batch_id>/` |
| **2. Storage** | Hadoop HDFS 3.4.3 (`dfs.replication=2`, block 256 MB) + Delta Lake 3.3.0 | `storage/`, `infra/hadoop/` | `/lakehouse/bronze/`, `/lakehouse/silver/`, `/lakehouse/gold/`, `/lakehouse/benchmark/` |
| **3. Processing** | Apache Spark 3.5.10 (PySpark & Spark SQL) chạy phân tán trên YARN | `processing/` | `bronze_to_silver/`, `silver_to_gold/`, `validation/`, `benchmark/` |
| **4. Metadata, Catalog & Governance** | Apache Hive Metastore 3.1.3 + PostgreSQL 15, JSON Schema, Delta Transaction Log (`_delta_log`), bảng `ingestion_audit` | `governance/`, `infra/hive/` | `thrift://hive-metastore:9083` · Database `ship_lakehouse` (8 bảng) |
| **5. Consumption** | Serving Client (Parquet snapshot), Streamlit Dashboard, PyTorch GRU (CPU) | `consumption/` | `consumption/serving_snapshot/`, `consumption/forecasting/outputs/`, `http://localhost:8501` |

---

## 3. Đặc tả hạ tầng cụm phân tán

### 3.1. Thành phần Docker (5 container)

Tất cả node Hadoop/Spark dùng chung image `ship-schedule-hadoop:3.4.3` xây từ `infra/hadoop/Dockerfile` (Ubuntu 24.04, OpenJDK 11, Hadoop 3.4.3, Python 3.12, Spark 3.5.10, `delta-spark==3.3.0`, JAR `delta-spark_2.12-3.3.0.jar` và `delta-storage-3.3.0.jar`). Tài khoản Hadoop thống nhất trên toàn cụm là **`hadoopdinhkhuong`**.

| Container | Hostname | Image | Vai trò & Dịch vụ | Cổng truy cập (Local) |
| :--- | :--- | :--- | :--- | :--- |
| `dinhkhuong-master` | `dinhkhuong-master` | `ship-schedule-hadoop:3.4.3` | NameNode, ResourceManager, JobHistoryServer, Spark Driver (`client` mode) | `9870` (HDFS UI), `8088` (YARN UI), `19888` (History), `9000` (RPC nội bộ) |
| `xuanthanh-slave1` | `xuanthanh-slave1` | `ship-schedule-hadoop:3.4.3` | DataNode, NodeManager, Spark Executor 1 | Nội bộ mạng Docker |
| `tanphat-slave2` | `tanphat-slave2` | `ship-schedule-hadoop:3.4.3` | DataNode, NodeManager, Spark Executor 2 | Nội bộ mạng Docker |
| `hms-postgres` | `hms-postgres` | `postgres:15-alpine` | CSDL PostgreSQL lưu metadata bền vững (`metastore` / `hive`) | `5432` (nội bộ) |
| `hive-metastore` | `hive-metastore` | `ship-schedule-hms:3.1.3` | Apache Hive 3.1.3 Metastore Service (`postgresql-42.7.4.jar`), khởi tạo schema idempotent | `9083` (Thrift nội bộ) |

### 3.2. Tham số tài nguyên HDFS, YARN và Spark

- **HDFS** (`infra/hadoop/config/cluster/hdfs-site.xml`):
  - `dfs.replication = 2` (khớp đúng 2 DataNode; mọi file đều đạt trạng thái `HEALTHY`, không thiếu bản sao).
  - `dfs.blocksize = 268435456` (256 MB).
  - Bật `dfs.client.use.datanode.hostname = true` và `dfs.datanode.use.datanode.hostname = true` để giao tiếp ổn định trong Docker/Overlay.
- **YARN** (`infra/hadoop/config/common/yarn-site.xml`):
  - Mỗi Slave cung cấp `yarn.nodemanager.resource.memory-mb = 4096` (4 GB) và `cpu-vcores = 2` → tổng cụm Worker = **8 GB RAM / 4 vCores**.
  - Cấp phát container từ `512 MB` đến `4096 MB`; tắt `vmem-check` và `pmem-check` để tránh lỗi giết container Java trong Docker.
- **Spark on YARN + Delta + HMS** (`infra/spark/spark-defaults.conf`):
  - `spark.master = yarn`, `spark.submit.deployMode = client`, `spark.yarn.jars = local:/opt/spark/jars/*`.
  - `spark.driver.memory = 1536m`; `spark.executor.instances = 2`; `spark.executor.cores = 1`; `spark.executor.memory = 1536m`; `spark.executor.memoryOverhead = 512m`; `spark.yarn.am.memory = 512m` (`+256m` overhead). Tổng tài nguyên YARN sử dụng khi chạy job ≈ `4,8 GB / 8 GB`, vừa khít 2 Slave không gây treo tài nguyên.
  - `spark.sql.shuffle.partitions = 8`, `spark.sql.session.timeZone = Asia/Ho_Chi_Minh`.
  - Kích hoạt `DeltaSparkSessionExtension`, `DeltaCatalog`, `spark.sql.catalogImplementation = hive`, `hive.metastore.uris = thrift://hive-metastore:9083`.

### 3.3. Chế độ triển khai kép (Dual-Mode)

Cấu hình `infra/hadoop/compose.yml` và `infra/hive/compose.yml` đọc biến môi trường `HADOOP_NETWORK` (mặc định `hadoop-multi`) để chuyển đổi không cần sửa code:

1. **Chế độ phát triển trên 1 máy (`lakehouse-local`):** Mạng bridge `hadoop-local`, chạy cả 5 container trên 1 máy tính cá nhân.
2. **Chế độ cụm 3 máy vật lý qua Tailscale (`lakehouse-cluster`):** Mạng Docker Swarm overlay `hadoop-multi`, mỗi thành viên chạy đúng `--profile` nút của mình (`master`, `slave1`, `slave2`) trên 3 laptop kết nối VPN Tailscale (xem hướng dẫn chi tiết tại [infra/hadoop/README.md](../infra/hadoop/README.md)).

---

## 4. Đặc tả dữ liệu và lược đồ 3 tầng Medallion

### 4.1. Khảo sát dữ liệu nguồn và tầng Bronze

Dữ liệu nguồn được thu thập bằng `ingestion/` thành 2 đợt lưu trên HDFS tại `/lakehouse/bronze/ship_schedule/`:

1. **Đợt chuẩn 507 ngày (`20261222T212424_4fff9eb8`):** Khoảng ngày `2025-08-01` → `2026-12-20`, tổng dung lượng 3 file CSV = **20,80 MB** (tổng thư mục gồm `_audit.jsonl`, `_manifest.json` ≈ 28 MB; có replication=2 ≈ 56 MB).

| Nhóm hoạt động | Tệp CSV | Số dòng thực tế | Cột mốc giờ nguồn | Giờ cao điểm thực tế |
| :--- | :--- | ---: | :--- | :--- |
| Tàu đến (`ARRIVAL`) | `tau_den.csv` | **44.829** | `Dự kiến đến VT` | `10:00–10:59` (3.160 lượt) |
| Tàu rời (`DEPARTURE`) | `tau_roi.csv` | **44.536** | `Dự kiến rời SG` | `13:00–13:59` (2.854 lượt) |
| Tàu di chuyển (`SHIFTING`) | `tau_di_chuyen.csv` | **26.271** | `Giờ dời` | `10:00–10:59` (1.719 lượt) |
| **Tổng cộng** | **3 tệp CSV** | **115.636** | — | **507 ngày / 17 tháng** |

> *Ghi chú đối chiếu Proposal:* Mốc khảo sát lúc lập Proposal là `115.546` dòng; 2 lần thu thập độc lập ngày 22/12/2026 đều cho ổn định **115.636 dòng** (+90 dòng do dữ liệu lịch cuối năm được cổng cập nhật thêm). Toàn bộ đối soát của hệ thống lấy mốc chuẩn thực tế **115.636 dòng**.

2. **Đợt điều chỉnh thực tế ngày `2026-12-20` (`20261223T221422_b41a2602`):** Thu thập lại riêng ngày `2026-12-20` (tổng **206 dòng**: 88 đến, 65 rời, 53 di chuyển) dùng để kiểm chứng nghiệp vụ cập nhật `MERGE INTO` trên dữ liệu thật.

**Các đặc thù dữ liệu thô phát hiện qua khảo sát và xử lý tại tầng Silver:**
- **51.456 dòng** có tiền tố `* ` ở đầu tên tàu → tách cờ `is_marked_star = true` và làm sạch `vessel_name`.
- **35.876 dòng** có hô hiệu trống (`35.828`) hoặc chuỗi giả như `KHONG`/`NIL` (`48`) → chuẩn hóa về `NULL`.
- **188 dòng** thiếu trọng tải `DWT` → giữ `NULL` (không điền bừa bằng 0 ở Silver; khi tính tổng ở Gold dùng `COALESCE(dwt, 0.0)`).
- **7.256 dòng** thiếu `Thời gian rời VT` (cột chỉ xuất hiện ở bảng `tau_den`).
- Cột `Loại hàng hóa` chứa lẫn tên hàng và khối lượng (ví dụ `XANG MOGAS 95 6884`) → tách bằng regex số ở cuối chuỗi thành `cargo_type` (viết hoa, không dấu) và `cargo_quantity` (`DOUBLE`).
- Cột `Tàu lai` có nhiều tàu ngăn cách bằng dấu phẩy → tách thành mảng `ARRAY<STRING>` (`tug_boats`) và đếm `tug_count`.
- **13 tuyến luồng** không đồng nhất dấu tiếng Việt hoặc để trống (14.644 dòng trống) → ánh xạ qua `governance/schemas/route_mapping.json` thành `route_id` (ASCII) và `route_name` (tiếng Việt có dấu thống nhất, gồm `UNKNOWN`).
- **13 dòng trùng lặp hoàn toàn** (cùng ngày, bảng, thông tin tàu, chỉ khác `STT`) → giữ nguyên để khớp tổng nguồn nhưng gắn cờ `is_exact_duplicate = true`.

### 4.2. Lược đồ tầng Silver

#### Bảng 1: `ship_lakehouse.silver_ship_events` (30 cột · Delta Lake · Phân vùng `year_month`)

- **Đường dẫn HDFS:** `hdfs://dinhkhuong-master:9000/lakehouse/silver/silver_ship_events`
- **Khóa nghiệp vụ (`event_key`):** `SHA-256(schedule_date | activity_type | COALESCE(call_sign, vessel_name) | event_ts | route_id | ROUND(dwt, 1) | ROUND(length_m, 2) | _occ_idx)` (với `_occ_idx` là số thứ tự xuất hiện theo `source_stt` để chống va chạm 170 dòng thiếu hô hiệu). Cố tình **không đưa `agent`, `anchorage_to`, `leave_vt_ts`** vào khóa để `MERGE INTO` nhận diện đúng phép `UPDATE` khi Cảng vụ điều chỉnh đại lý, vị trí neo đậu hoặc giờ rời.

| STT | Tên cột | Kiểu dữ liệu | Nullable | Mô tả chuẩn hóa |
| :---: | :--- | :--- | :---: | :--- |
| 1 | `event_key` | `STRING` | Không | Khóa nghiệp vụ SHA-256 dùng cho `MERGE INTO` |
| 2 | `activity_type` | `STRING` | Không | `ARRIVAL` \| `DEPARTURE` \| `SHIFTING` |
| 3 | `schedule_date` | `DATE` | Không | Ngày lịch (`YYYY-MM-DD`) |
| 4 | `event_ts` | `TIMESTAMP` | Không | Mốc giờ hoạt động chuẩn theo `Asia/Ho_Chi_Minh` |
| 5 | `year_month` | `STRING` | Không | Cột phân vùng `yyyy-MM` (17 tháng: `2025-08` → `2026-12`) |
| 6 | `leave_vt_ts` | `TIMESTAMP` | Có | Thời gian rời VT (chỉ có ở `ARRIVAL`) |
| 7 | `vessel_name` | `STRING` | Không | Tên tàu chuẩn hóa (bỏ `* ` đầu dòng, viết hoa) |
| 8 | `vessel_name_raw` | `STRING` | Không | Tên tàu nguyên gốc trong CSV |
| 9 | `is_marked_star` | `BOOLEAN` | Không | `true` nếu tên tàu gốc bắt đầu bằng `*` |
| 10 | `nationality` | `STRING` | Có | Quốc tịch chuẩn hóa viết hoa |
| 11 | `call_sign` | `STRING` | Có | Hô hiệu chuẩn hóa (rỗng/`KHONG`/`NIL` → `NULL`) |
| 12 | `dwt` | `DOUBLE` | Có | Trọng tải toàn phần (tấn) |
| 13 | `length_m` | `DOUBLE` | Có | Chiều dài tàu (m) |
| 14 | `draft_m` | `DOUBLE` | Có | Mớn nước (m) |
| 15 | `cargo_raw` | `STRING` | Có | Chuỗi loại hàng hóa nguyên gốc |
| 16 | `cargo_type` | `STRING` | Có | Tên loại hàng chuẩn hóa không dấu viết hoa |
| 17 | `cargo_quantity` | `DOUBLE` | Có | Khối lượng tách từ số ở cuối chuỗi hàng hóa |
| 18 | `cargo_unit` | `STRING` | Có | Đơn vị hàng hóa (`NULL` nếu nguồn không ghi) |
| 19 | `anchorage_from` | `STRING` | Có | Vị trí neo đậu đi (`DEPARTURE`, `SHIFTING`) |
| 20 | `anchorage_to` | `STRING` | Có | Vị trí neo đậu đến (`ARRIVAL`, `SHIFTING`) |
| 21 | `tug_boats` | `ARRAY<STRING>` | Không | Danh sách tàu lai đã tách theo dấu phẩy |
| 22 | `tug_count` | `INT` | Không | Số lượng tàu lai (`size(tug_boats)`) |
| 23 | `agent` | `STRING` | Có | Đại lý tàu |
| 24 | `route_raw` | `STRING` | Có | Tuyến luồng gốc trong CSV |
| 25 | `route_id` | `STRING` | Không | Mã tuyến ASCII chuẩn hóa (13 giá trị trong `route_mapping.json`) |
| 26 | `route_name` | `STRING` | Không | Tên tuyến tiếng Việt hiển thị đồng nhất |
| 27 | `source_stt` | `INT` | Không | Số thứ tự `STT` gốc theo ngày và bảng |
| 28 | `is_exact_duplicate` | `BOOLEAN` | Không | `true` nếu trùng mọi cột nguồn trừ `STT` trong cùng ngày/bảng |
| 29 | `batch_id` | `STRING` | Không | Mã đợt nạp Bronze |
| 30 | `ingest_ts` | `TIMESTAMP` | Không | Thời điểm thu thập của đợt nạp |

#### Bảng 2: `ship_lakehouse.ingestion_audit` (18 cột · Delta Lake · Phân vùng `batch_id`)

Lưu nhật ký kiểm toán mỗi lần chạy pipeline (`run_id`, `batch_id`, `run_ts`, `operation_type` ∈ `{INIT_LOAD, REPLAY_IDEMPOTENT, MERGE_UPDATE}`, khoảng ngày, `bronze_rows`, `silver_rows_after`, `rows_inserted`, `rows_updated`, `rows_deleted`, 4 chỉ số chất lượng dữ liệu, `silver_delta_version`, `yarn_application_id`, `status`).

### 4.3. Lược đồ tầng Gold (3 bảng phục vụ BI và AI)

Tất cả bảng Gold được dựng từ phiên bản Silver đã ghim (`VERSION AS OF 2`), lưu định dạng Delta trên `/lakehouse/gold/` và đăng ký qua `governance/catalog/gold_ddl.sql`:

1. **`ship_lakehouse.gold_traffic_hourly_route` (14 cột, phân vùng `year_month`):** Tổng hợp theo `(hour_ts, schedule_date, year_month, weekday, weekday_label, hour_of_day, route_id, route_name, activity_type)` với các chỉ số `event_count`, `total_dwt`, `avg_dwt`, `total_tug_count`, `source_silver_version`.
2. **`ship_lakehouse.gold_ship_details` (22 cột, phân vùng `year_month`):** Bảng tra cứu chi tiết từng con tàu theo khung giờ và tuyến (`event_key`, `hour_ts`, `activity_type`, `route_id/name`, `vessel_name`, `call_sign`, `nationality`, `dwt`, `length_m`, `draft_m`, `cargo_type/quantity`, `anchorage_from/to`, `tug_count`, `agent`, `batch_id`, `source_silver_version`).
3. **`ship_lakehouse.gold_hourly_features` (19 cột):** Bảng chuỗi thời gian đều theo giờ cho 5 chuỗi (`ALL`, `VUNG_TAU_THI_VAI`, `SOAI_RAP`, `SAI_GON_VUNG_TAU`, `SONG_DINH`):
   - **Lưới giờ kín hoàn toàn:** Đúng **12.168 mốc giờ/chuỗi** từ `2025-08-01 00:00` đến `2026-12-20 23:00` (507 ngày × 24 giờ). Các giờ không có tàu được tự động điền `event_count = 0`, `total_dwt = 0.0` (điền 36 giờ rỗng cho `ALL` và 2.177 giờ rỗng cho `VUNG_TAU_THI_VAI`).
   - **6 đặc trưng quá khứ chống rò rỉ dữ liệu (zero leakage):** `lag_1h`, `lag_24h`, `lag_168h` (dùng làm baseline Naive Seasonal 1 tuần trước), `rolling_mean_3h`, `rolling_mean_24h`, `rolling_std_24h` đều tính bằng cửa sổ quá khứ nghiêm ngặt (`ROWS BETWEEN -k PRECEDING AND -1 PRECEDING`).

Sau khi ghi 3 bảng Gold, job xuất thêm bản gọn Parquet sang `consumption/serving_snapshot/` (~11,4 MB) kèm `_serving_meta.json` (ghim rõ `silver_version = 2`, `gold_versions = 0`, `yarn_application_id`) để Dashboard và mô hình GRU chạy mượt trên máy client mà không cần mở Spark mỗi lần bấm lọc.

### 4.4. Danh mục bảng đăng ký trên Hive Metastore (`ship_lakehouse`)

Tổng cộng **8 bảng** được đăng ký bền vững trong PostgreSQL Hive Metastore (dùng chuẩn External Table để tương thích sạch với Delta 3.3.0 + Spark 3.5.10):
- Bronze (3 bảng CSV ngoài): `bronze_tau_den`, `bronze_tau_roi`, `bronze_tau_di_chuyen`
- Silver & Governance (2 bảng Delta): `silver_ship_events`, `ingestion_audit`
- Gold (3 bảng Delta): `gold_traffic_hourly_route`, `gold_ship_details`, `gold_hourly_features`

---

## 5. Kết quả kiểm chứng ACID, đối soát và Benchmark hiệu năng

### 5.1. Kiểm chứng 4 tính chất ACID của Delta Lake (`verify_acid.py`)

Tất cả 4 kịch bản đã chạy trực tiếp trên cụm YARN và đạt **ALL PASS**:

| STT | Tính chất ACID / Governance | Kịch bản kiểm chứng | Kết quả thực tế |
| :---: | :--- | :--- | :--- |
| 1 | **Idempotency** | Chạy lại đúng đợt `20261222T212424_4fff9eb8` lần 2 lên Silver (`v0` → `v1`) | Tổng dòng giữ nguyên **115.636 → 115.636**, `rows_inserted = 0`, không phát sinh bản ghi trùng |
| 2 | **`MERGE INTO` (Upsert)** | Trộn đợt cập nhật thật ngày `2026-12-20` (`20261223T221422_b41a2602`, 206 dòng) vào Silver (`v1` → `v2`) + kiểm tra sandbox `INSERT`/`DELETE` | Cập nhật chính xác **5 bản ghi có thay đổi thật** (`ARRIVAL` STT `1, 2, 15, 72` và `SHIFTING` STT `27`); toàn bộ 19 ngày còn lại của tháng `2026-12` khớp **100%** số dòng, tổng DWT và checksum |
| 3 | **Schema Enforcement** | Thử ghi dữ liệu sai kiểu (`dwt = "KHONG_PHAI_SO"`) và thử ghi thừa cột không có trong lược đồ | Delta chặn cả 2 thao tác bằng `AnalysisException`; phiên bản bảng giữ nguyên tại `v2`, dữ liệu không bị hỏng |
| 4 | **Time Travel** | Truy vấn so sánh `VERSION AS OF 0` (trước cập nhật 20/12) và `VERSION AS OF 2` (sau cập nhật 20/12) | Phục hồi nguyên vẹn trạng thái lịch sử 5 bản ghi trước và sau khi Cảng vụ điều chỉnh giờ |

### 5.2. Đối soát tự động toàn vẹn dữ liệu (`reconcile_silver.py`)

- Tổng bản ghi Silver khớp tuyệt đối 3 file CSV Bronze: **115.636 dòng** (`ARRIVAL`: 44.829 · `DEPARTURE`: 44.536 · `SHIFTING`: 26.271).
- Tổng trọng tải toàn tập: **1.812.392.121,00 tấn DWT**; đủ **17 phân vùng tháng**, **13 tuyến luồng**.
- Kiểm tra toàn vẹn HDFS (`hdfs fsck /lakehouse`): **HEALTHY**, hệ số sao chép trung bình **2.0**.

### 5.3. Benchmark lưu trữ và truy vấn: CSV thô vs Delta Lake (`run_benchmark.py`)

Chạy trên YARN (`application_1798043468449_0006`) trong thư mục cô lập `/lakehouse/benchmark/` (không ảnh hưởng bảng Silver thật). Phương pháp đo: **1 lượt warm-up + 3 lượt đo lấy trung vị**, xóa cache trước mỗi lượt (`spark.catalog.clearCache()`), khẳng định kết quả truy vấn CSV và Delta bằng nhau tuyệt đối (`outputs_equal = true`) trên 2 truy vấn:
- **Q1:** Lọc 3 tháng (`2026-08`..`2026-10`), gom nhóm theo `(hour_of_day, route_id)` tính số lượt & tổng DWT (589 nhóm).
- **Q2:** Lọc 1 tháng (`2026-12`), xếp hạng tuyến luồng theo lượt tàu & tổng DWT (10 nhóm).

| Quy mô | Số dòng | CSV (MB) | Delta (MB) | Tiết kiệm dung lượng | Q1 CSV vs Delta (giây) | Tăng tốc Q1 | Q2 CSV vs Delta (giây) | Tăng tốc Q2 |
| :---: | ---: | ---: | ---: | :---: | :---: | :---: | :---: | :---: |
| `1×` | 115.636 | 11,34 | 1,83 | **83,85%** | 0,78 vs 1,16 | 0,67× | 0,74 vs 1,01 | 0,73× |
| `2×` | 231.272 | 22,68 | 2,82 | **87,57%** | 0,75 vs 0,94 | 0,80× | 0,58 vs 0,89 | 0,65× |
| `5×` | 578.180 | 56,70 | 4,32 | **92,39%** | 0,88 vs 1,05 | 0,84× | 1,00 vs 0,87 | **1,14×** |
| `10×` | 1.156.360 | 113,51 | 2,94 | **97,41%** | 1,36 vs 0,92 | **1,48×** | 1,24 vs 0,87 | **1,42×** |

> **Phân tích kết quả:** Lưu trữ cột Parquet + nén Snappy của Delta Lake giảm **83,85% → 97,41%** dung lượng đĩa ngay từ quy mô 1×. Về tốc độ truy vấn, ở quy mô nhỏ (`1×`–`2×`, file vài chục MB), CSV hơi nhanh hơn do Delta tốn chi phí cố định đọc `_delta_log`; nhưng khi dữ liệu lớn dần (`5×`–`10×`, vượt 1,15 triệu dòng), cơ chế **partition pruning** (chỉ đọc đúng 1–3 phân vùng tháng thay vì quét toàn bộ file) và **column pruning** (chỉ đọc cột cần thiết) giúp Delta vượt lên nhanh hơn **1,42× – 1,48×** với thời gian phản hồi gần như đi ngang (~0,9 giây). Biểu đồ trực quan lưu tại [processing/benchmark/outputs/benchmark_chart.png](../processing/benchmark/outputs/benchmark_chart.png).

---

## 6. Đặc tả tầng Consumption (Dashboard BI và dự báo GRU)

### 6.1. Dashboard Streamlit (`consumption/dashboard/app.py`)

Đọc dữ liệu từ `consumption/serving_snapshot/` qua `consumption/serving_client.py` (tự động quy đổi timestamp Parquet về `Asia/Ho_Chi_Minh`), gồm **4 tab chức năng**:
1. **Tổng quan & Giám sát nạp:** Các thẻ KPI (tổng lượt tàu, tổng DWT, phiên bản Silver/Gold, số đợt nạp), biểu đồ xu hướng lưu lượng theo ngày/tháng và bảng nhật ký `ingestion_audit`.
2. **Giờ cao điểm & Heatmap:** Biểu đồ nhiệt `Thứ × Giờ trong ngày` lọc theo tuyến luồng và loại hoạt động; làm nổi bật khung giờ cao điểm (`10h` cho Tàu đến/Di chuyển, `13h` cho Tàu rời).
3. **Xếp hạng tuyến & Tra cứu tàu:** Xếp hạng tuyến theo số lượt và tổng trọng tải DWT; bộ lọc ngày/giờ/tuyến trả về bảng chi tiết từng con tàu từ `gold_ship_details`.
4. **Dự báo lưu lượng & Cảnh báo tắc nghẽn:** Hiển thị đường thực tế vs dự báo GRU, so sánh sai số với Naive Seasonal 168h, và bảng liệt kê các giờ vượt ngưỡng cảnh báo `P90` / nguy cơ cao `P95`.

### 6.2. Mô hình dự báo chuỗi thời gian GRU (`consumption/forecasting/train_gru.py`)

- **Dữ liệu vào:** Bảng `gold_hourly_features` cố định tại `silver_version = 2`, `gold_version = 0` (12.168 mốc giờ). Bỏ 168 giờ đầu (warm-up cho `lag_168h`), còn lại chia **nghiêm ngặt theo trình tự thời gian** (không xáo trộn):
  - **Train:** `2025-08-09 00:00` → `2026-08-31 23:00` (**9.312 giờ**)
  - **Validation:** `2026-09-01 00:00` → `2026-10-31 23:00` (**1.464 giờ**)
  - **Test:** `2026-11-01 00:00` → `2026-12-20 23:00` (**1.200 giờ**)
- **Kiến trúc & chống rò rỉ:** Mạng **GRU 1 tầng** (PyTorch CPU, cửa sổ nhìn lại `lookback = 24 giờ`, huấn luyện 25 epochs). Bộ chuẩn hóa (`StandardScaler`) và ngưỡng cảnh báo `P90` / `P95` được tính **hoàn toàn trên tập Train** (0% rò rỉ dữ liệu Test).
- **Kết quả định lượng trên tập Test (1.200 giờ):**

| Chuỗi đánh giá | GRU MAE | Naive 168h MAE | Cải thiện MAE | GRU RMSE | Naive 168h RMSE | Cải thiện RMSE | Ngưỡng Train (P90 / P95) | Số giờ cảnh báo Test (≥P90 / ≥P95) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`VUNG_TAU_THI_VAI`** | **1,3282** | 1,9292 | **-31,15%** | **1,7287** | 2,6241 | **-34,12%** | 3,38 / 3,66 | 71 / 28 giờ |
| **`ALL` (Toàn cảng)** | **2,7261** | 3,8558 | **-29,30%** | **3,5143** | 4,9708 | **-29,30%** | 14,01 / 15,40 | 1 / 0 giờ |

Biểu đồ dự báo lưu tại [forecast_vung_tau_thi_vai.png](../consumption/forecasting/outputs/forecast_vung_tau_thi_vai.png) và [forecast_all.png](../consumption/forecasting/outputs/forecast_all.png).

---

## 7. Bảng ánh xạ mã nguồn dự án (hướng dẫn đọc nhanh khi bảo vệ)

| Thư mục / Tệp | Vai trò |
| :--- | :--- |
| `infra/hadoop/Dockerfile`, `compose.yml`, `entrypoint.sh` | Đóng gói image chung Hadoop 3.4.3 + Spark 3.5.10 + Delta 3.3.0; chạy cụm 3 node Dual-Mode (`lakehouse-local` / `lakehouse-cluster`) |
| `infra/hadoop/config/` | Các file cấu hình `core-site.xml`, `hdfs-site.xml`, `yarn-site.xml`, `mapred-site.xml`, `workers` |
| `infra/hive/Dockerfile`, `compose.yml`, `hive-site.xml` | Dịch vụ Hive Metastore 3.1.3 + PostgreSQL 15 lưu metadata bền vững |
| `infra/spark/spark-defaults.conf`, `smoke_test.py` | Cấu hình Spark on YARN + Delta + HMS và bài kiểm thử khởi tạo cụm |
| `ingestion/crawler.py`, `validation.py`, `export.py`, `hdfs.py`, `main.py` | Thu thập 3 bảng lịch tàu, kiểm định chất lượng, xuất CSV staging và đẩy lên HDFS Bronze |
| `governance/catalog/spark_session.py`, `gold_ddl.sql` | Hàm tạo `SparkSession` dùng chung (`get_spark`) và DDL đăng ký 3 bảng Gold |
| `governance/schemas/` | Đặc tả JSON cho Silver (30 cột), bảng Audit (18 cột) và ánh xạ 13 tuyến luồng |
| `processing/bronze_to_silver/transforms.py`, `job.py` | Logic chuẩn hóa dữ liệu thô, sinh `event_key`, ghi Delta Silver phân vùng `year_month` & bảng Audit |
| `processing/bronze_to_silver/verify_acid.py`, `tests/test_transforms.py` | Unit test hàm biến đổi và kịch bản kiểm chứng đủ 4 tính chất ACID trên YARN |
| `processing/validation/reconcile_silver.py` | Đối soát tự động Silver với 3 file CSV Bronze gốc (tổng dòng, DWT, giờ cao điểm, tỷ lệ null/trùng) |
| `processing/silver_to_gold/aggregations.py`, `timeseries.py`, `job.py`, `verify_gold.py` | Tạo 3 bảng Gold, xây chuỗi thời gian kín 12.168 giờ không rò rỉ dữ liệu, xuất `serving_snapshot/` và kiểm chứng |
| `processing/benchmark/run_benchmark.py`, `plot_benchmark.py` | Benchmark CSV vs Delta ở quy mô `1×–10×` (tới 1,15M dòng) và vẽ biểu đồ báo cáo |
| `consumption/serving_client.py` | Lớp đọc `serving_snapshot/` thống nhất múi giờ `Asia/Ho_Chi_Minh` cho BI và AI |
| `consumption/forecasting/train_gru.py` | Huấn luyện GRU 1 tầng, đánh giá so với Naive Seasonal 168h, sinh bảng dự báo & biểu đồ |
| `consumption/dashboard/app.py` | Giao diện Dashboard Streamlit 4 tab trình bày trực quan cho người vận hành và giảng viên |

---

## 8. Quy trình chạy lại toàn hệ thống (Runbook)

### 8.1. Bật cụm local 5 container (Windows PowerShell)

```powershell
# 1. Tạo mạng Docker local (chạy 1 lần duy nhất)
docker network create hadoop-local

# 2. Bật cụm 3 node Hadoop/Spark + 2 container Hive Metastore/PostgreSQL
$env:HADOOP_NETWORK="hadoop-local"
docker compose -p lakehouse-local -f infra/hadoop/compose.yml --profile master --profile slave1 --profile slave2 up -d --build
docker compose -p lakehouse-local -f infra/hive/compose.yml up -d --build

# 3. Kiểm tra cụm hoạt động (2 Live DataNodes, 2 RUNNING NodeManagers)
docker exec -u hadoopdinhkhuong dinhkhuong-master hdfs dfsadmin -report
docker exec -u hadoopdinhkhuong dinhkhuong-master yarn node -list
```

*(Để triển khai trên 3 máy vật lý qua Tailscale bằng Docker Swarm overlay `hadoop-multi`, xem hướng dẫn chi tiết tại [infra/hadoop/README.md](../infra/hadoop/README.md).)*

### 8.2. Chạy tuần tự 5 lớp Lakehouse trên cụm YARN

```powershell
# Bước 1 — Nạp dữ liệu Bronze chuẩn 507 ngày + đợt cập nhật ngày 2026-12-20 lên HDFS
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master python3 -m ingestion --resume 20261222T212424_4fff9eb8 --hdfs
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master python3 -m ingestion --start 2026-12-20 --hdfs

# Bước 2 — Chạy Bronze → Silver, kiểm chứng 4 tính chất ACID và đối soát
# (Thay mã batch sau --adjust-batch bằng mã vừa sinh ở lệnh --start 2026-12-20 phía trên)
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/bronze_to_silver/job.py --batch-id 20261222T212424_4fff9eb8 --mode init
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/bronze_to_silver/verify_acid.py --adjust-batch 20261223T221422_b41a2602
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/validation/reconcile_silver.py

# Bước 3 — Chạy Silver → Gold (12.168h), kiểm chứng và xuất Serving Snapshot
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/silver_to_gold/job.py
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/silver_to_gold/verify_gold.py

# Bước 4 — Chạy Benchmark CSV vs Delta (1x–10x) và vẽ biểu đồ
docker exec -u hadoopdinhkhuong -w /workspace dinhkhuong-master spark-submit /workspace/processing/benchmark/run_benchmark.py
python processing/benchmark/plot_benchmark.py

# Bước 5 — Huấn luyện mô hình GRU và bật Dashboard Streamlit trên máy client
python consumption/forecasting/train_gru.py
python -m streamlit run consumption/dashboard/app.py
```

- **Dashboard Streamlit:** `http://localhost:8501`
- **HDFS NameNode Web UI:** `http://127.0.0.1:9870`
- **YARN ResourceManager Web UI:** `http://127.0.0.1:8088`
