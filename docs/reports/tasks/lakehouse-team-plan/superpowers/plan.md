# Kế hoạch triển khai Lakehouse lịch tàu cho ba người (Chốt hạn 27/12/2026)

> Khi dùng agent hoặc tự thực thi một mốc, đọc [đặc tả](spec.md), [lịch chi tiết từng ngày cho 3 người](../daily-plan.md) và bám đúng hợp đồng kỹ thuật dưới đây để cả 3 thành viên làm song song mà không lệch giao tiếp.

**Mục tiêu** Chạy hoàn chỉnh đường ống `Bronze → Silver → Gold → BI/GRU` và Benchmark trên cụm Docker 3 máy phân tán, hoàn thiện Báo cáo Word, bộ 3 CSV, mã nguồn và diễn tập nộp bài trước hạn **Chủ Nhật 27/12/2026**.

**Kiến trúc** Nạp các đợt CSV vào HDFS Bronze (append-only, `replication = 2`). Apache Spark on YARN đọc Bronze, ghi Delta Lake Silver/Gold và đăng ký metadata qua Hive Metastore bền vững. Lớp Consumption (Streamlit + GRU cơ bản) đọc từ phiên bản Delta Gold cố định.

**Công nghệ** Hadoop 3.4.3, Java 11, Ubuntu 24.04, Docker Swarm + Compose (mạng overlay `hadoop-multi`), Apache Spark 3.5.3 (Scala 2.12), Delta Lake 3.3.0, Hive Metastore (kèm PostgreSQL metadata), Streamlit, Plotly và GRU cơ bản (PyTorch/Keras).

**Đặc tả** [Phạm vi, số liệu thực tế và yêu cầu nghiệm thu A–H](spec.md) · **Lịch theo từng buổi** [daily-plan.md](../daily-plan.md)

---

## 1. Quy ước chung & Nhánh Git

- **Mốc xuất phát**: Nhánh `feature/hadoop-docker`, commit `ea42d1a`.
- **Chiến lược nhánh Git**:
  - `feature/cluster-bronze` (**Khương**): `infra/hadoop/`, `infra/spark/`, `infra/hive/`, `processing/benchmark/`
  - `feature/silver-delta` (**Phát**): `processing/bronze_to_silver/`, `governance/schemas/`, `governance/audit/`, `governance/catalog/` (Bronze/Silver/Audit), `processing/validation/`
  - `feature/gold-serving` (**Thanh**): `processing/silver_to_gold/`, `governance/catalog/` (Gold), `consumption/dashboard/`, `consumption/forecasting/`
  - `feature/lakehouse-integration` (**Nhánh tích hợp chung**): Merge từng nhánh khi đã qua kiểm thử; chốt commit demo vào **11:00 Thứ Bảy 26/12/2026 (Hard Code Freeze)**.
- **Múi giờ chuẩn**: Toàn bộ Spark session, chuẩn hóa timestamp và trục giờ Gold dùng `Asia/Ho_Chi_Minh` (`+07:00`).
- **Tỷ trọng đồ án**: Tập trung **~85%** cho cụm, HDFS/YARN, Spark/Delta, ACID, Hive Metastore, Gold 12.168 giờ và Benchmark; giữ **~15%** cho Dashboard Streamlit và GRU minh họa.

---

## 2. Hợp đồng kỹ thuật bắt buộc chốt trong tối 23/12/2026

Các hợp đồng dưới đây là giao diện giữa 3 thành viên. Chốt ngay tối 23/12 để Phát và Thanh code độc lập 100% trong khi Khương dựng cụm và Spark/HMS.

### 2.0. Quy ước chạy hai chế độ Docker (Dual-Mode: 1 máy dev vs 3 máy demo)

Nhóm chỉ ghép 3 máy qua Tailscale + Docker Swarm vào các mốc kiểm chứng phân tán và Demo; trong thời gian phát triển, mỗi người (đặc biệt Khương khi dựng Spark/HMS/Bronze/Benchmark) chạy đủ 3 container `dinhkhuong-master`, `xuanthanh-slave1`, `tanphat-slave2` trên **1 máy duy nhất** bằng đúng cùng bộ `compose.yml` và cấu hình Hadoop/Spark/Hive:

| Chế độ | Mạng Docker (`HADOOP_NETWORK`) | Project Name (`-p`) | Volume dữ liệu | Mục đích sử dụng |
| --- | --- | --- | --- | --- |
| **Dev 1 máy** | `hadoop-local` *(bridge cục bộ)* | `lakehouse-local` | `lakehouse-local_*` | Tự dev & test toàn bộ HDFS, YARN, Spark, Delta, HMS độc lập không cần chờ 2 máy còn lại |
| **Demo 3 máy** | `hadoop-multi` *(overlay Swarm qua Tailscale)* | `lakehouse-cluster` | `lakehouse-cluster_*` | Kiểm chứng thông mạng 3 máy (23–24/12), chạy tích hợp lấy số liệu thật & Benchmark (25/12), tổng duyệt & Demo (27/12) |

- **Bắt buộc:** Mọi dịch vụ mới thêm (`infra/hive/compose.hive.yml` cho `hms-postgres` và `hive-metastore`, hoặc client Spark) đều phải khai báo mạng ngoài `name: ${HADOOP_NETWORK:-hadoop-multi}` và không hardcode IP.
- **Chuyển đổi không mất dữ liệu & không lỗi `Incompatible clusterIDs`:** Tách cứng `-p lakehouse-local` và `-p lakehouse-cluster`. Trước khi chuyển chế độ, chạy `docker compose -p <chế-độ-cũ> ... down` (**không có `-v`**) để nhả tên container mà vẫn giữ nguyên volume của từng chế độ.

### 2.1. Cấu trúc đường dẫn HDFS và Tên bảng Hive Metastore (`ship_lakehouse`)

| Tầng | Đường dẫn HDFS (`hdfs://dinhkhuong-master:9000...`) | Tên bảng Catalog (`ship_lakehouse.*`) | Định dạng & Phân vùng | Chủ sở hữu |
| --- | --- | --- | --- | --- |
| Bronze (Raw) | `/lakehouse/bronze/ship_schedule/<batch_id>/` | `bronze_tau_den`, `bronze_tau_roi`, `bronze_tau_di_chuyen` *(external views/tables trỏ batch chuẩn)* | CSV UTF-8 BOM gốc, append-only | Khương (nạp), Phát (đăng ký) |
| Silver | `/lakehouse/silver/silver_ship_events` | `ship_lakehouse.silver_ship_events` | Delta (Parquet + Snappy), partition `year_month` (17 tháng) | Phát |
| Governance Audit | `/lakehouse/silver/ingestion_audit` | `ship_lakehouse.ingestion_audit` | Delta, partition `batch_id` | Phát |
| Gold (BI Aggregate) | `/lakehouse/gold/gold_traffic_hourly_route` | `ship_lakehouse.gold_traffic_hourly_route` | Delta, partition `year_month` | Thanh |
| Gold (BI Lookup) | `/lakehouse/gold/gold_ship_details` | `ship_lakehouse.gold_ship_details` | Delta, partition `year_month` | Thanh |
| Gold (AI Time Series) | `/lakehouse/gold/gold_hourly_features` | `ship_lakehouse.gold_hourly_features` | Delta, không cần chia nhỏ quá mức (partition theo `series_id` hoặc 1–4 file) | Thanh |
| Warehouse HMS | `/lakehouse/warehouse` | `spark.sql.warehouse.dir` | Thư mục mặc định Metastore | Khương |
| Benchmark (Tách riêng) | `/lakehouse/benchmark/{csv,delta,scale_2x,scale_5x}/` | Không đăng ký vào bảng phục vụ BI/AI | CSV & Delta phục vụ đo tải | Khương |

### 2.2. Cấu hình tài nguyên Spark on YARN an toàn cho cụm 2 Slave (4 GB RAM / 2 vCores mỗi Slave)

Theo `infra/hadoop/config/common/yarn-site.xml`, mỗi NodeManager (`xuanthanh-slave1`, `tanphat-slave2`) hiện cấp `4096 MB` RAM và `2 vCores` (`min=512MB`, `max=4096MB`). Tổng cụm YARN là **8192 MB RAM, 4 vCores**. Để tránh lỗi job treo mãi ở trạng thái `ACCEPTED` (do đòi container lớn hơn dung lượng còn lại của 1 slave), bắt buộc dùng cấu hình khởi điểm:

```properties
spark.master                     yarn
spark.submit.deployMode          client
spark.driver.memory              1536m
spark.executor.instances         2
spark.executor.cores             1
spark.executor.memory            1536m
spark.executor.memoryOverhead    512m
spark.yarn.am.memory             512m
spark.yarn.am.memoryOverhead     256m
spark.sql.shuffle.partitions     8
spark.sql.session.timeZone       Asia/Ho_Chi_Minh
spark.sql.extensions             io.delta.sql.DeltaSparkSessionExtension
spark.sql.catalog.spark_catalog  org.apache.spark.sql.delta.catalog.DeltaCatalog
spark.sql.catalogImplementation  hive
spark.hadoop.hive.metastore.uris thrift://hive-metastore:9083
spark.sql.warehouse.dir          hdfs://dinhkhuong-master:9000/lakehouse/warehouse
```

*Kiểm toán dung lượng*: AM tốn `512 + 256 → 1024 MB (1 vCore)` + Executor 1 tốn `1536 + 512 = 2048 MB (1 vCore)` = `3072 MB / 2 vCores` trên Slave 1 (≤ 4096 MB / 2 vCores); Executor 2 tốn `2048 MB (1 vCore)` trên Slave 2. Nếu máy thật còn dư RAM (ví dụ ≥ 16 GB/máy), Khương có thể tăng `yarn.nodemanager.resource.memory-mb` lên `6144` nhưng phải cập nhật đồng bộ ở cả 2 slave và ghi lại trong Chương 3.

### 2.3. Hợp đồng lược đồ Silver (`ship_lakehouse.silver_ship_events`)

Phát tạo `governance/schemas/silver_schema.json` theo đúng bảng sau để Thanh và Phát không sai tên/kiểu cột:

| STT | Tên cột Silver | Kiểu Spark SQL | Nullable | Nguồn & Quy tắc chuẩn hóa bắt buộc |
| --- | --- | --- | --- | --- |
| 1 | `event_key` | `STRING` | `false` | Khóa định danh nghiệp vụ duy nhất của 1 hoạt động trong ngày để dùng cho `MERGE INTO` (xem quy tắc chống va chạm bên dưới). |
| 2 | `activity_type` | `STRING` | `false` | 1 trong 3 giá trị cố định: `ARRIVAL` (`tau_den`), `DEPARTURE` (`tau_roi`), `SHIFTING` (`tau_di_chuyen`). |
| 3 | `schedule_date` | `DATE` | `false` | Parse từ `Ngày lịch` (`YYYY-MM-DD`). |
| 4 | `event_ts` | `TIMESTAMP` | `false` | Ghép `Ngày lịch` + cột giờ tương ứng (`Dự kiến đến VT` / `Dự kiến rời SG` / `Giờ dời`) theo `Asia/Ho_Chi_Minh`. |
| 5 | `year_month` | `STRING` | `false` | Cột phân vùng Delta dạng `yyyy-MM` (17 giá trị: `2025-08` → `2026-12`). |
| 6 | `leave_vt_ts` | `TIMESTAMP` | `true` | Chỉ điền cho `ARRIVAL` từ `Thời gian rời VT` (7.256 dòng rỗng → `NULL`); `DEPARTURE`/`SHIFTING` là `NULL`. |
| 7 | `vessel_name` | `STRING` | `false` | Chuẩn hóa từ `Tên tàu`: bỏ tiền tố `* ` ở đầu (51.456 dòng), trim khoảng trắng dư, viết hoa. |
| 8 | `vessel_name_raw` | `STRING` | `false` | Giữ nguyên chuỗi `Tên tàu` gốc để truy vết. |
| 9 | `is_marked_star` | `BOOLEAN` | `false` | `true` nếu `Tên tàu` gốc bắt đầu bằng `*`, ngược lại `false`. |
| 10 | `nationality` | `STRING` | `true` | Trim/uppercase từ `Quốc tịch`; rỗng → `NULL`. |
| 11 | `call_sign` | `STRING` | `true` | Trim/uppercase từ `Hô hiệu`; rỗng (35.828 dòng) hoặc giá trị giả (`KHONG`, `KHÔNG`, `NIL`, `NONE`, `N/A`, `-` — 48 dòng) → `NULL`. |
| 12 | `dwt` | `DOUBLE` | `true` | Cast `DOUBLE` từ `DWT`; rỗng (188 dòng) → `NULL`. |
| 13 | `length_m` | `DOUBLE` | `true` | Cast `DOUBLE` từ `Chiều dài`; rỗng (6 dòng) → `NULL`. |
| 14 | `draft_m` | `DOUBLE` | `true` | Cast `DOUBLE` từ `Mớn nước`; rỗng (84 dòng) → `NULL`. |
| 15 | `cargo_raw` | `STRING` | `true` | Giữ nguyên `Loại hàng hóa` gốc (rỗng → `NULL`). |
| 16 | `cargo_type` | `STRING` | `true` | Tách phần tên hàng bằng regex cuối chuỗi `^(.*?)\s+(\d+(?:[.,]\d+)?)$` (xử lý đúng `XANG MOGAS 95 6884` → `cargo_type='XANG MOGAS 95'`, `cargo_quantity=6884.0`). `NIL`/rỗng → `NULL`; chuỗi không có số cuối (`CONTAINER`) → giữ nguyên tên hàng. |
| 17 | `cargo_quantity` | `DOUBLE` | `true` | Số ở cuối chuỗi `Loại hàng hóa` (đổi `,` sang `.` nếu có); không có số → `NULL`. |
| 18 | `cargo_unit` | `STRING` | `true` | Dữ liệu nguồn không ghi đơn vị chữ sau số; để `NULL` (hoặc quy ước rõ `UNKNOWN_UNIT` / ghi chú tấn trong tài liệu, không bịa đơn vị sai). |
| 19 | `anchorage_from` | `STRING` | `true` | `SHIFTING`: lấy `Vị trí neo đậu Từ`; `DEPARTURE`: lấy `Vị trí neo đậu`; `ARRIVAL`: `NULL`. |
| 20 | `anchorage_to` | `STRING` | `true` | `SHIFTING`: lấy `Vị trí neo đậu Đến`; `ARRIVAL`: lấy `Vị trí neo đậu`; `DEPARTURE`: `NULL`. |
| 21 | `tug_boats` | `ARRAY<STRING>` | `true` | Tách `Tàu lai` theo dấu `,`, trim từng phần tử, bỏ phần tử rỗng; rỗng (67.330 dòng) → mảng rỗng `[]`. |
| 22 | `tug_count` | `INT` | `false` | Độ dài của `tug_boats` (`0` khi rỗng). |
| 23 | `agent` | `STRING` | `true` | Trim từ `Đại lý`; rỗng → `NULL`. |
| 24 | `route_raw` | `STRING` | `true` | Giữ nguyên `Tuyến luồng` gốc; rỗng → `NULL`. |
| 25 | `route_id` | `STRING` | `false` | Mã tuyến ASCII chuẩn hóa theo bảng ánh xạ 13 tuyến (rỗng 14.644 dòng → `UNKNOWN`). |
| 26 | `route_name` | `STRING` | `false` | Tên hiển thị tiếng Việt có dấu đồng nhất cho Dashboard (ví dụ `SONG DINH` → `Sông Dinh`, `UNKNOWN` → `Chưa xác định`). |
| 27 | `source_stt` | `INT` | `false` | Cột `STT` gốc trong CSV để truy vết 1-1 về dòng nguồn. |
| 28 | `is_exact_duplicate` | `BOOLEAN` | `false` | `true` cho 13 bản ghi giống hệt toàn bộ cột nguồn trừ `STT` trong cùng ngày/nhóm; mặc định `false`. |
| 29 | `batch_id` | `STRING` | `false` | Mã đợt Ingestion (ví dụ `20261222T212424_4fff9eb8`). |
| 30 | `ingest_ts` | `TIMESTAMP` | `false` | Thời điểm bắt đầu đợt nạp. |

**Quy tắc khóa `event_key` & Xử lý 183 cảnh báo trùng khóa (BẮT BUỘC thống nhất)**:
- Để `MERGE INTO` xử lý đúng cả 3 ca: (a) sửa đại lý ở `tau_den` STT 72 ngày `2026-12-20`, (b) sửa vị trí neo đậu đến ở `tau_di_chuyen` STT 27 ngày `2026-12-20`, và (c) **không làm mất 170 dòng thiếu hô hiệu nhưng khác tàu** (như `SA LAN TU HANH` ngày `2025-11-07` STT 57 vs 58 khác DWT/chiều dài/đại lý):
  - Khóa cơ sở (`base_key`) = `(schedule_date, activity_type, COALESCE(call_sign, vessel_name), event_ts, route_id, ROUND(COALESCE(dwt, -1), 1), ROUND(COALESCE(length_m, -1), 2))`.
  - Chú ý: KHÔNG đưa `agent` hay `anchorage_to` vào `base_key` để khi ngày `2026-12-20` đổi đại lý (STT 72) hoặc đổi vị trí neo đậu đến (STT 27), `MERGE INTO` nhận ra là **UPDATE** đúng bản ghi cũ chứ không thành DELETE+INSERT!
  - Với các dòng vẫn trùng `base_key` trong cùng ngày/nhóm (như 13 dòng giống hệt nguồn trừ STT hoặc 2 xà lan y hệt DWT/chiều dài cùng giờ), đánh số thứ tự xuất hiện ổn định `occ_idx = row_number() OVER (PARTITION BY base_key ORDER BY source_stt)` rồi tạo `event_key = sha2(concat_ws('|', base_key, occ_idx), 256)`.
  - **Quy tắc 13 dòng giống hệt nguồn**: Giữ đủ **115.636 dòng** ở Silver kèm cột `is_exact_duplicate = true` (và thống kê tách bạch 13 dòng này trong `ingestion_audit`), nhờ đó tổng lượt Silver khớp **100%** với 3 CSV gốc (`44.829 / 44.536 / 26.271`), còn tầng Gold hoặc truy vấn lọc có thể đối chiếu cả hai con số rõ ràng. *(Nếu nhóm chọn loại 13 dòng tại Silver thì phải ghi log `115.636 - 13 = 115.623` rõ ràng trong `ingestion_audit` và mọi bảng đối chiếu — khuyến nghị GIỮ KÈM CỜ để đối chiếu giờ cao điểm & tổng dòng với bảng 1 proposal/batch mượt nhất!)*

**Bảng ánh xạ 13 `Tuyến luồng` chuẩn (`governance/schemas/route_mapping.json`)**:

| Giá trị gốc (`route_raw`) | `route_id` | `route_name` (hiển thị BI) | Số mục trong batch chuẩn |
| --- | --- | --- | ---: |
| `VŨNG TÀU - THỊ VẢI` | `VUNG_TAU_THI_VAI` | Vũng Tàu – Thị Vải | 28.702 |
| `SOÀI RẠP` | `SOAI_RAP` | Soài Rạp | 23.599 |
| `SÀI GÒN - VŨNG TÀU` | `SAI_GON_VUNG_TAU` | Sài Gòn – Vũng Tàu | 22.967 |
| *(rỗng / NULL)* | `UNKNOWN` | Chưa xác định | 14.644 |
| `SONG DINH` | `SONG_DINH` | Sông Dinh | 13.145 |
| `ĐỒNG TRANH - GÒ GIA` | `DONG_TRANH_GO_GIA` | Đồng Tranh – Gò Gia | 5.047 |
| `SÔNG DỪA` | `SONG_DUA` | Sông Dừa | 3.919 |
| `LUONG BEN DAM` | `LUONG_BEN_DAM` | Luồng Bến Đầm | 2.481 |
| `CHUYÊN DỤNG LONG SƠN` | `CHUYEN_DUNG_LONG_SON` | Chuyên dụng Long Sơn | 705 |
| `ĐỒNG NAI` | `DONG_NAI` | Đồng Nai | 242 |
| `LUONG CON SON` | `LUONG_CON_SON` | Luồng Côn Sơn | 173 |
| `KHU NEO VUNG TAU` | `KHU_NEO_VUNG_TAU` | Khu neo Vũng Tàu | 6 |
| `SÔNG TIỀN` | `SONG_TIEN` | Sông Tiền | 6 |

### 2.4. Hợp đồng bảng Audit (`ship_lakehouse.ingestion_audit`)

Gồm các cột: `run_id (STRING)`, `batch_id (STRING)`, `run_ts (TIMESTAMP)`, `operation_type (STRING: INIT_LOAD | REPLAY_IDEMPOTENT | MERGE_UPDATE)`, `activity_type (STRING)`, `schedule_date_min (DATE)`, `schedule_date_max (DATE)`, `bronze_rows (BIGINT)`, `silver_rows_written (BIGINT)`, `rows_inserted (BIGINT)`, `rows_updated (BIGINT)`, `rows_deleted (BIGINT)`, `missing_call_sign_rows (BIGINT)`, `missing_route_rows (BIGINT)`, `missing_dwt_rows (BIGINT)`, `duplicate_key_warnings (BIGINT)`, `exact_duplicate_rows (BIGINT)`, `silver_delta_version (BIGINT)`, `yarn_application_id (STRING)`, `status (STRING)`.

### 2.5. Hợp đồng 3 bảng Gold & Thiết lập Dự báo GRU

1. **`ship_lakehouse.gold_traffic_hourly_route`** (phục vụ Heatmap & Xếp hạng tuyến):
   - Khóa nhóm: `hour_ts (TIMESTAMP, date_trunc('hour', event_ts))`, `schedule_date (DATE)`, `year_month (STRING)`, `weekday (INT: 1=Thứ 2 .. 7=Chủ Nhật)`, `weekday_label (STRING)`, `hour_of_day (INT: 0..23)`, `route_id (STRING)`, `route_name (STRING)`, `activity_type (STRING)`.
   - Chỉ số: `event_count (BIGINT)`, `total_dwt (DOUBLE, dùng SUM(COALESCE(dwt, 0.0)))`, `avg_dwt (DOUBLE)`, `total_tug_count (BIGINT)`, `source_silver_version (BIGINT)`.
2. **`ship_lakehouse.gold_ship_details`** (phục vụ Tra cứu danh sách tàu trên Dashboard):
   - Cột: `event_key`, `hour_ts`, `schedule_date`, `year_month`, `hour_of_day`, `activity_type`, `route_id`, `route_name`, `vessel_name`, `call_sign`, `nationality`, `dwt`, `length_m`, `draft_m`, `cargo_type`, `cargo_quantity`, `anchorage_from`, `anchorage_to`, `tug_count`, `agent`, `batch_id`, `source_silver_version`.
3. **`ship_lakehouse.gold_hourly_features`** (phục vụ Chuỗi thời gian & GRU):
   - Trục giờ kín từ `2025-08-01 00:00:00` đến `2026-12-20 23:00:00` (`507 × 24 = 12.168` mốc giờ độc nhất cho mỗi `series_id`).
   - `series_id`: bắt buộc có `ALL` (toàn hệ thống — đúng 12.168 dòng) và ít nhất 3 tuyến lớn nhất (`VUNG_TAU_THI_VAI`, `SOAI_RAP`, `SAI_GON_VUNG_TAU`), mỗi tuyến đúng **12.168 mốc**.
   - Cột giá trị tại giờ `t`: `hour_ts`, `schedule_date`, `hour_of_day`, `weekday`, `is_weekend (BOOLEAN)`, `event_count (BIGINT, fill 0)`, `arrival_count (BIGINT, fill 0)`, `departure_count (BIGINT, fill 0)`, `shifting_count (BIGINT, fill 0)`, `total_dwt (DOUBLE, fill 0.0)`.
   - Đặc trưng **CHỈ NHÌN VỀ QUÁ KHỨ** (Window `PARTITION BY series_id ORDER BY hour_ts`):
     - `lag_1h`: `LAG(event_count, 1)`
     - `lag_24h`: `LAG(event_count, 24)`
     - `lag_168h`: `LAG(event_count, 168)` (dùng trực tiếp làm dự báo **Naive Seasonal**)
     - `rolling_mean_3h`: `AVG(event_count)` trên `ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING`
     - `rolling_mean_24h`: `AVG(event_count)` trên `ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING`
     - `rolling_std_24h`: `STDDEV_SAMP(event_count)` trên `ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING`
     - `source_silver_version (BIGINT)`
4. **Chia tập thời gian và Ngưỡng cảnh báo (không data leakage)**:
   - Tuyến minh họa chính cho GRU: **`VUNG_TAU_THI_VAI`** (28.702 lượt — lớn nhất bộ dữ liệu; có thể chạy thêm `ALL` làm bảng đối chiếu phụ).
   - Chia tập nghiêm ngặt theo thời gian:
     - **Train**: `2025-08-01 00:00` → `2026-08-31 23:00` (396 ngày = 9.504 giờ; bỏ 168 giờ đầu warm-up thiếu `lag_168h` → còn 9.336 mẫu train).
     - **Validation**: `2026-09-01 00:00` → `2026-10-31 23:00` (61 ngày = 1.464 giờ).
     - **Test**: `2026-11-01 00:00` → `2026-12-20 23:00` (50 ngày = 1.200 giờ; toàn bộ tập test đều đủ `lag_168h`).
   - Chuẩn hóa (`StandardScaler`/`MinMaxScaler`) và ngưỡng cảnh báo tắc nghẽn (`P90` mức Cảnh báo, `P95` mức Cao điểm/Nguy cơ tắc nghẽn) **CHỈ fit/tính trên tập Train** rồi áp sang Val/Test.
5. **Ánh xạ lớp API của giảng viên**: Lớp tiêu thụ truy cập dữ liệu qua module dùng chung `consumption/serving_client.py` (kết nối Spark SQL / Hive Metastore hoặc đọc Delta version cố định từ Gold và xuất snapshot có ghim `gold_delta_version` + `batch_id`), giải thích trực tiếp vai trò "API / SQL Interface" nối từ Metadata/Catalog sang Consumption trong sơ đồ 5 lớp.

---

## 3. Điểm phải thử (Review Focus)

1. **Mạng Docker Overlay qua 3 Ubuntu**: Ba máy Windows thấy nhau qua Tailscale nhưng Docker Engine trong Ubuntu cần thông tuyến riêng (`2377/tcp`, `7946/tcp+udp`, `4789/udp`, `MTU=1200`). LH-01 kiểm tra đủ `docker node ls`, `hdfs dfsadmin -report`, `yarn node -list` và WordCount trên 3 máy thật.
2. **Tài nguyên YARN 4 GB / 2 vCores mỗi Slave**: Cấu hình Spark quá lớn sẽ làm job treo `ACCEPTED`. LH-02 phải xác nhận `spark-submit --master yarn` hoàn tất `SUCCEEDED` với cấu hình bộ nhớ thực tế.
3. **Đổi nội dung nhưng giữ nguyên số dòng (`2026-12-20`)**: Tổng 206 dòng không đổi nhưng STT 72 (`tau_den`) đổi đại lý và STT 27 (`tau_di_chuyen`) đổi vị trí neo đậu đến. LH-03 phải chứng minh `MERGE INTO` cập nhật đúng 2 dòng đó và giữ nguyên 19 ngày còn lại của `2026-12`.
4. **183 cảnh báo trùng khóa & dữ liệu bẩn đặc thù**: LH-03 phải kiểm thử 170 dòng thiếu hô hiệu khác nội dung (không bị mất), 13 dòng giống hệt nguồn (được đánh dấu/audit), tiền tố `* ` ở tên tàu, `Hô hiệu = KHONG`, và `XANG MOGAS 95 6884`.
5. **Trục 12.168 giờ kín & Không rò rỉ dữ liệu tương lai**: LH-04 kiểm tra đúng 12.168 mốc (giờ rỗng = 0), khớp tổng lượt/DWT với Silver; LH-06 dùng `gold_delta_version` cố định, đặc trưng chỉ dùng `PRECEDING` và cùng 1.200 giờ test cho GRU và Naive Seasonal.

---

## 4. Lịch tổng thể 5 ngày chốt hạn 27/12/2026 (23/12 tối → 27/12)

> Chi tiết danh sách từng việc, lệnh chạy, file tạo/sửa và đầu ra theo từng buổi **Sáng / Chiều / Tối** của từng người xem tại [daily-plan.md](../daily-plan.md).

| Ngày | Thứ | Mốc triển khai | Trần Đình Khương | Bùi Trần Tấn Phát | Trần Huỳnh Xuân Thanh | Cổng đồng bộ cuối ngày (Gate) |
| --- | --- | --- | --- | --- | --- | --- |
| **23/12** *(Tối)* | Thứ Tư | Khởi động + Smoke mạng 3 máy (LH-01a) | Họp chốt hợp đồng; nối Tailscale 3 Ubuntu, init Swarm `hadoop-multi`, kiểm thử 3 node `lakehouse-cluster` (WordCount + ảnh 3 máy) rồi `down` giữ volume; tạo mạng `hadoop-local` | Họp chốt hợp đồng; hỗ trợ join `tanphat-slave2` 15 phút; tạo `silver_schema.json`, `route_mapping.json`, push fixture Silver; viết unit test | Họp chốt hợp đồng; hỗ trợ join `xuanthanh-slave1` 15 phút; tạo `gold_ddl.sql`, thiết kế 12.168 giờ + wireframe Streamlit; cài môi trường | **23:00 (Gate D1)**: Hợp đồng & fixture lên Git; đường mạng Swarm 3 máy đã test thông (hoặc chốt lỗi sửa sáng 24/12) |
| **24/12** | Thứ Năm | Dev tự chủ 1 máy (`lakehouse-local`): LH-01, LH-02, code LH-03, LH-04 | Tự chạy 3 node trên 1 máy (`lakehouse-local`): hoàn thiện nạp Bronze + batch `20/12`, dựng Spark 3.5.3 + Delta 3.3.0 + HMS + YARN smoke (**Xong LH-02 trên `lakehouse-local`**, sẵn sàng triển khai lên 3 máy) | Sáng–Chiều: Hoàn thiện code `bronze_to_silver` + chạy local đủ 115.636 dòng (có thể test `lakehouse-local`). Tối: Xong `verify_acid.py` (4 ca ACID) + pull cấu hình Spark/HMS | Sáng–Chiều: Hoàn thiện code `silver_to_gold` (3 bảng + 12.168 giờ + unit test). Tối: Chạy thử Gold trên Silver local + dựng Streamlit v1 + pull cấu hình Spark/HMS | **22:30 (Gate D2)**: Toàn bộ Docker/Spark/Delta/HMS + Bronze/Silver/Gold chạy xanh 100% trên `lakehouse-local`, sẵn sàng chạy đồng bộ 3 máy ngày 25/12 |
| **25/12** | Thứ Sáu | **Phiên ghép 3 máy thật (`lakehouse-cluster`)**: LH-01..LH-06 | Sáng: Bật `lakehouse-cluster` cùng 2 bạn, nạp Bronze 507 ngày + batch `20/12` + chạy smoke Spark/HMS trên 3 máy thật (**Chốt LH-01/02 bản 3 máy**). Chiều: Chạy Benchmark CSV vs Delta + 2×/5× trên 3 máy thật (**LH-05**). Tối: `stop`/`down` (giữ volume!), viết Word Chương 3 + 4.5.2 | Sáng: Chạy Silver + 4 ca ACID trên YARN 3 máy thật, đăng ký HMS, bàn giao Silver version (**LH-03**). Chiều: Soát Benchmark + viết đối chiếu 4.5.1. Tối: Viết Word 4.1, 4.2, 4.4 | Sáng: Hoàn thiện GRU + Naive Seasonal + cảnh báo trên local. Chiều: Chạy Gold trên YARN 3 máy thật, ghim Gold version (**LH-04**). Tối: Chốt Dashboard + GRU trên Gold thật (**LH-06**) | **22:30 (Gate D3 — Soft Code Freeze)**: Toàn bộ LH-01..LH-06 đã chạy thật trên cụm 3 máy vật lý, đủ Application ID, số liệu Benchmark và ảnh demo; giữ nguyên volume `lakehouse-cluster_*` |
| **26/12** | Thứ Bảy | Chốt mã nguồn + Hoàn thiện 100% Word (LH-07) | Sáng: Merge nhánh, **11:00 Hard Code Freeze**; viết Lý thuyết `1.2.1–1.2.2`, `1.4.3`, `1.4.5` & Chương 2 (`2.1–2.2`, `2.3.1`). Chiều: Hoàn thiện Chương 3, 4.5.2, Phụ lục cụm. Tối: Soát chéo Word | Sáng: Merge nhánh, **11:00 Hard Code Freeze**; viết Lý thuyết `1.2.3–1.2.4`, `1.3`, `1.4.1–1.4.2`, `1.4.4` (Catalog) & `2.3.2`. Chiều: Hoàn thiện 4.1, 4.2, 4.4, 4.5.1, Phụ lục Silver. Tối: Soát chéo Word | Sáng: Merge nhánh, **11:00 Hard Code Freeze**; viết Lý thuyết `1.1`, `1.2.5`, `1.4.4` (Platforms) & `2.3.3`. Chiều: Hoàn thiện 4.3, Chương 5, Kết luận, Phụ lục Gold/BI. Tối: Gộp bản Word v1 hoàn chỉnh | **22:30 (Gate D4)**: Hoàn thiện `Final_Report_v1.docx` đủ 100% chương mục, ảnh/log thật, đã có danh sách lỗi rà soát |
| **27/12** | Chủ Nhật *(DEADLINE)* | Hoàn thiện cuối, Diễn tập 3 người & Nộp bài | Sáng: Sửa lỗi rà soát Word, chốt lệnh Demo phần 1. Chiều: Tổng duyệt Demo 3 người (13:30–15:00), kiểm tra gói nộp & nộp bài trước 18:00 | Sáng: Sửa lỗi rà soát Word, kiểm tra SHA-256 3 CSV & chốt lệnh Demo phần 2. Chiều: Tổng duyệt Demo 3 người, rà soát checklist A–H & nộp bài trước 18:00 | Sáng: Chốt format Word cuối (Mục lục, Hình, Bảng, Phân công, TLTK), xuất PDF kiểm tra, chốt Demo phần 3. Chiều: Tổng duyệt Demo 3 người, nén gói & nộp bài trước 18:00 | **18:00 (FINAL SUBMISSION)**: Đã nộp đủ Word + 3 CSV + Project + Hướng dẫn tái hiện; buffer 18:00–23:59 xử lý phát sinh |

---

## 5. Phân công chi tiết Báo cáo Word (`23110035_23110060_23110052_Final_Report.docx`)

Ánh xạ 1-1 với Mục lục đã có trong tệp Word để bảo đảm **không bỏ sót bất kỳ tiểu mục nào**:

| Chương / Mục trong Word | Người viết chính | Nội dung và minh chứng bắt buộc đưa vào |
| --- | --- | --- |
| Danh sách thành viên & Phân công, Lời mở đầu, Mục lục Hình/Bảng/Viết tắt | **Thanh** (đầu mối gộp) + cả 3 duyệt | Thay thế dấu `……` bằng % đóng góp đồng đều; ghi chú rõ cặp số `115.546` (proposal) vs `115.636` (batch thực nghiệm `+90`); cập nhật đầy đủ danh mục hình/bảng. |
| **1.1** (1.1.1–1.1.3) Tiến hóa DW → DL → Lakehouse | **Thanh** | Bảng so sánh chi tiết Data Warehouse, Data Lake và Data Lakehouse. |
| **1.2.1–1.2.2** Ingestion & Storage Layer | **Khương** | Vai trò Ingestion batch append-only và Storage phân tán; gắn bài toán lịch tàu. |
| **1.2.3–1.2.4** Processing & Metadata/Catalog/Governance | **Phát** | Vai trò xử lý phân tán, ACID, Catalog, Lineage; giải thích ánh xạ lớp API của giảng viên sang giao diện Spark SQL/đọc bảng. |
| **1.2.5** Consumption / Serving Layer | **Thanh** | Phục vụ đồng nhất BI + AI từ cùng một tầng Gold. |
| **1.3** (1.3.1–1.3.2) Medallion & ACID/Schema/Time Travel | **Phát** | Luồng Bronze → Silver → Gold, nguyên lý `_delta_log` (JSON commits + checkpoints). |
| **1.4.1–1.4.2** Table Formats & Processing Engines | **Phát** | So sánh Apache Parquet, Delta Lake vs Apache Iceberg vs Apache Hudi; Apache Spark vs Trino/Presto. |
| **1.4.3** Storage Infrastructure | **Khương** | So sánh Hadoop HDFS với Cloud Object Storage (AWS S3, Azure ADLS Gen2, GCS). |
| **1.4.4** Catalog & Integrated Platforms | **Phát** (HMS, Apache Atlas) + **Thanh** (AWS Glue, Databricks, Microsoft Fabric) | Bảng đối chiếu công cụ thương mại/đám mây và công cụ mã nguồn mở. |
| **1.4.5** Biện luận lựa chọn công nghệ | **Khương** (phối hợp Phát/Thanh) | Biện luận kế thừa môn học (HDFS, YARN, Spark, HMS) + mở rộng (Delta Lake, Streamlit, GRU). |
| **2.1 & 2.2** Phân tích bài toán, dữ liệu & Kiến trúc 5 lớp | **Khương** | Bảng thống kê 3 CSV + giải thích chênh `+90`, danh sách 7 đặc thù dữ liệu bẩn, sơ đồ 5 lớp trên cụm 1M–2S (có nhánh giao diện API/SQL). |
| **2.3.1** Cây thư mục HDFS & chiến lược phân vùng | **Khương** | Giải thích chọn phân vùng `year_month` (17 thư mục thay vì 507 ngày để tránh small files trên HDFS). |
| **2.3.2** Lược đồ Bronze & Silver | **Phát** | Bảng schema 30 cột Silver, bảng ánh xạ 13 tuyến luồng, quy tắc `event_key` & 183 cảnh báo trùng khóa. |
| **2.3.3** Lược đồ 3 bảng Gold | **Thanh** | Schema `gold_traffic_hourly_route`, `gold_ship_details`, `gold_hourly_features` (12.168 mốc + 6 biến lag/rolling). |
| **3.1, 3.2, 3.3** Triển khai & Kiểm chứng cụm Docker/Hadoop/Spark/HMS | **Khương** | Trích cấu hình chính `Dockerfile`, `entrypoint.sh`, `compose.yml`, `hdfs/yarn-site.xml`, `spark-defaults.conf`, HMS; ảnh & log `docker node ls`, `jps`, `dfsadmin -report`, `fsck`, `yarn node -list`, UI `9870`/`8088`. |
| **4.1** Ingestion & Bronze | **Phát** | Quy trình `ingestion` (crawl/validate/publish), ảnh/log `_manifest.json`, `_audit.jsonl`, đường dẫn HDFS Bronze. |
| **4.2** Bronze → Silver trên YARN & HMS | **Phát** | Logic chuẩn hóa (`* `, `KHONG`, `XANG MOGAS 95 6884`, tàu lai, 13 tuyến), cấu trúc thư mục phân vùng tháng, kết quả `SHOW TABLES` trên HMS, ảnh `yarn application -list` & UI `8088`. |
| **4.3** Silver → Gold | **Thanh** | SQL/PySpark tạo lượt & DWT theo giờ/thứ/tuyến; chứng minh đúng `12.168` mốc giờ, 0 giờ bị thiếu, đối chiếu tổng lượt/DWT với Silver. |
| **4.4** Kiểm chứng 4 cơ chế ACID & Governance | **Phát** | Đủ 4 tiểu mục: `4.4.1` Idempotency, `4.4.2` `MERGE INTO` ngày `2026-12-20` (STT 72 & 27 + chứng minh 19 ngày khác giữ nguyên), `4.4.3` Schema Enforcement, `4.4.4` Time Travel (`DESCRIBE HISTORY` + `VERSION AS OF`). |
| **4.5.1** Đối chiếu số liệu tự động với 3 CSV gốc | **Phát** | Bảng đối chiếu Proposal vs Batch thực nghiệm vs Silver vs Gold (số dòng, giờ cao điểm 10h/13h/10h, tổng DWT). |
| **4.5.2** Benchmark CSV vs Delta/Parquet & Scale 2×/5× | **Khương** | Bảng & biểu đồ dung lượng (logic & `×2` replication), trung vị thời gian ≥3 lượt, điều kiện đo, Application ID và kết quả thử tải 2×/5×. |
| **5.1** Trực quan hóa BI (Streamlit) | **Thanh** | Ảnh chụp Dashboard thật: Heatmap giờ × thứ, xếp hạng tuyến (lượt & DWT), tra cứu danh sách tàu; ghi rõ Gold version đang đọc. |
| **5.2** Dự báo lưu lượng GRU & Cảnh báo tắc nghẽn | **Thanh** | Ghi rõ Gold version, ngày chia Train/Val/Test, xử lý 168h đầu, bảng `MAE`/`RMSE` GRU vs Naive Seasonal, biểu đồ dự báo + ngưỡng cảnh báo P90/P95 và diễn giải ngắn gọn (~15% tổng bài). |
| **Kết luận & Hướng phát triển, Tài liệu tham khảo** | **Thanh** (tổng hợp từ 3 người) | Đủ 3 tài liệu gốc của cô Minh Châu + Cảng vụ TP.HCM + tài liệu chính thức Hadoop/Spark/Delta/Hive. |
| **Phụ lục: Cấu trúc mã nguồn & Hướng dẫn chạy lại** | **Cả ba** (mỗi người viết phần của mình) | Cây thư mục repo thật và lệnh từng bước để giảng viên/nhóm tái hiện từ đầu. |

---

## 6. Phương án dự phòng rủi ro (Contingency Playbook)

Để bảo đảm **tuyệt đối không trễ hạn 27/12/2026**, nhóm áp dụng 4 quy tắc dự phòng:

1. **Rủi ro mạng Tailscale + Docker Swarm overlay trên 3 máy (nguy cơ cao nhất)**:
   - *Ngưỡng kích hoạt*: Quá **11:00 Thứ Năm 24/12** vẫn không nối thông được Docker overlay qua Tailscale giữa 3 Ubuntu (ví dụ do NAT/firewall WSL2 hoặc UDP `4789` bị chặn).
   - *Cách xử lý*: (Ưu tiên 1) Cả 3 máy vào cùng một mạng Wi-Fi/LAN (trường/quán/hotspot) và dùng IPv4 LAN trực tiếp làm `MASTER_IP`/`SLAVE_IP`; (Ưu tiên 2) Kiểm tra tắt firewall tạm trong mạng riêng hoặc mở đủ TCP `2377`, TCP/UDP `7946`, UDP `4789` và hạ `MTU=1200`. Tuyệt đối không chờ cụm mới code Silver/Gold — Phát và Thanh vẫn chạy local theo đúng hợp đồng.
2. **Rủi ro thiếu RAM khi chạy Spark on YARN hoặc thử tải 5×**:
   - *Ngưỡng kích hoạt*: Container bị `Exit code 137` (OOMKilled) hoặc treo `ACCEPTED`.
   - *Cách xử lý*: Giảm `--executor-memory 1024m --conf spark.executor.memoryOverhead=384m` và đặt `spark.sql.shuffle.partitions=4`. Ở bài thử tải mở rộng `LH-05`, chạy chắc chắn mức `2×` (231.272 dòng) trước rồi mới nâng `5×` (578.180 dòng); nếu `5×` chạm trần RAM thì ghi trung thực mức `2×` và `3×`/`4×` kèm giới hạn phần cứng.
3. **Rủi ro Hive Metastore không tương thích phiên bản Spark/PostgreSQL**:
   - *Ngưỡng kích hoạt*: Quá **18:00 Thứ Năm 24/12** container HMS độc lập vẫn lỗi schema init.
   - *Cách xử lý*: Dùng image chính thức `apache/hive:3.1.3` (hoặc `apache/hive:4.0.0` tương thích client Spark 3.5 — ưu tiên `apache/hive:3.1.3` + `postgres:15-alpine` vì Spark 3.5 mặc định `spark.sql.hive.metastore.version=2.3.9` giao tiếp cực ổn định qua Thrift với HMS 3.1.3!). Lưu volume PostgreSQL bền vững và kiểm tra truy vấn từ 2 phiên Spark riêng biệt.
4. **Rủi ro trễ phần AI/GRU ở ngày 25–26/12**:
   - *Ngưỡng kích hoạt*: Quá **20:00 Thứ Sáu 25/12** GRU chạy chậm hoặc chưa hội tụ.
   - *Cách xử lý*: Giữ mô hình **1-layer GRU (32 hidden units, lookback = 24 giờ, 15–20 epochs, batch_size = 64)** trên CPU (chạy chưa tới 2 phút cho 9.336 mẫu!). Mục tiêu là minh họa đúng quy trình đọc Gold cố định, không data leakage và so sánh sòng phẳng MAE/RMSE với Naive Seasonal, KHÔNG sa đà tinh chỉnh siêu tham số.
