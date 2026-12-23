-- Lược đồ 3 bảng tầng Gold đăng ký trên Hive Metastore (database: ship_lakehouse)
CREATE DATABASE IF NOT EXISTS ship_lakehouse;

-- 1. Bảng tổng hợp lưu lượng và tổng trọng tải DWT theo giờ, thứ, tuyến và loại hoạt động (BI)
CREATE TABLE IF NOT EXISTS ship_lakehouse.gold_traffic_hourly_route (
    hour_ts                TIMESTAMP,
    schedule_date          DATE,
    year_month             STRING,
    weekday                INT,       -- Chuẩn ISO: 1 = Thứ 2 .. 7 = Chủ Nhật
    weekday_label          STRING,
    hour_of_day            INT,       -- 0 .. 23
    route_id               STRING,
    route_name             STRING,
    activity_type          STRING,    -- ARRIVAL | DEPARTURE | SHIFTING
    event_count            BIGINT,
    total_dwt              DOUBLE,    -- SUM(COALESCE(dwt, 0.0))
    avg_dwt                DOUBLE,
    total_tug_count        BIGINT,
    source_silver_version  BIGINT
)
USING DELTA
PARTITIONED BY (year_month)
LOCATION 'hdfs://dinhkhuong-master:9000/lakehouse/gold/gold_traffic_hourly_route';

-- 2. Bảng tra cứu danh sách tàu theo khung giờ và tuyến luồng (BI)
CREATE TABLE IF NOT EXISTS ship_lakehouse.gold_ship_details (
    event_key              STRING,
    hour_ts                TIMESTAMP,
    schedule_date          DATE,
    year_month             STRING,
    hour_of_day            INT,
    activity_type          STRING,
    route_id               STRING,
    route_name             STRING,
    vessel_name            STRING,
    call_sign              STRING,
    nationality            STRING,
    dwt                    DOUBLE,
    length_m               DOUBLE,
    draft_m                DOUBLE,
    cargo_type             STRING,
    cargo_quantity         DOUBLE,
    anchorage_from         STRING,
    anchorage_to           STRING,
    tug_count              INT,
    agent                  STRING,
    batch_id               STRING,
    source_silver_version  BIGINT
)
USING DELTA
PARTITIONED BY (year_month)
LOCATION 'hdfs://dinhkhuong-master:9000/lakehouse/gold/gold_ship_details';

-- 3. Bảng chuỗi thời gian đều theo giờ (507 ngày x 24 giờ = 12.168 mốc/chuỗi) kèm lag/rolling quá khứ (AI)
CREATE TABLE IF NOT EXISTS ship_lakehouse.gold_hourly_features (
    series_id              STRING,    -- ALL | VUNG_TAU_THI_VAI | SOAI_RAP | SAI_GON_VUNG_TAU | SONG_DINH
    hour_ts                TIMESTAMP,
    schedule_date          DATE,
    hour_of_day            INT,
    weekday                INT,
    is_weekend             BOOLEAN,
    event_count            BIGINT,    -- Điền 0 cho các giờ không có tàu
    arrival_count          BIGINT,
    departure_count        BIGINT,
    shifting_count         BIGINT,
    total_dwt              DOUBLE,    -- Điền 0.0 cho các giờ không có tàu
    lag_1h                 BIGINT,    -- Chỉ nhìn về quá khứ
    lag_24h                BIGINT,
    lag_168h               BIGINT,    -- Dùng trực tiếp làm baseline Naive Seasonal
    rolling_mean_3h        DOUBLE,    -- Trung bình 3 giờ trước (t-3 .. t-1)
    rolling_mean_24h       DOUBLE,    -- Trung bình 24 giờ trước (t-24 .. t-1)
    rolling_std_24h        DOUBLE,    -- Độ lệch chuẩn 24 giờ trước (t-24 .. t-1)
    source_silver_version  BIGINT
)
USING DELTA
LOCATION 'hdfs://dinhkhuong-master:9000/lakehouse/gold/gold_hourly_features';
