"""Xây dựng bảng chuỗi thời gian đều 12.168 giờ (507 ngày x 24 giờ) kèm đặc trưng lag/rolling quá khứ."""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from processing.silver_to_gold.aggregations import iso_weekday

DEFAULT_START_TS = "2025-08-01 00:00:00"
DEFAULT_END_TS = "2026-12-20 23:00:00"
FOCUS_ROUTES = ["VUNG_TAU_THI_VAI", "SOAI_RAP", "SAI_GON_VUNG_TAU", "SONG_DINH"]


def build_hourly_features(
    spark: SparkSession,
    silver_df: DataFrame,
    silver_version: int,
    start_ts: str = DEFAULT_START_TS,
    end_ts: str = DEFAULT_END_TS,
    focus_routes: list[str] | None = None,
) -> DataFrame:
    """Sinh trục giờ kín liên tục, điền 0 cho giờ trống và tính 6 đặc trưng lag/rolling chỉ nhìn về quá khứ."""
    routes = focus_routes if focus_routes is not None else FOCUS_ROUTES
    series_ids = ["ALL", *routes]

    # 1. Sinh trục thời gian kín theo từng giờ (507 ngày x 24 giờ = 12.168 mốc độc nhất).
    hours_df = spark.sql(
        f"SELECT explode(sequence(TIMESTAMP '{start_ts}', TIMESTAMP '{end_ts}', INTERVAL 1 HOUR)) AS hour_ts"
    )
    series_df = spark.createDataFrame([(s,) for s in series_ids], ["series_id"])
    grid_df = series_df.crossJoin(hours_df)

    # 2. Tổng hợp số lượt theo từng giờ cho toàn hệ thống (ALL) và các tuyến trọng điểm.
    base = silver_df.withColumn("hour_ts", F.date_trunc("hour", F.col("event_ts")))

    def aggregate_hourly(df: DataFrame, series_col) -> DataFrame:
        return df.groupBy(series_col.alias("series_id"), "hour_ts").agg(
            F.count("*").alias("event_count"),
            F.sum(F.when(F.col("activity_type") == "ARRIVAL", 1).otherwise(0)).alias("arrival_count"),
            F.sum(F.when(F.col("activity_type") == "DEPARTURE", 1).otherwise(0)).alias("departure_count"),
            F.sum(F.when(F.col("activity_type") == "SHIFTING", 1).otherwise(0)).alias("shifting_count"),
            F.sum(F.coalesce(F.col("dwt"), F.lit(0.0))).alias("total_dwt"),
        )

    all_hourly = aggregate_hourly(base, F.lit("ALL"))
    route_hourly = aggregate_hourly(base.filter(F.col("route_id").isin(routes)), F.col("route_id"))
    counts_df = all_hourly.unionByName(route_hourly)

    # 3. Left-join trục kín và điền 0 cho mọi giờ không có tàu.
    filled = (
        grid_df.join(counts_df, on=["series_id", "hour_ts"], how="left")
        .fillna(
            {
                "event_count": 0,
                "arrival_count": 0,
                "departure_count": 0,
                "shifting_count": 0,
                "total_dwt": 0.0,
            }
        )
        .withColumn("schedule_date", F.to_date("hour_ts"))
        .withColumn("hour_of_day", F.hour("hour_ts"))
        .withColumn("weekday", iso_weekday(F.col("schedule_date")))
        .withColumn("is_weekend", F.col("weekday").isin(6, 7))
    )

    # 4. Tính biến trễ (lag) và trung bình trượt (rolling) CHỈ từ quá khứ (t-k .. t-1) để tránh rò rỉ dữ liệu.
    w = Window.partitionBy("series_id").orderBy("hour_ts")
    return (
        filled.withColumn("lag_1h", F.lag("event_count", 1).over(w))
        .withColumn("lag_24h", F.lag("event_count", 24).over(w))
        .withColumn("lag_168h", F.lag("event_count", 168).over(w))
        .withColumn("rolling_mean_3h", F.avg("event_count").over(w.rowsBetween(-3, -1)))
        .withColumn("rolling_mean_24h", F.avg("event_count").over(w.rowsBetween(-24, -1)))
        .withColumn("rolling_std_24h", F.stddev_samp("event_count").over(w.rowsBetween(-24, -1)))
        .withColumn("source_silver_version", F.lit(int(silver_version)).cast("bigint"))
        .select(
            "series_id",
            "hour_ts",
            "schedule_date",
            "hour_of_day",
            "weekday",
            "is_weekend",
            "event_count",
            "arrival_count",
            "departure_count",
            "shifting_count",
            "total_dwt",
            "lag_1h",
            "lag_24h",
            "lag_168h",
            "rolling_mean_3h",
            "rolling_mean_24h",
            "rolling_std_24h",
            "source_silver_version",
        )
    )
