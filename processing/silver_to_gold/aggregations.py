"""Tổng hợp 2 bảng Gold phục vụ BI: lưu lượng giờ x thứ x tuyến và tra cứu danh sách tàu."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

WEEKDAY_LABELS = {
    1: "Thứ 2",
    2: "Thứ 3",
    3: "Thứ 4",
    4: "Thứ 5",
    5: "Thứ 6",
    6: "Thứ 7",
    7: "Chủ Nhật",
}


def iso_weekday(date_col):
    """Đổi dayofweek của Spark (CN=1, T2=2..T7=7) sang chuẩn ISO (T2=1..CN=7)."""
    return ((F.dayofweek(date_col) + 5) % 7) + 1


def weekday_label_expr(weekday_col):
    """Ánh xạ số thứ ISO (1..7) sang nhãn tiếng Việt."""
    expr = F.lit("Chủ Nhật")
    for day_num in [6, 5, 4, 3, 2, 1]:
        expr = F.when(weekday_col == day_num, F.lit(WEEKDAY_LABELS[day_num])).otherwise(expr)
    return expr


def build_traffic_hourly_route(silver_df: DataFrame, silver_version: int | None) -> DataFrame:
    """Tổng hợp số lượt tàu và tổng tải trọng DWT theo giờ, ngày, thứ, tuyến và loại hoạt động."""
    enriched = (
        silver_df.withColumn("hour_ts", F.date_trunc("hour", F.col("event_ts")))
        .withColumn("hour_of_day", F.hour("event_ts"))
        .withColumn("weekday", iso_weekday(F.col("schedule_date")))
        .withColumn("weekday_label", weekday_label_expr(F.col("weekday")))
    )

    return (
        enriched.groupBy(
            "hour_ts",
            "schedule_date",
            "year_month",
            "weekday",
            "weekday_label",
            "hour_of_day",
            "route_id",
            "route_name",
            "activity_type",
        )
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.coalesce(F.col("dwt"), F.lit(0.0))).alias("total_dwt"),
            F.avg("dwt").alias("avg_dwt"),
            F.sum("tug_count").alias("total_tug_count"),
        )
        .withColumn("source_silver_version", F.lit(silver_version).cast("bigint"))
    )


def build_ship_details(silver_df: DataFrame, silver_version: int | None) -> DataFrame:
    """Tạo bảng tra cứu chi tiết tàu phục vụ bộ lọc giờ/tuyến trên Dashboard Streamlit."""
    return silver_df.select(
        "event_key",
        F.date_trunc("hour", F.col("event_ts")).alias("hour_ts"),
        "schedule_date",
        "year_month",
        F.hour("event_ts").alias("hour_of_day"),
        "activity_type",
        "route_id",
        "route_name",
        "vessel_name",
        "call_sign",
        "nationality",
        "dwt",
        "length_m",
        "draft_m",
        "cargo_type",
        "cargo_quantity",
        "anchorage_from",
        "anchorage_to",
        "tug_count",
        "agent",
        "batch_id",
        F.lit(silver_version).cast("bigint").alias("source_silver_version"),
    )
