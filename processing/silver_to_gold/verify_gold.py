"""Kiểm chứng tự động 3 bảng Gold: đối chiếu tổng lượt/DWT/giờ cao điểm với Silver và kiểm tra 12.168 mốc giờ."""

import argparse

from pyspark.sql import functions as F

from governance.catalog.spark_session import get_spark

DEFAULT_SILVER_PATH = "hdfs://dinhkhuong-master:9000/lakehouse/silver/silver_ship_events"


def main():
    parser = argparse.ArgumentParser(description="Kiểm chứng chất lượng 3 bảng Gold trên Hive Metastore.")
    parser.add_argument("--silver-version", type=int, default=2)
    args = parser.parse_args()

    spark = get_spark("LH04-Verify-Gold")
    try:
        print("=== 1. DANH SÁCH BẢNG ĐĂNG KÝ TRÊN HIVE METASTORE ===")
        spark.sql("SHOW TABLES IN ship_lakehouse").show(truncate=False)

        silver = spark.read.format("delta").option("versionAsOf", args.silver_version).load(DEFAULT_SILVER_PATH)
        traffic = spark.table("ship_lakehouse.gold_traffic_hourly_route")
        details = spark.table("ship_lakehouse.gold_ship_details")
        features = spark.table("ship_lakehouse.gold_hourly_features")

        # 1. Đối chiếu tổng lượt và tổng DWT giữa Silver và Gold BI.
        silver_cnt = silver.count()
        silver_dwt = float(silver.agg(F.sum(F.coalesce("dwt", F.lit(0.0)))).first()[0])

        gold_cnt = int(traffic.agg(F.sum("event_count")).first()[0])
        gold_dwt = float(traffic.agg(F.sum("total_dwt")).first()[0])
        details_cnt = details.count()

        print("=== 2. ĐỐI CHIẾU TỔNG LƯỢT & TỔNG DWT (SILVER <-> GOLD) ===")
        print(f"  Silver v{args.silver_version} : rows={silver_cnt} | total_dwt={silver_dwt:,.2f}")
        print(f"  Gold traffic : rows={gold_cnt} | total_dwt={gold_dwt:,.2f}")
        print(f"  Gold details : rows={details_cnt}")
        assert gold_cnt == silver_cnt == details_cnt == 115636
        assert abs(gold_dwt - silver_dwt) < 1e-4

        # 2. Kiểm tra giờ cao điểm theo 3 loại hoạt động từ Gold.
        print("\n=== 3. GIỜ CAO ĐIỂM TỪ GOLD ===")
        expected_peaks = {"ARRIVAL": (10, 3160), "DEPARTURE": (13, 2854), "SHIFTING": (10, 1719)}
        for act, (exp_h, exp_c) in expected_peaks.items():
            peak = (
                traffic.filter(F.col("activity_type") == act)
                .groupBy("hour_of_day")
                .agg(F.sum("event_count").alias("cnt"))
                .orderBy(F.desc("cnt"), F.asc("hour_of_day"))
                .first()
            )
            print(f"  {act:10s}: {peak['hour_of_day']}h ({peak['cnt']} lượt)")
            assert int(peak["hour_of_day"]) == exp_h and int(peak["cnt"]) == exp_c

        # 3. Kiểm tra trục 12.168 giờ kín cho mọi series_id và 0 giờ bị sót.
        print("\n=== 4. KIỂM TRA TRỤC 12.168 GIỜ KÍN TRONG gold_hourly_features ===")
        summary = (
            features.groupBy("series_id")
            .agg(
                F.count("*").alias("total_hours"),
                F.countDistinct("hour_ts").alias("unique_hours"),
                F.sum(F.when(F.col("event_count") == 0, 1).otherwise(0)).alias("zero_hours"),
                F.sum("event_count").alias("sum_events"),
                F.min("hour_ts").alias("min_ts"),
                F.max("hour_ts").alias("max_ts"),
            )
            .orderBy("series_id")
        )
        summary.show(truncate=False)

        for r in summary.collect():
            assert int(r["total_hours"]) == 12168, f"{r['series_id']} sai số giờ!"
            assert int(r["unique_hours"]) == 12168, f"{r['series_id']} bị trùng mốc giờ!"
            if r["series_id"] == "ALL":
                assert int(r["sum_events"]) == 115636, "Tổng lượt chuỗi ALL phải bằng 115.636!"

        # 4. Kiểm tra nhanh không có NULL ở event_count và kiểm tra phiên bản Delta Gold.
        null_events = features.filter("event_count IS NULL").count()
        assert null_events == 0
        for tbl in ["gold_traffic_hourly_route", "gold_ship_details", "gold_hourly_features"]:
            hist = spark.sql(f"DESCRIBE HISTORY ship_lakehouse.{tbl}").select("version", "operation", "timestamp").first()
            print(f"  Delta {tbl}: version={hist['version']} | {hist['operation']} | {hist['timestamp']}")

        print("\nPASS: Toàn bộ 3 bảng Gold khớp tuyệt đối Silver và đủ 12.168 mốc giờ kín.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
