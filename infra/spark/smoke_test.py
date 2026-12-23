"""Kiểm tra nhanh Spark on YARN + Delta Lake + Hive Metastore qua 2 phiên độc lập."""

from governance.catalog.spark_session import get_spark

BRONZE_CSV = (
    "hdfs://dinhkhuong-master:9000"
    "/lakehouse/bronze/ship_schedule/20261222T212424_4fff9eb8/tau_den.csv"
)
SMOKE_DELTA_PATH = "hdfs://dinhkhuong-master:9000/lakehouse/warehouse/ship_lakehouse.db/_smoke_delta"


def main():
    # Phiên 1: Đọc 10 dòng từ Bronze CSV trên HDFS, ghi Delta lên HDFS và đăng ký vào Hive Metastore.
    spark1 = get_spark("LH02-Smoke-Write")
    app_id_1 = spark1.sparkContext.applicationId
    print(f"[Session 1] YARN Application ID: {app_id_1}")

    spark1.sql("CREATE DATABASE IF NOT EXISTS ship_lakehouse")
    sample_df = (
        spark1.read.option("header", "true")
        .csv(BRONZE_CSV)
        .limit(10)
        .selectExpr(
            "`STT` AS stt",
            "`Tên tàu` AS vessel_name",
            "`DWT` AS dwt",
            "`Tuyến luồng` AS route_raw",
            "`batch_id` AS batch_id",
        )
    )
    sample_df.write.format("delta").mode("overwrite").save(SMOKE_DELTA_PATH)
    spark1.sql(
        f"CREATE TABLE IF NOT EXISTS ship_lakehouse._smoke_delta "
        f"USING DELTA LOCATION '{SMOKE_DELTA_PATH}'"
    )
    spark1.stop()

    # Phiên 2 độc lập: Đọc lại đúng bảng qua tên trên Hive Metastore và xem lịch sử Delta.
    spark2 = get_spark("LH02-Smoke-Read")
    app_id_2 = spark2.sparkContext.applicationId
    print(f"[Session 2] YARN Application ID: {app_id_2}")

    spark2.sql("SHOW TABLES IN ship_lakehouse").show(truncate=False)
    count = spark2.table("ship_lakehouse._smoke_delta").count()
    print(f"[Session 2] Số dòng đọc lại từ ship_lakehouse._smoke_delta: {count}")
    spark2.sql("SELECT stt, vessel_name, dwt, route_raw FROM ship_lakehouse._smoke_delta").show(5, truncate=False)
    spark2.sql("DESCRIBE HISTORY ship_lakehouse._smoke_delta").select("version", "operation", "timestamp").show(truncate=False)
    spark2.stop()

    assert count == 10, f"Kỳ vọng 10 dòng nhưng đọc được {count}"
    print("PASS: Spark on YARN + Delta Lake + Hive Metastore hoạt động ổn định.")


if __name__ == "__main__":
    main()
