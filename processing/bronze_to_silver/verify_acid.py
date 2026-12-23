"""Kiểm chứng 4 cơ chế cốt lõi của Data Lakehouse (Mục 4.4):
1. Idempotency (chạy lại cùng batch không nhân đôi dòng)
2. MERGE INTO ngày điều chỉnh 2026-12-20 (không ảnh hưởng 19 ngày khác cùng tháng 2026-12)
3. Schema Enforcement (chặn ghi sai kiểu dữ liệu hoặc thêm cột lạ)
4. Time Travel (truy vấn ngược phiên bản trước và sau MERGE)
"""

import argparse

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from governance.catalog.spark_session import get_spark
from processing.bronze_to_silver.job import (
    DEFAULT_AUDIT_PATH,
    DEFAULT_BRONZE_ROOT,
    DEFAULT_ROUTE_MAPPING,
    DEFAULT_SILVER_PATH,
    run_silver_job,
)

SANDBOX_PATH = "hdfs://dinhkhuong-master:9000/lakehouse/silver/_merge_sandbox"


def dec_other_days_snapshot(spark: SparkSession, silver_path: str):
    """Chụp thống kê 19 ngày còn lại của tháng 2026-12 (2026-12-01..2026-12-19) để đối chiếu trước/sau MERGE."""
    df = (
        spark.read.format("delta")
        .load(silver_path)
        .filter((F.col("year_month") == "2026-12") & (F.col("schedule_date") < F.lit("2026-12-20")))
    )
    rows = (
        df.groupBy("schedule_date")
        .agg(
            F.count("*").alias("cnt"),
            F.round(F.sum(F.coalesce(F.col("dwt"), F.lit(0.0))), 2).alias("total_dwt"),
            F.sum(F.crc32(F.concat_ws("|", "event_key", F.coalesce("agent", F.lit("")), F.coalesce("anchorage_to", F.lit(""))))).alias("checksum"),
        )
        .orderBy("schedule_date")
        .collect()
    )
    return [(str(r["schedule_date"]), int(r["cnt"]), float(r["total_dwt"]), int(r["checksum"])) for r in rows]


def verify_sandbox_insert_and_delete(spark: SparkSession, silver_path: str):
    """Kiểm thử thêm ca INSERT lịch mới + DELETE lịch đã hủy trong ngày 2026-12-20 trên bảng nháp riêng."""
    dec_df = (
        spark.read.format("delta")
        .load(silver_path)
        .filter(F.col("schedule_date").isin("2026-12-19", "2026-12-20"))
    )
    dec_df.write.format("delta").mode("overwrite").partitionBy("year_month").save(SANDBOX_PATH)

    day19_before = spark.read.format("delta").load(SANDBOX_PATH).filter("schedule_date = DATE '2026-12-19'").count()
    day20_orig = spark.read.format("delta").load(SANDBOX_PATH).filter("schedule_date = DATE '2026-12-20'")
    day20_before = day20_orig.count()

    # Giả lập snapshot điều chỉnh ngày 20/12: xóa dòng ARRIVAL STT=1 và thêm 1 tàu mới STT=999.
    kept = day20_orig.filter(~((F.col("activity_type") == "ARRIVAL") & (F.col("source_stt") == 1)))
    extra = (
        day20_orig.filter((F.col("activity_type") == "ARRIVAL") & (F.col("source_stt") == 2))
        .withColumn("event_key", F.lit("synthetic_new_vessel_20261220"))
        .withColumn("vessel_name", F.lit("SYNTHETIC TEST VESSEL"))
        .withColumn("source_stt", F.lit(999))
    )
    new_snapshot = kept.unionByName(extra)

    target = DeltaTable.forPath(spark, SANDBOX_PATH)
    (
        target.alias("target")
        .merge(
            new_snapshot.alias("source"),
            "target.year_month = '2026-12' AND target.event_key = source.event_key",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete(condition="target.schedule_date = DATE '2026-12-20'")
        .execute()
    )

    sandbox_after = spark.read.format("delta").load(SANDBOX_PATH)
    day19_after = sandbox_after.filter("schedule_date = DATE '2026-12-19'").count()
    day20_after = sandbox_after.filter("schedule_date = DATE '2026-12-20'").count()
    deleted_gone = sandbox_after.filter("schedule_date = DATE '2026-12-20' AND activity_type = 'ARRIVAL' AND source_stt = 1").count()
    inserted_found = sandbox_after.filter("event_key = 'synthetic_new_vessel_20261220'").count()

    assert day19_after == day19_before, "Ngày 2026-12-19 bị thay đổi!"
    assert day20_after == day20_before, "Tổng ngày 2026-12-20 sai sau (-1 xóa, +1 thêm)!"
    assert deleted_gone == 0 and inserted_found == 1, "INSERT hoặc DELETE trong MERGE sandbox không đúng!"
    print(
        f"  [PASS Sandbox INSERT+DELETE] 2026-12-19 giữ nguyên ({day19_before} -> {day19_after}), "
        f"2026-12-20 xóa 1 + thêm 1 thành công (deleted_gone={deleted_gone}, inserted_found={inserted_found})."
    )

    # Dọn bảng nháp khỏi HDFS sau khi kiểm thử.
    hadoop_conf = spark._jsc.hadoopConfiguration()
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
    fs.delete(spark._jvm.org.apache.hadoop.fs.Path(SANDBOX_PATH), True)


def main():
    parser = argparse.ArgumentParser(description="Kiểm chứng 4 cơ chế ACID trên Delta Silver.")
    parser.add_argument("--base-batch", default="20261222T212424_4fff9eb8")
    parser.add_argument("--adjust-batch", required=True)
    args = parser.parse_args()

    spark = get_spark("LH03-Verify-ACID")
    try:
        # --- CA 1: IDEMPOTENCY ---
        print("\n=== 4.4.1 KIỂM CHỨNG IDEMPOTENCY (CHẠY LẠI CÙNG BATCH CHUẨN) ===")
        count_before = spark.table("ship_lakehouse.silver_ship_events").count()
        replay = run_silver_job(spark, mode="init", batch_id=args.base_batch)
        assert replay["silver_rows_after"] == count_before, "Chạy lại cùng batch làm thay đổi tổng số dòng!"
        assert replay["rows_inserted"] == 0, f"Kỳ vọng rows_inserted=0 nhưng nhận {replay['rows_inserted']}"
        print(f"[PASS 4.4.1] Tổng dòng giữ nguyên {count_before} -> {replay['silver_rows_after']}, rows_inserted=0.")

        # --- CA 2: MERGE INTO NGÀY ĐIỀU CHỈNH 2026-12-20 ---
        print("\n=== 4.4.2 KIỂM CHỨNG MERGE INTO NGÀY 2026-12-20 ===")
        version_before_merge = int(DeltaTable.forPath(spark, DEFAULT_SILVER_PATH).history(1).collect()[0]["version"])
        other_days_before = dec_other_days_snapshot(spark, DEFAULT_SILVER_PATH)

        merge_res = run_silver_job(spark, mode="merge", batch_id=args.adjust_batch)
        other_days_after = dec_other_days_snapshot(spark, DEFAULT_SILVER_PATH)
        assert other_days_before == other_days_after, "19 ngày còn lại của tháng 2026-12 bị ảnh hưởng!"
        print(
            f"[PASS 4.4.2] MERGE batch {args.adjust_batch} xong (version {version_before_merge} -> {merge_res['silver_delta_version']}); "
            f"toàn bộ 19 ngày còn lại của tháng 2026-12 (2026-12-01..19) khớp 100% số dòng, DWT và checksum."
        )
        verify_sandbox_insert_and_delete(spark, DEFAULT_SILVER_PATH)

        # --- CA 3: SCHEMA ENFORCEMENT ---
        print("\n=== 4.4.3 KIỂM CHỨNG SCHEMA ENFORCEMENT ===")
        ver_before_bad = int(DeltaTable.forPath(spark, DEFAULT_SILVER_PATH).history(1).collect()[0]["version"])

        # 3a. Ghi sai kiểu dữ liệu (dwt là chữ thay vì DOUBLE).
        bad_type_df = (
            spark.table("ship_lakehouse.silver_ship_events")
            .limit(1)
            .withColumn("dwt", F.lit("KHONG_PHAI_SO"))
        )
        type_blocked = False
        try:
            bad_type_df.write.format("delta").mode("append").save(DEFAULT_SILVER_PATH)
        except Exception as exc:
            type_blocked = True
            print(f"  [PASS 3a] Chặn ghi sai kiểu dwt='KHONG_PHAI_SO': {type(exc).__name__}: {str(exc).splitlines()[0]}")
        assert type_blocked, "Delta phải chặn ghi sai kiểu dữ liệu!"

        # 3b. Ghi thêm cột lạ không khai báo (không bật mergeSchema).
        extra_col_df = (
            spark.table("ship_lakehouse.silver_ship_events")
            .limit(1)
            .withColumn("extra_unknown_col", F.lit("unexpected"))
        )
        extra_blocked = False
        try:
            extra_col_df.write.format("delta").mode("append").save(DEFAULT_SILVER_PATH)
        except AnalysisException as exc:
            extra_blocked = True
            print(f"  [PASS 3b] Chặn ghi cột lạ extra_unknown_col: {str(exc).splitlines()[0]}")
        assert extra_blocked, "Delta phải chặn ghi thêm cột lạ!"

        ver_after_bad = int(DeltaTable.forPath(spark, DEFAULT_SILVER_PATH).history(1).collect()[0]["version"])
        assert ver_before_bad == ver_after_bad, "Phiên bản Delta không được tăng khi ghi bị chặn!"
        print(f"[PASS 4.4.3] Schema Enforcement hoạt động đúng, version giữ nguyên = {ver_after_bad}.")

        # --- CA 4: TIME TRAVEL ---
        print("\n=== 4.4.4 KIỂM CHỨNG TIME TRAVEL (VERSION AS OF) ===")
        spark.sql("DESCRIBE HISTORY ship_lakehouse.silver_ship_events").select(
            "version", "timestamp", "operation", "operationMetrics"
        ).show(truncate=80)

        v_old = (
            spark.read.format("delta")
            .option("versionAsOf", 0)
            .load(DEFAULT_SILVER_PATH)
            .filter("schedule_date = DATE '2026-12-20'")
            .select(
                "event_key",
                "activity_type",
                "source_stt",
                "vessel_name",
                F.col("agent").alias("agent_v0"),
                F.col("anchorage_to").alias("anchorage_to_v0"),
                F.col("leave_vt_ts").alias("leave_vt_v0"),
            )
        )
        v_new = (
            spark.read.format("delta")
            .option("versionAsOf", merge_res["silver_delta_version"])
            .load(DEFAULT_SILVER_PATH)
            .filter("schedule_date = DATE '2026-12-20'")
            .select(
                "event_key",
                F.col("agent").alias("agent_new"),
                F.col("anchorage_to").alias("anchorage_to_new"),
                F.col("leave_vt_ts").alias("leave_vt_new"),
            )
        )
        diff_df = v_old.join(v_new, on="event_key", how="inner").filter(
            (F.coalesce("agent_v0", F.lit("")) != F.coalesce("agent_new", F.lit("")))
            | (F.coalesce("anchorage_to_v0", F.lit("")) != F.coalesce("anchorage_to_new", F.lit("")))
            | (F.coalesce(F.col("leave_vt_v0").cast("string"), F.lit("")) != F.coalesce(F.col("leave_vt_new").cast("string"), F.lit("")))
        )
        print("Các bản ghi ngày 2026-12-20 thay đổi nội dung giữa Version 0 và Version sau MERGE:")
        diff_df.select(
            "activity_type", "source_stt", "vessel_name",
            "agent_v0", "agent_new", "anchorage_to_v0", "anchorage_to_new", "leave_vt_v0", "leave_vt_new",
        ).orderBy("activity_type", "source_stt").show(truncate=False)
        assert diff_df.count() >= 1, "Kỳ vọng tìm thấy ít nhất 1 thay đổi giữa Version 0 và Version sau MERGE!"

        print("\nBảng ship_lakehouse.ingestion_audit:")
        spark.sql(
            "SELECT batch_id, operation_type, bronze_rows, silver_rows_after, "
            "rows_inserted, rows_updated, rows_deleted, silver_delta_version, status "
            "FROM ship_lakehouse.ingestion_audit ORDER BY run_ts"
        ).show(truncate=False)
        print("ALL PASS: Cả 4 cơ chế ACID (Idempotency, MERGE INTO, Schema Enforcement, Time Travel) đạt 100%.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
