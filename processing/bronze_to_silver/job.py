"""Job PySpark nạp dữ liệu từ Bronze sang Delta Silver, cập nhật MERGE INTO và ghi Audit."""

import argparse
from datetime import datetime
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, LongType, StringType, StructField, StructType, TimestampType

from governance.catalog.spark_session import get_spark
from processing.bronze_to_silver.transforms import build_silver_dataframe

DEFAULT_BRONZE_ROOT = "hdfs://dinhkhuong-master:9000/lakehouse/bronze/ship_schedule"
DEFAULT_SILVER_PATH = "hdfs://dinhkhuong-master:9000/lakehouse/silver/silver_ship_events"
DEFAULT_AUDIT_PATH = "hdfs://dinhkhuong-master:9000/lakehouse/silver/ingestion_audit"
DEFAULT_ROUTE_MAPPING = "/workspace/governance/schemas/route_mapping.json"

AUDIT_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("run_ts", TimestampType(), False),
        StructField("operation_type", StringType(), False),
        StructField("schedule_date_min", DateType(), False),
        StructField("schedule_date_max", DateType(), False),
        StructField("bronze_rows", LongType(), False),
        StructField("silver_rows_after", LongType(), False),
        StructField("rows_inserted", LongType(), False),
        StructField("rows_updated", LongType(), False),
        StructField("rows_deleted", LongType(), False),
        StructField("missing_call_sign_rows", LongType(), False),
        StructField("missing_route_rows", LongType(), False),
        StructField("missing_dwt_rows", LongType(), False),
        StructField("exact_duplicate_rows", LongType(), False),
        StructField("silver_delta_version", LongType(), False),
        StructField("yarn_application_id", StringType(), False),
        StructField("status", StringType(), False),
    ]
)


def register_catalog_tables(spark: SparkSession, bronze_batch_dir: str, silver_path: str, audit_path: str):
    """Đăng ký database ship_lakehouse cùng các bảng Bronze, Silver và Audit lên Hive Metastore."""
    spark.sql("CREATE DATABASE IF NOT EXISTS ship_lakehouse")

    # Đăng ký 3 bảng ngoài trỏ tới 3 CSV Bronze chuẩn (chỉ đọc).
    bronze_tables = {
        "bronze_tau_den": f"{bronze_batch_dir}/tau_den.csv",
        "bronze_tau_roi": f"{bronze_batch_dir}/tau_roi.csv",
        "bronze_tau_di_chuyen": f"{bronze_batch_dir}/tau_di_chuyen.csv",
    }
    for table_name, file_path in bronze_tables.items():
        spark.sql(f"DROP TABLE IF EXISTS ship_lakehouse.{table_name}")
        spark.sql(
            f"CREATE TABLE ship_lakehouse.{table_name} USING csv "
            f"OPTIONS (path '{file_path}', header 'true', encoding 'UTF-8')"
        )

    # Đăng ký bảng Delta Silver và Audit (dùng CREATE TABLE ... USING DELTA LOCATION).
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS ship_lakehouse.silver_ship_events "
        f"USING DELTA LOCATION '{silver_path}'"
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS ship_lakehouse.ingestion_audit "
        f"USING DELTA LOCATION '{audit_path}'"
    )


def get_latest_delta_metrics(spark: SparkSession, silver_path: str):
    """Lấy phiên bản Delta mới nhất và số dòng insert/update/delete từ _delta_log."""
    history = DeltaTable.forPath(spark, silver_path).history(1).collect()[0]
    metrics = history["operationMetrics"] or {}
    version = int(history["version"])
    inserted = int(metrics.get("numTargetRowsInserted", metrics.get("numOutputRows", 0)))
    updated = int(metrics.get("numTargetRowsUpdated", 0))
    deleted = int(metrics.get("numTargetRowsDeleted", 0))
    return version, inserted, updated, deleted


def build_scope_condition(silver_df: DataFrame) -> tuple[str, str]:
    """Tạo điều kiện lọc phân vùng year_month và phạm vi (schedule_date, activity_type) của batch."""
    months = [r["year_month"] for r in silver_df.select("year_month").distinct().collect()]
    scopes = silver_df.select("schedule_date", "activity_type").distinct().collect()

    month_list = ", ".join(f"'{m}'" for m in sorted(months))
    partition_cond = f"target.year_month IN ({month_list})"

    scope_parts = [
        f"(target.schedule_date = DATE '{r['schedule_date']}' AND target.activity_type = '{r['activity_type']}')"
        for r in scopes
    ]
    delete_scope_cond = " OR ".join(scope_parts)
    return partition_cond, delete_scope_cond


def write_audit_row(
    spark: SparkSession,
    audit_path: str,
    batch_id: str,
    operation_type: str,
    silver_df: DataFrame,
    silver_rows_after: int,
    version: int,
    inserted: int,
    updated: int,
    deleted: int,
):
    """Ghi 1 bản ghi thống kê chất lượng và kết quả chạy vào bảng Delta ingestion_audit."""
    stats = silver_df.agg(
        F.min("schedule_date").alias("dmin"),
        F.max("schedule_date").alias("dmax"),
        F.count("*").alias("bronze_rows"),
        F.sum(F.when(F.col("call_sign").isNull(), 1).otherwise(0)).alias("missing_cs"),
        F.sum(F.when(F.col("route_id") == "UNKNOWN", 1).otherwise(0)).alias("missing_route"),
        F.sum(F.when(F.col("dwt").isNull(), 1).otherwise(0)).alias("missing_dwt"),
        F.sum(F.when(F.col("is_exact_duplicate"), 1).otherwise(0)).alias("exact_dup"),
    ).collect()[0]

    row = [
        (
            f"run_{uuid4().hex[:10]}",
            batch_id,
            datetime.now(),
            operation_type,
            stats["dmin"],
            stats["dmax"],
            int(stats["bronze_rows"]),
            int(silver_rows_after),
            int(inserted),
            int(updated),
            int(deleted),
            int(stats["missing_cs"] or 0),
            int(stats["missing_route"] or 0),
            int(stats["missing_dwt"] or 0),
            int(stats["exact_dup"] or 0),
            int(version),
            spark.sparkContext.applicationId,
            "SUCCEEDED",
        )
    ]
    audit_df = spark.createDataFrame(row, schema=AUDIT_SCHEMA)
    audit_df.write.format("delta").mode("append").partitionBy("batch_id").save(audit_path)


def run_silver_job(
    spark: SparkSession,
    mode: str,
    batch_id: str,
    bronze_root: str = DEFAULT_BRONZE_ROOT,
    silver_path: str = DEFAULT_SILVER_PATH,
    audit_path: str = DEFAULT_AUDIT_PATH,
    route_mapping_path: str = DEFAULT_ROUTE_MAPPING,
    register_catalog: bool = True,
):
    """Chạy toàn bộ luồng Bronze -> Silver cho chế độ init (idempotent) hoặc merge (điều chỉnh)."""
    batch_dir = f"{bronze_root.rstrip('/')}/{batch_id}"
    silver_df = build_silver_dataframe(spark, batch_dir, route_mapping_path)
    return persist_silver(spark, silver_df, batch_id, mode, bronze_root, silver_path, audit_path, register_catalog)


def persist_silver(spark, silver_df, batch_id, mode, bronze_root, silver_path, audit_path, register_catalog):
    """Điểm ghi dùng chung cho job đầy đủ và bảng đã gắn khóa từ terminal."""
    silver_df = silver_df.cache()
    is_existing = DeltaTable.isDeltaTable(spark, silver_path)

    if mode == "init" and not is_existing:
        silver_df.write.format("delta").mode("overwrite").partitionBy("year_month").save(silver_path)
        operation_type = "INIT_LOAD"
    elif mode == "init" and is_existing:
        # Chạy lại cùng batch: dùng MERGE INTO để bảo đảm Idempotency (không nhân đôi bản ghi).
        target = DeltaTable.forPath(spark, silver_path)
        (
            target.alias("target")
            .merge(silver_df.alias("source"), "target.event_key = source.event_key")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        operation_type = "REPLAY_IDEMPOTENT"
    elif mode == "merge":
        if not is_existing:
            raise RuntimeError("Chưa có bảng Silver để MERGE INTO. Hãy chạy --mode init trước.")
        target = DeltaTable.forPath(spark, silver_path)
        partition_cond, delete_scope_cond = build_scope_condition(silver_df)
        (
            target.alias("target")
            .merge(
                silver_df.alias("source"),
                f"{partition_cond} AND target.event_key = source.event_key",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .whenNotMatchedBySourceDelete(condition=f"{partition_cond} AND ({delete_scope_cond})")
            .execute()
        )
        operation_type = "MERGE_UPDATE"
    else:
        raise ValueError(f"mode không hợp lệ: {mode}")

    version, inserted, updated, deleted = get_latest_delta_metrics(spark, silver_path)
    silver_rows_after = spark.read.format("delta").load(silver_path).count()

    write_audit_row(
        spark=spark,
        audit_path=audit_path,
        batch_id=batch_id,
        operation_type=operation_type,
        silver_df=silver_df,
        silver_rows_after=silver_rows_after,
        version=version,
        inserted=inserted,
        updated=updated,
        deleted=deleted,
    )

    if register_catalog:
        register_catalog_tables(
            spark,
            bronze_batch_dir=f"{bronze_root.rstrip('/')}/20261222T212424_4fff9eb8",
            silver_path=silver_path,
            audit_path=audit_path,
        )

    silver_df.unpersist()
    result = {
        "operation_type": operation_type,
        "batch_id": batch_id,
        "silver_path": silver_path,
        "audit_path": audit_path,
        "audit_version": int(DeltaTable.forPath(spark, audit_path).history(1).first()["version"]),
        "silver_delta_version": version,
        "silver_rows_after": silver_rows_after,
        "rows_inserted": inserted,
        "rows_updated": updated,
        "rows_deleted": deleted,
        "application_id": spark.sparkContext.applicationId,
    }
    print(f"[DONE] {result}")
    return result


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Chạy pipeline Bronze -> Delta Silver.")
    parser.add_argument("--mode", choices=["init", "merge"], required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--bronze-root", default=DEFAULT_BRONZE_ROOT)
    parser.add_argument("--silver-path", default=DEFAULT_SILVER_PATH)
    parser.add_argument("--audit-path", default=DEFAULT_AUDIT_PATH)
    parser.add_argument("--route-mapping", default=DEFAULT_ROUTE_MAPPING)
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    spark = get_spark(f"LH03-Silver-{args.mode}-{args.batch_id}")
    try:
        return run_silver_job(
            spark=spark,
            mode=args.mode,
            batch_id=args.batch_id,
            bronze_root=args.bronze_root,
            silver_path=args.silver_path,
            audit_path=args.audit_path,
            route_mapping_path=args.route_mapping,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
