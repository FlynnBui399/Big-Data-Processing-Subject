"""Job PySpark tạo 3 bảng Delta Gold từ phiên bản Silver cố định, đăng ký HMS và xuất snapshot phục vụ BI/AI."""

import argparse
import json
import shutil
import subprocess
from datetime import datetime
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from governance.catalog.spark_session import get_spark
from processing.silver_to_gold.aggregations import build_ship_details, build_traffic_hourly_route
from processing.silver_to_gold.timeseries import build_hourly_features

DEFAULT_SILVER_PATH = "hdfs://dinhkhuong-master:9000/lakehouse/silver/silver_ship_events"
DEFAULT_AUDIT_PATH = "hdfs://dinhkhuong-master:9000/lakehouse/silver/ingestion_audit"
DEFAULT_GOLD_ROOT = "hdfs://dinhkhuong-master:9000/lakehouse/gold"
DEFAULT_SNAPSHOT_DIR = "/workspace/consumption/serving_snapshot"


def save_and_register_delta(spark: SparkSession, df, table_name: str, hdfs_path: str, partition_col: str | None = None):
    """Ghi bảng Delta xuống HDFS và đăng ký bằng CREATE TABLE ... USING DELTA LOCATION trên Hive Metastore."""
    writer = df.write.format("delta").mode("overwrite")
    if partition_col:
        writer = writer.partitionBy(partition_col)
    writer.save(hdfs_path)

    spark.sql("CREATE DATABASE IF NOT EXISTS ship_lakehouse")
    spark.sql(f"CREATE TABLE IF NOT EXISTS ship_lakehouse.{table_name} USING DELTA LOCATION '{hdfs_path}'")
    version = int(DeltaTable.forPath(spark, hdfs_path).history(1).collect()[0]["version"])
    return version


def export_serving_snapshot(
    spark: SparkSession, gold_versions: dict, silver_version: int, gold_root: str, snapshot_dir: str,
    *, fresh_snapshot: bool = False,
):
    """Xuất bản sao Parquet gọn kèm _serving_meta.json (ghim đúng Gold version) để Streamlit/GRU đọc nhanh."""
    out = Path(snapshot_dir)
    if fresh_snapshot:
        require_new_snapshot(out)
    elif out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True, exist_ok=True)

    hdfs_snap_root = f"{gold_root.rstrip('/')}/_serving_snapshot"
    tables = {
        "gold_traffic_hourly_route": spark.read.format("delta").option("versionAsOf", gold_versions["gold_traffic_hourly_route"]).table("ship_lakehouse.gold_traffic_hourly_route"),
        "gold_ship_details": spark.read.format("delta").option("versionAsOf", gold_versions["gold_ship_details"]).table("ship_lakehouse.gold_ship_details"),
        "gold_hourly_features": spark.read.format("delta").option("versionAsOf", gold_versions["gold_hourly_features"]).table("ship_lakehouse.gold_hourly_features"),
        "ingestion_audit": spark.table("ship_lakehouse.ingestion_audit"),
    }
    for name, df in tables.items():
        # Executor ghi 1 tệp Parquet ra HDFS trước, sau đó Driver tải về thư mục snapshot cục bộ.
        hdfs_target = f"{hdfs_snap_root}/{name}"
        df.coalesce(1).write.mode("overwrite").parquet(hdfs_target)
        subprocess.run(["hdfs", "dfs", "-get", hdfs_target, str(out / name)], check=True)

    meta = {
        "batch_id_base": "20261222T212424_4fff9eb8",
        "silver_version": int(silver_version),
        "gold_versions": gold_versions,
        "exported_at": datetime.now().isoformat(timespec="seconds"),
        "yarn_application_id": spark.sparkContext.applicationId,
    }
    (out / "_serving_meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"[SNAPSHOT] Đã xuất bản phục vụ Consumption tại {out} với metadata: {meta}")


def require_new_snapshot(folder: Path):
    if folder.is_symlink() or (folder.exists() and (not folder.is_dir() or any(folder.iterdir()))):
        raise ValueError(f"Chọn thư mục snapshot mới hoặc trống: {folder}")


def main(argv=None, *, fresh_snapshot: bool = False):
    parser = argparse.ArgumentParser(description="Chạy pipeline Silver -> Delta Gold trên YARN.")
    parser.add_argument("--silver-version", type=int, default=2, help="Phiên bản Delta Silver cố định cần đọc.")
    parser.add_argument("--silver-path", default=DEFAULT_SILVER_PATH)
    parser.add_argument("--gold-root", default=DEFAULT_GOLD_ROOT)
    parser.add_argument("--snapshot-dir", default=DEFAULT_SNAPSHOT_DIR)
    args = parser.parse_args(argv)
    if fresh_snapshot:
        require_new_snapshot(Path(args.snapshot_dir))

    spark = get_spark(f"LH04-Silver-To-Gold-v{args.silver_version}")
    try:
        # Đọc đúng phiên bản Silver cố định (Time Travel) để kết quả Gold tái lập 100%.
        silver_df = (
            spark.read.format("delta")
            .option("versionAsOf", args.silver_version)
            .load(args.silver_path)
            .cache()
        )
        print(f"[START] Đọc Silver version={args.silver_version}, tổng dòng={silver_df.count()}, AppID={spark.sparkContext.applicationId}")

        gold_root = args.gold_root.rstrip("/")
        traffic_df = build_traffic_hourly_route(silver_df, args.silver_version)
        details_df = build_ship_details(silver_df, args.silver_version)
        features_df = build_hourly_features(spark, silver_df, args.silver_version)

        gold_versions = {
            "gold_traffic_hourly_route": save_and_register_delta(
                spark, traffic_df, "gold_traffic_hourly_route", f"{gold_root}/gold_traffic_hourly_route", "year_month"
            ),
            "gold_ship_details": save_and_register_delta(
                spark, details_df, "gold_ship_details", f"{gold_root}/gold_ship_details", "year_month"
            ),
            "gold_hourly_features": save_and_register_delta(
                spark, features_df, "gold_hourly_features", f"{gold_root}/gold_hourly_features", None
            ),
        }

        export_serving_snapshot(spark, gold_versions, args.silver_version, gold_root, args.snapshot_dir,
                                fresh_snapshot=fresh_snapshot)
        silver_df.unpersist()
        print(f"[DONE] Hoàn thành 3 bảng Gold trên YARN: {gold_versions}")
        return {"snapshot_dir": args.snapshot_dir, "gold_root": gold_root,
                "silver_version": args.silver_version, "gold_versions": gold_versions}
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
