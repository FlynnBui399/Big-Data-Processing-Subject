"""Benchmark so sánh CSV thô và Delta Lake/Parquet phân vùng tháng (Mục 4.5.2).

- Tách riêng hoàn toàn tại /lakehouse/benchmark/ (không đụng dữ liệu Silver/Gold phục vụ BI & AI).
- Đo cả dung lượng logic và dung lượng có nhân bản (replication = 2) trên HDFS.
- Đo thời gian truy vấn (1 lượt warm-up + 3 lượt đo, lấy trung vị) trên cùng truy vấn Q1 (3 tháng) và Q2 (1 tháng).
- Kiểm tra tự động hai định dạng trả về kết quả bằng nhau tuyệt đối 100%.
- Thử nghiệm mở rộng tải nhân bản 1x (115.636), 2x (231.272) và 5x (578.180 dòng).
"""

import argparse
import csv
import json
import statistics
import subprocess
import time
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from governance.catalog.spark_session import get_spark

SILVER_PATH = "hdfs://dinhkhuong-master:9000/lakehouse/silver/silver_ship_events"
BRONZE_CSV_PATH = "hdfs://dinhkhuong-master:9000/lakehouse/bronze/ship_schedule/20261222T212424_4fff9eb8/tau_*.csv"
BENCH_ROOT = "hdfs://dinhkhuong-master:9000/lakehouse/benchmark"
OUTPUT_DIR = Path("/workspace/processing/benchmark/outputs")

BENCH_COLS = [
    "schedule_date",
    "year_month",
    "hour_of_day",
    "route_id",
    "activity_type",
    "vessel_name",
    "call_sign",
    "dwt",
    "length_m",
    "draft_m",
    "cargo_type",
    "tug_count",
    "agent",
]


def hdfs_du_bytes(hdfs_path: str) -> tuple[int, int]:
    """Trả về (logical_bytes, replicated_bytes) trên HDFS bằng lệnh hdfs dfs -du -s."""
    out = subprocess.check_output(["hdfs", "dfs", "-du", "-s", hdfs_path], text=True).strip()
    logical, replicated = 0, 0
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[0].isdigit() and parts[1].isdigit():
            logical += int(parts[0])
            replicated += int(parts[1])
    return logical, replicated


def prepare_scale_datasets(spark: SparkSession, base_df: DataFrame, scale: int) -> tuple[str, str, int]:
    """Tạo tập CSV phẳng và tập Delta phân vùng year_month ở hệ số nhân bản scale (1x, 2x, 5x)."""
    # Nhân bản scale lần bằng crossJoin với dãy số 1..scale (gọn và chạy phân tán trên YARN).
    copies = spark.range(1, scale + 1).withColumnRenamed("id", "copy_id")
    scaled_df = base_df.crossJoin(copies)
    row_count = scaled_df.count()

    csv_path = f"{BENCH_ROOT}/scale_{scale}x/csv"
    delta_path = f"{BENCH_ROOT}/scale_{scale}x/delta"

    # Dọn thư mục benchmark cũ của mức scale này để đo chính xác dung lượng phiên bản hiện tại (không cộng dồn file cũ).
    subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", f"{BENCH_ROOT}/scale_{scale}x"], check=True)

    # CSV phẳng không phân vùng (mô phỏng lưu trữ thô dạng văn bản).
    scaled_df.repartition(4).write.mode("overwrite").option("header", "true").option("quote", '"').option("escape", '"').csv(csv_path)
    # Delta Lake (Parquet nén Snappy) phân vùng theo year_month (gom đúng 1 file/tháng để tránh small files).
    scaled_df.repartition("year_month").write.format("delta").mode("overwrite").partitionBy("year_month").save(delta_path)
    return csv_path, delta_path, row_count


def run_query_q1(df: DataFrame) -> list[tuple]:
    """Q1: Lọc 3 tháng Quý 4/2026 (2026-10..2026-12), nhóm giờ x tuyến x hoạt động."""
    res = (
        df.filter(F.col("year_month").isin("2026-10", "2026-11", "2026-12"))
        .withColumn("hour_int", F.col("hour_of_day").cast("int"))
        .groupBy("hour_int", "route_id", "activity_type")
        .agg(
            F.count("*").alias("cnt"),
            F.round(F.sum(F.coalesce(F.col("dwt").cast("double"), F.lit(0.0))), 2).alias("total_dwt"),
        )
        .orderBy("hour_int", "route_id", "activity_type")
        .collect()
    )
    return [(int(r["hour_int"]), r["route_id"], r["activity_type"], int(r["cnt"]), float(r["total_dwt"])) for r in res]


def run_query_q2(df: DataFrame) -> list[tuple]:
    """Q2: Lọc đơn 1 tháng (2026-11), xếp hạng tuyến theo số lượt và tổng DWT."""
    res = (
        df.filter(F.col("year_month") == "2026-11")
        .groupBy("route_id")
        .agg(
            F.count("*").alias("cnt"),
            F.round(F.sum(F.coalesce(F.col("dwt").cast("double"), F.lit(0.0))), 2).alias("total_dwt"),
        )
        .orderBy("route_id")
        .collect()
    )
    return [(r["route_id"], int(r["cnt"]), float(r["total_dwt"])) for r in res]


def measure_query(spark: SparkSession, loader_fn, query_fn, runs: int = 3) -> tuple[list[float], float, list[tuple]]:
    """Chạy 1 lượt warm-up + runs lượt đo độc lập (clearCache trước mỗi lượt), trả về thời gian và kết quả."""
    spark.catalog.clearCache()
    _ = query_fn(loader_fn())  # Warm-up

    timings = []
    last_result = []
    for _ in range(runs):
        spark.catalog.clearCache()
        t0 = time.perf_counter()
        last_result = query_fn(loader_fn())
        timings.append(round(time.perf_counter() - t0, 4))
    return timings, round(statistics.median(timings), 4), last_result


def main():
    parser = argparse.ArgumentParser(description="Chạy Benchmark CSV vs Delta phân vùng tháng trên YARN.")
    parser.add_argument("--scales", nargs="+", type=int, default=[1, 2, 5])
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()

    spark = get_spark("LH05-Benchmark-CSV-vs-Delta")
    try:
        app_id = spark.sparkContext.applicationId
        print(f"[START] YARN Application ID: {app_id} | Scales={args.scales} | Runs={args.runs}")

        # Lấy mốc dung lượng thực tế của 3 CSV Bronze gốc vs Delta Silver hiện tại (đối chiếu báo cáo).
        bronze_raw_logic, bronze_raw_rep = hdfs_du_bytes(BRONZE_CSV_PATH)
        silver_before_cnt = spark.read.format("delta").load(SILVER_PATH).count()

        # Đọc bản Silver version 2 cố định làm tập nguồn 1x cho phép đo công bằng.
        base_df = (
            spark.read.format("delta")
            .option("versionAsOf", 2)
            .load(SILVER_PATH)
            .withColumn("hour_of_day", F.hour("event_ts"))
            .select(*BENCH_COLS)
            .cache()
        )
        base_cnt = base_df.count()
        print(f"Tập chuẩn 1x từ Silver v2: {base_cnt} dòng | Bronze 3 CSV gốc: {bronze_raw_logic / 1048576:.2f} MB logic")

        scale_records = []
        for scale in args.scales:
            print(f"\n=== ĐANG CHẠY QUY MÔ {scale}x ===")
            csv_path, delta_path, row_count = prepare_scale_datasets(spark, base_df, scale)
            csv_logic, csv_rep = hdfs_du_bytes(csv_path)
            delta_logic, delta_rep = hdfs_du_bytes(delta_path)
            saving_pct = round((csv_logic - delta_logic) / csv_logic * 100.0, 2)

            load_csv = lambda p=csv_path: spark.read.option("header", "true").option("quote", '"').option("escape", '"').csv(p)
            load_delta = lambda p=delta_path: spark.read.format("delta").load(p)

            q1_csv_times, q1_csv_med, q1_csv_res = measure_query(spark, load_csv, run_query_q1, args.runs)
            q1_dlt_times, q1_dlt_med, q1_dlt_res = measure_query(spark, load_delta, run_query_q1, args.runs)
            assert q1_csv_res == q1_dlt_res, f"Kết quả Q1 lệch giữa CSV và Delta ở {scale}x!"

            q2_csv_times, q2_csv_med, q2_csv_res = measure_query(spark, load_csv, run_query_q2, args.runs)
            q2_dlt_times, q2_dlt_med, q2_dlt_res = measure_query(spark, load_delta, run_query_q2, args.runs)
            assert q2_csv_res == q2_dlt_res, f"Kết quả Q2 lệch giữa CSV và Delta ở {scale}x!"

            rec = {
                "scale": f"{scale}x",
                "rows": row_count,
                "storage": {
                    "csv_logical_bytes": csv_logic,
                    "csv_replicated_bytes": csv_rep,
                    "delta_logical_bytes": delta_logic,
                    "delta_replicated_bytes": delta_rep,
                    "csv_logical_mb": round(csv_logic / 1048576, 2),
                    "csv_replicated_mb": round(csv_rep / 1048576, 2),
                    "delta_logical_mb": round(delta_logic / 1048576, 2),
                    "delta_replicated_mb": round(delta_rep / 1048576, 2),
                    "storage_saving_pct": saving_pct,
                },
                "q1_3months_hour_route": {
                    "csv_runs_sec": q1_csv_times,
                    "csv_median_sec": q1_csv_med,
                    "delta_runs_sec": q1_dlt_times,
                    "delta_median_sec": q1_dlt_med,
                    "speedup": round(q1_csv_med / q1_dlt_med, 2) if q1_dlt_med > 0 else 0.0,
                    "outputs_equal": True,
                    "result_groups": len(q1_dlt_res),
                },
                "q2_1month_route_rank": {
                    "csv_runs_sec": q2_csv_times,
                    "csv_median_sec": q2_csv_med,
                    "delta_runs_sec": q2_dlt_times,
                    "delta_median_sec": q2_dlt_med,
                    "speedup": round(q2_csv_med / q2_dlt_med, 2) if q2_dlt_med > 0 else 0.0,
                    "outputs_equal": True,
                    "result_groups": len(q2_dlt_res),
                },
            }
            scale_records.append(rec)
            print(
                f"  [{scale}x | {row_count:,} dòng] Dung lượng: CSV {rec['storage']['csv_logical_mb']} MB vs Delta {rec['storage']['delta_logical_mb']} MB "
                f"(tiết kiệm {saving_pct}%) | Q1: {q1_csv_med}s vs {q1_dlt_med}s ({rec['q1_3months_hour_route']['speedup']}x) | "
                f"Q2: {q2_csv_med}s vs {q2_dlt_med}s ({rec['q2_1month_route_rank']['speedup']}x) | Diff=0"
            )

        # Xác nhận bảng Silver thật hoàn toàn không bị ảnh hưởng.
        silver_after_cnt = spark.read.format("delta").load(SILVER_PATH).count()
        assert silver_before_cnt == silver_after_cnt == 115636
        base_df.unpersist()

        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        payload = {
            "run_at": datetime.now().isoformat(timespec="seconds"),
            "yarn_application_id": app_id,
            "cluster_config": {
                "executors": 2,
                "executor_memory": "1536m",
                "executor_cores": 1,
                "driver_memory": "1536m",
                "shuffle_partitions": 8,
                "hdfs_replication": 2,
                "cache_policy": "1 warm-up + 3 timed runs, spark.catalog.clearCache() before each run",
            },
            "bronze_3csv_reference": {
                "logical_bytes": bronze_raw_logic,
                "replicated_bytes": bronze_raw_rep,
                "logical_mb": round(bronze_raw_logic / 1048576, 2),
                "replicated_mb": round(bronze_raw_rep / 1048576, 2),
            },
            "silver_integrity_verified": True,
            "benchmarks": scale_records,
        }
        (OUTPUT_DIR / "benchmark_results.json").write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")

        with (OUTPUT_DIR / "benchmark_summary.csv").open("w", encoding="utf-8-sig", newline="") as f:
            writer = csv.writer(f)
            writer.writerow([
                "scale", "rows", "csv_logical_mb", "csv_rep2_mb", "delta_logical_mb", "delta_rep2_mb",
                "storage_saving_pct", "q1_csv_median_s", "q1_delta_median_s", "q1_speedup",
                "q2_csv_median_s", "q2_delta_median_s", "q2_speedup", "outputs_equal",
            ])
            for r in scale_records:
                s = r["storage"]
                q1 = r["q1_3months_hour_route"]
                q2 = r["q2_1month_route_rank"]
                writer.writerow([
                    r["scale"], r["rows"], s["csv_logical_mb"], s["csv_replicated_mb"],
                    s["delta_logical_mb"], s["delta_replicated_mb"], s["storage_saving_pct"],
                    q1["csv_median_sec"], q1["delta_median_sec"], q1["speedup"],
                    q2["csv_median_sec"], q2["delta_median_sec"], q2["speedup"], True,
                ])

        print("\nPASS: Hoàn thành Benchmark 1x/2x/5x, kết quả CSV == Delta 100%, dữ liệu Silver thật nguyên vẹn.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
