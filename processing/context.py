"""Hourly context for the whole port. Both execution modes share one SQL query."""
import argparse
import json
from pathlib import Path
import subprocess

from ingestion.context import BRONZE, INDEX_HASH, NOTICES, ROOT, STAGE, WEATHER, validate, digest

SNAPSHOT = ROOT / "consumption/serving_snapshot"
W = "silver_weather_hourly"
N = "silver_maritime_notices"
G = "gold_port_context"
QUERY = f"""
WITH hourly AS (
  SELECT hour_vn, AVG(temperature_2m) AS temperature_c,
         AVG(precipitation) AS rain_mm, AVG(wind_speed_10m) AS wind_kmh,
         MAX(wind_gusts_10m) AS gust_kmh, COUNT(*) AS points
  FROM {W} GROUP BY hour_vn
), daily AS (
  SELECT issued_date, COUNT(*) AS issued FROM {N} GROUP BY issued_date
)
SELECT f.hour_ts, f.event_count, h.temperature_c, h.rain_mm, h.wind_kmh,
       h.gust_kmh, h.points, COALESCE(d.issued, 0) AS notices_previous_day
FROM ship_hours f JOIN hourly h ON f.hour_ts = h.hour_vn
LEFT JOIN daily d ON d.issued_date = CAST(f.hour_ts AS DATE) - 1
WHERE f.series_id = 'ALL'
"""


def check(stats):
    if tuple(stats) != (12168, 12168, 115636, 4, 4, 2400):
        raise ValueError(f"Unexpected port totals: {stats}")


TOTALS = f"""SELECT count(*), count(distinct hour_ts), sum(event_count),
             min(points), max(points), sum(notices_previous_day) FROM {G}"""


def local(snapshot, source=STAGE):
    import duckdb
    import pandas as pd
    from consumption.serving_client import load_hourly_features

    validate(source, full=source.resolve() != STAGE.resolve())
    weather = pd.read_csv(source / WEATHER, parse_dates=["hour_vn"])
    notices = pd.read_csv(source / NOTICES, parse_dates=["issued_date"])
    notices["issued_date"] = notices.issued_date.dt.date
    with duckdb.connect() as db:
        db.register(W, weather)
        db.register(N, notices)
        db.register("ship_hours", load_hourly_features("ALL", snapshot))
        db.execute(f"CREATE TABLE {G} AS " + QUERY)
        check(db.execute(TOTALS).fetchone())
        gold = db.execute(f"SELECT * FROM {G} ORDER BY hour_ts").df()
    for name, frame in [(W, weather), (N, notices), (G, gold)]:
        if name == G:
            frame["hour_ts"] = frame.hour_ts.dt.tz_localize("Asia/Ho_Chi_Minh").dt.tz_convert("UTC")
        folder = snapshot / name
        folder.mkdir(exist_ok=True)
        frame.to_parquet(folder / "context.parquet", index=False)
    return {"engine": "duckdb"}


def publish(spark, snapshot, name, frame, base="hdfs://dinhkhuong-master:9000/lakehouse"):
    from processing.silver_to_gold.job import save_and_register_delta

    if name not in (W, N, G):
        raise ValueError(f"Unknown context table: {name}")
    tier = name.split("_")[0]
    path = f"{base}/{tier}/{name}"
    version = save_and_register_delta(spark, frame, name, path)
    pinned = spark.read.format("delta").option("versionAsOf", version).load(path)
    pinned.createOrReplaceTempView(name)
    temp = f"{base}/gold/_serving_snapshot/{name}"
    pinned.coalesce(1).write.mode("overwrite").parquet(temp)
    folder = snapshot / name
    folder.mkdir(parents=True, exist_ok=True)
    subprocess.run(["hdfs", "dfs", "-get", "-f", temp + "/part-*.parquet", str(folder / "context.parquet")], check=True)
    return version


WEATHER_SCHEMA = ("location_id STRING, hour_vn TIMESTAMP, temperature_2m DOUBLE, "
    "relative_humidity_2m INT, precipitation DOUBLE, pressure_msl DOUBLE, cloud_cover INT, "
    "wind_speed_10m DOUBLE, wind_direction_10m INT, wind_gusts_10m DOUBLE")
NOTICE_SCHEMA = ("issued_date DATE, document_id STRING, issuer STRING, source_title STRING, "
    "domain STRING, source_page STRING, pdf_url STRING, local_path STRING, pages INT, bytes BIGINT, "
    "sha256 STRING, first_page_text STRING, notes STRING")


def bronze_csv(spark, path, schema):
    return (spark.read.options(header=True, mode="FAILFAST", escape='"', multiLine=True, enforceSchema=False)
            .schema(schema).csv(path))


def yarn(snapshot, meta):
    from governance.catalog.spark_session import get_spark

    spark = get_spark("Port-context")
    try:
        base = "hdfs://dinhkhuong-master:9000/lakehouse"
        weather = bronze_csv(spark, f"{BRONZE}/{WEATHER}", WEATHER_SCHEMA)
        notices = bronze_csv(spark, f"{BRONZE}/{NOTICES}", NOTICE_SCHEMA)
        if (weather.count() != 48672 or weather.dropDuplicates(["location_id", "hour_vn"]).count() != 48672
                or notices.count() != 100 or notices.select("document_id").distinct().count() != 100):
            raise ValueError("Invalid Bronze coverage")
        versions = {W: publish(spark, snapshot, W, weather, base),
                    N: publish(spark, snapshot, N, notices, base)}
        spark.read.format("delta").option("versionAsOf", meta["gold_versions"]["gold_hourly_features"]).load(
            base + "/gold/gold_hourly_features").createOrReplaceTempView("ship_hours")
        gold = spark.sql(QUERY)
        gold.createOrReplaceTempView(G)
        check(spark.sql(TOTALS).first())
        versions[G] = publish(spark, snapshot, G, gold, base)
        return {"engine": "yarn", "application": spark.sparkContext.applicationId, "versions": versions}
    finally:
        spark.stop()


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--yarn", action="store_true")
    parser.add_argument("--snapshot", type=Path, default=SNAPSHOT)
    parser.add_argument("--source", type=Path, default=STAGE)
    args = parser.parse_args(argv)
    meta = json.loads((args.snapshot / "_serving_meta.json").read_text())
    report = yarn(args.snapshot, meta) if args.yarn else local(args.snapshot, args.source)
    if args.source.resolve() != STAGE.resolve():
        report["collection_sha256"] = digest(args.source / "SHA256SUMS.txt")
    report.update(source_sha256=INDEX_HASH, base_application=meta["yarn_application_id"],
                  weather_rows=48672, documents=100, hours=12168, events=115636)
    (args.snapshot / "_context.json").write_text(json.dumps(report, indent=2))
    print(report)
    return report


if __name__ == "__main__":
    main()
