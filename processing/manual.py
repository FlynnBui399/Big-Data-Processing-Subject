"""Các điểm dừng giữa các lớp Spark cho lệnh python3 -m pipeline."""
from datetime import datetime
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4
import json

from pyspark.sql import functions as F

from processing.bronze_to_silver import job as silver
from processing.bronze_to_silver.transforms import SILVER_COLUMNS
from processing.silver_to_gold import job as gold
from processing import context


def union_activities(arrival, departure, shifting):
    """Chỉ ghép ba bảng đã chuẩn hóa từ cùng một lần nạp."""
    frames = (arrival, departure, shifting)
    combined = arrival.unionByName(departure).unionByName(shifting)
    scopes = [frame.select("activity_type", "batch_id").distinct().collect() for frame in frames]
    if any(len(group) != 1 or group[0]["activity_type"] != kind
           for group, kind in zip(scopes, ("ARRIVAL", "DEPARTURE", "SHIFTING"))):
        raise ValueError("Cần đúng ba bảng tàu đến, rời, di chuyển theo thứ tự.")
    batches = {group[0]["batch_id"] for group in scopes}
    if len(batches) != 1 or not all(batches):
        raise ValueError("Ba bảng phải thuộc cùng batch_id.")
    return combined


def write_silver(spark, silver_df, mode="init", bronze_root=silver.DEFAULT_BRONZE_ROOT,
                 silver_path=silver.DEFAULT_SILVER_PATH, audit_path=silver.DEFAULT_AUDIT_PATH,
                 register_catalog=True):
    """Ghi chính bảng đã gắn khóa và cờ trùng, không đọc lại CSV."""
    frame = silver_df.select(*SILVER_COLUMNS)
    stats = frame.agg(F.count("*"), F.countDistinct("event_key"),
                      F.collect_set("batch_id"), F.count("batch_id")).first()
    if not stats[0] or stats[0] != stats[1] or len(stats[2]) != 1 or stats[3] != stats[0]:
        raise ValueError("Cần đúng một batch Silver có khóa sự kiện duy nhất và đầy đủ.")
    batch = stats[2][0]
    result = silver.persist_silver(spark, frame, batch, mode, bronze_root, silver_path, audit_path, register_catalog)
    result.update(path=silver_path, version=result["silver_delta_version"], rows=result["silver_rows_after"])
    return result


def pinned(spark, receipt):
    """Đọc lại chính phiên bản được ghi trong biên nhận."""
    version = receipt.get("version")
    if type(version) is not int or version < 0 or not receipt.get("path"):
        raise ValueError("Cần biên nhận Delta có path và version hợp lệ.")
    return spark.read.format("delta").option("versionAsOf", version).load(receipt["path"])


def save_table(spark, frame, name, path):
    version = gold.save_and_register_delta(spark, frame, name, path)
    return {"name": name, "path": path, "version": version, "rows": frame.count()}


def check_weather_silver(df):
    if df.count() != 48672 or df.dropna().dropDuplicates(["location_id", "hour_vn"]).count() != 48672:
        raise ValueError("Cần 48.672 cặp địa điểm và giờ hợp lệ.")


def check_notices_silver(df):
    valid = df.dropna(subset=["document_id", "issued_date", "sha256"])
    if df.count() != 100 or valid.select("document_id").distinct().count() != 100:
        raise ValueError("Cần 100 thông báo có số hiệu duy nhất và ngày ban hành.")


def check_context_silver(weather_df, notices_df):
    check_weather_silver(weather_df)
    check_notices_silver(notices_df)


def silver_weather(spark, source, hdfs_path="hdfs://dinhkhuong-master:9000/lakehouse/silver/"+context.W):
    df = context.bronze_csv(spark, source, context.WEATHER_SCHEMA)
    check_weather_silver(df)
    return save_table(spark, df, context.W, hdfs_path)


def silver_notices(spark, source, hdfs_path="hdfs://dinhkhuong-master:9000/lakehouse/silver/"+context.N):
    df = context.bronze_csv(spark, source, context.NOTICE_SCHEMA)
    check_notices_silver(df)
    return save_table(spark, df, context.N, hdfs_path)


TRAFFIC = "gold_traffic_hourly_route"
DETAILS = "gold_ship_details"
FEATURES = "gold_hourly_features"
AUDIT = "ingestion_audit"
CONTEXT_INPUTS = (FEATURES, context.W, context.N)
SERVING_TABLES = (TRAFFIC, DETAILS, FEATURES, AUDIT, context.W, context.N, context.G)


def receipt(path, expected_name=None):
    data = json.loads(Path(path).read_bytes())
    if expected_name and data.get("name") != expected_name:
        raise ValueError(f"{path} phải là biên nhận của {expected_name}")
    return data


def port_frame(spark, features, weather, notices):
    for name, ref, view in [(FEATURES, features, "ship_hours"), (context.W, weather, context.W),
                            (context.N, notices, context.N)]:
        if ref.get("name") != name:
            raise ValueError(f"Thiếu bảng {name}")
        pinned(spark, ref).createOrReplaceTempView(view)
    return spark.sql(context.QUERY)


def build_port_context(spark, features, weather, notices, hdfs_path=gold.DEFAULT_GOLD_ROOT + "/" + context.G):
    sources = [receipt(path, name) for path, name in zip((features, weather, notices), CONTEXT_INPUTS)]
    port = port_frame(spark, *sources).cache()
    try:
        port.createOrReplaceTempView(context.G)
        context.check(spark.sql(context.TOTALS).first())
        result = save_table(spark, port, context.G, hdfs_path)
        return {**result, "application": spark.sparkContext.applicationId, "sources": {item["name"]: item for item in sources}}
    finally:
        port.unpersist()


def read_layers(spark, refs):
    if set(refs) != set(SERVING_TABLES):
        raise ValueError("Thiếu bảng phục vụ, kiểm tra lại biên nhận")
    return {key: pinned(spark, refs[key]) for key in SERVING_TABLES}


def verify_layers(spark, silver_report, traffic, details, port):
    """Đối soát phiên bản đã ghi và ghim bộ bảng cho lần xuất sau."""
    base = receipt(silver_report)
    version = base["silver_delta_version"]
    if version != base["version"]:
        raise ValueError("Sai phiên bản Silver")
    context_report = receipt(port, context.G)
    sources = context_report.get("sources")
    if (not isinstance(sources, dict) or set(sources) != set(CONTEXT_INPUTS)
            or any(not isinstance(sources[name], dict) or sources[name].get("name") != name
                   for name in CONTEXT_INPUTS)):
        raise ValueError("Biên nhận gold_port_context có danh sách nguồn không hợp lệ")
    refs = {
        TRAFFIC: receipt(traffic, TRAFFIC),
        DETAILS: receipt(details, DETAILS),
        context.G: context_report,
        FEATURES: sources[FEATURES],
        context.W: sources[context.W],
        context.N: sources[context.N],
        AUDIT: {"path": base["audit_path"], "version": base["audit_version"]},
    }
    tables = read_layers(spark, refs)
    events = pinned(spark, base)
    source = events.agg(F.count("*"), F.sum("dwt"), F.countDistinct("event_key")).first()
    aggregate = tables[TRAFFIC].agg(F.sum("event_count"), F.sum("total_dwt")).first()
    if (source[0] != source[2] or source[0] != aggregate[0] or source[0] != base["rows"]
            or abs(source[1] - aggregate[1]) >= 1e-4):
        raise ValueError("Silver và Gold lưu lượng lệch lượt, khóa hoặc DWT")
    detail = tables[DETAILS]
    if detail.count() != source[0] or events.select("event_key").exceptAll(detail.select("event_key")).take(1):
        raise ValueError("Gold chi tiết khác khóa Silver")
    for name in (TRAFFIC, DETAILS, FEATURES):
        if tables[name].where(~F.col("source_silver_version").eqNullSafe(F.lit(version))).take(1):
            raise ValueError(f"{name} khác phiên bản Silver v{version}")
    hours = tables[FEATURES]
    series = hours.groupBy("series_id").agg(F.count("*"), F.countDistinct("hour_ts"),
                                            F.sum("event_count"), F.count("event_count")).collect()
    if (len(series) != 5 or any(r[1] != 12168 or r[2] != 12168 or r[4] != 12168 for r in series)
            or not any(r[0] == "ALL" and r[3] == source[0] for r in series)):
        raise ValueError("Chuỗi giờ thiếu, trùng hoặc lệch Silver")
    check_context_silver(tables[context.W], tables[context.N])
    tables[context.G].createOrReplaceTempView(context.G)
    stats = spark.sql(context.TOTALS).first()
    context.check(stats)
    # Một giờ có thể bị thay bởi giờ khác mà tổng số lượt vẫn bằng nhau.
    all_hours = hours.where("series_id = 'ALL'").select("hour_ts", "event_count")
    if all_hours.exceptAll(tables[context.G].select(*all_hours.columns)).take(1):
        raise ValueError("Giờ hoặc số lượt của bối cảnh lệch chuỗi ALL")
    expected_port = port_frame(spark, refs[FEATURES], refs[context.W], refs[context.N])
    joined_port = tables[context.G].alias("g").join(expected_port.alias("e"), on="hour_ts", how="full_outer")
    if joined_port.where(
        ~F.col("g.event_count").eqNullSafe(F.col("e.event_count"))
        | ~F.col("g.points").eqNullSafe(F.col("e.points"))
        | ~F.col("g.notices_previous_day").eqNullSafe(F.col("e.notices_previous_day"))
        | F.col("g.temperature_c").isNull() | F.col("e.temperature_c").isNull()
        | (F.abs(F.col("g.temperature_c") - F.col("e.temperature_c")) >= 1e-9)
        | (F.abs(F.col("g.rain_mm") - F.col("e.rain_mm")) >= 1e-9)
        | (F.abs(F.col("g.wind_kmh") - F.col("e.wind_kmh")) >= 1e-9)
        | (F.abs(F.col("g.gust_kmh") - F.col("e.gust_kmh")) >= 1e-9)
    ).take(1):
        raise ValueError("gold_port_context không khớp các bảng nguồn đã ghim")
    audit = tables[AUDIT].filter((F.col("batch_id") == base["batch_id"]) &
                                 (F.col("silver_delta_version") == version))
    if not audit.take(1):
        raise ValueError("Không có dòng audit cho phiên bản Silver")
    return {"verified": True, "batch_id": base["batch_id"], "silver_version": version,
            "tables": refs, "hours": stats[0], "events": stats[2], "totals": list(stats),
            "application": spark.sparkContext.applicationId}


def export_consumption(spark, report, snapshot_dir):
    """Chỉ xuất tại bước bàn giao. Dùng lại chính phiên bản đã đối soát."""
    out = Path(snapshot_dir).resolve()
    gold.require_new_snapshot(out)
    report = receipt(report)
    if report.get("verified") is not True:
        raise ValueError("Cần biên nhận verify_layers thành công")
    context.check(report["totals"])
    refs = report["tables"]
    tables = read_layers(spark, refs)
    out.parent.mkdir(parents=True, exist_ok=True)
    default_fs = (spark.sparkContext._jsc.hadoopConfiguration().get("fs.defaultFS") or "").rstrip("/")
    remote = f"{default_fs}/lakehouse/gold/_serving_snapshot/{uuid4().hex}" if default_fs.startswith("hdfs://") else None
    with TemporaryDirectory(dir=out.parent) as work:
        staged = Path(work) / "snapshot"
        staged.mkdir()
        try:
            for name, df in tables.items():
                if remote:
                    target = f"{remote}/{name}"
                    df.coalesce(1).write.parquet(target)
                    subprocess.run(["hdfs", "dfs", "-get", target, str(staged / name)], check=True)
                else:
                    df.coalesce(1).write.parquet((staged / name).as_uri())
        finally:
            if remote:
                subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", remote], check=False)
        meta = {
            "batch_id_base": report["batch_id"],
            "silver_version": report["silver_version"],
            "gold_versions": {name: refs[name]["version"] for name in (TRAFFIC, DETAILS, FEATURES, context.G)},
            "exported_at": datetime.now().isoformat(timespec="seconds"),
            "yarn_application_id": report["application"],
        }
        info = {"engine": "yarn", "application": refs[context.G]["application"],
                "versions": {k: refs[k]["version"] for k in (context.W, context.N, context.G)}}
        info.update(source_sha256=context.INDEX_HASH, base_application=meta["yarn_application_id"],
                      weather_rows=48672, documents=100, hours=12168, events=115636)
        for name, data in [("_serving_meta.json", meta), ("_context.json", info)]:
            (staged / name).write_text(json.dumps(data, indent=2), encoding="utf-8")
        gold.require_new_snapshot(out)
        if out.exists():
            for item in staged.iterdir():
                item.rename(out / item.name)
        else:
            staged.rename(out)
    return {"snapshot_dir": str(out), "tables": list(tables), "silver_version": report["silver_version"]}
