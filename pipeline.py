"""Gọi một hàm Bronze → Gold và lưu đầu ra cho lệnh tiếp theo."""

import argparse
from contextlib import redirect_stdout
from importlib import import_module
from importlib.util import find_spec
from inspect import signature
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys


ROOT = Path(__file__).resolve().parent
ROUTE_MAPPING = ROOT / "governance/schemas/route_mapping.json"

# Tên lệnh, hàm trong repo, tham số nhận --input.
FUNCTIONS = {
    "union_activities": ("processing.manual:union_activities", "arrival"),
    "write_silver": ("processing.manual:write_silver", "silver_df"),
    "silver_weather": ("processing.manual:silver_weather", "source"),
    "silver_notices": ("processing.manual:silver_notices", "source"),
    "build_port_context": ("processing.manual:build_port_context", "features"),
    "verify_layers": ("processing.manual:verify_layers", "silver_report"),
    "export_consumption": ("processing.manual:export_consumption", "report"),
    **{name: (f"ingestion.manual:{name}", "source") for name in (
        "prepare_ships", "prepare_weather", "prepare_notices", "publish_context",
    )},
    "command_prefix": ("ingestion.hdfs:command_prefix", "command"),
    "hdfs": ("ingestion.hdfs:hdfs", "command"),
    "check_remote": ("ingestion.hdfs:check_remote", "remote"),
    "publish": ("ingestion.hdfs:publish", "folder"),
    "clean_text": ("processing.bronze_to_silver.transforms:clean_text", None),
    "to_double": ("processing.bronze_to_silver.transforms:to_double", None),
    "strip_vn_accents": ("processing.bronze_to_silver.transforms:strip_vn_accents", None),
    "load_route_maps": ("processing.bronze_to_silver.transforms:load_route_maps", "route_mapping_path"),
    "read_bronze_csv": ("processing.bronze_to_silver.transforms:read_bronze_csv", "csv_path"),
    "normalize_table": ("processing.bronze_to_silver.transforms:normalize_table", "df"),
    "add_keys_and_duplicate_flags": ("processing.bronze_to_silver.transforms:add_keys_and_duplicate_flags", "df"),
    "build_silver_dataframe": ("processing.bronze_to_silver.transforms:build_silver_dataframe", "batch_dir"),
    "register_catalog_tables": ("processing.bronze_to_silver.job:register_catalog_tables", "bronze_batch_dir"),
    "get_latest_delta_metrics": ("processing.bronze_to_silver.job:get_latest_delta_metrics", "silver_path"),
    "build_scope_condition": ("processing.bronze_to_silver.job:build_scope_condition", "silver_df"),
    "write_audit_row": ("processing.bronze_to_silver.job:write_audit_row", "silver_df"),
    "run_silver_job": ("processing.bronze_to_silver.job:run_silver_job", "bronze_root"),
    "parse_args": ("processing.bronze_to_silver.job:parse_args", None),
    "silver.main": ("processing.bronze_to_silver.job:main", None),
    "iso_weekday": ("processing.silver_to_gold.aggregations:iso_weekday", None),
    "weekday_label_expr": ("processing.silver_to_gold.aggregations:weekday_label_expr", None),
    "build_traffic_hourly_route": ("processing.silver_to_gold.aggregations:build_traffic_hourly_route", "silver_df"),
    "build_ship_details": ("processing.silver_to_gold.aggregations:build_ship_details", "silver_df"),
    "build_hourly_features": ("processing.silver_to_gold.timeseries:build_hourly_features", "silver_df"),
    "aggregate_hourly": ("processing.silver_to_gold.timeseries:aggregate_hourly", "df"),
    "save_and_register_delta": ("processing.silver_to_gold.job:save_and_register_delta", "df"),
    "export_serving_snapshot": ("processing.silver_to_gold.job:export_serving_snapshot", None),
    "gold.main": ("processing.silver_to_gold.job:main", None),
    "check": ("processing.context:check", "stats"),
    "local": ("processing.context:local", "snapshot"),
    "yarn": ("processing.context:yarn", "snapshot"),
    "context.publish": ("processing.context:publish", "frame"),
    "context.main": ("processing.context:main", None),
}
COLUMN_FUNCTIONS = {
    "clean_text": "col_name", "to_double": "col_name", "strip_vn_accents": "col",
    "iso_weekday": "date_col", "weekday_label_expr": "weekday_col",
}
FRAME_PARAMETERS = {"arrival", "departure", "shifting", "df", "silver_df", "frame"}
SPARK_PATHS = {"csv_path", "batch_dir", "bronze_batch_dir", "bronze_root", "silver_path", "audit_path", "hdfs_path", "gold_root"}
LOCAL_PATHS = {"folder", "snapshot", "source"}
OUTPUT_ARGUMENTS = {"save_and_register_delta": "hdfs_path", "write_audit_row": "audit_path",
                    "export_serving_snapshot": "snapshot_dir"}
NATIVE_ARGUMENTS = {"hdfs", "parse_args", "silver.main", "gold.main", "context.main"}


def read_json(path):
    return json.loads(Path(path).read_bytes())


def receipt_source(path, *, bronze=False):
    if not isinstance(path, str) or not path.endswith(".json") or "://" in path:
        return path, None
    receipt = read_json(path)
    if bronze:
        source = receipt.get("uri") or "hdfs://" + receipt["remote"]
        return source, None
    source = receipt.get("silver_path") or receipt.get("path")
    if not source:
        raise ValueError(f"Bản ghi {path} thiếu đường dẫn bảng.")
    silver_ver = receipt.get("silver_delta_version")
    ver = receipt.get("version")
    if silver_ver is not None and ver is not None and silver_ver != ver:
        raise ValueError(f"Bản ghi {path} lệch phiên bản Delta: {ver} != {silver_ver}.")
    return source, silver_ver if silver_ver is not None else ver


def spark_path(path):
    path = str(path)
    if "://" in path or path.startswith("file:"):
        return path
    if path == "/lakehouse" or path.startswith("/lakehouse/"):
        return "hdfs://" + path
    return Path(path).resolve().as_uri()


def read_frame(spark, path, data_format, version):
    uri = spark_path(path)
    if data_format is None:
        if str(path).lower().endswith(".csv"):
            data_format = "csv"
        else:
            log = spark._jvm.org.apache.hadoop.fs.Path(uri.rstrip("/") + "/_delta_log")
            fs = log.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
            data_format = "delta" if fs.exists(log) else "parquet"
    reader = spark.read.format(data_format)
    if data_format == "delta":
        if version is None:
            from delta.tables import DeltaTable

            version = int(DeltaTable.forPath(spark, uri).history(1).first()["version"])
        reader = reader.option("versionAsOf", version)
    if data_format == "csv":
        reader = reader.options(header=True, encoding="UTF-8", quote='"', escape='"')
    return reader.load(uri), version


def keyword_arguments(args, input_field):
    keywords = read_json(args.arguments) if args.arguments else {}
    if not isinstance(keywords, dict):
        raise ValueError("--arguments cần một tệp JSON dạng object.")
    for item in args.arg:
        name, separator, value = item.partition("=")
        if not separator or not name:
            raise ValueError("--arg dùng dạng TÊN=GIÁ_TRỊ.")
        try:
            keywords[name] = json.loads(value)
        except json.JSONDecodeError:
            keywords[name] = value
    if args.input is not None and input_field:
        keywords[input_field] = args.input
    if args.activity is not None:
        keywords["activity_type"] = args.activity
    return keywords


def hdfs_operation(name, function, keywords, remainder):
    from ingestion.hdfs import DEFAULT_ROOT
    from ingestion.validation import verify_batch

    if name in {"command_prefix", "hdfs"}:
        command = keywords.pop("command", "dfs")
        if isinstance(command, str) and command.endswith(".json"):
            command = read_json(command)
        if isinstance(command, list) and command:
            command = {"org.apache.hadoop.fs.FsShell": "dfs", "org.apache.hadoop.hdfs.tools.GetConf": "getconf"}.get(
                command[-1], command[-1])
        if command not in ("dfs", "getconf"):
            raise ValueError("Chọn dfs hoặc getconf cho lệnh Hadoop.")
        if name == "command_prefix":
            return function(command, **keywords)
        result = function(command, *remainder, **keywords)
        return {"returncode": result.returncode, "stdout": result.stdout, "stderr": result.stderr}
    if name == "publish":
        folder = Path(keywords.pop("folder"))
        root = keywords.pop("root", DEFAULT_ROOT)
        function(folder, root, **keywords)
        remote = f"{root.rstrip('/')}/{folder.name}"
        return {"remote": remote, "uri": "hdfs://" + remote, "batch_id": folder.name,
                "folder": str(folder.resolve())}

    remote = keywords["remote"]
    folder = keywords.pop("folder", None)
    if remote.endswith(".json") and not remote.startswith("hdfs:"):
        receipt = read_json(remote)
        keywords["remote"] = receipt["remote"]
        folder = folder or receipt.get("folder")
    if "expected" not in keywords:
        if folder is None:
            raise ValueError("Dùng bản ghi JSON từ publish hoặc truyền --arg folder=THƯ_MỤC_BATCH.")
        keywords["expected"] = verify_batch(Path(folder))
    elif isinstance(keywords["expected"], str):
        keywords["expected"] = read_json(keywords["expected"])
    function(**keywords)
    return {"ok": True, "remote": keywords["remote"]}


def spark_operation(args, function, keywords, spark):
    from pyspark.sql import functions as F

    name = args.function
    parameters = signature(function).parameters
    if "spark" in parameters:
        keywords["spark"] = spark
    explicit_version = args.silver_version if args.silver_version is not None else keywords.get("silver_version")
    frame_versions = {}
    for field in (FRAME_PARAMETERS | {"batch_dir", "bronze_batch_dir", "silver_path"}) & keywords.keys():
        keywords[field], receipt_version = receipt_source(keywords[field], bronze=field in {"batch_dir", "bronze_batch_dir"})
        if receipt_version is not None:
            frame_versions[field] = receipt_version
    read_versions = {}
    for field in FRAME_PARAMETERS & keywords.keys():
        target_version = explicit_version if explicit_version is not None else frame_versions.get(field)
        keywords[field], actual_version = read_frame(spark, keywords[field], args.input_format, target_version)
        if actual_version is not None:
            read_versions[field] = actual_version
    if "silver_version" in parameters:
        if explicit_version is not None:
            keywords["silver_version"] = explicit_version
        elif "silver_df" in read_versions:
            keywords["silver_version"] = read_versions["silver_df"]
        elif "silver_path" in frame_versions:
            keywords["silver_version"] = frame_versions["silver_path"]
        elif len(read_versions) == 1:
            keywords["silver_version"] = next(iter(read_versions.values()))
        else:
            keywords["silver_version"] = None
    for field in SPARK_PATHS & keywords.keys():
        keywords[field] = spark_path(keywords[field])
    if name == "build_silver_dataframe":
        keywords.setdefault("route_mapping_path", str(ROUTE_MAPPING))
    if name == "run_silver_job" and "route_mapping" in keywords:
        keywords.setdefault("route_mapping_path", keywords.pop("route_mapping"))
    if name in COLUMN_FUNCTIONS:
        if not args.input or not args.column:
            raise ValueError(f"{name} cần --input và --column.")
        path, receipt_version = receipt_source(args.input)
        frame, _ = read_frame(spark, path, args.input_format, receipt_version if explicit_version is None else explicit_version)
        field = COLUMN_FUNCTIONS[name]
        keywords[field] = args.column if field == "col_name" else F.col(args.column)
        return frame.withColumn(args.as_column or args.column, function(**keywords))
    if name == "load_route_maps":
        route_ids, route_names = function(**keywords)
        return spark.range(1).select(route_ids.alias("route_id_map"), route_names.alias("route_name_map")).first().asDict()
    if name in {"silver_weather", "silver_notices"}:
        if str(keywords["source"]).endswith(".json"):
            key = "weather" if name == "silver_weather" else "notices"
            keywords["source"] = read_json(keywords["source"])[key]
        keywords["source"] = spark_path(keywords["source"])
    if name == "normalize_table":
        if args.maps:
            maps = read_json(args.maps)
            for field in ("route_id_map", "route_name_map"):
                keywords[field] = F.create_map(*(F.lit(cell) for pair in maps[field].items() for cell in pair))
        else:
            from processing.bronze_to_silver.transforms import load_route_maps

            keywords["route_id_map"], keywords["route_name_map"] = load_route_maps(
                keywords.pop("route_mapping_path", str(ROUTE_MAPPING)))
    if name == "aggregate_hourly":
        frame = keywords["df"]
        if "hour_ts" not in frame.columns:
            keywords["df"] = frame.withColumn("hour_ts", F.date_trunc("hour", "event_ts"))
        keywords["series_col"] = F.col(args.column) if args.column else F.lit(keywords.pop("series", "ALL"))
    for field in LOCAL_PATHS & keywords.keys():
        if field == "source" and name in ("silver_weather", "silver_notices"):
            continue
        keywords[field] = Path(keywords[field])
    return function(**keywords)


def invoke(args, remainder):
    name = args.function
    target, input_field = FUNCTIONS[name]
    module, function_name = target.split(":")
    function = getattr(import_module(module), function_name)
    keywords = keyword_arguments(args, input_field)
    if remainder and name not in NATIVE_ARGUMENTS:
        raise ValueError(f"{name} dùng --arg TÊN=GIÁ_TRỊ cho tham số bổ sung.")
    if module == "ingestion.manual":
        return function(**keywords), args.output
    if module == "ingestion.hdfs":
        return hdfs_operation(name, function, keywords, remainder), args.output
    if name in NATIVE_ARGUMENTS:
        if keywords or args.input:
            raise ValueError(f"Truyền tham số gốc của {name} sau dấu --.")
        if name == "gold.main":
            if not any(token == "--snapshot-dir" or token.startswith("--snapshot-dir=") for token in remainder):
                raise ValueError("gold.main cần một thư mục mới qua --snapshot-dir sau dấu --.")
            result = function(remainder, fresh_snapshot=True)
        else:
            result = function(remainder)
        return vars(result) if isinstance(result, argparse.Namespace) else result, args.output
    if name == "check":
        keywords["stats"] = read_json(keywords["stats"]) if isinstance(keywords["stats"], str) else keywords["stats"]
        function(**keywords)
        return {"ok": True}, args.output
    if name in ("local", "yarn"):
        snapshot = Path(keywords["snapshot"])
        keywords["snapshot"] = snapshot
        if name == "yarn" and "meta" not in keywords:
            keywords["meta"] = read_json(snapshot / "_serving_meta.json")
        if isinstance(keywords.get("meta"), str):
            keywords["meta"] = read_json(keywords["meta"])
        if "source" in keywords:
            keywords["source"] = Path(keywords["source"])
        return {**function(**keywords), "snapshot_dir": str(snapshot)}, args.output

    output = args.output
    destination = OUTPUT_ARGUMENTS.get(name)
    if destination and destination not in keywords and output:
        keywords[destination], output = output, None
    if name == "export_consumption":
        from processing.silver_to_gold.job import require_new_snapshot

        if "snapshot_dir" not in keywords:
            if not output:
                raise ValueError("Cần chọn thư mục mới qua --output.")
            keywords["snapshot_dir"], output = output, None
        require_new_snapshot(Path(keywords["snapshot_dir"]))
    if name == "export_serving_snapshot":
        if args.input:
            versions = read_json(args.input)
            for field in ("gold_versions", "silver_version", "gold_root"):
                if field in versions:
                    keywords.setdefault(field, versions[field])
        from processing.silver_to_gold.job import require_new_snapshot

        require_new_snapshot(Path(keywords["snapshot_dir"]))
        keywords["fresh_snapshot"] = True
    from governance.catalog.spark_session import get_spark
    from pyspark.sql import DataFrame

    spark = get_spark(name, local=args.local)
    try:
        result = spark_operation(args, function, keywords, spark)
        if isinstance(result, DataFrame):
            if not output:
                raise ValueError(f"{name} tạo bảng, hãy chỉ định --output.")
            data_format = args.output_format or ("csv" if output.lower().endswith(".csv") else "parquet")
            writer = result.write.mode("errorifexists")
            if data_format == "csv":
                writer = writer.option("header", True)
            writer.format(data_format).save(spark_path(output))
            return {"path": output, "format": data_format}, None
        if name == "get_latest_delta_metrics":
            result = dict(zip(("version", "inserted", "updated", "deleted"), result))
        if name == "build_scope_condition":
            result = dict(zip(("partition_cond", "delete_scope_cond"), result))
        if destination:
            result = {destination: str(keywords[destination]), "result": result}
            if name == "save_and_register_delta":
                result.update(path=result[destination], version=result["result"], name=keywords["table_name"])
        if name == "context.publish":
            result = {"name": keywords["name"], "version": result, "snapshot_dir": str(keywords["snapshot"])}
        return {"ok": True} if result is None else result, output
    finally:
        spark.stop()


def parse_cli(argv):
    parser = argparse.ArgumentParser(description=__doc__, epilog="Ví dụ: python3 -m pipeline command_prefix --input dfs --output prefix.json")
    parser.add_argument("function", nargs="?", choices=FUNCTIONS)
    parser.add_argument("--list", action="store_true", help=f"Liệt kê {len(FUNCTIONS)} hàm có thể gọi.")
    parser.add_argument("--input", help="Đường dẫn hoặc giá trị đầu vào chính.")
    parser.add_argument("--output", help="Đường dẫn bảng hoặc tệp kết quả.")
    parser.add_argument("--arguments", help="Tệp JSON chứa đối số bổ sung.")
    parser.add_argument("--arg", action="append", default=[], metavar="TÊN=GIÁ_TRỊ")
    parser.add_argument("--column", help="Cột được xử lý hoặc dùng làm mã chuỗi.")
    parser.add_argument("--as-column", help="Tên cột kết quả. Mặc định thay cột đang chọn.")
    parser.add_argument("--activity", choices=("ARRIVAL", "DEPARTURE", "SHIFTING"))
    parser.add_argument("--maps", help="JSON từ load_route_maps, dùng cho normalize_table.")
    parser.add_argument("--silver-version", type=int)
    parser.add_argument("--input-format", choices=("csv", "parquet", "delta"))
    parser.add_argument("--output-format", choices=("csv", "parquet", "delta"))
    parser.add_argument("--local", action="store_true", help="Chạy Spark trong một máy cho các phép biến đổi bảng.")
    if "--" in argv:
        boundary = argv.index("--")
        remainder, argv = argv[boundary + 1:], argv[:boundary]
    else:
        remainder = []
    args = parser.parse_args(argv)
    if not args.function and not args.list:
        parser.error("Chọn tên hàm hoặc dùng --list.")
    return args, remainder


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    args, remainder = parse_cli(argv)
    if args.list:
        print("\n".join(FUNCTIONS))
        return 0
    needs_spark = not FUNCTIONS[args.function][0].startswith("ingestion.") and args.function not in {"command_prefix", "hdfs", "check_remote", "publish", "check", "local"}
    if args.function == "context.main" and "--yarn" not in remainder:
        needs_spark = False
    try:
        if needs_spark and find_spec("pyspark") is None:
            launcher = shutil.which("spark-submit")
            if not launcher or os.environ.get("SHIP_PIPELINE_SPARK_SUBMITTED"):
                raise RuntimeError("Cần Spark. Chạy lệnh trong container master hoặc cài PySpark phù hợp.")
            options = ["--master", "local[2]", "--conf", "spark.sql.catalogImplementation=in-memory"] if args.local else []
            env = {**os.environ, "SHIP_PIPELINE_SPARK_SUBMITTED": "1"}
            return subprocess.run([launcher, *options, str(Path(__file__).resolve()), *argv], env=env).returncode
        with redirect_stdout(sys.stderr):
            result, output = invoke(args, remainder)
        encoded = json.dumps(result, ensure_ascii=False, indent=2, default=str) + "\n"
        if output:
            path = Path(output)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(encoded, encoding="utf-8")
            print(f"Đã lưu {output}")
        else:
            print(encoded, end="")
    except Exception as error:
        print(f"{args.function}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    raise SystemExit(main())
