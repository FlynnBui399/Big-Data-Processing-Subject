"""Các hàm chuẩn hóa dữ liệu từ 3 tệp CSV Bronze sang lược đồ Silver thống nhất."""

import json
from itertools import chain
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# Bảng ánh xạ chữ tiếng Việt có dấu sang không dấu (chạy trực tiếp bằng Spark SQL translate).
VN_ACCENTS = (
    "ÁÀẢÃẠĂẮẰẲẴẶÂẤẦẨẪẬĐÉÈẺẼẸÊẾỀỂỄỆÍÌỈĨỊÓÒỎÕỌÔỐỒỔỖỘƠỚỜỞỠỢÚÙỦŨỤƯỨỪỬỮỰÝỲỶỸỴ"
    "áàảãạăắằẳẵặâấầẩẫậđéèẻẽẹêếềểễệíìỉĩịóòỏõọôốồổỗộơớờởỡợúùủũụưứừửữựýỳỷỹỵ"
)
ASCII_PLAIN = (
    "AAAAAAAAAAAAAAAAADEEEEEEEEEEEIIIIIOOOOOOOOOOOOOOOOOUUUUUUUUUUUYYYYY"
    "aaaaaaaaaaaaaaaaadeeeeeeeeeeeiiiiiooooooooooooooooouuuuuuuuuuuyyyyy"
)

# Các chuỗi giả trong cột Hô hiệu cần chuẩn hóa thành NULL.
FAKE_CALL_SIGNS = ["", "KHONG", "KHÔNG", "NIL", "NONE", "N/A", "-"]

# Thứ tự 30 cột chuẩn của bảng ship_lakehouse.silver_ship_events.
SILVER_COLUMNS = [
    "event_key",
    "activity_type",
    "schedule_date",
    "event_ts",
    "year_month",
    "leave_vt_ts",
    "vessel_name",
    "vessel_name_raw",
    "is_marked_star",
    "nationality",
    "call_sign",
    "dwt",
    "length_m",
    "draft_m",
    "cargo_raw",
    "cargo_type",
    "cargo_quantity",
    "cargo_unit",
    "anchorage_from",
    "anchorage_to",
    "tug_boats",
    "tug_count",
    "agent",
    "route_raw",
    "route_id",
    "route_name",
    "source_stt",
    "is_exact_duplicate",
    "batch_id",
    "ingest_ts",
]


def clean_text(col_name: str):
    """Cắt khoảng trắng hai đầu; chuỗi rỗng đổi thành NULL."""
    trimmed = F.trim(F.col(col_name))
    return F.when(trimmed == "", F.lit(None).cast("string")).otherwise(trimmed)


def to_double(col_name: str):
    """Chuyển cột số dạng chuỗi sang DOUBLE; chuỗi rỗng đổi thành NULL."""
    return clean_text(col_name).cast("double")


def strip_vn_accents(col):
    """Đổi chữ tiếng Việt có dấu sang không dấu và viết hoa."""
    return F.upper(F.translate(col, VN_ACCENTS, ASCII_PLAIN))


def load_route_maps(route_mapping_path: str):
    """Đọc governance/schemas/route_mapping.json và tạo 2 map Spark cho route_id và route_name."""
    entries = json.loads(Path(route_mapping_path).read_text(encoding="utf-8"))
    id_pairs = list(chain.from_iterable((F.lit(x["route_raw"]), F.lit(x["route_id"])) for x in entries))
    name_pairs = list(chain.from_iterable((F.lit(x["route_raw"]), F.lit(x["route_name"])) for x in entries))
    return F.create_map(*id_pairs), F.create_map(*name_pairs)


def read_bronze_csv(spark: SparkSession, csv_path: str) -> DataFrame:
    """Đọc 1 tệp CSV Bronze (UTF-8 BOM) và loại ký tự BOM ở tên cột đầu tiên nếu có."""
    df = (
        spark.read.option("header", "true")
        .option("encoding", "UTF-8")
        .option("quote", '"')
        .option("escape", '"')
        .csv(csv_path)
    )
    first_col = df.columns[0]
    if first_col.startswith("\ufeff"):
        df = df.withColumnRenamed(first_col, first_col.lstrip("\ufeff"))
    return df


def normalize_table(df: DataFrame, activity_type: str, route_id_map, route_name_map) -> DataFrame:
    """Chuẩn hóa 1 trong 3 bảng nguồn (ARRIVAL, DEPARTURE, SHIFTING) về cùng cấu trúc cột."""
    if activity_type == "ARRIVAL":
        time_col = "Dự kiến đến VT"
        leave_vt_expr = F.when(
            clean_text("Thời gian rời VT").isNotNull(),
            F.to_timestamp(F.concat_ws(" ", F.col("Ngày lịch"), clean_text("Thời gian rời VT")), "yyyy-MM-dd HH:mm"),
        )
        anchorage_from_expr = F.lit(None).cast("string")
        anchorage_to_expr = clean_text("Vị trí neo đậu")
    elif activity_type == "DEPARTURE":
        time_col = "Dự kiến rời SG"
        leave_vt_expr = F.lit(None).cast("timestamp")
        anchorage_from_expr = clean_text("Vị trí neo đậu")
        anchorage_to_expr = F.lit(None).cast("string")
    elif activity_type == "SHIFTING":
        time_col = "Giờ dời"
        leave_vt_expr = F.lit(None).cast("timestamp")
        anchorage_from_expr = clean_text("Vị trí neo đậu Từ")
        anchorage_to_expr = clean_text("Vị trí neo đậu Đến")
    else:
        raise ValueError(f"activity_type không hợp lệ: {activity_type}")

    # 1. Chuẩn hóa Tên tàu (tách cờ * ở đầu) và Hô hiệu (rỗng hoặc KHONG -> NULL).
    vessel_raw = F.trim(F.col("Tên tàu"))
    is_marked_star = vessel_raw.startswith("*")
    vessel_clean = F.upper(F.trim(F.regexp_replace(vessel_raw, r"^\*+\s*", "")))

    call_sign_upper = F.upper(F.trim(F.coalesce(F.col("Hô hiệu"), F.lit(""))))
    call_sign_clean = F.when(call_sign_upper.isin(FAKE_CALL_SIGNS), F.lit(None).cast("string")).otherwise(call_sign_upper)

    # 2. Tách Loại hàng hóa theo con số ở CUỐI chuỗi (xử lý đúng XANG MOGAS 95 6884).
    cargo_raw = clean_text("Loại hàng hóa")
    cargo_is_empty = cargo_raw.isNull() | (F.upper(cargo_raw) == "NIL")
    qty_str = F.regexp_extract(cargo_raw, r"^(.*?)\s+(\d+(?:[.,]\d+)?)$", 2)
    name_part = F.regexp_extract(cargo_raw, r"^(.*?)\s+(\d+(?:[.,]\d+)?)$", 1)

    cargo_type = F.when(cargo_is_empty, F.lit(None).cast("string")).when(
        qty_str != "", strip_vn_accents(F.trim(name_part))
    ).otherwise(strip_vn_accents(cargo_raw))

    cargo_quantity = F.when(cargo_is_empty | (qty_str == ""), F.lit(None).cast("double")).otherwise(
        F.regexp_replace(qty_str, ",", ".").cast("double")
    )

    # 3. Tách danh sách Tàu lai theo dấu phẩy và đếm số lượng.
    tug_boats = F.expr(
        "CASE WHEN trim(coalesce(`Tàu lai`, '')) = '' THEN array() "
        "ELSE filter(transform(split(`Tàu lai`, ','), x -> trim(x)), x -> x != '') END"
    )

    # 4. Ánh xạ Tuyến luồng sang route_id và route_name chuẩn (13 giá trị, gồm UNKNOWN).
    route_key = F.trim(F.coalesce(F.col("Tuyến luồng"), F.lit("")))
    route_id = F.coalesce(route_id_map[route_key], F.lit("UNKNOWN"))
    route_name = F.coalesce(route_name_map[route_key], F.lit("Chưa xác định"))

    schedule_date = F.to_date(F.col("Ngày lịch"), "yyyy-MM-dd")
    event_ts = F.to_timestamp(F.concat_ws(" ", F.col("Ngày lịch"), F.trim(F.col(time_col))), "yyyy-MM-dd HH:mm")

    return df.select(
        F.lit(activity_type).alias("activity_type"),
        schedule_date.alias("schedule_date"),
        event_ts.alias("event_ts"),
        F.date_format(schedule_date, "yyyy-MM").alias("year_month"),
        leave_vt_expr.alias("leave_vt_ts"),
        vessel_clean.alias("vessel_name"),
        vessel_raw.alias("vessel_name_raw"),
        is_marked_star.alias("is_marked_star"),
        F.upper(clean_text("Quốc tịch")).alias("nationality"),
        call_sign_clean.alias("call_sign"),
        to_double("DWT").alias("dwt"),
        to_double("Chiều dài").alias("length_m"),
        to_double("Mớn nước").alias("draft_m"),
        cargo_raw.alias("cargo_raw"),
        cargo_type.alias("cargo_type"),
        cargo_quantity.alias("cargo_quantity"),
        F.lit(None).cast("string").alias("cargo_unit"),
        anchorage_from_expr.alias("anchorage_from"),
        anchorage_to_expr.alias("anchorage_to"),
        tug_boats.alias("tug_boats"),
        F.size(tug_boats).alias("tug_count"),
        clean_text("Đại lý").alias("agent"),
        clean_text("Tuyến luồng").alias("route_raw"),
        route_id.alias("route_id"),
        route_name.alias("route_name"),
        F.col("STT").cast("int").alias("source_stt"),
        F.col("batch_id").cast("string").alias("batch_id"),
        F.to_timestamp(F.col("ingest_ts")).alias("ingest_ts"),
    )


def add_keys_and_duplicate_flags(df: DataFrame) -> DataFrame:
    """Sinh khóa nghiệp vụ event_key (chống va chạm 170 dòng thiếu hô hiệu) và cờ trùng hệt nguồn."""
    # Không đưa agent và anchorage_to vào khóa cơ sở để MERGE INTO nhận diện đúng lệnh UPDATE
    # khi lịch điều chỉnh đổi đại lý hoặc đổi vị trí neo đậu.
    base_key = F.concat_ws(
        "|",
        F.col("schedule_date").cast("string"),
        F.col("activity_type"),
        F.coalesce(F.col("call_sign"), F.col("vessel_name")),
        F.date_format(F.col("event_ts"), "yyyy-MM-dd HH:mm"),
        F.col("route_id"),
        F.coalesce(F.round(F.col("dwt"), 1).cast("string"), F.lit("-1")),
        F.coalesce(F.round(F.col("length_m"), 2).cast("string"), F.lit("-1")),
    )

    key_window = Window.partitionBy(base_key).orderBy("source_stt")
    exact_cols = [
        "schedule_date",
        "activity_type",
        "vessel_name_raw",
        "nationality",
        "call_sign",
        "dwt",
        "length_m",
        "draft_m",
        "cargo_raw",
        "anchorage_from",
        "anchorage_to",
        "event_ts",
        "leave_vt_ts",
        "tug_boats",
        "agent",
        "route_raw",
    ]
    exact_window = Window.partitionBy(*exact_cols).orderBy("source_stt")

    return (
        df.withColumn("_occ_idx", F.row_number().over(key_window))
        .withColumn("event_key", F.sha2(F.concat_ws("|", base_key, F.col("_occ_idx")), 256))
        .withColumn("is_exact_duplicate", F.row_number().over(exact_window) > 1)
        .select(*SILVER_COLUMNS)
    )


def build_silver_dataframe(spark: SparkSession, batch_dir: str, route_mapping_path: str) -> DataFrame:
    """Đọc 3 CSV của một đợt Bronze, chuẩn hóa, hợp nhất và gắn khóa nghiệp vụ."""
    route_id_map, route_name_map = load_route_maps(route_mapping_path)
    base = batch_dir.rstrip("/")

    arrival = normalize_table(read_bronze_csv(spark, f"{base}/tau_den.csv"), "ARRIVAL", route_id_map, route_name_map)
    departure = normalize_table(read_bronze_csv(spark, f"{base}/tau_roi.csv"), "DEPARTURE", route_id_map, route_name_map)
    shifting = normalize_table(read_bronze_csv(spark, f"{base}/tau_di_chuyen.csv"), "SHIFTING", route_id_map, route_name_map)

    combined = arrival.unionByName(departure).unionByName(shifting)
    return add_keys_and_duplicate_flags(combined)
