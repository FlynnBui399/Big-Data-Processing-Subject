"""Unit test cho tầng Silver -> Gold (tổng hợp BI, chuẩn ISO weekday, trục giờ kín và 0% data leakage)."""

import unittest
from datetime import datetime, timedelta, timezone

VN_TZ = timezone(timedelta(hours=7))

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from governance.catalog.spark_session import get_spark
from processing.silver_to_gold.aggregations import build_ship_details, build_traffic_hourly_route
from processing.silver_to_gold.timeseries import build_hourly_features

SILVER_SCHEMA = StructType(
    [
        StructField("event_key", StringType(), False),
        StructField("activity_type", StringType(), False),
        StructField("schedule_date", DateType(), False),
        StructField("event_ts", TimestampType(), False),
        StructField("year_month", StringType(), False),
        StructField("leave_vt_ts", TimestampType(), True),
        StructField("vessel_name", StringType(), False),
        StructField("vessel_name_raw", StringType(), False),
        StructField("is_marked_star", BooleanType(), False),
        StructField("nationality", StringType(), True),
        StructField("call_sign", StringType(), True),
        StructField("dwt", DoubleType(), True),
        StructField("length_m", DoubleType(), True),
        StructField("draft_m", DoubleType(), True),
        StructField("cargo_raw", StringType(), True),
        StructField("cargo_type", StringType(), True),
        StructField("cargo_quantity", DoubleType(), True),
        StructField("cargo_unit", StringType(), True),
        StructField("anchorage_from", StringType(), True),
        StructField("anchorage_to", StringType(), True),
        StructField("tug_boats", ArrayType(StringType()), False),
        StructField("tug_count", IntegerType(), False),
        StructField("agent", StringType(), True),
        StructField("route_raw", StringType(), True),
        StructField("route_id", StringType(), False),
        StructField("route_name", StringType(), False),
        StructField("source_stt", IntegerType(), False),
        StructField("is_exact_duplicate", BooleanType(), False),
        StructField("batch_id", StringType(), False),
        StructField("ingest_ts", TimestampType(), False),
    ]
)


def sample_row(key, act, ts, route_id, route_name, dwt, tug_count=1):
    return (
        key, act, ts.date(), ts, ts.strftime("%Y-%m"), None,
        "TEST SHIP", "TEST SHIP", False, "VIET NAM", "XV01", dwt, 100.0, 5.0,
        "CONTAINER 100", "CONTAINER", 100.0, None, None, "BP1",
        ["LAI 1"] * tug_count, tug_count, "AGENT A", route_name, route_id, route_name,
        1, False, "20261222T212424_4fff9eb8", datetime(2026, 12, 22, 21, 24, 24),
    )


class GoldTransformTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("LH04-UnitTests", local=True)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_aggregations_and_zero_leakage_timeseries(self):
        # 2025-08-01 là Thứ 6 (ISO weekday = 5). Đặt tàu lúc 00:15 (2 tàu) và 02:30 (1 tàu, DWT rỗng) theo giờ VN (+07:00) -> giờ 01:00 trống.
        rows = [
            sample_row("k1", "ARRIVAL", datetime(2025, 8, 1, 0, 15, tzinfo=VN_TZ), "VUNG_TAU_THI_VAI", "Vũng Tàu - Thị Vải", 1000.0, 2),
            sample_row("k2", "DEPARTURE", datetime(2025, 8, 1, 0, 45, tzinfo=VN_TZ), "VUNG_TAU_THI_VAI", "Vũng Tàu - Thị Vải", 500.0, 1),
            sample_row("k3", "SHIFTING", datetime(2025, 8, 1, 2, 30, tzinfo=VN_TZ), "SOAI_RAP", "Soài Rạp", None, 0),
        ]
        silver_df = self.spark.createDataFrame(rows, schema=SILVER_SCHEMA)

        traffic = build_traffic_hourly_route(silver_df, silver_version=2).collect()
        self.assertEqual(sum(r["event_count"] for r in traffic), 3)
        self.assertAlmostEqual(sum(r["total_dwt"] for r in traffic), 1500.0)
        self.assertTrue(all(r["weekday"] == 5 and r["weekday_label"] == "Thứ 6" for r in traffic))

        details = build_ship_details(silver_df, silver_version=2).collect()
        self.assertEqual(len(details), 3)

        # Trục 4 giờ liên tiếp: 00h (2 lượt), 01h (0 lượt), 02h (1 lượt), 03h (0 lượt).
        feat = build_hourly_features(
            self.spark,
            silver_df,
            silver_version=2,
            start_ts="2025-08-01 00:00:00",
            end_ts="2025-08-01 03:00:00",
            focus_routes=["VUNG_TAU_THI_VAI"],
        )
        all_rows = [r for r in feat.orderBy("hour_ts").collect() if r["series_id"] == "ALL"]
        self.assertEqual(len(all_rows), 4)
        self.assertEqual([r["event_count"] for r in all_rows], [2, 0, 1, 0])
        # Kiểm tra 0% data leakage: tại giờ 02h (event_count=1), lag_1h=0 và rolling_mean_3h = avg([2, 0]) = 1.0 (chỉ nhìn t-3..t-1).
        self.assertEqual(all_rows[2]["lag_1h"], 0)
        self.assertAlmostEqual(all_rows[2]["rolling_mean_3h"], 1.0)
        # Tại giờ 03h (event_count=0), lag_1h=1 và rolling_mean_3h = avg([2, 0, 1]) = 1.0.
        self.assertEqual(all_rows[3]["lag_1h"], 1)
        self.assertAlmostEqual(all_rows[3]["rolling_mean_3h"], 1.0)


if __name__ == "__main__":
    unittest.main()
