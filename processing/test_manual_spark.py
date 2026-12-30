import unittest
from tempfile import TemporaryDirectory
from pathlib import Path

from governance.catalog.spark_session import get_spark


class ManualLayerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("ManualLayers", local=True)
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_union_requires_each_activity_and_same_batch(self):
        from processing.manual import union_activities

        def frame(kind, batch="abc"):
            return self.spark.createDataFrame([(kind, batch)], ["activity_type", "batch_id"])

        arrival = frame("ARRIVAL")
        departure = frame("DEPARTURE")
        shifting = frame("SHIFTING")
        self.assertEqual(union_activities(arrival, departure, shifting).count(), 3)
        for bad in (frame("ARRIVAL"), frame("SHIFTING", "other")):
            with self.assertRaises(ValueError):
                union_activities(arrival, departure, bad)

    def test_read_delta_receipt_pins_old_version(self):
        from processing.manual import pinned

        with TemporaryDirectory() as tmp:
            uri = Path(tmp, "delta").as_uri()
            for value in ("v0", "v1"):
                self.spark.createDataFrame([(value,)], ["x"]).write.format("delta").mode("overwrite").save(uri)
            self.assertEqual(pinned(self.spark, {"path": uri, "version": 0}).first()["x"], "v0")
            with self.assertRaises(ValueError):
                pinned(self.spark, {"path": uri})

    def test_invalid_context_does_not_write_delta(self):
        from processing.manual import silver_weather, silver_notices

        with TemporaryDirectory() as tmp:
            for name, function in (("weather", silver_weather), ("notices", silver_notices)):
                csv = Path(tmp, name + ".csv")
                from processing import context

                schema = context.WEATHER_SCHEMA if name == "weather" else context.NOTICE_SCHEMA
                header = ",".join(field.split()[0] for field in schema.split(","))
                csv.write_text(header + "\n", encoding="utf-8")
                with self.assertRaises(ValueError):
                    function(self.spark, csv.as_uri(), Path(tmp, "bad").as_uri())
                self.assertFalse(Path(tmp, "bad").exists())

    def test_no_export_without_verification_or_over_existing_folder(self):
        from processing.manual import export_consumption

        with TemporaryDirectory() as tmp:
            folder = Path(tmp, "snapshot")
            marker = Path(tmp, "report.json")
            marker.write_text('{"verified": false}', encoding="utf-8")
            with self.assertRaises(ValueError):
                export_consumption(self.spark, marker, folder)
            self.assertFalse(folder.exists())
            folder.mkdir()
            keep = folder / "keep.txt"
            keep.write_text("keep", encoding="utf8")
            with self.assertRaisesRegex(ValueError, "snapshot"):
                export_consumption(self.spark, marker, folder)
            self.assertEqual(keep.read_text(encoding="utf8"), "keep")

    def test_verify_rejects_missing_receipts_and_bad_table_names(self):
        from processing.manual import read_layers, receipt

        with TemporaryDirectory() as tmp:
            path = Path(tmp, "bad.json")
            path.write_text('{"name": "details"}')
            with self.assertRaises(ValueError):
                receipt(path, "features")
            with self.assertRaises(ValueError):
                read_layers(self.spark, {})

    def test_spark_operation_pins_gold_receipt_version_without_leaking_across_frames(self):
        import json
        from pipeline import parse_cli, spark_operation
        from processing.bronze_to_silver.transforms import clean_text
        from processing.manual import union_activities

        with TemporaryDirectory() as tmp:
            t_uri = Path(tmp, "tbl").as_uri()
            self.spark.createDataFrame([("  v0  ",)], ["name"]).write.format("delta").save(t_uri)
            self.spark.createDataFrame([("  v1  ",)], ["name"]).write.format("delta").mode("overwrite").save(t_uri)
            rcpt = Path(tmp, "tbl.json")
            rcpt.write_text(json.dumps({"path": t_uri, "version": 0}), encoding="utf-8")
            args, _ = parse_cli(["clean_text", "--input", str(rcpt), "--column", "name"])
            self.assertEqual(spark_operation(args, clean_text, {}, self.spark).first()["name"], "v0")

            a_uri, d_uri, s_uri = (Path(tmp, k).as_uri() for k in ("arr", "dep", "shf"))
            self.spark.createDataFrame([("ARRIVAL", "b0")], ["activity_type", "batch_id"]).write.format("delta").save(a_uri)
            self.spark.createDataFrame([("ARRIVAL", "b1")], ["activity_type", "batch_id"]).write.format("delta").mode("overwrite").save(a_uri)
            self.spark.createDataFrame([("DEPARTURE", "stale")], ["activity_type", "batch_id"]).write.format("delta").save(d_uri)
            self.spark.createDataFrame([("DEPARTURE", "b0")], ["activity_type", "batch_id"]).write.format("delta").mode("overwrite").save(d_uri)
            self.spark.createDataFrame([("SHIFTING", "stale")], ["activity_type", "batch_id"]).write.format("delta").save(s_uri)
            self.spark.createDataFrame([("SHIFTING", "b0")], ["activity_type", "batch_id"]).write.format("delta").mode("overwrite").save(s_uri)
            a_rcpt = Path(tmp, "arr.json")
            a_rcpt.write_text(json.dumps({"path": a_uri, "version": 0}), encoding="utf-8")
            args, _ = parse_cli([
                "union_activities", "--input", str(a_rcpt),
                "--arg", f"departure={d_uri}", "--arg", f"shifting={s_uri}",
            ])
            combined = spark_operation(args, union_activities, {"arrival": str(a_rcpt), "departure": d_uri, "shifting": s_uri}, self.spark)
            self.assertEqual(combined.count(), 3)

    def test_write_silver_persists_keyed_frame_without_reading_csv_and_rejects_bad_keys(self):
        from datetime import datetime
        from processing.manual import write_silver
        from processing.silver_to_gold.tests.test_gold import SILVER_SCHEMA, VN_TZ, sample_row

        with TemporaryDirectory() as tmp:
            rows = [
                sample_row("k1", "ARRIVAL", datetime(2025, 8, 1, 0, 15, tzinfo=VN_TZ), "VUNG_TAU_THI_VAI", "Vũng Tàu - Thị Vải", 1000.0, 1),
                sample_row("k2", "DEPARTURE", datetime(2025, 8, 1, 1, 15, tzinfo=VN_TZ), "SOAI_RAP", "Soài Rạp", 500.0, 1),
            ]
            df = self.spark.createDataFrame(rows, schema=SILVER_SCHEMA)
            res = write_silver(
                self.spark, df,
                bronze_root=Path(tmp, "missing_bronze").as_uri(),
                silver_path=Path(tmp, "silver").as_uri(),
                audit_path=Path(tmp, "audit").as_uri(),
                register_catalog=False,
            )
            self.assertEqual(res["rows"], 2)
            self.assertEqual(res["version"], 0)
            self.assertEqual(res["audit_version"], 0)

            dup = self.spark.createDataFrame([rows[0], rows[0]], schema=SILVER_SCHEMA)
            with self.assertRaises(ValueError):
                write_silver(
                    self.spark, dup,
                    silver_path=Path(tmp, "silver_dup").as_uri(),
                    audit_path=Path(tmp, "audit_dup").as_uri(),
                    register_catalog=False,
                )

    def test_verify_layers_rejects_tampered_port_sources_and_invalid_context_silver(self):
        import json
        from processing import context as ctx
        from processing.manual import DETAILS, FEATURES, TRAFFIC, verify_layers

        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            dummy_uri = (base / "dummy").as_uri()
            self.spark.createDataFrame([(1,)], ["x"]).write.format("delta").save(dummy_uri)
            ref = lambda name: {"name": name, "path": dummy_uri, "version": 0}
            s_path = base / "silver.json"
            s_path.write_text(json.dumps({
                "path": dummy_uri, "version": 0, "silver_delta_version": 0,
                "audit_path": dummy_uri, "audit_version": 0, "batch_id": "b", "rows": 1,
            }), encoding="utf-8")
            t_path = base / "traffic.json"
            t_path.write_text(json.dumps(ref(TRAFFIC)), encoding="utf-8")
            d_path = base / "details.json"
            d_path.write_text(json.dumps(ref(DETAILS)), encoding="utf-8")
            p_path = base / "port.json"
            # Tampered sources attempts to overwrite TRAFFIC key
            p_path.write_text(json.dumps({
                "name": ctx.G, "path": dummy_uri, "version": 0, "application": "app_1",
                "sources": {TRAFFIC: ref(TRAFFIC), FEATURES: ref(FEATURES), ctx.W: ref(ctx.W), ctx.N: ref(ctx.N)},
            }), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "sources|nguồn|biên nhận"):
                verify_layers(self.spark, s_path, t_path, d_path, p_path)

    def test_verify_layers_validates_weather_and_notices_silver_tables(self):
        from processing.manual import check_context_silver

        bad_w = self.spark.createDataFrame([("VUNG_TAU", "2025-08-01 00:00:00")], ["location_id", "hour_vn"])
        bad_n = self.spark.createDataFrame([("DOC1", "2025-08-01", "abc")], ["document_id", "issued_date", "sha256"])
        with self.assertRaises(ValueError):
            check_context_silver(bad_w, bad_n)

    def test_export_consumption_pins_v0_after_v1_write_and_supports_existing_empty_dir(self):
        import json
        import os
        from unittest.mock import patch
        from processing import context as ctx
        from processing.manual import AUDIT, DETAILS, FEATURES, SERVING_TABLES, TRAFFIC, export_consumption

        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            refs = {}
            for name in SERVING_TABLES:
                uri = (base / "delta" / name).as_uri()
                self.spark.createDataFrame([("v0_" + name,)], ["val"]).write.format("delta").save(uri)
                if name == TRAFFIC:
                    self.spark.createDataFrame([("v1_overwritten",)], ["val"]).write.format("delta").mode("overwrite").save(uri)
                entry = {"name": name, "path": uri, "version": 0}
                if name == ctx.G:
                    entry["application"] = "app_port_0"
                refs[name] = entry
            report = base / "verified.json"
            report.write_text(json.dumps({
                "verified": True,
                "batch_id": "20261222T212424_4fff9eb8",
                "silver_version": 0,
                "tables": refs,
                "totals": [12168, 12168, 115636, 4, 4, 2400],
                "application": "app_verify_0",
            }), encoding="utf-8")

            empty_out = base / "existing_empty"
            empty_out.mkdir()
            prev_cwd = os.getcwd()
            os.chdir(empty_out)
            try:
                hconf = self.spark.sparkContext._jsc.hadoopConfiguration()
                prev_fs = hconf.get("fs.defaultFS")
                hconf.set("fs.defaultFS", "file:///")
                try:
                    with patch("processing.manual.subprocess.run", side_effect=AssertionError("hdfs called in local fs")):
                        result = export_consumption(self.spark, report, ".")
                finally:
                    if prev_fs is not None:
                        hconf.set("fs.defaultFS", prev_fs)
            finally:
                os.chdir(prev_cwd)
            self.assertEqual(Path(result["snapshot_dir"]).resolve(), empty_out.resolve())
            exported = self.spark.read.parquet((empty_out / TRAFFIC).as_uri()).first()["val"]
            self.assertEqual(exported, "v0_" + TRAFFIC)
            meta = json.loads((empty_out / "_serving_meta.json").read_text(encoding="utf-8"))
            info = json.loads((empty_out / "_context.json").read_text(encoding="utf-8"))
            self.assertEqual(meta["yarn_application_id"], "app_verify_0")
            self.assertEqual(info["base_application"], "app_verify_0")
            self.assertEqual(info["application"], "app_port_0")
