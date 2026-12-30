import contextlib
import io
import json
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]


def cli(*arguments):
    return subprocess.run(
        [sys.executable, "-X", "utf8", "-m", "pipeline", *arguments],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=30,
    )


class PipelineCliTests(unittest.TestCase):
    def test_lists_all_approved_functions(self):
        result = cli("--list")
        self.assertEqual(result.returncode, 0, result.stderr)
        expected = {
            "union_activities", "write_silver", "silver_weather", "silver_notices", "build_port_context", "verify_layers", "export_consumption",
            "prepare_ships", "prepare_weather", "prepare_notices", "publish_context",
            "command_prefix", "hdfs", "check_remote", "publish",
            "clean_text", "to_double", "strip_vn_accents", "load_route_maps",
            "read_bronze_csv", "normalize_table", "add_keys_and_duplicate_flags", "build_silver_dataframe",
            "register_catalog_tables", "get_latest_delta_metrics", "build_scope_condition",
            "write_audit_row", "run_silver_job", "parse_args", "silver.main",
            "iso_weekday", "weekday_label_expr", "build_traffic_hourly_route", "build_ship_details",
            "build_hourly_features", "aggregate_hourly", "save_and_register_delta",
            "export_serving_snapshot", "gold.main", "check", "local", "yarn", "context.publish", "context.main",
        }
        self.assertEqual(set(result.stdout.splitlines()), expected)

    def test_manual_instructions_cover_all_layers_and_parse(self):
        import shlex
        from pipeline import parse_cli

        guide = ROOT / "docs/reports/tasks/manual-bronze-to-serving/README.md"
        steps = [line.split("-m pipeline ", 1)[1] for line in guide.read_text(encoding="utf-8").splitlines()
                 if line.startswith(("python -m pipeline ", "python3 -m pipeline "))]
        self.assertEqual(len(steps), 27)  # 25 và hai đầu vào thay thế ở Bronze.
        names = []
        for step in steps:
            args, extra = parse_cli(shlex.split(step))
            self.assertFalse(extra)
            names.append(args.function)
        self.assertEqual(len(names[5:16] + names[18:]), 20)
        self.assertEqual(names[14:16], names[16:18])
        self.assertEqual(names[-3:], ["build_port_context", "verify_layers", "export_consumption"])
        self.assertNotIn("gold.main", names)
        self.assertNotIn("context.main", names)

    def test_check_reads_json_and_writes_a_reusable_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source stats.json"
            target = Path(directory) / "out status.json"
            source.write_text("[12168, 12168, 115636, 4, 4, 2400]", encoding="utf-8")
            result = cli("check", "--input", str(source), "--output", str(target))
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(target.read_text(encoding="utf-8")), {"ok": True})
            source.write_text("[2, 2, 11, 3, 3, 4]", encoding="utf-8")
            failure = cli("check", "--input", str(source), "--output", str(target))
            self.assertNotEqual(failure.returncode, 0)
            self.assertIn("Unexpected port totals", failure.stderr)
            self.assertEqual(json.loads(target.read_text(encoding="utf-8")), {"ok": True})

    def test_legacy_module_runs_command_prefix_and_prints_json(self):
        for command in ("dfs", "getconf"):
            with self.subTest(command=command), patch("shutil.which", return_value="/opt/hadoop/bin/hdfs"):
                with patch.object(sys, "argv", ["hdfs.py", "command_prefix", command]):
                    with contextlib.redirect_stdout(io.StringIO()) as output:
                        runpy.run_path(str(ROOT / "ingestion/hdfs.py"), run_name="__main__")
            self.assertEqual(output.getvalue().strip(), json.dumps(["/opt/hadoop/bin/hdfs", command]))

    def test_reads_json_saved_by_windows_powershell_redirection(self):
        with tempfile.TemporaryDirectory() as directory:
            stats = Path(directory) / "stats.json"
            stats.write_text("[12168, 12168, 115636, 4, 4, 2400]", encoding="utf-16")
            result = cli("check", "--input", str(stats))
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), {"ok": True})

    def test_legacy_module_provides_help_and_rejects_unknown_command(self):
        for arguments, status in ((["--help"], 0), (["command_prefix", "unknown"], 2)):
            with self.subTest(arguments=arguments):
                result = subprocess.run(
                    [sys.executable, "-X", "utf8", "-m", "ingestion.hdfs", *arguments],
                    cwd=ROOT, capture_output=True, text=True, encoding="utf-8", timeout=30,
                )
                self.assertEqual(result.returncode, status, result.stderr)
                self.assertIn("command_prefix", result.stdout + result.stderr)

    def test_legacy_module_reports_missing_hadoop(self):
        with patch("shutil.which", return_value=None):
            with patch.object(sys, "argv", ["hdfs.py", "command_prefix", "dfs"]):
                with contextlib.redirect_stderr(io.StringIO()) as errors, self.assertRaises(SystemExit) as exit_:
                    runpy.run_path(str(ROOT / "ingestion/hdfs.py"), run_name="__main__")
        self.assertNotEqual(exit_.exception.code, 0)
        self.assertIn("Hadoop", errors.getvalue())

    def test_publish_receipt_is_enough_input_for_the_remote_check(self):
        from pipeline import main

        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory) / "my batch"
            receipt = Path(directory) / "bronze.json"
            with patch("ingestion.hdfs.publish"), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(main(["publish", "--input", str(folder), "--arg", "root=/bronze",
                                       "--output", str(receipt)]), 0)
            with receipt.open(encoding="utf-8") as stream:
                self.assertEqual(json.load(stream)["uri"], "hdfs:///bronze/my batch")
            with patch("ingestion.validation.verify_batch", return_value={"batch_id": "my batch"}), \
                    patch("ingestion.hdfs.check_remote"), contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(main(["check_remote", "--input", str(receipt)]), 0)
            self.assertEqual(json.loads(output.getvalue()), {
                "ok": True, "remote": "/bronze/my batch",
            })

    def test_receipt_source_pins_version_and_rejects_mismatch(self):
        from pipeline import receipt_source

        with tempfile.TemporaryDirectory() as directory:
            gold_receipt = Path(directory) / "traffic.json"
            gold_receipt.write_text(
                json.dumps({"name": "gold_traffic_hourly_route", "path": "hdfs:///lakehouse/gold/t", "version": 3}),
                encoding="utf-8",
            )
            self.assertEqual(receipt_source(str(gold_receipt)), ("hdfs:///lakehouse/gold/t", 3))

            conflict = Path(directory) / "conflict.json"
            conflict.write_text(
                json.dumps({"path": "hdfs:///lakehouse/silver/s", "version": 2, "silver_delta_version": 1}),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "phiên bản"):
                receipt_source(str(conflict))

    def test_manual_readme_relative_links_exist(self):
        import re

        guide = ROOT / "docs/reports/tasks/manual-bronze-to-serving/README.md"
        text = guide.read_text(encoding="utf-8")
        missing = []
        for target in re.findall(r"\]\(([^)]+)\)", text):
            if target.startswith(("http://", "https://", "#")):
                continue
            rel = target.split("#", 1)[0]
            if not rel:
                continue
            if not (guide.parent / rel).resolve().exists():
                missing.append(rel)
        self.assertEqual(missing, [], f"Liên kết hỏng trong README: {missing}")
