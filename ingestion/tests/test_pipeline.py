"""Kiểm tra các tình huống dễ làm sai số đếm mà không cần mạng hay HDFS."""

import csv
import json
import unittest
from argparse import Namespace
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from lxml import html

from ingestion.crawler import DATE_COLUMN, TABLES, ScheduleCrawler
from ingestion.export import create_batch, write_batch
from ingestion.hdfs import publish
from ingestion.main import run
from ingestion.tools.check_source import review_dates
from ingestion.validation import TIME_COLUMNS, file_hash, inspect_batch, verify_batch


def sample(day):
    tables = {}
    for name, table_info in TABLES.items():
        row = dict.fromkeys(table_info["columns"], "MẪU")
        row.update({
            DATE_COLUMN: str(day), "STT": "1", "Tàu lai": "LAI 1, LAI 2",
            "Hô hiệu": "", TIME_COLUMNS[name]: "10:30",
        })
        tables[name] = [row]
    return tables


class IngestionTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.staging = Path(temp.name)
        self.start = date(2026, 12, 19)
        self.end = date(2026, 12, 20)
        self.work = create_batch(self.start, self.end, self.staging)
        self.folder = self.staging / self.work.name
        self.args = Namespace(output_dir=self.staging, resume=self.work.name, hdfs=None)

    def save_day(self, day, tables):
        (self.work / f"{day}.json").write_text(json.dumps(tables), encoding="utf-8")

    def finish_sample(self):
        first = sample(self.start)
        first["tau_den"].extend([
            {**first["tau_den"][0], "STT": "2", "DWT": "1350"},
            {**first["tau_den"][0], "STT": "3", "DWT": "1350"},
        ])
        self.save_day(self.start, first)
        self.save_day(self.end, sample(self.end))
        self.folder.mkdir()
        write_batch(self.work, self.folder)
        return self.folder / "_manifest.json"

    def test_changed_manifest_rejected_before_hdfs(self):
        path = self.finish_sample()
        original = path.read_text(encoding="utf-8")
        self.args.hdfs = "/bronze"
        changes = [
            ("tables", "tau_den", "rows", 1234),
            ("tables", "tau_roi", "peak_count", 17),
            ("tables", "tau_di_chuyen", "peak_hour", "23"),
            ("daily_counts", str(self.start), "tau_den", 1),
            ("daily_counts", str(self.end), "tau_den", True),
            ("warnings", "missing_fields", 0),
            ("proposal_match", {"tau_den": True}),
        ]
        for change in changes:
            with self.subTest(change=change), patch("ingestion.main.publish") as publish:
                manifest = json.loads(original)
                section = manifest
                for key in change[:-2]:
                    section = section[key]
                section[change[-2]] = change[-1]
                path.write_text(json.dumps(manifest), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, change[0]):
                    run(self.args)
                publish.assert_not_called()

    def test_same_key_can_describe_different_rows_or_an_exact_repeat(self):
        self.finish_sample()
        manifest, quality = inspect_batch(self.folder)
        self.assertEqual(manifest["warnings"]["duplicate_of_stt"], 2)
        self.assertEqual(quality["exact"], 1)
        self.assertEqual(quality["same_key"], 1)
        self.assertEqual(quality["no_call_sign"], 2)
        self.assertEqual(quality["blanks"]["Hô hiệu"], 8)
        self.assertEqual(manifest["tables"]["tau_den"]["rows"], 4)

    def test_altered_audit_with_recomputed_hash_is_rejected(self):
        path = self.finish_sample()
        manifest = verify_batch(self.folder)
        audit = self.folder / "_audit.jsonl"
        events = audit.read_text(encoding="utf-8").splitlines()
        audit.write_text("\n".join(events[1:]) + "\n", encoding="utf-8")
        manifest["sha256"][audit.name] = file_hash(audit)
        path.write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "_audit.jsonl"):
            verify_batch(self.folder)

    def test_missing_day_rejected_even_if_hash_matches(self):
        path = self.finish_sample()
        manifest = verify_batch(self.folder)
        csv_path = self.folder / "tau_roi.csv"
        header, first, _ = csv_path.read_bytes().splitlines(keepends=True)
        csv_path.write_bytes(header + first)
        manifest["sha256"][csv_path.name] = file_hash(csv_path)
        path.write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, str(self.end)):
            verify_batch(self.folder)

    def test_wrong_metadata_with_recomputed_hash_is_rejected(self):
        path = self.finish_sample()
        manifest = verify_batch(self.folder)
        csv_path = self.folder / "tau_roi.csv"
        content = csv_path.read_bytes().replace(self.work.name.encode(), b"wrong_batch", 1)
        csv_path.write_bytes(content)
        manifest["sha256"][csv_path.name] = file_hash(csv_path)
        path.write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "batch_id"):
            verify_batch(self.folder)

    def test_review_includes_duplicate_days_and_one_sample_per_missing_column(self):
        alerts = [
            {"date": "2026-12-11", "table": "tau_den", "missing_fields": ["Hô hiệu"]},
            {"date": "2026-12-12", "table": "tau_den", "missing_fields": ["Hô hiệu"]},
            {"date": "2026-12-13", "table": "tau_roi", "missing_fields": ["Hô hiệu"]},
            {"date": "2026-12-14", "table": "tau_roi", "duplicate_of_stt": "1"},
        ]
        (self.work / "_audit.jsonl").write_text(
            "\n".join(json.dumps(event) for event in alerts), encoding="utf-8"
        )
        days = review_dates(self.work, {"start": "2026-12-10", "end": "2026-12-15"})
        self.assertEqual(days, {"2026-12-10", "2026-12-11", "2026-12-13", "2026-12-14", "2026-12-15"})

    def test_wrong_caption_is_rejected_even_when_picker_matches(self):
        page = html.fromstring(
            '<div><input id="ctl22_txtDate" value="2026-12-20">'
            '<span id="ctl22_dtCaption">Kế hoạch điều động tàu ngày 19/12/2026</span></div>'
        )
        self.assertFalse(ScheduleCrawler.matches_day(page, self.end))

    def test_html_returns_three_tables_including_empty_cells(self):
        # Dùng HTML mẫu để kiểm tra XPath và thứ tự cột khi máy không có mạng.
        expected = sample(self.end)
        sections = []
        for name, table in TABLES.items():
            row = expected[name][0]
            headers = "".join(f"<th>{col}</th>" for col in table["columns"])
            cells = "".join(f"<td>{row[col]}</td>" for col in table["columns"])
            sections.append(
                f'<div class="cssCaptionControl">{table["caption"]}</div><div></div>'
                f'<div><table id="ctl22_GridView_{table["suffix"]}">'
                f"<tr>{headers}</tr><tr>{cells}</tr></table></div>"
            )
        page = html.fromstring('<div id="setupC1">' + "".join(sections) + "</div>")
        self.assertEqual(ScheduleCrawler.parse_tables(page, self.end), expected)

    def test_invalid_time_is_kept_but_excluded_from_peak_hour(self):
        # Giờ sai vẫn còn trong CSV và nhật ký, nhưng không được tính vào giờ cao điểm.
        for day in (self.start, self.end):
            rows = sample(day)
            rows["tau_roi"][0][TIME_COLUMNS["tau_roi"]] = "25:00"
            self.save_day(day, rows)
        run(self.args)
        manifest = verify_batch(self.folder)
        self.assertEqual(manifest["warnings"]["invalid_time"], 2)
        self.assertEqual(manifest["tables"]["tau_roi"], {"rows": 2, "peak_hour": None, "peak_count": 0})
        self.assertIn("25:00", (self.folder / "tau_roi.csv").read_text(encoding="utf-8-sig"))

    def test_existing_hdfs_batch_is_only_checked(self):
        # Giả lập HDFS đã có mã đợt này. Pipeline phải đối chiếu và tránh tải lên lần nữa.
        self.finish_sample()
        with patch("ingestion.hdfs.hdfs") as command, patch("ingestion.hdfs.check_remote") as check:
            command.return_value.stdout = "hdfs://localhost:9000"
            command.return_value.returncode = 0
            publish(self.folder, "/bronze")
            check.assert_called_once_with(f"/bronze/{self.folder.name}", verify_batch(self.folder))
            self.assertEqual([call.args[1] for call in command.call_args_list], ["-confKey", "-test"])

    def test_missing_group_blocks_publication(self):
        self.save_day(self.start, sample(self.start))
        missing = sample(self.end)
        del missing["tau_roi"]
        self.save_day(self.end, missing)
        with self.assertRaisesRegex(ValueError, "thiếu"):
            run(self.args)
        self.assertFalse(self.folder.exists())
        self.assertTrue(self.work.is_dir())

    def test_resume_preserves_raw_rows_and_audits_duplicate_within_one_day(self):
        first = sample(self.start)
        first["tau_den"].append({**first["tau_den"][0], "STT": "2"})
        self.save_day(self.start, first)
        with patch("ingestion.crawler.ScheduleCrawler") as crawler:
            crawler.return_value.fetch.return_value = sample(self.end)
            run(self.args)
            run(self.args)
            crawler.return_value.fetch.assert_called_once_with(self.end)

        manifest = verify_batch(self.folder)
        self.assertEqual(manifest["warnings"]["duplicate_of_stt"], 1)
        self.assertEqual(manifest["warnings"]["missing_fields"], 7)
        self.assertEqual(manifest["tables"]["tau_den"]["rows"], 3)
        path = self.folder / "tau_den.csv"
        with path.open(encoding="utf-8-sig", newline="") as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0]["Tàu lai"], "LAI 1, LAI 2")
        self.assertEqual({row["batch_id"] for row in rows}, {self.work.name})

        path.write_bytes(b"truncated")
        with self.assertRaisesRegex(ValueError, "tau_den.csv"):
            run(self.args)
