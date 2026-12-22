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

from ingestion.__main__ import run
from ingestion.crawler.crawl_lich_tau import DATE_COLUMN, TABLES, ScheduleCrawler
from ingestion.pipeline.collect import create_batch
from ingestion.validation.audit import TIME_COLUMNS, verify_batch


def sample(day):
    tables = {}
    for name, (_, _, columns) in TABLES.items():
        row = dict.fromkeys(columns, "MẪU")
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

    def test_wrong_caption_is_rejected_even_when_picker_matches(self):
        page = html.fromstring(
            '<div><input id="ctl22_txtDate" value="2026-12-20">'
            '<span id="ctl22_dtCaption">Kế hoạch điều động tàu ngày 19/12/2026</span></div>'
        )
        self.assertFalse(ScheduleCrawler.matches_day(page, self.end))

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
        with patch("ingestion.pipeline.collect.ScheduleCrawler") as crawler:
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
