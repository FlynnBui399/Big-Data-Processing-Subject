"""Chuẩn bị dữ liệu gốc đã có, không truy cập mạng."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from ingestion.context import ROOT, COLLECTED, WEATHER, NOTICES, rows, reference_hashes, digest
from ingestion.validation import verify_batch
from processing.test_pipeline_cli import cli
from ingestion.manual import prepare_ships


class ManualSourcesTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)

    def run_step(self, name, source, folder):
        receipt = self.out / (name + ".json")
        result = cli(name, "--input", str(source), "--arg", f"destination={folder}", "--output", str(receipt))
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(receipt.read_text(encoding="utf8"))

    def test_three_csv_only_rebuild_a_verified_batch(self):
        receipt = prepare_ships(ROOT / "Dataset", self.out / "batches")
        self.assertEqual(receipt["rows"], 115636)
        folder = Path(receipt["folder"])
        self.assertEqual(verify_batch(folder)["batch_id"], folder.name)
        self.assertEqual(digest(folder / "tau_den.csv"), digest(ROOT / "Dataset/tau_den.csv"))

    def test_missing_inputs_leave_no_completed_package(self):
        for name in ("prepare_weather", "prepare_notices", "prepare_ships"):
            with self.subTest(name=name):
                folder = self.out / name
                result = cli(name, "--input", str(self.out), "--arg", f"destination={folder}")
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertFalse(list(folder.rglob('*')))

    @unittest.skipUnless((COLLECTED / "maritime_notices/PDF").is_dir() and
                         all((COLLECTED / "weather" / row["file"]).exists()
                             for row in rows(ROOT / "Dataset/context/weather/locations.csv")),
                         "Cần gói raw 507 ngày")
    def test_offline_context_reproduces_the_reviewed_csvs(self):
        target = self.out / "context"
        for name, path, expected in [("prepare_weather", WEATHER, 48672), ("prepare_notices", NOTICES, 100)]:
            receipt = self.run_step(name, COLLECTED, target)
            self.assertEqual(receipt["rows"], expected)
            self.assertEqual(digest(target / path), reference_hashes()[path])
        self.assertEqual(len(list(rows(target / NOTICES))), 100)

    def test_rejects_unverified_pdf(self):
        from ingestion.manual import prepare_notices

        first = next(rows(ROOT / "Dataset/context" / NOTICES))
        path = self.out / Path(NOTICES).parent / first["local_path"]
        path.parent.mkdir(parents=True)
        path.write_bytes(b"invalid")
        with self.assertRaisesRegex(ValueError, "PDF"):
            prepare_notices(self.out, self.out / "ready")
        self.assertFalse((self.out / "ready" / NOTICES).exists())

    def test_publish_requires_a_complete_weather_and_notice_pair(self):
        from ingestion.manual import publish_context
        from unittest.mock import patch

        with patch("ingestion.context.publish_files") as send, self.assertRaises(FileNotFoundError):
            publish_context(self.out)
        send.assert_not_called()

    def test_preparation_refuses_existing_output(self):
        from ingestion.manual import prepare_weather

        out = self.out / "weather"
        out.mkdir()
        marker = out / "keep"
        marker.write_text("original")
        with self.assertRaises(FileExistsError):
            prepare_weather(COLLECTED, self.out)
        self.assertEqual(marker.read_text(), "original")

    def test_prepare_notices_rejects_corrupt_text_json(self):
        from ingestion.manual import notice_text

        first = next(rows(ROOT / "Dataset/context" / NOTICES))
        pdf = COLLECTED / Path(NOTICES).parent / first["local_path"]
        if not pdf.is_file():
            self.skipTest("Cần PDF thật trong staging/context")
        first_one_page = next(r for r in rows(ROOT / "Dataset/context" / NOTICES) if int(r["pages"]) == 1)
        pdf1 = COLLECTED / Path(NOTICES).parent / first_one_page["local_path"]
        bad_str = self.out / "str_pages.json"
        bad_str.write_text(json.dumps({"document_id": first_one_page["document_id"], "pages": "x"}), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "JSON"):
            notice_text(first_one_page, pdf1, bad_str)

        bad_elem = self.out / "int_pages.json"
        bad_elem.write_text(
            json.dumps({"document_id": first["document_id"], "pages": [123] * int(first["pages"])}),
            encoding="utf-8",
        )
        with self.assertRaisesRegex(ValueError, "JSON"):
            notice_text(first, pdf, bad_elem)

    def test_publish_context_does_not_mutate_source_on_validation_failure(self):
        from ingestion.manual import publish_context
        from unittest.mock import patch
        import shutil

        if not (COLLECTED / "maritime_notices/PDF").is_dir():
            self.skipTest("Cần gói raw 507 ngày")
        work = self.out / "bad_ctx"
        shutil.copytree(COLLECTED, work)
        (work / "SHA256SUMS.txt").unlink(missing_ok=True)
        (work / WEATHER).write_text("corrupted\n", encoding="utf-8")
        with patch("ingestion.context.publish_files") as send, self.assertRaises(ValueError):
            publish_context(work)
        send.assert_not_called()
        self.assertFalse((work / "SHA256SUMS.txt").exists())

    def test_publish_context_normalizes_custom_root_with_hdfs_uri(self):
        from ingestion.manual import publish_context
        from unittest.mock import patch

        with patch("ingestion.context.validate"), patch("ingestion.context.publish_files") as send:
            receipt = publish_context(ROOT / "Dataset/context", root="/custom/bronze/")
        send.assert_called_once()
        self.assertEqual(send.call_args.args[2], "/custom/bronze")
        self.assertEqual(receipt["root"], "/custom/bronze")
        self.assertEqual(receipt["weather"], f"hdfs:///custom/bronze/{WEATHER}")
        self.assertEqual(receipt["notices"], f"hdfs:///custom/bronze/{NOTICES}")

    def test_prepare_weather_rejects_bad_timezone_and_leaves_no_output(self):
        from ingestion.manual import prepare_weather

        src = self.out / "src"
        (src / "weather").mkdir(parents=True)
        for site in rows(ROOT / "Dataset/context/weather/locations.csv"):
            (src / "weather" / site["file"]).write_text(
                json.dumps({"utc_offset_seconds": 0, "timezone": "UTC", "hourly": {}}), encoding="utf-8"
            )
        dest = self.out / "dest"
        with self.assertRaisesRegex(ValueError, "timezone"):
            prepare_weather(src, dest)
        self.assertFalse((dest / "weather").exists())
