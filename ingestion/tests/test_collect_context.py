"""Offline checks for the online collectors."""
import hashlib
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pymupdf

from ingestion import notices, weather
from ingestion.context import ROOT, STAGE, NOTICES, collected_paths, rows, validate


class CollectionTests(unittest.TestCase):
    def test_inventory(self):
        validate(STAGE)
        self.assertEqual(len(set(collected_paths())), 207)
        self.assertEqual(len(list(rows(STAGE / NOTICES))), 100)
        for site in rows(STAGE / "weather/locations.csv"):
            self.assertEqual(weather.query(site), site["source_url"])

    def test_bad_weather(self):
        with self.assertRaisesRegex(ValueError, "timezone"):
            list(weather.observations({"utc_offset_seconds": 0}, "NHA_BE"))
        data = dict(timezone=weather.ZONE, utc_offset_seconds=25200, hourly={"time": []})
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            list(weather.observations(data, "NHA_BE"))

    def test_listing_and_pagination(self):
        def fetch(url, form=None):
            if url != notices.PORT:
                return b'<div><p><a href="/notice_mariners/A B.pdf">PDF</a></p></div>'
            page = 2 if form else 1
            if form:
                self.assertEqual(form["__VIEWSTATE"], "state")
            button = '' if form else '<input name="NavNext"><input type="hidden" name="__VIEWSTATE" value="state">'
            return (f'<span id="LabelCurrentPage">{page}</span>{button}'
                    '<a href="index.aspx?page=detail&id=999">unrelated</a>'
                    f'<div class="containerNews"><a href="index.aspx?page=detail&id={page}">Title</a></div>').encode()

        with TemporaryDirectory(dir=ROOT / "ingestion") as tmp:
            notices.discover(Path(tmp), fetch)
            data = list(rows(Path(tmp) / "candidates.csv"))
            self.assertEqual(len(data), 3)
            self.assertTrue(data[-1]["url"].endswith("A%20B.pdf"))

    def test_pdf_download_resume_and_tampering(self):
        with pymupdf.open() as doc:
            doc.new_page().insert_text((20, 30), "Page one")
            doc.new_page()
            pdf = doc.tobytes()
        row = next(rows(STAGE / NOTICES))
        row.update(source_page="https://example.org/news", pdf_url="https://example.org/a%20b.pdf",
                   sha256=hashlib.sha256(pdf).hexdigest(), pages="2")
        self.assertEqual(notices.inspect_pdf(pdf, row)[1], "")
        with self.assertRaisesRegex(ValueError, "changed"):
            notices.inspect_pdf(pdf + b"x", row)
        with TemporaryDirectory(dir=ROOT / "ingestion") as tmp, patch.object(notices, "rows", return_value=[row]):
            responses = {row["source_page"]: b'<a href="/a b.pdf">PDF</a>', row["pdf_url"]: pdf}
            notices.collect(Path(tmp), responses.__getitem__)
            notices.collect(Path(tmp), lambda url: self.fail(url))
            self.assertEqual(next(rows(Path(tmp) / NOTICES))["sha256"], row["sha256"])
