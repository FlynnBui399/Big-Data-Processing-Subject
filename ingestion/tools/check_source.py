"""Đối chiếu các ngày có cảnh báo với lịch công bố, chỉ đọc dữ liệu."""

import argparse
import csv
import json
import sys
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

import requests
from lxml.etree import ParserError

from ingestion.crawler import DATE_COLUMN, TABLES, ScheduleCrawler
from ingestion.validation import verify_batch


def review_dates(folder, manifest):
    # Lấy mọi ngày nghi trùng và ít nhất một ví dụ cho từng cột trống của từng bảng.
    selected = {manifest["start"], manifest["end"]}
    sampled_fields = set()
    with (folder / "_audit.jsonl").open(encoding="utf-8") as stream:
        for line in stream:
            event = json.loads(line)
            if "duplicate_of_stt" in event or "invalid_time" in event:
                selected.add(event["date"])
            for column in event.get("missing_fields", []):
                field = (event["table"], column)
                if field not in sampled_fields:
                    selected.add(event["date"])
                    sampled_fields.add(field)
    return selected


def compare_source(folder, manifest):
    selected = review_dates(folder, manifest)
    saved = defaultdict(lambda: defaultdict(list))
    # Chỉ so các cột lấy từ web và ngày lịch. batch_id, ingest_ts do pipeline tự thêm.
    for name, table_info in TABLES.items():
        columns = table_info["columns"]
        with (folder / f"{name}.csv").open(encoding="utf-8-sig", newline="") as stream:
            for row in csv.DictReader(stream):
                day = row[DATE_COLUMN]
                if day in selected:
                    saved[day][name].append({key: row[key] for key in (DATE_COLUMN, *columns)})

    counts = Counter()
    differences = []
    print(f"Đối chiếu {len(selected)} ngày với Cảng vụ", flush=True)
    with requests.Session() as session:
        crawler = ScheduleCrawler(session)
        for day in sorted(selected):
            live = crawler.fetch(date.fromisoformat(day))
            for name, rows in live.items():
                original = saved[day][name]
                if rows != original:
                    differences.append(f"{day} {name} — CSV {len(original)}, web {len(rows)} dòng")
                    continue
                counts["rows"] += len(rows)
                counts["blanks"] += sum(value == "" for row in rows for value in row.values())
            print(f"{day} | {counts['rows']} dòng khớp lũy kế", flush=True)

    print(f"Khớp {counts['rows']} dòng, gồm {counts['blanks']} ô trống.")
    if differences:
        raise ValueError("Các bảng khác nguồn hiện tại, cần rà soát trước khi nạp lại:\n"
                         + "\n".join(differences))


def main():
    # Giữ đúng dấu tiếng Việt khi chuyển kết quả ra tệp hoặc terminal trên Windows.
    for stream in (sys.stdout, sys.stderr):
        if not stream.isatty():
            stream.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, help="Thư mục đợt đã hoàn tất")
    folder = parser.parse_args().folder
    try:
        compare_source(folder, verify_batch(folder))
    except (ValueError, OSError, ParserError, requests.RequestException) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
