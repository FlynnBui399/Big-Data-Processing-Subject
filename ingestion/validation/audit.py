"""Đối chiếu số dòng theo ngày và đánh dấu các dòng cần rà soát."""

import csv
import hashlib
import json
import re
from collections import Counter
from contextlib import ExitStack
from datetime import date

from ingestion.crawler.crawl_lich_tau import DATE_COLUMN, TABLES
from ingestion.pipeline.collect import dates

TIME_COLUMNS = {
    "tau_den": "Dự kiến đến VT",
    "tau_roi": "Dự kiến rời SG",
    "tau_di_chuyen": "Giờ dời",
}
OUTPUT_FILES = [f"{name}.csv" for name in TABLES] + ["_audit.jsonl"]
# Mốc đối chiếu trong bảng 1 của proposal, chỉ áp dụng cho đúng khoảng ngày.
PROPOSAL_STATS = {
    "tau_den": {"rows": 44799, "peak_hour": "10", "peak_count": 3160},
    "tau_roi": {"rows": 44508, "peak_hour": "13", "peak_count": 2851},
    "tau_di_chuyen": {"rows": 26239, "peak_hour": "10", "peak_count": 1718},
}


def csv_columns(name):
    return (DATE_COLUMN, *TABLES[name][2], "batch_id", "ingest_ts")


def file_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def row_issues(name, row, seen):
    # Mỗi bảng, mỗi ngày có một tập khóa riêng. Giữ cả dòng nghi trùng ở Bronze.
    moment = row[TIME_COLUMNS[name]]
    moorings = tuple(row[col] for col in TABLES[name][2] if col.startswith("Vị trí neo đậu"))
    vessel = row["Hô hiệu"] or row["Tên tàu"]
    key = (vessel, moment, row["Tuyến luồng"], *moorings)
    issues = {}
    missing = [col for col in TABLES[name][2] if not row[col].strip()]
    if missing:
        issues["missing_fields"] = missing
    if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", moment):
        issues["invalid_time"] = moment
    if vessel and moment:
        if key in seen:
            issues["duplicate_of_stt"] = seen[key]
        else:
            seen[key] = row["STT"]
    return issues


def check_csv(path, name, counts):
    # Đọc lại bằng trình đọc CSV vì ô danh sách tàu lai có thể chứa dấu phẩy.
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if tuple(reader.fieldnames or ()) != csv_columns(name):
            raise ValueError(f"Sai tiêu đề {name}.csv")
        actual = Counter(row[DATE_COLUMN] for row in reader)
    expected = {day: daily[name] for day, daily in counts.items()}
    if actual != expected:
        raise ValueError(f"Số dòng {name}.csv theo ngày khác dữ liệu nguồn.")
    return sum(actual.values())


def write_batch(work, output):
    info = json.loads((work / "batch.json").read_text(encoding="utf-8"))
    start, end = date.fromisoformat(info["start"]), date.fromisoformat(info["end"])
    counts = {}
    warnings = Counter()
    hourly = {name: Counter() for name in TABLES}
    with ExitStack() as files:
        audit = files.enter_context((output / "_audit.jsonl").open("w", encoding="utf-8"))
        writers = {}
        for name in TABLES:
            stream = files.enter_context(
                (output / f"{name}.csv").open("w", encoding="utf-8-sig", newline="")
            )
            writers[name] = csv.DictWriter(stream, fieldnames=csv_columns(name))
            writers[name].writeheader()

        for day in dates(start, end):
            schedule = json.loads((work / f"{day}.json").read_text(encoding="utf-8"))
            if schedule.keys() != TABLES.keys() or not all(schedule.values()):
                raise ValueError(f"{day} thiếu một trong ba nhóm hoạt động.")
            counts[str(day)] = {name: len(rows) for name, rows in schedule.items()}
            for name, rows in schedule.items():
                seen = {}
                for position, row in enumerate(rows, start=1):
                    if row[DATE_COLUMN] != str(day) or row["STT"] != str(position):
                        raise ValueError(f"Sai ngày hoặc STT ở {day}, {name}, dòng {position}.")
                    issues = row_issues(name, row, seen)
                    if issues:
                        warnings.update(issues.keys())
                        event = {"date": str(day), "table": name, "stt": row["STT"], **issues}
                        audit.write(json.dumps(event, ensure_ascii=False) + "\n")
                    if "invalid_time" not in issues:
                        hourly[name][row[TIME_COLUMNS[name]][:2]] += 1
                    writers[name].writerow({
                        **row, "batch_id": info["batch_id"], "ingest_ts": info["ingest_ts"]
                    })

    tables = {}
    for name in TABLES:
        peak = hourly[name].most_common(1)
        tables[name] = {
            "rows": check_csv(output / f"{name}.csv", name, counts),
            "peak_hour": peak[0][0] if peak else None,
            "peak_count": peak[0][1] if peak else 0,
        }

    manifest = {
        **info, "tables": tables, "warnings": dict(warnings), "daily_counts": counts,
        "sha256": {filename: file_hash(output / filename) for filename in OUTPUT_FILES},
    }
    if (info["start"], info["end"]) == ("2025-08-01", "2026-12-20"):
        manifest["proposal_match"] = {name: tables[name] == PROPOSAL_STATS[name] for name in TABLES}
    (output / "_manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )


def verify_batch(folder):
    manifest = json.loads((folder / "_manifest.json").read_text(encoding="utf-8"))
    if manifest["batch_id"] != folder.name:
        raise ValueError("Mã đợt trong manifest khác tên thư mục.")
    for filename in OUTPUT_FILES:
        if file_hash(folder / filename) != manifest["sha256"][filename]:
            raise ValueError(f"Nội dung {filename} đã thay đổi kể từ khi kiểm tra.")
    return manifest
