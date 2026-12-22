"""Đối chiếu số dòng theo ngày và đánh dấu các dòng cần rà soát."""

import csv
import hashlib
import json
import re
from collections import Counter
from contextlib import ExitStack
from datetime import date, datetime
from itertools import groupby
from operator import itemgetter

from ingestion.crawler.crawl_lich_tau import DATE_COLUMN, SCHEDULE_URL, TABLES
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


def read_table(stream, name, info):
    """Đọc từng ngày theo thứ tự ghi CSV để chỉ giữ dữ liệu một ngày trong RAM."""
    reader = csv.DictReader(stream, strict=True)
    if tuple(reader.fieldnames or ()) != csv_columns(name):
        raise ValueError(f"Sai tiêu đề {name}.csv")
    for day, group in groupby(reader, key=itemgetter(DATE_COLUMN)):
        rows = list(group)
        for position, row in enumerate(rows, start=1):
            if None in row or None in row.values() or row["STT"] != str(position):
                raise ValueError(f"Sai số cột hoặc STT ở {name}.csv ngày {day}, dòng {position}.")
            if row["batch_id"] != info["batch_id"] or row["ingest_ts"] != info["ingest_ts"]:
                raise ValueError(f"Sai batch_id hoặc ingest_ts ở {name}.csv ngày {day}, STT {position}.")
        yield day, rows


def audit_day(name, rows, hourly, warnings, quality):
    """Phân biệt trùng khóa và giống toàn bộ cột nguồn trừ STT trong cùng ngày."""
    seen = {}
    signatures = set()
    for row in rows:
        issues = row_issues(name, row, seen)
        if "invalid_time" not in issues:
            hourly[row[TIME_COLUMNS[name]][:2]] += 1
        signature = tuple(row[col] for col in TABLES[name][2] if col != "STT")
        if "duplicate_of_stt" in issues:
            quality["exact" if signature in signatures else "same_key"] += 1
            if not row["Hô hiệu"]:
                quality["no_call_sign"] += 1
        signatures.add(signature)
        if issues:
            warnings.update(issues.keys())
            quality["blanks"].update(issues.get("missing_fields", []))
            yield {"date": row[DATE_COLUMN], "table": name, "stt": row["STT"], **issues}


def summarize(folder, info, *, write_audit=False):
    """Tính lại thống kê từ CSV. Khi kiểm tra, đối chiếu từng cảnh báo với nhật ký."""
    start, end = date.fromisoformat(info["start"]), date.fromisoformat(info["end"])
    if end < start or info["start"] != str(start) or info["end"] != str(end):
        raise ValueError("Khoảng ngày không hợp lệ.")
    daily_counts = {}
    warnings = Counter()
    quality = {"exact": 0, "same_key": 0, "no_call_sign": 0, "blanks": Counter()}
    hourly = {name: Counter() for name in TABLES}
    with ExitStack() as files:
        mode = "w" if write_audit else "r"
        audit = files.enter_context((folder / "_audit.jsonl").open(mode, encoding="utf-8"))
        groups = {}
        for name in TABLES:
            stream = files.enter_context(
                (folder / f"{name}.csv").open(encoding="utf-8-sig", newline="")
            )
            groups[name] = read_table(stream, name, info)

        for day in dates(start, end):
            expected = day.isoformat()
            daily_counts[expected] = {}
            for name, groups_by_day in groups.items():
                actual, rows = next(groups_by_day, (None, []))
                if actual != expected:
                    raise ValueError(f"{name}.csv thiếu hoặc sai thứ tự ngày {expected}.")
                daily_counts[expected][name] = len(rows)
                for event in audit_day(name, rows, hourly[name], warnings, quality):
                    if write_audit:
                        audit.write(json.dumps(event, ensure_ascii=False) + "\n")
                    elif json.loads(next(audit, "null")) != event:
                        raise ValueError(f"_audit.jsonl sai ở {name} ngày {expected}, STT {event['stt']}.")

        for name, groups_by_day in groups.items():
            if next(groups_by_day, None) is not None:
                raise ValueError(f"{name}.csv có dữ liệu ngoài khoảng ngày khai báo.")
        if not write_audit and next(audit, None) is not None:
            raise ValueError("_audit.jsonl chứa cảnh báo thừa.")

    tables = {}
    for name in TABLES:
        peak = hourly[name].most_common(1)
        tables[name] = {
            "rows": sum(daily[name] for daily in daily_counts.values()),
            "peak_hour": peak[0][0] if peak else None,
            "peak_count": peak[0][1] if peak else 0,
        }
    summary = {"tables": tables, "warnings": dict(warnings), "daily_counts": daily_counts}
    if (info["start"], info["end"]) == ("2025-08-01", "2026-12-20"):
        summary["proposal_match"] = {name: tables[name] == PROPOSAL_STATS[name] for name in TABLES}
    return summary, quality


def write_batch(work, output):
    info = json.loads((work / "batch.json").read_text(encoding="utf-8"))
    start, end = date.fromisoformat(info["start"]), date.fromisoformat(info["end"])
    counts = {}
    with ExitStack() as files:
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
                source_columns = {DATE_COLUMN, *TABLES[name][2]}
                for row in rows:
                    if row.get(DATE_COLUMN) != str(day) or row.keys() != source_columns:
                        raise ValueError(f"Sai ngày hoặc cấu trúc dữ liệu ở {day}, {name}.")
                    writers[name].writerow({
                        **row, "batch_id": info["batch_id"], "ingest_ts": info["ingest_ts"]
                    })

    summary, _ = summarize(output, info, write_audit=True)
    if summary["daily_counts"] != counts:
        raise ValueError("Số dòng CSV theo ngày khác dữ liệu nguồn.")
    manifest = {
        **info, **summary,
        "sha256": {filename: file_hash(output / filename) for filename in OUTPUT_FILES},
    }
    (output / "_manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )


def inspect_batch(folder):
    """Trả về manifest đã kiểm tra và số liệu chẩn đoán từ CSV gốc."""
    manifest = json.loads((folder / "_manifest.json").read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or manifest.get("batch_id") != folder.name:
        raise ValueError("Mã đợt trong manifest khác tên thư mục.")
    for key in ("start", "end", "ingest_ts"):
        if not isinstance(manifest.get(key), str):
            raise ValueError(f"Thiếu hoặc sai {key} trong _manifest.json.")
    timestamp = datetime.fromisoformat(manifest["ingest_ts"])
    if timestamp.tzinfo is None or not folder.name.startswith(timestamp.strftime("%Y%m%dT%H%M%S_")):
        raise ValueError("ingest_ts không khớp batch_id trong _manifest.json.")
    if manifest.get("source") != SCHEDULE_URL:
        raise ValueError("Nguồn dữ liệu trong _manifest.json khác địa chỉ lịch tàu.")
    checksums = manifest.get("sha256")
    if not isinstance(checksums, dict) or set(checksums) != set(OUTPUT_FILES):
        raise ValueError("Danh sách tệp trong sha256 của _manifest.json không hợp lệ.")
    for filename in OUTPUT_FILES:
        if file_hash(folder / filename) != checksums[filename]:
            raise ValueError(f"Nội dung {filename} đã thay đổi kể từ khi kiểm tra.")

    try:
        actual, quality = summarize(folder, manifest)
    except csv.Error as error:
        raise ValueError(f"Không đọc được CSV — {error}") from error
    for key in ("daily_counts", "tables", "warnings", "proposal_match"):
        # JSON phân biệt true với 1, còn so sánh dict trực tiếp trong Python thì coi là bằng.
        reported = json.dumps(manifest.get(key), sort_keys=True)
        computed = json.dumps(actual.get(key), sort_keys=True)
        if (key in manifest) != (key in actual) or reported != computed:
            raise ValueError(f"_manifest.json sai mục {key} khi đối chiếu với CSV và nhật ký.")
    return manifest, quality


def verify_batch(folder):
    manifest, _ = inspect_batch(folder)
    return manifest
