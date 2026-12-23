"""Đối chiếu số dòng theo ngày và đánh dấu các dòng cần rà soát."""

import csv
import hashlib
import json
import re
from collections import Counter
from contextlib import ExitStack
from datetime import datetime
from itertools import groupby
from operator import itemgetter

from ingestion.crawler import DATE_COLUMN, SCHEDULE_URL, TABLES, dates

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
    return (DATE_COLUMN, *TABLES[name]["columns"], "batch_id", "ingest_ts")


def file_hash(path):
    """Tính SHA-256 theo từng khối 1 MB để phát hiện tệp bị thay đổi sau khi xuất."""
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while block := stream.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def check_row(name, row, seen):
    """Trả về một cảnh báo nếu dòng thiếu ô, sai giờ hoặc trùng khóa. Giữ nguyên dữ liệu."""
    columns = TABLES[name]["columns"]
    issues = {}
    missing = [column for column in columns if not row[column].strip()]
    if missing:
        issues["missing_fields"] = missing

    # Mỗi bảng dùng một cột giờ khác nhau. Giờ hợp lệ từ 00:00 đến 23:59.
    moment = row[TIME_COLUMNS[name]]
    if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", moment):
        issues["invalid_time"] = moment

    # Dùng tên tàu nếu thiếu hô hiệu. Với tàu di chuyển, lấy cả vị trí đi và đến.
    vessel = row["Hô hiệu"] or row["Tên tàu"]
    if vessel and moment:
        moorings = [row[col] for col in columns if col.startswith("Vị trí neo đậu")]
        key = (vessel, moment, row["Tuyến luồng"], *moorings)
        if key in seen:
            issues["duplicate_of_stt"] = seen[key]
        else:
            seen[key] = row["STT"]

    if issues:
        return {"date": row[DATE_COLUMN], "table": name, "stt": row["STT"], **issues}
    return None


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


def read_daily_tables(folder, info):
    """Lần lượt lấy dữ liệu từ ba CSV theo thứ tự ngày rồi bảng, giống thứ tự của nhật ký."""
    # ExitStack đóng cả ba tệp khi đọc xong, kể cả khi có lỗi.
    with ExitStack() as files:
        groups = {}
        for name in TABLES:
            path = folder / f"{name}.csv"
            stream = files.enter_context(path.open(encoding="utf-8-sig", newline=""))
            groups[name] = read_table(stream, name, info)

        for day in dates(info):
            expected = day.isoformat()
            for name, groups_by_day in groups.items():
                actual, rows = next(groups_by_day, (None, []))
                if actual != expected:
                    raise ValueError(f"{name}.csv thiếu hoặc sai thứ tự ngày {expected}.")
                yield expected, name, rows

        for name, groups_by_day in groups.items():
            if next(groups_by_day, None) is not None:
                raise ValueError(f"{name}.csv có dữ liệu ngoài khoảng ngày khai báo.")


def audit_day(name, rows, hourly, warnings, quality):
    """Tính lại cảnh báo và thống kê của một bảng trong một ngày từ các dòng CSV."""
    events = []
    seen = {}           # Khóa hoạt động → STT đầu tiên có khóa đó.
    signatures = set()  # Nội dung tất cả cột nguồn trừ STT của những dòng đã đọc.
    for row in rows:
        event = check_row(name, row, seen) or {}
        if "invalid_time" not in event:
            hour = row[TIME_COLUMNS[name]][:2]
            hourly[hour] += 1

        # Hai hoạt động cùng khóa vẫn có thể khác DWT, đại lý hoặc các cột khác.
        signature = tuple(row[col] for col in TABLES[name]["columns"] if col != "STT")
        if "duplicate_of_stt" in event:
            if signature in signatures:
                quality["exact"] += 1
            else:
                quality["same_key"] += 1
            if not row["Hô hiệu"]:
                quality["no_call_sign"] += 1
        signatures.add(signature)

        if event:
            for issue in ("missing_fields", "invalid_time", "duplicate_of_stt"):
                if issue in event:
                    warnings[issue] += 1
            quality["blanks"].update(event.get("missing_fields", []))
            events.append(event)
    return events


def summarize(folder, info):
    """Đọc lại CSV và đối chiếu từng cảnh báo với nhật ký, kể cả thứ tự các dòng."""
    daily_counts = {}
    warnings = Counter()
    quality = {"exact": 0, "same_key": 0, "no_call_sign": 0, "blanks": Counter()}
    hourly = {name: Counter() for name in TABLES}

    with (folder / "_audit.jsonl").open(encoding="utf-8") as audit:
        for day, name, rows in read_daily_tables(folder, info):
            if day not in daily_counts:
                daily_counts[day] = {}
            daily_counts[day][name] = len(rows)
            events = audit_day(name, rows, hourly[name], warnings, quality)
            for event in events:
                saved = next(audit, None)
                if saved is None or json.loads(saved) != event:
                    raise ValueError(f"_audit.jsonl sai ở {name} ngày {day}, STT {event['stt']}.")
        if next(audit, None) is not None:
            raise ValueError("_audit.jsonl chứa cảnh báo thừa.")

    # Giờ cao điểm là khung giờ có nhiều mục kế hoạch nhất trong cả đợt.
    tables = {}
    for name in TABLES:
        peak_hour, peak_count = hourly[name].most_common(1)[0] if hourly[name] else (None, 0)
        tables[name] = {
            "rows": sum(daily[name] for daily in daily_counts.values()),
            "peak_hour": peak_hour,
            "peak_count": peak_count,
        }
    summary = {"tables": tables, "warnings": dict(warnings), "daily_counts": daily_counts}
    if (info["start"], info["end"]) == ("2025-08-01", "2026-12-20"):
        summary["proposal_match"] = {name: tables[name] == PROPOSAL_STATS[name] for name in TABLES}
    return summary, quality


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

    # Bước 1. Kiểm tra toàn vẹn của ba CSV và nhật ký bằng SHA-256.
    checksums = manifest.get("sha256")
    if not isinstance(checksums, dict) or set(checksums) != set(OUTPUT_FILES):
        raise ValueError("Danh sách tệp trong sha256 của _manifest.json không hợp lệ.")
    for filename in OUTPUT_FILES:
        if file_hash(folder / filename) != checksums[filename]:
            raise ValueError(f"Nội dung {filename} đã thay đổi kể từ khi kiểm tra.")

    # Bước 2. Tính lại các số liệu, kể cả khi các tệp có SHA-256 khớp.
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
