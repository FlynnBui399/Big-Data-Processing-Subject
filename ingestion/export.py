"""Chuyển các tệp JSON theo ngày thành một đợt gồm ba CSV, nhật ký và manifest."""

import csv
import json
import shutil
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from ingestion.crawler import DATE_COLUMN, SCHEDULE_URL, TABLES, dates
from ingestion.validation import OUTPUT_FILES, check_row, csv_columns, file_hash, inspect_batch, summarize

VIETNAM_TIME = timezone(timedelta(hours=7))


def create_batch(start, end, staging):
    """Chốt thời điểm nạp ngay khi bắt đầu để mọi dòng cùng đợt có chung ingest_ts."""
    now = datetime.now(VIETNAM_TIME)
    batch_id = f"{now:%Y%m%dT%H%M%S}_{uuid4().hex[:8]}"
    work = staging / ".pending" / batch_id
    work.mkdir(parents=True)
    metadata = {
        "batch_id": batch_id,
        "ingest_ts": now.isoformat(timespec="seconds"),
        "start": start.isoformat(),
        "end": end.isoformat(),
        "source": SCHEDULE_URL,
    }
    (work / "batch.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    print(f"Batch {batch_id} | {start} → {end}", flush=True)
    return work


def export_batch(work, folder):
    """Chỉ công bố khi cả ba CSV, nhật ký và manifest đã khớp nhau."""
    # Nếu có lỗi, Python dọn bản xuất tạm và giữ lại JSON từng ngày cho --resume.
    with TemporaryDirectory(dir=work.parent) as temporary:
        prepared = Path(temporary) / work.name
        prepared.mkdir()
        write_batch(work, prepared)
        manifest, quality = inspect_batch(prepared)
        prepared.rename(folder)

    # Đã công bố thành công. Chỉ xóa tiến độ của chính đợt vừa hoàn tất.
    shutil.rmtree(work)
    return manifest, quality


def write_batch(work, output):
    """Ghi dữ liệu nguồn rồi đọc lại CSV để lập bảng thống kê và manifest."""
    info = json.loads((work / "batch.json").read_text(encoding="utf-8"))
    counts = write_csv_and_audit(work, output, info)

    # Đếm độc lập ở hai nơi để phát hiện mất dòng hoặc ghi thừa khi chuyển JSON sang CSV.
    summary, _ = summarize(output, info)
    if summary["daily_counts"] != counts:
        raise ValueError("Số dòng CSV theo ngày khác dữ liệu nguồn.")
    manifest = {
        **info, **summary,
        "sha256": {filename: file_hash(output / filename) for filename in OUTPUT_FILES},
    }
    (output / "_manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )


def write_csv_and_audit(work, output, info):
    """Ghi đủ ba nhóm theo từng ngày. Nhật ký chỉ chứa các dòng cần rà soát."""
    counts = {}
    # Mở ba CSV cùng lúc để mỗi tệp JSON theo ngày chỉ cần đọc một lần.
    with ExitStack() as files:
        audit = files.enter_context((output / "_audit.jsonl").open("w", encoding="utf-8"))
        writers = {}
        for name in TABLES:
            path = output / f"{name}.csv"
            stream = files.enter_context(path.open("w", encoding="utf-8-sig", newline=""))
            writers[name] = csv.DictWriter(stream, fieldnames=csv_columns(name))
            writers[name].writeheader()

        for day in dates(info):
            day_text = day.isoformat()
            schedule = json.loads((work / f"{day}.json").read_text(encoding="utf-8"))
            if schedule.keys() != TABLES.keys() or not all(schedule.values()):
                raise ValueError(f"{day} thiếu một trong ba nhóm hoạt động.")

            counts[day_text] = {}
            for name in TABLES:
                rows = schedule[name]
                counts[day_text][name] = len(rows)
                write_table(day_text, name, rows, info, writers[name], audit)
    return counts


def write_table(day, name, rows, info, writer, audit):
    """Ghi một bảng của một ngày. Mỗi lần gọi bắt đầu lại tập khóa đã gặp."""
    source_columns = {DATE_COLUMN, *TABLES[name]["columns"]}
    seen = {}
    for row in rows:
        if row.get(DATE_COLUMN) != day or row.keys() != source_columns:
            raise ValueError(f"Sai ngày hoặc cấu trúc dữ liệu ở {day}, {name}.")

        # Bronze giữ nguyên dòng nguồn, kể cả khi có ô trống hoặc trùng khóa.
        writer.writerow({**row, "batch_id": info["batch_id"], "ingest_ts": info["ingest_ts"]})
        event = check_row(name, row, seen)
        if event:
            audit.write(json.dumps(event, ensure_ascii=False) + "\n")
