"""Lưu từng ngày đã kiểm tra để có thể tiếp tục một đợt tải bị gián đoạn."""

import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from time import sleep
from uuid import uuid4

import requests
from lxml.etree import ParserError

from ingestion.crawler.crawl_lich_tau import SCHEDULE_URL, TABLES, ScheduleCrawler

VIETNAM_TIME = timezone(timedelta(hours=7))
STAGING = Path(__file__).resolve().parents[1] / "staging"


def dates(start, end):
    for index in range((end - start).days + 1):
        yield start + timedelta(days=index)


def create_batch(start, end, staging=STAGING):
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


def collect(work):
    info = json.loads((work / "batch.json").read_text(encoding="utf-8"))
    start, end = date.fromisoformat(info["start"]), date.fromisoformat(info["end"])
    failures = []
    crawler = None
    with requests.Session() as session:
        for day in dates(start, end):
            path = work / f"{day}.json"
            if path.exists():
                continue
            # Nếu phiên ASP.NET hết hạn, tải lại biểu mẫu và thử lại đúng ngày đó.
            for attempt in range(2):
                try:
                    if crawler is None:
                        crawler = ScheduleCrawler(session)
                    rows = crawler.fetch(day)
                    break
                except (requests.RequestException, ValueError, ParserError) as error:
                    crawler = None
                    if attempt == 0:
                        sleep(2)
                    else:
                        failures.append(f"{day} — {error}")
                        print(failures[-1], flush=True)
            else:
                if len(failures) >= 3:
                    break
                continue

            temporary = work / f".{day}.{uuid4().hex}.tmp"
            temporary.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
            temporary.replace(path)
            counts = " | ".join(f"{name} {len(rows[name])}" for name in TABLES)
            print(f"{day} | {counts}", flush=True)

    if failures:
        (work / "errors.log").write_text("\n".join(failures), encoding="utf-8")
        raise ValueError(f"Thiếu dữ liệu, xem {work / 'errors.log'} và chạy lại với --resume {work.name}")
