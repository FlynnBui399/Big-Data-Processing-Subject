"""Chuẩn bị ngoại tuyến ba nguồn của đồ án, mỗi lần một nguồn."""
from collections import Counter
from contextlib import contextmanager
import csv
import json
from pathlib import Path
import shutil
import time
from tempfile import TemporaryDirectory

from ingestion import context, validation, weather
from ingestion.crawler import DATE_COLUMN, SCHEDULE_URL, TABLES


@contextmanager
def new_folder(target):
    if target.exists() or target.is_symlink():
        raise FileExistsError(f"Chọn thư mục đầu ra mới: {target}")
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=target.parent) as tmp:
        prepared = Path(tmp) / target.name
        prepared.mkdir()
        yield prepared
        # Docker Desktop có thể giữ handle trên tệp vừa đóng ở thư mục chia sẻ.
        for delay in (0.1, 0.3, 0.6, 1):
            try:
                prepared.rename(target)
                return
            except PermissionError:
                time.sleep(delay)
        prepared.rename(target)


def prepare_ships(source, destination):
    """Nhận batch chuẩn hoặc ba CSV xuất từ lịch tàu đã có batch_id và ingest_ts."""
    source = Path(source)
    with (source / f"{next(iter(TABLES))}.csv").open(encoding="utf-8-sig", newline="") as stream:
        first = next(csv.DictReader(stream))
    batch_id = first["batch_id"]
    if not batch_id or Path(batch_id).name != batch_id or batch_id in (".", ".."):
        raise ValueError("batch_id không hợp lệ")
    target = Path(destination) / batch_id
    with new_folder(target) as folder:
        for name in TABLES:
            shutil.copyfile(source / f"{name}.csv", folder / f"{name}.csv")
        if (source / "_manifest.json").exists():
            for name in ("_audit.jsonl", "_manifest.json"):
                shutil.copyfile(source / name, folder / name)
        else:
            days = []
            for name in TABLES:
                with (folder / f"{name}.csv").open(encoding="utf-8-sig", newline="") as stream:
                    days.extend(row[DATE_COLUMN] for row in csv.DictReader(stream))
            info = dict(batch_id=batch_id, ingest_ts=first["ingest_ts"], start=min(days),
                        end=max(days), source=SCHEDULE_URL)
            hourly = {name: Counter() for name in TABLES}
            quality = {"exact": 0, "same_key": 0, "no_call_sign": 0, "blanks": Counter()}
            with (folder / "_audit.jsonl").open("w", encoding="utf-8", newline="\n") as audit:
                for _, name, records in validation.read_daily_tables(folder, info):
                    for event in validation.audit_day(name, records, hourly[name], Counter(), quality):
                        audit.write(json.dumps(event, ensure_ascii=False) + "\n")
            summary, _ = validation.summarize(folder, info)
            hashes = {name: validation.file_hash(folder / name) for name in validation.OUTPUT_FILES}
            (folder / "_manifest.json").write_text(
                json.dumps({**info, **summary, "sha256": hashes}, ensure_ascii=False, indent=2), encoding="utf-8")
        report = validation.verify_batch(folder)
    return {"folder": str(target.resolve()), "batch_id": batch_id,
            "rows": sum(table["rows"] for table in report["tables"].values())}


def check_csv(folder, name):
    if context.digest(folder / name) != context.reference_hashes()[name]:
        raise ValueError(f"Dữ liệu khác bộ đã duyệt: {name}")


def prepare_weather(source, destination):
    """Dùng lại quy tắc đo theo giờ, đọc JSON từ đĩa thay cho HTTP."""
    source, destination = Path(source), Path(destination)
    sites = context.rows(context.STAGE / "weather/locations.csv")
    files = {weather.query(row): source / "weather" / row["file"] for row in sites}
    with new_folder(destination / "weather") as target:
        weather.collect(target.parent, lambda url: files[url].read_bytes())
        check_csv(target.parent, context.WEATHER)
    return {"path": str((destination / context.WEATHER).resolve()), "rows": 48672}


def notice_text(record, pdf, text):
    if context.digest(pdf) != record["sha256"]:
        raise ValueError(f"PDF sai SHA-256: {pdf.name}")
    if text.is_file():
        data = json.loads(text.read_bytes())
        if (not isinstance(data, dict) or data.get("document_id") != record["document_id"]
                or not isinstance(data.get("pages"), list)
                or len(data["pages"]) != int(record["pages"])
                or not all(isinstance(page, str) for page in data["pages"])):
            raise ValueError(f"JSON thông báo không hợp lệ: {text}")
        return data
    # PDF scan có thể thiếu lớp chữ. Số hiệu và ngày đã được rà soát theo từng SHA-256.
    from ingestion.notices import inspect_pdf

    return {"document_id": record["document_id"], "pages": inspect_pdf(pdf.read_bytes(), record)}


def prepare_notices(source, destination):
    """Xác thực tài liệu đã duyệt, tái tạo manifest từ danh mục và từng PDF."""
    source, destination = Path(source), Path(destination)
    parent = Path(context.NOTICES).parent
    records = list(context.rows(context.STAGE / context.NOTICES))
    with new_folder(destination / parent) as target:
        (target / "PDF").mkdir()
        (target / "text").mkdir()
        for record in records:
            relative = Path(record["local_path"])
            pdf = source / parent / relative
            text_name = Path("text") / (relative.stem + ".json")
            data = notice_text(record, pdf, source / parent / text_name)
            shutil.copyfile(pdf, target / relative)
            (target / text_name).write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
            record.update(bytes=pdf.stat().st_size, pages=len(data["pages"]))
        with (target / "manifest.csv").open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(records[0]))
            writer.writeheader()
            writer.writerows(records)
        check_csv(target.parent, context.NOTICES)
    return {"path": str((destination / context.NOTICES).resolve()), "rows": len(records)}


def publish_context(source, root=context.BRONZE):
    """Kiểm tra toàn bộ gói trước khi ghi hai nguồn lên HDFS."""
    source = Path(source)
    root = root.rstrip("/")
    if not root.startswith("/"):
        raise ValueError("Đường dẫn HDFS phải bắt đầu bằng /.")
    full = source.resolve() != context.STAGE.resolve()
    index = source / "SHA256SUMS.txt"
    created = False
    if full:
        paths = context.collected_paths()
        if not index.exists():
            lines = [f"{context.digest(source / name)}  {name}\n" for name in paths]
            with index.open("x", encoding="utf-8", newline="\n") as stream:
                stream.writelines(lines)
            created = True
    else:
        paths = [context.WEATHER, context.NOTICES, "weather/locations.csv", "README.md"]
    try:
        context.validate(source, full=full)
        context.publish_files(source, [*paths, "SHA256SUMS.txt"], root)
    except Exception:
        if created:
            index.unlink(missing_ok=True)
        raise
    return {"root": root, "weather": f"hdfs://{root}/{context.WEATHER}", "notices": f"hdfs://{root}/{context.NOTICES}",
            "collection_sha256": context.digest(index)}
