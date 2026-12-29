"""Recollect the 100 reviewed maritime notices from their public pages."""
import csv
import hashlib
import json
import unicodedata
from urllib.parse import urljoin

from lxml import html
import pymupdf
import requests

from ingestion.context import NOTICES, STAGE, digest, rows

PORT = "https://cangvuhanghaitphcm.gov.vn/index.aspx?page=news&cat=30"
SOUTH = "https://mhe-south.vn/thong-bao-hang-hai"


def discover(folder, fetch):
    """Inventory article URLs and direct PDFs for review, separate from accepted records."""
    candidates = {}
    form = None
    page = 1
    while True:
        tree = html.fromstring(fetch(PORT, form).decode("utf-8", "replace"))
        current = tree.xpath('//*[contains(@id,"LabelCurrentPage")]/text()')
        if current != [str(page)]:
            raise ValueError(f"Unexpected port pagination at {page}")
        for a in tree.xpath('//*[@class="containerNews"]//a[contains(@href, "index.aspx?page=detail&id=")]'):
            title = " ".join(a.text_content().split())
            if title:
                candidates.setdefault(urljoin(PORT, a.get("href")), title)
        buttons = tree.xpath('//input[contains(@name,"NavNext") and not(@disabled)]/@name')
        if not buttons:
            break
        form = {x.get("name"): x.get("value", "") for x in tree.xpath('//input[@type="hidden"][@name]')}
        form.update({buttons[0] + ".x": "5", buttons[0] + ".y": "5"})
        page += 1
    for page in range(1, 5):
        url = SOUTH if page == 1 else f"{SOUTH}?page={page}"
        tree = html.fromstring(fetch(url).decode("utf-8", "replace"))
        for a in tree.xpath('//a[contains(@href, "notice_mariners")]'):
            pdf = requests.utils.requote_uri(urljoin(url, a.get("href").strip()))
            candidates[pdf] = " ".join(a.getparent().getparent().text_content().split())
    reviewed = {r[key] for r in rows(STAGE / NOTICES) for key in ("source_page", "pdf_url")}
    with (folder / "candidates.csv").open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["url", "source_title", "in_reference_set"])
        for url, title in candidates.items():
            writer.writerow([url, title, url in reviewed])
    print(f"Indexed {len(candidates)} links, {len(reviewed.intersection(candidates))} reviewed matches")


def attachments(page, content):
    tree = html.fromstring(content.decode("utf-8", "replace"))
    return {requests.utils.requote_uri(urljoin(page, href.strip()))
            for href in tree.xpath("//a/@href") if ".pdf" in href.lower()}


def inspect_pdf(data, record):
    if hashlib.sha256(data).hexdigest() != record["sha256"]:
        raise ValueError(f"PDF changed: {record['document_id']}")
    with pymupdf.open(stream=data, filetype="pdf") as doc:
        if doc.needs_pass or len(doc) != int(record["pages"]):
            raise ValueError(f"Unreadable PDF: {record['document_id']}")
        return [unicodedata.normalize("NFC", page.get_text()) for page in doc]


def collect(folder, fetch):
    target = folder / NOTICES
    root = target.parent
    (root / "PDF").mkdir(parents=True, exist_ok=True)
    (root / "text").mkdir(exist_ok=True)
    pages, records, errors = {}, [], []
    for record in rows(STAGE / NOTICES):
        page = record["source_page"]
        path = root / record["local_path"]
        try:
            cached = path.exists() and digest(path) == record["sha256"]
            if cached:
                data = path.read_bytes()
            else:
                if page not in pages:
                    pages[page] = attachments(page, fetch(page))
                if record["pdf_url"] not in pages[page]:
                    raise ValueError(f"Attachment missing on {page}")
                data = fetch(record["pdf_url"])
            texts = inspect_pdf(data, record)
            if not cached:
                path.write_bytes(data)
            (root / "text" / (path.stem + ".json")).write_text(
                json.dumps({"document_id": record["document_id"], "pages": texts},
                           ensure_ascii=False), encoding="utf-8")
            readable = "THÔNG BÁO HÀNG HẢI" in " ".join(texts[0].split()).upper()
            record.update(pages=len(texts), bytes=len(data), sha256=digest(path),
                          first_page_text="title_readable" if readable else "review_or_ocr")
            records.append(record)
            if len(records) % 10 == 0:
                print(f"PDF {len(records)}/100", flush=True)
        except (requests.RequestException, ValueError, RuntimeError) as exc:
            errors.append(f"{record['document_id']}: {exc}")
            print(errors[-1], flush=True)
    if errors:
        raise RuntimeError(f"{len(errors)} PDF failed. Re-run to resume.")
    with target.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)
