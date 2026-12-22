"""Thu thập lịch tàu, kiểm tra ba CSV và tùy chọn nạp lên HDFS Bronze."""

import argparse
import re
import shutil
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from ingestion.hdfs_loader.bronze import DEFAULT_ROOT, publish
from ingestion.pipeline.collect import STAGING, VIETNAM_TIME, collect, create_batch
from ingestion.validation.audit import verify_batch, write_batch


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat,
                        help="Ngày đầu YYYY-MM-DD, mặc định hôm nay tại Việt Nam.")
    parser.add_argument("--end", type=date.fromisoformat, help="Ngày cuối, mặc định bằng ngày đầu.")
    parser.add_argument("--output-dir", type=Path, default=STAGING, help="Thư mục chứa các đợt dữ liệu.")
    parser.add_argument("--resume", metavar="ID", help="Tiếp tục hoặc kiểm tra lại đợt đã có.")
    parser.add_argument("--hdfs", nargs="?", const=DEFAULT_ROOT, metavar="ROOT",
                        help=f"Nạp Bronze vào HDFS, mặc định {DEFAULT_ROOT}.")
    args = parser.parse_args()
    if args.resume is not None:
        if args.start or args.end or not re.fullmatch(r"\d{8}T\d{6}_[a-f0-9]{8}", args.resume):
            parser.error("Dùng --resume với mã đợt hợp lệ và bỏ hai tham số ngày.")
    elif args.end and not args.start:
        parser.error("--end cần đi cùng --start.")
    else:
        args.start = args.start or datetime.now(VIETNAM_TIME).date()
        args.end = args.end or args.start
        if args.end < args.start:
            parser.error("--end phải bằng hoặc sau --start.")
    return args


def run(args):
    staging = args.output_dir.resolve()
    if args.resume:
        work = staging / ".pending" / args.resume
    else:
        work = create_batch(args.start, args.end, staging)
    folder = staging / work.name
    if not folder.is_dir():
        if not (work / "batch.json").is_file():
            raise ValueError(f"Không tìm thấy đợt {work.name} trong {staging}.")
        collect(work)
        # Ghi và kiểm tra đủ cả ba CSV trước khi công bố cùng lúc.
        with TemporaryDirectory(dir=staging / ".pending") as temporary:
            prepared = Path(temporary) / work.name
            prepared.mkdir()
            write_batch(work, prepared)
            verify_batch(prepared)
            prepared.rename(folder)
        shutil.rmtree(work)

    manifest = verify_batch(folder)
    total = sum(stats["rows"] for stats in manifest["tables"].values())
    print(f"{len(manifest['daily_counts'])} ngày, tổng {total} dòng tại {folder}")
    for name, stats in manifest["tables"].items():
        peak = stats["peak_hour"]
        peak_text = f"{peak}h ({stats['peak_count']} dòng)" if peak else "thiếu giờ hợp lệ"
        print(f"{name}.csv | {stats['rows']} dòng | giờ cao điểm {peak_text}")
    if "proposal_match" in manifest:
        differences = [name for name, match in manifest["proposal_match"].items() if not match]
        if differences:
            print("Số liệu khác bảng 1 của proposal ở", ", ".join(differences))
        else:
            print("Cả ba bảng khớp proposal về số dòng, giờ cao điểm và số mục trong giờ cao điểm.")
    print("Nhật ký _audit.jsonl", manifest["warnings"], flush=True)
    if args.hdfs is not None:
        print("Đang kiểm tra HDFS và nạp Bronze...", flush=True)
        publish(folder, args.hdfs)


def main():
    for stream in (sys.stdout, sys.stderr):
        if not stream.isatty():
            stream.reconfigure(encoding="utf-8")
    try:
        run(arguments())
    except (OSError, ValueError, RuntimeError, KeyError, subprocess.SubprocessError) as error:
        print(f"Lỗi nạp dữ liệu — {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("Đã dừng. Chạy lại với --resume và mã đợt ở trên để tiếp tục.", file=sys.stderr)
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
