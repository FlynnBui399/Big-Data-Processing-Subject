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
from ingestion.validation.audit import PROPOSAL_STATS, inspect_batch, write_batch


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
    if folder.is_dir():
        manifest, quality = inspect_batch(folder)
    else:
        if not (work / "batch.json").is_file():
            raise ValueError(f"Không tìm thấy đợt {work.name} trong {staging}.")
        collect(work)
        # Ghi và kiểm tra đủ cả ba CSV trước khi công bố cùng lúc.
        with TemporaryDirectory(dir=staging / ".pending") as temporary:
            prepared = Path(temporary) / work.name
            prepared.mkdir()
            write_batch(work, prepared)
            manifest, quality = inspect_batch(prepared)
            prepared.rename(folder)
        shutil.rmtree(work)

    print_summary(folder, manifest, quality)
    if args.hdfs is not None:
        print("Đang kiểm tra HDFS và nạp Bronze...", flush=True)
        publish(folder, args.hdfs)


def print_summary(folder, manifest, quality):
    total = sum(stats["rows"] for stats in manifest["tables"].values())
    print(f"Đã kiểm tra đủ 3 bảng cho {len(manifest['daily_counts'])} ngày, tổng {total} dòng tại {folder}")
    for name, stats in manifest["tables"].items():
        peak = stats["peak_hour"]
        peak_text = f"{peak}h ({stats['peak_count']} dòng)" if peak else "thiếu giờ hợp lệ"
        print(f"{name}.csv | {stats['rows']} dòng | giờ cao điểm {peak_text}")
    if "proposal_match" in manifest:
        differences = [name for name, match in manifest["proposal_match"].items() if not match]
        if differences:
            baseline = sum(stats["rows"] for stats in PROPOSAL_STATS.values())
            print(f"Chênh lệch với mốc tính toán trong proposal | {total - baseline:+} dòng")
            for name in differences:
                current = manifest["tables"][name]
                reference = PROPOSAL_STATS[name]
                peak = current["peak_hour"] or "?"
                print(
                    f"  {name} | {current['rows'] - reference['rows']:+} dòng | "
                    f"giờ cao điểm {reference['peak_hour']}h → {peak}h | "
                    f"{current['peak_count'] - reference['peak_count']:+} mục giờ đỉnh"
                )
        else:
            print("Cả ba bảng khớp proposal về số dòng, giờ cao điểm và số mục trong giờ cao điểm.")
    warnings = manifest["warnings"]
    print(
        f"{warnings.get('missing_fields', 0)} dòng có ô trống, "
        f"{warnings.get('invalid_time', 0)} giờ sai định dạng."
    )
    if quality["blanks"]:
        print("Ô trống theo cột | " + " | ".join(
            f"{column} {count}" for column, count in quality["blanks"].most_common()
        ))
    print(
        f"{warnings.get('duplicate_of_stt', 0)} dòng trùng khóa | "
        f"{quality['exact']} giống toàn bộ cột nguồn trừ STT | "
        f"{quality['same_key']} khác nội dung | {quality['no_call_sign']} thiếu hô hiệu"
    )
    print("Chi tiết từng dòng trong _audit.jsonl", flush=True)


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
